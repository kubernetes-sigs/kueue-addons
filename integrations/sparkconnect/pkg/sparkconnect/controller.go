/*
Copyright The Kubernetes Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package sparkconnect

import (
	"context"
	"errors"
	"fmt"
	"slices"

	spark "github.com/kubeflow/spark-operator/v2/api/v1alpha1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/tools/events"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta2"
	schdcache "sigs.k8s.io/kueue/pkg/cache/scheduler"
	"sigs.k8s.io/kueue/pkg/controller/jobframework"
	"sigs.k8s.io/kueue/pkg/metrics"
	"sigs.k8s.io/kueue/pkg/podset"
)

type Reconciler struct {
	client.Client
	reader client.Reader
	jobs   *jobframework.JobReconciler
}

func NewReconciler(c client.Client, reader client.Reader, recorder events.EventRecorder, opts ...jobframework.Option) *Reconciler {
	opts = append(opts, jobframework.WithCache(schdcache.New(c, schdcache.WithLocalQueueMetrics(&metrics.LocalQueueMetricsConfig{Enabled: false}))))
	return &Reconciler{Client: c, reader: reader, jobs: jobframework.NewReconciler(c, recorder, opts...)}
}

func (r *Reconciler) SetupWithManager(ctx context.Context, mgr ctrl.Manager) error {
	if err := jobframework.SetupWorkloadOwnerIndex(ctx, mgr.GetFieldIndexer(), sparkConnectGVK); err != nil {
		return err
	}
	b := ctrl.NewControllerManagedBy(mgr).
		For(&spark.SparkConnect{}).
		Owns(&kueue.Workload{}).
		Owns(&corev1.Pod{}).
		Watches(&corev1.Pod{}, handler.EnqueueRequestsFromMapFunc(executorRequests))
	return jobframework.WatchWorkloadPriorityClasses(b, r.Client, sparkConnectGVK, nil).Complete(r)
}

func executorRequests(_ context.Context, obj client.Object) []reconcile.Request {
	if obj.GetLabels()[sparkRoleLabel] != "executor" || jobframework.QueueNameForObject(obj) == "" {
		return nil
	}
	name := obj.GetLabels()[connectNameLabel]
	if name == "" {
		return nil
	}
	return []reconcile.Request{{Namespace: obj.GetNamespace(), Name: name}}
}

func (r *Reconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	job := &sparkConnectJob{reader: r.reader}
	var server corev1.Pod
	err := r.Get(ctx, client.ObjectKey{Namespace: req.Namespace, Name: req.Name + "-server"}, &server)
	if err == nil {
		job.server = &server
	} else if !apierrors.IsNotFound(err) {
		return ctrl.Result{}, err
	}

	result, err := r.jobs.ReconcileGenericJob(ctx, req, job)
	switch {
	case errors.Is(err, errWaitingForServer):
		// The Spark Operator will create the gated server and trigger our Pod watch.
		return ctrl.Result{}, nil
	case errors.Is(err, errDraining), err == nil && job.draining:
		return ctrl.Result{RequeueAfter: drainRequeueAfter}, nil
	case err != nil || !job.running || !server.DeletionTimestamp.IsZero():
		return result, err
	}
	// Executors arrive after the framework has started the server.
	return result, r.startExecutors(ctx, job)
}

func (r *Reconciler) startExecutors(ctx context.Context, job *sparkConnectJob) error {
	server := job.server
	var executors corev1.PodList
	if err := r.List(ctx, &executors, client.InNamespace(job.Namespace), client.MatchingLabels{
		connectNameLabel: job.Name,
		sparkRoleLabel:   "executor",
	}); err != nil {
		return err
	}
	verified := false
	for i := range executors.Items {
		pod := &executors.Items[i]
		if !pod.DeletionTimestamp.IsZero() || !metav1.IsControlledBy(pod, server) || !hasGate(pod, executorAdmissionGate) {
			continue
		}
		if !verified {
			wl, err := job.workload(ctx, r.reader)
			if err != nil || wl == nil || !hasActiveAdmission(wl) || wl.Annotations[admittedServerUIDAnnotation] != string(server.UID) {
				return err
			}
			verified = true
		}
		before := pod.DeepCopy()
		removeGate(pod, executorAdmissionGate)
		if err := client.IgnoreNotFound(r.Patch(ctx, pod, client.MergeFromWithOptions(before, client.MergeFromWithOptimisticLock{}))); err != nil {
			return err
		}
	}
	return nil
}

func hasGate(pod *corev1.Pod, gate string) bool {
	return slices.Contains(pod.Spec.SchedulingGates, corev1.PodSchedulingGate{Name: gate})
}

func removeGate(pod *corev1.Pod, gate string) {
	pod.Spec.SchedulingGates = slices.DeleteFunc(pod.Spec.SchedulingGates, func(g corev1.PodSchedulingGate) bool { return g.Name == gate })
}

func hasActiveAdmission(wl *kueue.Workload) bool {
	conditions := wl.Status.Conditions
	return wl.DeletionTimestamp.IsZero() && wl.Status.Admission != nil &&
		apimeta.IsStatusConditionTrue(conditions, kueue.WorkloadQuotaReserved) &&
		apimeta.IsStatusConditionTrue(conditions, kueue.WorkloadAdmitted) &&
		!apimeta.IsStatusConditionTrue(conditions, kueue.WorkloadEvicted) &&
		!apimeta.IsStatusConditionTrue(conditions, kueue.WorkloadFinished)
}

func assignedPodSet(ctx context.Context, c client.Client, wl *kueue.Workload, name kueue.PodSetReference) (podset.PodSetInfo, error) {
	assignments := wl.Status.Admission.PodSetAssignments
	assignment := slices.IndexFunc(assignments, func(a kueue.PodSetAssignment) bool { return a.Name == name })
	template := slices.IndexFunc(wl.Spec.PodSets, func(ps kueue.PodSet) bool { return ps.Name == name })
	if assignment < 0 || template < 0 {
		return podset.PodSetInfo{}, fmt.Errorf("workload %q has no assignment for PodSet %q", wl.Name, name)
	}
	info, err := podset.FromAssignment(ctx, c, &assignments[assignment], &wl.Spec.PodSets[template])
	if err != nil {
		return podset.PodSetInfo{}, err
	}
	for _, check := range wl.Status.AdmissionChecks {
		for _, update := range check.PodSetUpdates {
			if update.Name == name {
				if err := info.Merge(podset.FromUpdate(&update)); err != nil {
					return podset.PodSetInfo{}, fmt.Errorf("in admission check %q: %w", check.Name, err)
				}
			}
		}
	}
	return info, nil
}
