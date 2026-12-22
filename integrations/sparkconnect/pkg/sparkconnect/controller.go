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
	"fmt"
	"slices"

	spark "github.com/kubeflow/spark-operator/v2/api/v1alpha1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta2"
	"sigs.k8s.io/kueue/pkg/controller/jobframework"
	"sigs.k8s.io/kueue/pkg/podset"
)

type Reconciler struct {
	client.Client
	APIReader client.Reader
}

func (r *Reconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&spark.SparkConnect{}).
		Owns(&kueue.Workload{}).
		Owns(&corev1.Pod{}).
		Watches(&corev1.Pod{}, handler.EnqueueRequestsFromMapFunc(executorRequests)).
		Complete(r)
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
	var connect spark.SparkConnect
	if err := r.Get(ctx, req.NamespacedName, &connect); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if !connect.DeletionTimestamp.IsZero() || jobframework.QueueNameForObject(&connect) == "" {
		return ctrl.Result{}, nil
	}

	var wl kueue.Workload
	wlKey := client.ObjectKey{Namespace: connect.Namespace, Name: workloadName(&connect)}
	wlErr := r.APIReader.Get(ctx, wlKey, &wl)
	if client.IgnoreNotFound(wlErr) != nil {
		return ctrl.Result{}, wlErr
	}
	if wlErr == nil {
		if !metav1.IsControlledBy(&wl, &connect) {
			return ctrl.Result{}, reconcile.TerminalError(fmt.Errorf("workload %q has a different owner", wl.Name))
		}
		if !wl.DeletionTimestamp.IsZero() {
			return ctrl.Result{}, nil
		}
		if apimeta.IsStatusConditionTrue(wl.Status.Conditions, kueue.WorkloadEvicted) {
			return r.reconcileEviction(ctx, &connect, &wl)
		}
	}

	var server corev1.Pod
	serverKey := client.ObjectKey{Namespace: connect.Namespace, Name: connect.Name + "-server"}
	if err := r.APIReader.Get(ctx, serverKey, &server); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if !server.DeletionTimestamp.IsZero() || !metav1.IsControlledBy(&server, &connect) {
		return ctrl.Result{}, nil
	}
	serverGated := hasGate(&server, admissionGate)
	if apierrors.IsNotFound(wlErr) {
		if !serverGated {
			return ctrl.Result{}, nil
		}
		newWorkload, err := NewWorkload(&connect, &server)
		if err != nil {
			return ctrl.Result{}, reconcile.TerminalError(err)
		}
		return ctrl.Result{}, client.IgnoreAlreadyExists(r.Create(ctx, newWorkload))
	}
	if !hasActiveAdmission(&wl) {
		return ctrl.Result{}, nil
	}
	admittedUID := types.UID(wl.Annotations[admittedServerUIDAnnotation])
	if admittedUID != server.UID {
		if admittedUID != "" {
			remaining, err := r.hasServerDependents(ctx, connect.Namespace, admittedUID)
			if err != nil || remaining {
				return ctrl.Result{RequeueAfter: drainRequeueAfter}, err
			}
		}
		return ctrl.Result{}, r.recordServerUID(ctx, &wl, server.UID)
	}
	if !serverGated {
		return ctrl.Result{}, r.startExecutors(ctx, &connect, &server)
	}
	info, err := assignedPodSet(ctx, r.Client, &wl, serverPodSet)
	if err != nil {
		return ctrl.Result{}, err
	}
	before := server.DeepCopy()
	if err := podset.Merge(ctrl.LoggerFrom(ctx), &server.ObjectMeta, &server.Spec, info); err != nil {
		return ctrl.Result{}, err
	}
	removeGate(&server, admissionGate)
	return ctrl.Result{}, r.Patch(ctx, &server, client.MergeFromWithOptions(before, client.MergeFromWithOptimisticLock{}))
}

func (r *Reconciler) startExecutors(ctx context.Context, connect *spark.SparkConnect, server *corev1.Pod) error {
	var executors corev1.PodList
	if err := r.List(ctx, &executors, client.InNamespace(connect.Namespace), client.MatchingLabels{
		connectNameLabel: connect.Name,
		sparkRoleLabel:   "executor",
	}); err != nil {
		return err
	}
	for i := range executors.Items {
		pod := &executors.Items[i]
		if !pod.DeletionTimestamp.IsZero() || !metav1.IsControlledBy(pod, server) || !hasGate(pod, executorAdmissionGate) {
			continue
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
		!apimeta.IsStatusConditionTrue(conditions, kueue.WorkloadEvicted)
}

func assignedPodSet(ctx context.Context, c client.Client, wl *kueue.Workload, name kueue.PodSetReference) (podset.PodSetInfo, error) {
	assignments := wl.Status.Admission.PodSetAssignments
	assignment := slices.IndexFunc(assignments, func(a kueue.PodSetAssignment) bool { return a.Name == name })
	template := slices.IndexFunc(wl.Spec.PodSets, func(ps kueue.PodSet) bool { return ps.Name == name })
	if assignment < 0 || template < 0 {
		return podset.PodSetInfo{}, fmt.Errorf("workload %q has no assignment for PodSet %q", wl.Name, name)
	}
	return podset.FromAssignment(ctx, c, &assignments[assignment], &wl.Spec.PodSets[template])
}
