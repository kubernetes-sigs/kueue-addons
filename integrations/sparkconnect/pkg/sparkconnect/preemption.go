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
	"time"

	spark "github.com/kubeflow/spark-operator/v2/api/v1alpha1"
	corev1 "k8s.io/api/core/v1"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/clock"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta2"
	"sigs.k8s.io/kueue/pkg/workload"
	"sigs.k8s.io/kueue/pkg/workload/patching"
)

const (
	admittedServerUIDAnnotation = "sparkconnect.kueue.x-k8s.io/admitted-server-uid"
	executorAdmissionGate       = "sparkconnect.kueue.x-k8s.io/executor-admission"
	drainRequeueAfter           = time.Second
)

// Record the server before opening its gate, so eviction can identify its
// executors even if the server is already gone or the controller restarts.
func (r *Reconciler) recordServerUID(ctx context.Context, wl *kueue.Workload, uid types.UID) error {
	before := wl.DeepCopy()
	if wl.Annotations == nil {
		wl.Annotations = make(map[string]string)
	}
	wl.Annotations[admittedServerUIDAnnotation] = string(uid)
	return r.Patch(ctx, wl, client.MergeFromWithOptions(before, client.MergeFromWithOptimisticLock{}))
}

func (r *Reconciler) reconcileEviction(ctx context.Context, connect *spark.SparkConnect, wl *kueue.Workload) (ctrl.Result, error) {
	if !workload.HasQuotaReservation(wl) {
		return ctrl.Result{}, nil
	}
	oldUID := types.UID(wl.Annotations[admittedServerUIDAnnotation])
	var server corev1.Pod
	err := r.APIReader.Get(ctx, client.ObjectKey{Namespace: connect.Namespace, Name: connect.Name + "-server"}, &server)
	if client.IgnoreNotFound(err) != nil {
		return ctrl.Result{}, err
	}
	if err == nil {
		if !metav1.IsControlledBy(&server, connect) {
			return ctrl.Result{}, fmt.Errorf("server pod %q has a different owner", server.Name)
		}
		if oldUID == "" && !hasGate(&server, admissionGate) {
			return ctrl.Result{}, r.recordServerUID(ctx, wl, server.UID)
		}
		if server.UID == oldUID {
			if server.DeletionTimestamp.IsZero() {
				if err := client.IgnoreNotFound(r.Delete(ctx, &server, client.Preconditions{UID: &oldUID})); err != nil {
					return ctrl.Result{}, err
				}
			}
			return ctrl.Result{RequeueAfter: drainRequeueAfter}, nil
		}
		if !hasGate(&server, admissionGate) {
			return ctrl.Result{}, fmt.Errorf("replacement Server Pod %q started before readmission", server.Name)
		}
	}

	if oldUID != "" {
		remaining, err := r.hasServerDependents(ctx, wl.Namespace, oldUID)
		if err != nil {
			return ctrl.Result{}, err
		}
		if remaining {
			return ctrl.Result{RequeueAfter: drainRequeueAfter}, nil
		}
	}
	clk := clock.RealClock{}
	return ctrl.Result{}, patching.PatchAdmissionStatus(ctx, r.Client, wl, clk, func(current *kueue.Workload) (bool, error) {
		evicted := apimeta.FindStatusCondition(current.Status.Conditions, kueue.WorkloadEvicted)
		if evicted == nil || evicted.Status != metav1.ConditionTrue || !workload.HasQuotaReservation(current) {
			return false, nil
		}
		return workload.ReleaseQuotaAfterEviction(current, evicted, workload.IsRequeuedOnEviction(evicted.Reason), clk.Now()), nil
	})
}

func (r *Reconciler) hasServerDependents(ctx context.Context, namespace string, uid types.UID) (bool, error) {
	var pods corev1.PodList
	if err := r.APIReader.List(ctx, &pods, client.InNamespace(namespace)); err != nil {
		return false, err
	}
	for i := range pods.Items {
		for _, owner := range pods.Items[i].OwnerReferences {
			if owner.UID == uid {
				return true, nil
			}
		}
	}
	return false, nil
}
