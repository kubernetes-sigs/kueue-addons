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
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta2"
	"sigs.k8s.io/kueue/pkg/controller/jobframework"
	"sigs.k8s.io/kueue/pkg/podset"
)

const (
	admittedServerUIDAnnotation = "sparkconnect.kueue.x-k8s.io/admitted-server-uid"
	executorAdmissionGate       = "sparkconnect.kueue.x-k8s.io/executor-admission"
	drainRequeueAfter           = time.Second
)

// Record the server before opening its gate, so eviction can identify its
// executors even if the server is already gone or the controller restarts.
func recordServerUID(ctx context.Context, c client.Client, wl *kueue.Workload, uid types.UID) error {
	before := wl.DeepCopy()
	if wl.Annotations == nil {
		wl.Annotations = make(map[string]string)
	}
	wl.Annotations[admittedServerUIDAnnotation] = string(uid)
	return c.Patch(ctx, wl, client.MergeFromWithOptions(before, client.MergeFromWithOptimisticLock{}))
}

var errDraining = errors.New("waiting for SparkConnect Pods to terminate")

func (j *sparkConnectJob) Stop(ctx context.Context, c client.Client, _ []podset.PodSetInfo, reason jobframework.StopReason, _ string) (bool, error) {
	wl, err := j.workload(ctx, j.reader)
	if err != nil {
		return false, err
	}
	var oldUID types.UID
	if wl != nil {
		oldUID = types.UID(wl.Annotations[admittedServerUIDAnnotation])
	}
	// A Pod informer can still show a gated server just after the gate
	// was removed. Confirm its state before reporting the service inactive.
	if oldUID != "" && j.IsSuspended() {
		var server corev1.Pod
		err := j.reader.Get(ctx, client.ObjectKey{Namespace: j.Namespace, Name: j.Name + "-server"}, &server)
		if client.IgnoreNotFound(err) != nil {
			return false, err
		}
		if err == nil {
			j.server = &server
		}
	}
	stopped := false
	if !j.IsSuspended() {
		// Never delete a gated replacement, or a new Pod that reused this name.
		if oldUID == "" && wl != nil {
			if err := recordServerUID(ctx, c, wl, j.server.UID); err != nil {
				return false, err
			}
		}
		if j.server.DeletionTimestamp.IsZero() {
			if err := client.IgnoreNotFound(c.Delete(ctx, j.server, client.Preconditions{UID: &j.server.UID})); err != nil {
				return false, err
			}
			stopped = true
		}
		j.draining = true
	} else if oldUID != "" {
		j.draining, err = j.hasServerDependents(ctx, oldUID)
		if err != nil {
			return false, err
		}
	}
	// Eviction waits on IsActive. For deletion the framework removes the
	// finalizer as soon as Stop succeeds, so defer success until drain completes.
	if j.draining && reason != jobframework.StopReasonWorkloadEvicted {
		return stopped, errDraining
	}
	return stopped, nil
}

func (j *sparkConnectJob) hasServerDependents(ctx context.Context, uid types.UID) (bool, error) {
	var pods corev1.PodList
	if err := j.reader.List(ctx, &pods, client.InNamespace(j.Namespace)); err != nil {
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
