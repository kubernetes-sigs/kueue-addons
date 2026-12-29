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
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta2"
	"sigs.k8s.io/kueue/pkg/controller/jobframework"
	"sigs.k8s.io/kueue/pkg/podset"
)

var (
	_ jobframework.GenericJob        = (*sparkConnectJob)(nil)
	_ jobframework.JobWithCustomStop = (*sparkConnectJob)(nil)
)

// SparkConnect has no suspend field. The operator creates a gated server
// and the adapter removes its gate when the service is admitted.
type sparkConnectJob struct {
	spark.SparkConnect
	server   *corev1.Pod
	reader   client.Reader
	draining bool
	// Set only for an admitted server observed by the framework, never for skipped jobs.
	running bool
}

func (j *sparkConnectJob) Object() client.Object        { return &j.SparkConnect }
func (j *sparkConnectJob) GVK() schema.GroupVersionKind { return sparkConnectGVK }

// Do not take over a service created before the webhook was installed.
// Its replacement Pods would start immediately, bypassing admission.
func (j *sparkConnectJob) Skip(context.Context) bool {
	if j.UID == "" || !j.DeletionTimestamp.IsZero() {
		return false
	}
	return !hasServerGate(&j.SparkConnect)
}

func (j *sparkConnectJob) ownsServer() bool {
	return j.server != nil && j.UID != "" && metav1.IsControlledBy(j.server, j.Object())
}

func (j *sparkConnectJob) IsSuspended() bool {
	return !j.ownsServer() || hasGate(j.server, admissionGate)
}

func (j *sparkConnectJob) Suspend()       { addServerGate(&j.SparkConnect) }
func (j *sparkConnectJob) IsActive() bool { return j.draining || !j.IsSuspended() }

// The service runs until deleted. Admission never changes its templates.
func (j *sparkConnectJob) Finished(context.Context) (string, bool, bool)                { return "", false, false }
func (j *sparkConnectJob) RestorePodSetsInfo(context.Context, []podset.PodSetInfo) bool { return false }

func (j *sparkConnectJob) workload(ctx context.Context, reader client.Reader) (*kueue.Workload, error) {
	var wl kueue.Workload
	if err := reader.Get(ctx, client.ObjectKey{Namespace: j.Namespace, Name: workloadName(&j.SparkConnect)}, &wl); err != nil {
		return nil, client.IgnoreNotFound(err)
	}
	if !metav1.IsControlledBy(&wl, j.Object()) {
		return nil, fmt.Errorf("workload %q has a different owner", wl.Name)
	}
	return &wl, nil
}

func (j *sparkConnectJob) RunWithPodSetsInfo(ctx context.Context, c client.Client, infos []podset.PodSetInfo) error {
	if !j.ownsServer() || !j.server.DeletionTimestamp.IsZero() {
		return errWaitingForServer
	}
	wl, err := j.workload(ctx, j.reader)
	if err != nil {
		return err
	}
	if wl == nil || !hasActiveAdmission(wl) {
		return errWaitingForServer
	}
	for _, a := range wl.Status.Admission.PodSetAssignments {
		if a.TopologyAssignment != nil {
			return fmt.Errorf("%w: SparkConnect does not support topology assignments on existing Pods", podset.ErrInvalidPodsetInfo)
		}
	}
	idx := slices.IndexFunc(infos, func(info podset.PodSetInfo) bool { return info.Name == serverPodSet })
	if idx < 0 {
		return fmt.Errorf("%w: missing server assignment", podset.ErrInvalidPodsetInfo)
	}
	oldUID := types.UID(wl.Annotations[admittedServerUIDAnnotation])
	if oldUID != j.server.UID {
		if oldUID != "" {
			remaining, err := j.hasServerDependents(ctx, oldUID)
			if err != nil {
				return err
			}
			if remaining {
				return errDraining
			}
		}
		if err := recordServerUID(ctx, c, wl, j.server.UID); err != nil {
			return err
		}
	}
	before := j.server.DeepCopy()
	if err := podset.Merge(ctrl.LoggerFrom(ctx), &j.server.ObjectMeta, &j.server.Spec, infos[idx]); err != nil {
		return err
	}
	removeGate(j.server, admissionGate)
	return c.Patch(ctx, j.server, client.MergeFromWithOptions(before, client.MergeFromWithOptimisticLock{}))
}

func (j *sparkConnectJob) PodsReady(ctx context.Context, c client.Client, _ ...jobframework.PodsReadyOption) bool {
	if j.IsSuspended() || !podReady(j.server) || j.Spec.Executor.Instances == nil {
		return false
	}
	var pods corev1.PodList
	if err := c.List(ctx, &pods, client.InNamespace(j.Namespace), client.MatchingLabels{connectNameLabel: j.Name, sparkRoleLabel: "executor"}); err != nil {
		ctrl.LoggerFrom(ctx).Error(err, "Listing SparkConnect executors")
		return false
	}
	ready := 0
	for i := range pods.Items {
		p := &pods.Items[i]
		if metav1.IsControlledBy(p, j.server) && podReady(p) {
			ready++
		}
	}
	return ready >= int(*j.Spec.Executor.Instances)
}

func podReady(p *corev1.Pod) bool {
	return p.DeletionTimestamp.IsZero() && slices.ContainsFunc(p.Status.Conditions, func(c corev1.PodCondition) bool { return c.Type == corev1.PodReady && c.Status == corev1.ConditionTrue })
}
