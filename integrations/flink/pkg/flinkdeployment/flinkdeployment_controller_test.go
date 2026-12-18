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

package flinkdeployment

import (
	"testing"

	"github.com/google/go-cmp/cmp"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"

	flinkv1beta1 "sigs.k8s.io/kueue-addons/integrations/flink/apis/v1beta1"
	"sigs.k8s.io/kueue-addons/integrations/flink/pkg/testingflink"
	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta2"
	"sigs.k8s.io/kueue/pkg/features"
	"sigs.k8s.io/kueue/pkg/podset"
	utiltesting "sigs.k8s.io/kueue/pkg/util/testing"
)

func TestSuspend(t *testing.T) {
	job := fromObject(testingflink.MakeFlinkDeployment("flink", "ns").JobState(flinkv1beta1.JobStateRunning).Obj())
	if job.IsSuspended() {
		t.Fatal("IsSuspended() = true for a running job")
	}
	job.Suspend()
	if !job.IsSuspended() || job.Spec.Job.State != flinkv1beta1.JobStateSuspended {
		t.Errorf("Suspend() left spec.job.state %q", job.Spec.Job.State)
	}

	session := fromObject(testingflink.MakeFlinkDeployment("flink", "ns").SessionCluster().Obj())
	session.Suspend()
	if session.IsSuspended() || session.Spec.Job != nil {
		t.Error("Suspend() changed a session cluster")
	}
}

func TestFinished(t *testing.T) {
	const (
		running   = flinkv1beta1.JobStateRunning
		suspended = flinkv1beta1.JobStateSuspended
		ready     = flinkv1beta1.JobManagerDeploymentStatusReady
		missing   = flinkv1beta1.JobManagerDeploymentStatusMissing
		jmError   = flinkv1beta1.JobManagerDeploymentStatusError
	)
	testCases := map[string]struct {
		flink        *flinkv1beta1.FlinkDeployment
		wantMessage  string
		wantSuccess  bool
		wantFinished bool
	}{
		"running": {
			flink: testingflink.MakeFlinkDeployment("flink", "ns").JobState(running).
				Status(flinkv1beta1.FlinkJobStateRunning, flinkv1beta1.ResourceLifecycleStateStable, ready).Obj(),
		},
		"finished": {
			flink: testingflink.MakeFlinkDeployment("flink", "ns").JobState(running).
				Status(flinkv1beta1.FlinkJobStateFinished, flinkv1beta1.ResourceLifecycleStateStable, ready).Obj(),
			wantSuccess:  true,
			wantFinished: true,
		},
		"stale finished job state with failed lifecycle is not treated as succeeded": {
			flink: testingflink.MakeFlinkDeployment("flink", "ns").JobState(running).
				Status(flinkv1beta1.FlinkJobStateFinished, flinkv1beta1.ResourceLifecycleStateFailed, ready).Obj(),
		},
		"failed": {
			flink: testingflink.MakeFlinkDeployment("flink", "ns").JobState(running).
				Status(flinkv1beta1.FlinkJobStateFailed, flinkv1beta1.ResourceLifecycleStateFailed, "ERROR").
				StatusError("job failed").Obj(),
			wantMessage:  "job failed",
			wantFinished: true,
		},
		"failed with a stable lifecycle": {
			flink: testingflink.MakeFlinkDeployment("flink", "ns").JobState(running).
				Status(flinkv1beta1.FlinkJobStateFailed, flinkv1beta1.ResourceLifecycleStateStable, ready).Obj(),
			wantFinished: true,
		},
		"canceled by the user": {
			flink: testingflink.MakeFlinkDeployment("flink", "ns").JobState(running).
				Status(flinkv1beta1.FlinkJobStateCanceled, flinkv1beta1.ResourceLifecycleStateStable, ready).Obj(),
			wantFinished: true,
		},
		"canceled with a deployed lifecycle": {
			flink: testingflink.MakeFlinkDeployment("flink", "ns").JobState(running).
				Status(flinkv1beta1.FlinkJobStateCanceled, flinkv1beta1.ResourceLifecycleStateDeployed, ready).Obj(),
			wantFinished: true,
		},
		"canceled with a rolled back lifecycle": {
			flink: testingflink.MakeFlinkDeployment("flink", "ns").JobState(running).
				Status(flinkv1beta1.FlinkJobStateCanceled, flinkv1beta1.ResourceLifecycleStateRolledBack, ready).Obj(),
			wantFinished: true,
		},
		"lifecycle failed before the first deploy, the operator retries": {
			flink: testingflink.MakeFlinkDeployment("flink", "ns").JobState(running).
				Status("", flinkv1beta1.ResourceLifecycleStateFailed, missing).
				StatusError("ImagePullBackOff").Obj(),
		},
		"lifecycle failed with the JobManager in error and a non-terminal job state": {
			flink: testingflink.MakeFlinkDeployment("flink", "ns").JobState(running).
				Status("RECONCILING", flinkv1beta1.ResourceLifecycleStateFailed, jmError).Obj(),
		},
		"lifecycle failed with no job state while the JobManager is ready": {
			flink: testingflink.MakeFlinkDeployment("flink", "ns").JobState(running).
				Status("", flinkv1beta1.ResourceLifecycleStateFailed, ready).Obj(),
		},
		"lifecycle failed while the job still runs": {
			flink: testingflink.MakeFlinkDeployment("flink", "ns").JobState(running).
				Status(flinkv1beta1.FlinkJobStateRunning, flinkv1beta1.ResourceLifecycleStateFailed, ready).Obj(),
		},
		"lifecycle failed and the job is suspended": {
			flink: testingflink.MakeFlinkDeployment("flink", "ns").JobState(suspended).
				Status("", flinkv1beta1.ResourceLifecycleStateFailed, missing).Obj(),
		},
		"no job state and a stable lifecycle": {
			flink: testingflink.MakeFlinkDeployment("flink", "ns").JobState(running).
				Status("", flinkv1beta1.ResourceLifecycleStateStable, ready).Obj(),
		},
		"job not terminal: restarting": {
			flink: testingflink.MakeFlinkDeployment("flink", "ns").JobState(running).
				Status("RESTARTING", flinkv1beta1.ResourceLifecycleStateStable, ready).Obj(),
		},
		"job not terminal: canceling": {
			flink: testingflink.MakeFlinkDeployment("flink", "ns").JobState(running).
				Status("CANCELLING", flinkv1beta1.ResourceLifecycleStateStable, ready).Obj(),
		},
		"job not terminal: suspended by Flink for HA recovery": {
			flink: testingflink.MakeFlinkDeployment("flink", "ns").JobState(running).
				Status("SUSPENDED", flinkv1beta1.ResourceLifecycleStateStable, ready).Obj(),
		},
		"canceled while the operator upgrades": {
			flink: testingflink.MakeFlinkDeployment("flink", "ns").JobState(running).
				Status(flinkv1beta1.FlinkJobStateCanceled, "UPGRADING", ready).Obj(),
		},
		"suspended by Kueue with a savepoint": {
			flink: testingflink.MakeFlinkDeployment("flink", "ns").JobState(suspended).
				Status(flinkv1beta1.FlinkJobStateFinished, flinkv1beta1.ResourceLifecycleStateSuspended, missing).Obj(),
		},
		"suspended by Kueue, canceled job state": {
			flink: testingflink.MakeFlinkDeployment("flink", "ns").JobState(suspended).
				Status(flinkv1beta1.FlinkJobStateCanceled, flinkv1beta1.ResourceLifecycleStateSuspended, missing).Obj(),
		},
		"resumed but not yet redeployed": {
			flink: testingflink.MakeFlinkDeployment("flink", "ns").JobState(running).
				Status(flinkv1beta1.FlinkJobStateFinished, flinkv1beta1.ResourceLifecycleStateSuspended, missing).Obj(),
		},
		"resumed but not yet redeployed, canceled job state": {
			flink: testingflink.MakeFlinkDeployment("flink", "ns").JobState(running).
				Status(flinkv1beta1.FlinkJobStateCanceled, flinkv1beta1.ResourceLifecycleStateSuspended, missing).Obj(),
		},
		"session cluster": {
			flink: testingflink.MakeFlinkDeployment("flink", "ns").SessionCluster().
				Status("", flinkv1beta1.ResourceLifecycleStateStable, ready).Obj(),
		},
	}
	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			ctx, _ := utiltesting.ContextWithLog(t)
			message, success, finished := fromObject(tc.flink).Finished(ctx)
			if message != tc.wantMessage || success != tc.wantSuccess || finished != tc.wantFinished {
				t.Errorf("Finished() = (message %q, success %v, finished %v), want (%q, %v, %v)",
					message, success, finished, tc.wantMessage, tc.wantSuccess, tc.wantFinished)
			}
		})
	}
}

func TestPodsReady(t *testing.T) {
	const (
		running = flinkv1beta1.FlinkJobStateRunning
		stable  = flinkv1beta1.ResourceLifecycleStateStable
		ready   = flinkv1beta1.JobManagerDeploymentStatusReady
	)
	runningFlink := func() *testingflink.FlinkDeploymentWrapper {
		return testingflink.MakeFlinkDeployment("flink", "ns").TaskManagerReplicas(2).Status(running, stable, ready)
	}
	terminating := makeTaskManagerPod("tm-3", "flink", true)
	terminating.DeletionTimestamp = new(metav1.Now())
	terminating.Finalizers = []string{"test/finalizer"}
	testCases := map[string]struct {
		flink *flinkv1beta1.FlinkDeployment
		pods  []*corev1.Pod
		want  bool
	}{
		"all TaskManagers ready": {
			flink: runningFlink().Obj(),
			pods:  []*corev1.Pod{makeTaskManagerPod("tm-1", "flink", true), makeTaskManagerPod("tm-2", "flink", true)},
			want:  true,
		},
		"job RUNNING without TaskManager pods": {
			flink: runningFlink().Obj(),
		},
		"one TaskManager unschedulable": {
			flink: runningFlink().Obj(),
			pods: []*corev1.Pod{
				makeTaskManagerPod("tm-1", "flink", true),
				func() *corev1.Pod {
					pod := makeTaskManagerPod("tm-2", "flink", false)
					pod.Status.Phase = corev1.PodPending
					return pod
				}(),
			},
		},
		"TaskManager running but not ready": {
			flink: runningFlink().Obj(),
			pods:  []*corev1.Pod{makeTaskManagerPod("tm-1", "flink", true), makeTaskManagerPod("tm-2", "flink", false)},
		},
		"terminating TaskManager does not count": {
			flink: runningFlink().Obj(),
			pods:  []*corev1.Pod{makeTaskManagerPod("tm-1", "flink", true), terminating},
		},
		"pods of another job and the JobManager do not count": {
			flink: runningFlink().Obj(),
			pods: []*corev1.Pod{
				makeTaskManagerPod("tm-1", "flink", true),
				makeTaskManagerPod("other-tm", "other", true),
				func() *corev1.Pod {
					pod := makeTaskManagerPod("jm", "flink", true)
					pod.Labels[labelComponent] = "jobmanager"
					return pod
				}(),
			},
		},
		"TaskManager count derived from parallelism and slots": {
			flink: testingflink.MakeFlinkDeployment("flink", "ns").Parallelism(4).
				FlinkConfiguration(map[string]any{"taskmanager.numberOfTaskSlots": "2"}).
				Status(running, stable, ready).Obj(),
			pods: []*corev1.Pod{makeTaskManagerPod("tm-1", "flink", true)},
		},
		"more ready TaskManagers than expected": {
			flink: runningFlink().Obj(),
			pods: []*corev1.Pod{
				makeTaskManagerPod("tm-1", "flink", true),
				makeTaskManagerPod("tm-2", "flink", true),
				makeTaskManagerPod("tm-3", "flink", true),
			},
			want: true,
		},
		"deploying job": {
			flink: testingflink.MakeFlinkDeployment("flink", "ns").
				Status("CREATED", flinkv1beta1.ResourceLifecycleStateDeployed, "DEPLOYING").Obj(),
		},
		"JobManager not ready": {
			flink: testingflink.MakeFlinkDeployment("flink", "ns").
				Status(running, stable, flinkv1beta1.JobManagerDeploymentStatusMissing).Obj(),
			pods: []*corev1.Pod{makeTaskManagerPod("tm-1", "flink", true)},
		},
		"invalid TaskManager replicas": {
			flink: runningFlink().TaskManagerReplicas(0).Obj(),
			pods:  []*corev1.Pod{makeTaskManagerPod("tm-1", "flink", true)},
		},
	}
	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			ctx, _ := utiltesting.ContextWithLog(t)
			builder := utiltesting.NewClientBuilder()
			for _, pod := range tc.pods {
				builder = builder.WithObjects(pod)
			}
			if got := fromObject(tc.flink).PodsReady(ctx, builder.Build()); got != tc.want {
				t.Errorf("PodsReady() = %v, want %v", got, tc.want)
			}
		})
	}
}

func makeTaskManagerPod(name, flinkName string, ready bool) *corev1.Pod {
	status := corev1.ConditionFalse
	if ready {
		status = corev1.ConditionTrue
	}
	return &corev1.Pod{
		Name:      name,
		Namespace: "ns",
		Labels:    map[string]string{labelApp: flinkName, labelType: typeNativeKubernetes, labelComponent: componentTaskManager},
		Status: corev1.PodStatus{
			Phase:      corev1.PodRunning,
			Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: status}},
		},
	}
}

func TestTaskManagerPodToFlinkDeployment(t *testing.T) {
	taskManager := makeTaskManagerPod("tm-1", "flink", true)
	jobManager := makeTaskManagerPod("jm", "flink", true)
	jobManager.Labels[labelComponent] = "jobmanager"
	unrelated := &corev1.Pod{Name: "pod", Namespace: "ns"}

	got := taskManagerPodToFlinkDeployment(t.Context(), taskManager)
	if len(got) != 1 || got[0].Namespace != "ns" || got[0].Name != "flink" {
		t.Errorf("TaskManager pod mapped to %v, want ns/flink", got)
	}
	for name, pod := range map[string]*corev1.Pod{"JobManager": jobManager, "unrelated pod": unrelated} {
		if got := taskManagerPodToFlinkDeployment(t.Context(), pod); len(got) != 0 {
			t.Errorf("%s mapped to %v, want none", name, got)
		}
	}
}

func TestIsActive(t *testing.T) {
	testCases := map[string]struct {
		flink      *flinkv1beta1.FlinkDeployment
		wantActive bool
	}{
		"running": {
			flink: testingflink.MakeFlinkDeployment("flink", "ns").JobState(flinkv1beta1.JobStateRunning).
				Status(flinkv1beta1.FlinkJobStateRunning, flinkv1beta1.ResourceLifecycleStateStable, flinkv1beta1.JobManagerDeploymentStatusReady).Obj(),
			wantActive: true,
		},
		"deploying": {
			flink: testingflink.MakeFlinkDeployment("flink", "ns").JobState(flinkv1beta1.JobStateRunning).
				Status("CREATED", flinkv1beta1.ResourceLifecycleStateDeployed, "DEPLOYING").Obj(),
			wantActive: true,
		},
		"never deployed": {
			flink: testingflink.MakeFlinkDeployment("flink", "ns").JobState(flinkv1beta1.JobStateSuspended).Obj(),
		},
		"suspended statelessly, JobManager deleted": {
			flink: testingflink.MakeFlinkDeployment("flink", "ns").JobState(flinkv1beta1.JobStateSuspended).
				Status(flinkv1beta1.FlinkJobStateFinished, flinkv1beta1.ResourceLifecycleStateSuspended, flinkv1beta1.JobManagerDeploymentStatusMissing).Obj(),
		},
		"suspending, the operator still takes the savepoint": {
			flink: testingflink.MakeFlinkDeployment("flink", "ns").JobState(flinkv1beta1.JobStateSuspended).
				Status(flinkv1beta1.FlinkJobStateRunning, "UPGRADING", flinkv1beta1.JobManagerDeploymentStatusReady).Obj(),
			wantActive: true,
		},
		"suspended with a savepoint, JobManager kept until the shutdown TTL": {
			flink: testingflink.MakeFlinkDeployment("flink", "ns").JobState(flinkv1beta1.JobStateSuspended).
				Status(flinkv1beta1.FlinkJobStateFinished, flinkv1beta1.ResourceLifecycleStateSuspended, flinkv1beta1.JobManagerDeploymentStatusReady).Obj(),
		},
		"resumed but not yet redeployed": {
			flink: testingflink.MakeFlinkDeployment("flink", "ns").JobState(flinkv1beta1.JobStateRunning).
				Status(flinkv1beta1.FlinkJobStateFinished, flinkv1beta1.ResourceLifecycleStateSuspended, flinkv1beta1.JobManagerDeploymentStatusReady).Obj(),
			wantActive: true,
		},
	}
	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			if got := fromObject(tc.flink).IsActive(); got != tc.wantActive {
				t.Errorf("IsActive() = %v, want %v", got, tc.wantActive)
			}
		})
	}
}

func TestRunAndRestorePodSetsInfo(t *testing.T) {
	commonTemplate := &corev1.PodTemplateSpec{
		Labels: map[string]string{"team": "a"},
		Spec: corev1.PodSpec{
			NodeSelector: map[string]string{"disk": "ssd"},
			Tolerations:  []corev1.Toleration{{Key: "common", Operator: corev1.TolerationOpExists}},
		},
	}
	flavorToleration := corev1.Toleration{Key: "flavor", Operator: corev1.TolerationOpExists}

	testCases := map[string]*flinkv1beta1.FlinkDeployment{
		"without pod templates": testingflink.MakeFlinkDeployment("flink", "ns").Obj(),
		"with a common pod template": testingflink.MakeFlinkDeployment("flink", "ns").
			PodTemplate(commonTemplate.DeepCopy()).Obj(),
		"with a common and a TaskManager pod template": testingflink.MakeFlinkDeployment("flink", "ns").
			PodTemplate(commonTemplate.DeepCopy()).
			TaskManagerPodTemplate(&corev1.PodTemplateSpec{Labels: map[string]string{"role": "tm"}}).Obj(),
	}
	for name, original := range testCases {
		t.Run(name, func(t *testing.T) {
			ctx, _ := utiltesting.ContextWithLog(t)
			original.Spec.Job.State = flinkv1beta1.JobStateSuspended
			job := fromObject(original.DeepCopy())

			podSets, err := job.PodSets(ctx, nil)
			if err != nil {
				t.Fatalf("PodSets() error: %v", err)
			}
			recorded := make([]podset.PodSetInfo, len(podSets))
			admitted := make([]podset.PodSetInfo, len(podSets))
			for i := range podSets {
				recorded[i] = podset.FromPodSet(&podSets[i])
				admitted[i] = podset.PodSetInfo{
					Name:         podSets[i].Name,
					Count:        podSets[i].Count,
					NodeSelector: map[string]string{"flavor": "on-demand"},
					Tolerations:  []corev1.Toleration{flavorToleration},
				}
			}

			if err := job.RunWithPodSetsInfo(ctx, nil, admitted); err != nil {
				t.Fatalf("RunWithPodSetsInfo() error: %v", err)
			}
			if job.IsSuspended() {
				t.Error("RunWithPodSetsInfo() left the job suspended")
			}
			runningPodSets, err := job.PodSets(ctx, nil)
			if err != nil {
				t.Fatalf("PodSets() after run error: %v", err)
			}
			for _, ps := range runningPodSets {
				if ps.Template.Spec.NodeSelector["flavor"] != "on-demand" {
					t.Errorf("PodSet %s has nodeSelector %v, want the flavor label", ps.Name, ps.Template.Spec.NodeSelector)
				}
				if original.Spec.PodTemplate != nil && ps.Template.Spec.NodeSelector["disk"] != "ssd" {
					t.Errorf("PodSet %s lost the common nodeSelector: %v", ps.Name, ps.Template.Spec.NodeSelector)
				}
			}

			job.Suspend()
			if !job.RestorePodSetsInfo(ctx, recorded) {
				t.Error("RestorePodSetsInfo() reported no change")
			}
			restoredPodSets, err := job.PodSets(ctx, nil)
			if err != nil {
				t.Fatalf("PodSets() after restore error: %v", err)
			}
			if diff := cmp.Diff(podSets, restoredPodSets); diff != "" {
				t.Errorf("PodSets after restore mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func TestRunWithPodSetsInfoErrors(t *testing.T) {
	ctx, _ := utiltesting.ContextWithLog(t)
	job := fromObject(testingflink.MakeFlinkDeployment("flink", "ns").Obj())
	if err := job.RunWithPodSetsInfo(ctx, nil, []podset.PodSetInfo{{Name: jobManagerPodSetName}}); err == nil {
		t.Error("RunWithPodSetsInfo() with one PodSet info must fail")
	}
	if job.RestorePodSetsInfo(ctx, []podset.PodSetInfo{{Name: jobManagerPodSetName}}) {
		t.Error("RestorePodSetsInfo() with one PodSet info must change nothing")
	}
	session := fromObject(testingflink.MakeFlinkDeployment("flink", "ns").SessionCluster().Obj())
	infos := []podset.PodSetInfo{{Name: jobManagerPodSetName}, {Name: taskManagerPodSetName}}
	if err := session.RunWithPodSetsInfo(ctx, nil, infos); err == nil {
		t.Error("RunWithPodSetsInfo() on a session cluster must fail")
	}
}

func TestPodSetsTopologyRequest(t *testing.T) {
	features.SetFeatureGateDuringTest(t, features.TopologyAwareScheduling, true)
	ctx, _ := utiltesting.ContextWithLog(t)
	job := fromObject(testingflink.MakeFlinkDeployment("flink", "ns").
		TaskManagerPodTemplate(&corev1.PodTemplateSpec{
			Annotations: map[string]string{kueue.PodSetRequiredTopologyAnnotation: "zone"}}).Obj())
	podSets, err := job.PodSets(ctx, nil)
	if err != nil {
		t.Fatalf("PodSets() error: %v", err)
	}
	if podSets[jobManagerPodSetIndex].TopologyRequest != nil {
		t.Errorf("JobManager TopologyRequest = %v, want nil", podSets[jobManagerPodSetIndex].TopologyRequest)
	}
	tr := podSets[taskManagerPodSetIndex].TopologyRequest
	if tr == nil || tr.Required == nil || *tr.Required != "zone" {
		t.Errorf("TaskManager TopologyRequest = %v, want required zone", tr)
	}
}

func TestCanSupportIntegration(t *testing.T) {
	got, err := canSupportIntegration()
	if !got || err != nil {
		t.Errorf("canSupportIntegration() = %v, %v; want true, nil", got, err)
	}
}

func TestPodLabelSelector(t *testing.T) {
	job := fromObject(testingflink.MakeFlinkDeployment("orders", "ns").Obj())
	want := "app=orders,type=flink-native-kubernetes"
	if diff := cmp.Diff(want, job.PodLabelSelector()); diff != "" {
		t.Errorf("PodLabelSelector() mismatch (-want,+got):\n%s", diff)
	}
}

func TestRestorePodSetsInfoWithTolerationSeconds(t *testing.T) {
	ctx, _ := utiltesting.ContextWithLog(t)
	commonTol := corev1.Toleration{
		Key:               "node.kubernetes.io/unreachable",
		Operator:          corev1.TolerationOpExists,
		Effect:            corev1.TaintEffectNoExecute,
		TolerationSeconds: new(int64(300)),
	}
	job := fromObject(testingflink.MakeFlinkDeployment("flink", "ns").
		PodTemplate(&corev1.PodTemplateSpec{Spec: corev1.PodSpec{Tolerations: []corev1.Toleration{commonTol}}}).Obj())

	// Distinct pointer with identical value, simulating a Workload read back from the API server.
	recordedTol := commonTol
	recordedTol.TolerationSeconds = new(int64(300))
	infos := []podset.PodSetInfo{
		{Name: jobManagerPodSetName, Tolerations: []corev1.Toleration{recordedTol}},
		{Name: taskManagerPodSetName, Tolerations: []corev1.Toleration{recordedTol}},
	}
	if changed := job.RestorePodSetsInfo(ctx, infos); changed {
		t.Errorf("RestorePodSetsInfo() = true for tolerations matching common podTemplate, want false")
	}
	if job.Spec.JobManager.PodTemplate != nil && len(job.Spec.JobManager.PodTemplate.Spec.Tolerations) > 0 {
		t.Errorf("RestorePodSetsInfo() duplicated common toleration into JobManager template: %+v", job.Spec.JobManager.PodTemplate.Spec.Tolerations)
	}
}

func TestPodReadinessChanged(t *testing.T) {
	ready := makeTaskManagerPod("tm-1", "flink", true)
	notReady := makeTaskManagerPod("tm-1", "flink", false)
	cases := map[string]struct {
		oldObj client.Object
		newObj client.Object
		want   bool
	}{
		"became ready":     {oldObj: notReady, newObj: ready, want: true},
		"became not ready": {oldObj: ready, newObj: notReady, want: true},
		"ready unchanged":  {oldObj: ready, newObj: ready.DeepCopy()},
		"not a pod":        {oldObj: &corev1.Node{}, newObj: &corev1.Node{}, want: true},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			if got := podReadinessChanged(event.UpdateEvent{ObjectOld: tc.oldObj, ObjectNew: tc.newObj}); got != tc.want {
				t.Errorf("podReadinessChanged() = %v, want %v", got, tc.want)
			}
		})
	}
}
