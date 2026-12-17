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
	"slices"
	"strings"
	"testing"

	"github.com/google/go-cmp/cmp"
	admissionv1 "k8s.io/api/admission/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/component-base/featuregate"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	flinkv1beta1 "sigs.k8s.io/kueue-addons/integrations/flink/apis/v1beta1"
	"sigs.k8s.io/kueue-addons/integrations/flink/pkg/testingflink"
	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta2"
	qcache "sigs.k8s.io/kueue/pkg/cache/queue"
	schdcache "sigs.k8s.io/kueue/pkg/cache/scheduler"
	"sigs.k8s.io/kueue/pkg/controller/jobframework"
	"sigs.k8s.io/kueue/pkg/features"
	utiltesting "sigs.k8s.io/kueue/pkg/util/testing"
	utiltestingapi "sigs.k8s.io/kueue/pkg/util/testing/v1beta2"
	"sigs.k8s.io/kueue/pkg/workloadslicing"
)

func makeTMTestPod(appName, podName string, phase corev1.PodPhase, ready bool) *corev1.Pod {
	condStatus := corev1.ConditionFalse
	if ready {
		condStatus = corev1.ConditionTrue
	}
	return &corev1.Pod{
		Name:      podName,
		Namespace: "ns",
		Labels: map[string]string{
			labelApp:       appName,
			labelType:      typeNativeKubernetes,
			labelComponent: componentTaskManager,
		},
		Status: corev1.PodStatus{
			Phase: phase,
			Conditions: []corev1.PodCondition{
				{Type: corev1.PodReady, Status: condStatus},
			},
		},
	}
}

func makeElasticFlinkDeployment(name string) *flinkv1beta1.FlinkDeployment {
	obj := testingflink.MakeFlinkDeployment(name, "ns").
		Queue("lq").
		TaskManagerReplicas(2).
		Obj()
	obj.Generation = 3
	obj.Annotations = map[string]string{
		workloadslicing.EnabledAnnotationKey: workloadslicing.EnabledAnnotationValue,
	}
	obj.Spec.TaskManager.PodTemplate = &corev1.PodTemplateSpec{
		Spec: corev1.PodSpec{
			SchedulingGates: []corev1.PodSchedulingGate{{Name: kueue.ElasticJobSchedulingGate}},
		},
	}
	return obj
}

func TestElasticDefaultGatesTaskManagerOnly(t *testing.T) {
	features.SetFeatureGateDuringTest(t, features.ElasticJobsViaWorkloadSlices, true)
	ctx, _ := utiltesting.ContextWithLog(t)
	cli := utiltesting.NewClientBuilder().WithObjects(&corev1.Namespace{Name: "ns"}).Build()
	cache := schdcache.New(cli)
	queueManager := qcache.NewManagerForUnitTests(cli, cache)
	im := &jobframework.IntegrationManager{}

	obj := testingflink.MakeFlinkDeployment("flink", "ns").Queue("lq").Obj()
	obj.Annotations = map[string]string{
		workloadslicing.EnabledAnnotationKey: workloadslicing.EnabledAnnotationValue,
	}
	request := userJSON(t, obj)

	w := &flinkDeploymentWebhook{
		integrationManager: im,
		client:             cli,
		queues:             queueManager,
	}
	if err := w.Default(ctx, obj); err != nil {
		t.Fatalf("Default() error: %v", err)
	}

	gate := corev1.PodSchedulingGate{Name: kueue.ElasticJobSchedulingGate}
	if obj.Spec.TaskManager == nil || obj.Spec.TaskManager.PodTemplate == nil ||
		!slices.Contains(obj.Spec.TaskManager.PodTemplate.Spec.SchedulingGates, gate) {
		t.Fatalf("Default() did not add ElasticJobSchedulingGate to spec.taskManager.podTemplate")
	}
	if obj.Spec.JobManager != nil && obj.Spec.JobManager.PodTemplate != nil &&
		slices.Contains(obj.Spec.JobManager.PodTemplate.Spec.SchedulingGates, gate) {
		t.Fatalf("Default() unexpectedly gated spec.jobManager.podTemplate")
	}

	scheme := runtime.NewScheme()
	if err := flinkv1beta1.AddToScheme(scheme); err != nil {
		t.Fatalf("AddToScheme: %v", err)
	}
	resp := admission.WithDefaulter(scheme, w).Handle(ctx, admission.Request{
		Operation: admissionv1.Create,
		Object:    runtime.RawExtension{Raw: request},
	})
	if !resp.Allowed {
		t.Fatalf("Handle() denied request: %v", resp.Result)
	}
	for _, op := range resp.Patches {
		if op.Operation != "remove" && op.Value == nil {
			t.Errorf("Handle() patch %s %s sets null", op.Operation, op.Path)
		}
	}
}

func TestElasticAndPassiveAutoscalerValidation(t *testing.T) {
	testCases := map[string]struct {
		gates     map[featuregate.Feature]bool
		flink     func() *flinkv1beta1.FlinkDeployment
		wantErr   bool
		errSubstr string
	}{
		"non-elastic allows passive/advisory autoscaler (scaling.enabled=false)": {
			gates: map[featuregate.Feature]bool{},
			flink: func() *flinkv1beta1.FlinkDeployment {
				return testingflink.MakeFlinkDeployment("flink", "ns").Queue("lq").
					FlinkConfiguration(map[string]any{
						"job.autoscaler.enabled":         "true",
						"job.autoscaler.scaling.enabled": "false",
					}).Obj()
			},
		},
		"non-elastic still rejects active autoscaler": {
			gates: map[featuregate.Feature]bool{},
			flink: func() *flinkv1beta1.FlinkDeployment {
				return testingflink.MakeFlinkDeployment("flink", "ns").Queue("lq").
					FlinkConfiguration(map[string]any{
						"job.autoscaler.enabled": "true",
					}).Obj()
			},
			wantErr:   true,
			errSubstr: "the autoscaler is not supported",
		},
		"elastic allows active autoscaler when ElasticJobsViaWorkloadSlices is enabled": {
			gates: map[featuregate.Feature]bool{
				features.ElasticJobsViaWorkloadSlices: true,
			},
			flink: func() *flinkv1beta1.FlinkDeployment {
				obj := makeElasticFlinkDeployment("flink")
				raw, _ := testingflink.MakeFlinkDeployment("flink", "ns").
					FlinkConfiguration(map[string]any{
						"job.autoscaler.enabled":         "true",
						"job.autoscaler.scaling.enabled": "true",
					}).Obj().Spec.FlinkConfiguration.MarshalJSON()
				obj.Spec.FlinkConfiguration = &runtime.RawExtension{Raw: raw}
				return obj
			},
		},
		"elastic allows reactive mode": {
			gates: map[featuregate.Feature]bool{
				features.ElasticJobsViaWorkloadSlices: true,
			},
			flink: func() *flinkv1beta1.FlinkDeployment {
				obj := makeElasticFlinkDeployment("flink")
				raw, _ := testingflink.MakeFlinkDeployment("flink", "ns").
					FlinkConfiguration(map[string]any{"scheduler-mode": "reactive"}).
					Obj().Spec.FlinkConfiguration.MarshalJSON()
				obj.Spec.FlinkConfiguration = &runtime.RawExtension{Raw: raw}
				return obj
			},
		},
		"elastic rejected on create when ElasticJobsViaWorkloadSlices is off": {
			gates: map[featuregate.Feature]bool{
				features.ElasticJobsViaWorkloadSlices: false,
			},
			flink: func() *flinkv1beta1.FlinkDeployment {
				return makeElasticFlinkDeployment("flink")
			},
			wantErr:   true,
			errSubstr: "ElasticJobsViaWorkloadSlices",
		},
		"elastic rejected without ElasticJobSchedulingGate on TaskManager template": {
			gates: map[featuregate.Feature]bool{
				features.ElasticJobsViaWorkloadSlices: true,
			},
			flink: func() *flinkv1beta1.FlinkDeployment {
				obj := makeElasticFlinkDeployment("flink")
				obj.Spec.TaskManager.PodTemplate = nil
				return obj
			},
			wantErr:   true,
			errSubstr: "ElasticJobSchedulingGate",
		},
		"elastic rejects autoscaler memory tuning": {
			gates: map[featuregate.Feature]bool{
				features.ElasticJobsViaWorkloadSlices: true,
			},
			flink: func() *flinkv1beta1.FlinkDeployment {
				obj := makeElasticFlinkDeployment("flink")
				raw, _ := testingflink.MakeFlinkDeployment("flink", "ns").
					FlinkConfiguration(map[string]any{
						"job.autoscaler.enabled":               "true",
						"job.autoscaler.memory.tuning.enabled": "true",
					}).Obj().Spec.FlinkConfiguration.MarshalJSON()
				obj.Spec.FlinkConfiguration = &runtime.RawExtension{Raw: raw}
				return obj
			},
			wantErr:   true,
			errSubstr: "memory tuning is not supported",
		},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			features.SetFeatureGatesDuringTest(t, tc.gates)
			ctx, _ := utiltesting.ContextWithLog(t)
			cli := utiltesting.NewClientBuilder().Build()
			w := &flinkDeploymentWebhook{
				client: cli,
				queues: qcache.NewManagerForUnitTests(cli, schdcache.New(cli)),
			}
			_, err := w.ValidateCreate(ctx, tc.flink())
			if tc.wantErr {
				if err == nil {
					t.Fatalf("ValidateCreate() succeeded, want error containing %q", tc.errSubstr)
				}
				if tc.errSubstr != "" && !strings.Contains(err.Error(), tc.errSubstr) {
					t.Errorf("ValidateCreate() error = %q, want substring %q", err.Error(), tc.errSubstr)
				}
			} else if err != nil {
				t.Fatalf("ValidateCreate() unexpected error: %v", err)
			}
		})
	}
}

func TestElasticPodSetsScaleUpAndDown(t *testing.T) {
	features.SetFeatureGateDuringTest(t, features.ElasticJobsViaWorkloadSlices, true)
	ctx, _ := utiltesting.ContextWithLog(t)
	scheme := runtime.NewScheme()
	if err := corev1.AddToScheme(scheme); err != nil {
		t.Fatalf("AddToScheme: %v", err)
	}
	if err := flinkv1beta1.AddToScheme(scheme); err != nil {
		t.Fatalf("AddToScheme: %v", err)
	}

	newStartedElastic := func() *flinkv1beta1.FlinkDeployment {
		obj := makeElasticFlinkDeployment("orders")
		obj.Status = flinkv1beta1.FlinkDeploymentStatus{
			LifecycleState:             flinkv1beta1.ResourceLifecycleStateStable,
			JobManagerDeploymentStatus: flinkv1beta1.JobManagerDeploymentStatusReady,
			JobStatus: flinkv1beta1.JobStatus{
				JobID: "job-abc",
				State: flinkv1beta1.FlinkJobStateRunning,
			},
		}
		return obj
	}

	t.Run("before JobManager starts uses initial spec replicas", func(t *testing.T) {
		obj := makeElasticFlinkDeployment("orders")
		cli := utiltesting.NewClientBuilder().WithScheme(scheme).Build()
		ps, err := fromObject(obj).PodSets(ctx, cli)
		if err != nil {
			t.Fatalf("PodSets() error: %v", err)
		}
		if got := ps[taskManagerPodSetIndex].Count; got != 2 {
			t.Errorf("TaskManager count = %d, want 2", got)
		}
	})

	t.Run("ramp-up holds initial count until all initial TaskManagers exist", func(t *testing.T) {
		obj := newStartedElastic()
		cli := utiltesting.NewClientBuilder().WithScheme(scheme).WithObjects(
			makeTMTestPod("orders", "orders-taskmanager-1-1", corev1.PodRunning, true),
		).Build()
		ps, err := fromObject(obj).PodSets(ctx, cli)
		if err != nil {
			t.Fatalf("PodSets() error: %v", err)
		}
		if got := ps[taskManagerPodSetIndex].Count; got != 2 {
			t.Errorf("TaskManager count during ramp-up = %d, want 2", got)
		}
	})

	t.Run("scale-up via gated TaskManager pods increases PodSet count and advances slice name", func(t *testing.T) {
		obj := newStartedElastic()
		pods := []client.Object{
			makeTMTestPod("orders", "orders-taskmanager-1-1", corev1.PodRunning, true),
			makeTMTestPod("orders", "orders-taskmanager-1-2", corev1.PodRunning, true),
			makeTMTestPod("orders", "orders-taskmanager-1-3", corev1.PodPending, false),
			makeTMTestPod("orders", "orders-taskmanager-1-4", corev1.PodPending, false),
			makeTMTestPod("orders", "orders-taskmanager-1-5", corev1.PodPending, false),
		}
		cli := utiltesting.NewClientBuilder().WithScheme(scheme).WithObjects(pods...).Build()
		job := fromObject(obj)
		ps, err := job.PodSets(ctx, cli)
		if err != nil {
			t.Fatalf("PodSets() error: %v", err)
		}
		if got := ps[taskManagerPodSetIndex].Count; got != 5 {
			t.Errorf("TaskManager count on scale-up = %d, want 5", got)
		}
		ann, err := job.GetCustomAnnotations(ctx, cli)
		if err != nil {
			t.Fatalf("GetCustomAnnotations() error: %v", err)
		}
		wantAnn := map[string]string{
			maxTaskManagerIDAnnotation:    "1_5",
			maxTaskManagerIDJobAnnotation: "job-abc",
		}
		if diff := cmp.Diff(wantAnn, ann); diff != "" {
			t.Errorf("GetCustomAnnotations() mismatch (-want +got):\n%s", diff)
		}
		obj.Annotations[maxTaskManagerIDAnnotation] = ann[maxTaskManagerIDAnnotation]
		obj.Annotations[maxTaskManagerIDJobAnnotation] = ann[maxTaskManagerIDJobAnnotation]
		if got := job.GetWorkloadNameExtraPart(); got != "3_1_5" {
			t.Errorf("GetWorkloadNameExtraPart() = %q, want %q", got, "3_1_5")
		}
	})

	t.Run("scale-down shrinks PodSet count, keeps max ordinal, and keeps PodsReady true", func(t *testing.T) {
		obj := newStartedElastic()
		obj.Annotations[maxTaskManagerIDAnnotation] = "1_5"
		obj.Annotations[maxTaskManagerIDJobAnnotation] = "job-abc"
		cli := utiltesting.NewClientBuilder().WithScheme(scheme).WithObjects(
			makeTMTestPod("orders", "orders-taskmanager-1-1", corev1.PodRunning, true),
		).Build()
		job := fromObject(obj)
		ps, err := job.PodSets(ctx, cli)
		if err != nil {
			t.Fatalf("PodSets() error: %v", err)
		}
		if got := ps[taskManagerPodSetIndex].Count; got != 1 {
			t.Errorf("TaskManager count on scale-down = %d, want 1", got)
		}
		admittedSlice := utiltestingapi.MakeWorkload("wl", "ns").
			PodSets(
				*utiltestingapi.MakePodSet(jobManagerPodSetName, 1).Obj(),
				*utiltestingapi.MakePodSet(taskManagerPodSetName, 1).Obj(),
			).
			Condition(metav1.Condition{Type: kueue.WorkloadAdmitted, Status: metav1.ConditionTrue}).Obj()
		admittedSlice.Status.Admission = utiltestingapi.MakeAdmission("cq").PodSets(
			utiltestingapi.MakePodSetAssignment(jobManagerPodSetName).Count(1).Obj(),
			utiltestingapi.MakePodSetAssignment(taskManagerPodSetName).Count(1).Obj(),
		).Obj()
		if !job.PodsReady(ctx, cli, jobframework.WithWorkload(admittedSlice)) {
			t.Errorf("PodsReady() = false after scale-down to 1 ready TaskManager, want true")
		}
		ann, err := job.GetCustomAnnotations(ctx, cli)
		if err != nil {
			t.Fatalf("GetCustomAnnotations() error: %v", err)
		}
		if got := ann[maxTaskManagerIDAnnotation]; got != "1_5" {
			t.Errorf("recorded max TaskManager ID dropped from 1_5 to %q", got)
		}
	})

	t.Run("suspended elastic job preserves initial TaskManager count instead of shrinking to 1", func(t *testing.T) {
		obj := newStartedElastic()
		obj.Spec.Job.State = flinkv1beta1.JobStateSuspended
		obj.Status.LifecycleState = flinkv1beta1.ResourceLifecycleStateSuspended
		obj.Status.JobStatus.State = flinkv1beta1.FlinkJobStateFinished
		cli := utiltesting.NewClientBuilder().WithScheme(scheme).Build()
		ps, err := fromObject(obj).PodSets(ctx, cli)
		if err != nil {
			t.Fatalf("PodSets() error: %v", err)
		}
		if got := ps[taskManagerPodSetIndex].Count; got != 2 {
			t.Errorf("suspended elastic TaskManager count = %d, want initial 2", got)
		}
	})
}

func TestElasticGateOffUpdateAndAnnotationSanitization(t *testing.T) {
	ctx, _ := utiltesting.ContextWithLog(t)
	cli := utiltesting.NewClientBuilder().WithObjects(&corev1.Namespace{Name: "ns"}).Build()
	im := &jobframework.IntegrationManager{}
	if err := RegisterIntegration(im); err != nil {
		t.Fatalf("RegisterIntegration: %v", err)
	}
	w := &flinkDeploymentWebhook{
		integrationManager: im,
		client:             cli,
		queues:             qcache.NewManagerForUnitTests(cli, schdcache.New(cli)),
	}

	t.Run("Default strips user-supplied flink-max-taskmanager-id annotations on create", func(t *testing.T) {
		features.SetFeatureGateDuringTest(t, features.ElasticJobsViaWorkloadSlices, true)
		obj := testingflink.MakeFlinkDeployment("flink", "ns").Queue("lq").Obj()
		obj.Annotations = map[string]string{
			workloadslicing.EnabledAnnotationKey: workloadslicing.EnabledAnnotationValue,
			maxTaskManagerIDAnnotation:           "9_99",
			maxTaskManagerIDJobAnnotation:        "forged",
		}
		if err := w.Default(ctx, obj); err != nil {
			t.Fatalf("Default() error: %v", err)
		}
		if _, found := obj.Annotations[maxTaskManagerIDAnnotation]; found {
			t.Errorf("Default() kept %s annotation", maxTaskManagerIDAnnotation)
		}
		if _, found := obj.Annotations[maxTaskManagerIDJobAnnotation]; found {
			t.Errorf("Default() kept %s annotation", maxTaskManagerIDJobAnnotation)
		}
	})

	t.Run("gate off still allows suspend update on pre-existing elastic autoscaled job", func(t *testing.T) {
		features.SetFeatureGateDuringTest(t, features.ElasticJobsViaWorkloadSlices, false)
		oldObj := makeElasticFlinkDeployment("flink")
		oldObj.Spec.Job.State = flinkv1beta1.JobStateRunning
		oldObj.Spec.FlinkConfiguration = testingflink.MakeFlinkDeployment("flink", "ns").
			FlinkConfiguration(map[string]any{"job.autoscaler.enabled": "true", "job.autoscaler.scaling.enabled": "true"}).Obj().Spec.FlinkConfiguration
		newObj := oldObj.DeepCopy()
		newObj.Spec.Job.State = flinkv1beta1.JobStateSuspended
		if _, err := w.ValidateUpdate(ctx, oldObj, newObj); err != nil {
			t.Fatalf("ValidateUpdate() rejected suspend on pre-existing elastic job with gate off: %v", err)
		}
	})

	t.Run("gate off rejects adding elastic-job annotation on update", func(t *testing.T) {
		features.SetFeatureGateDuringTest(t, features.ElasticJobsViaWorkloadSlices, false)
		oldObj := testingflink.MakeFlinkDeployment("flink", "ns").Queue("lq").Obj()
		newObj := oldObj.DeepCopy()
		newObj.Annotations = map[string]string{
			workloadslicing.EnabledAnnotationKey: workloadslicing.EnabledAnnotationValue,
		}
		if _, err := w.ValidateUpdate(ctx, oldObj, newObj); err == nil {
			t.Fatal("ValidateUpdate() succeeded when adding elastic-job annotation with gate off, want error")
		}
	})
}
