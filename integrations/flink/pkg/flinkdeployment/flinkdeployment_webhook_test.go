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
	"encoding/json"
	"testing"

	"github.com/google/go-cmp/cmp"
	admissionv1 "k8s.io/api/admission/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/validation/field"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	flinkv1beta1 "sigs.k8s.io/kueue-addons/integrations/flink/apis/v1beta1"
	"sigs.k8s.io/kueue-addons/integrations/flink/pkg/testingflink"
	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta2"
	controllerconstants "sigs.k8s.io/kueue/pkg/controller/constants"
	"sigs.k8s.io/kueue/pkg/controller/jobframework"
	"sigs.k8s.io/kueue/pkg/features"
	utiltesting "sigs.k8s.io/kueue/pkg/util/testing"
	utiltestingapi "sigs.k8s.io/kueue/pkg/util/testing/v1beta2"
)

// errSummary keeps the field and the type of each error, so the tests do not
// depend on the wording of the details.
func errSummary(errs field.ErrorList) []string {
	var out []string
	for _, e := range errs {
		out = append(out, e.Field+" "+e.Type.String())
	}
	return out
}

func TestValidateCreate(t *testing.T) {
	base := testingflink.MakeFlinkDeployment("flink", "ns").Queue("lq")
	unflattenableConf := base.Clone().UpgradeMode(flinkv1beta1.UpgradeModeLastState).Obj()
	unflattenableConf.Spec.FlinkConfiguration = &runtime.RawExtension{Raw: []byte("[1]")}
	testCases := map[string]struct {
		flink                      *flinkv1beta1.FlinkDeployment
		manageJobsWithoutQueueName bool
		tas                        bool
		wantErrs                   []string
		wantWarnings               admission.Warnings
	}{
		"valid application cluster": {
			flink: base.Clone().Obj(),
		},
		"session cluster": {
			flink:    base.Clone().SessionCluster().Obj(),
			wantErrs: []string{"spec.job Required value"},
		},
		"session cluster without a queue name is not managed": {
			flink: testingflink.MakeFlinkDeployment("flink", "ns").SessionCluster().Obj(),
		},
		"session cluster without a queue name with manageJobsWithoutQueueName": {
			flink:                      testingflink.MakeFlinkDeployment("flink", "ns").SessionCluster().Obj(),
			manageJobsWithoutQueueName: true,
			wantErrs:                   []string{"spec.job Required value"},
		},
		"explicit native mode": {
			flink: base.Clone().Mode(flinkv1beta1.KubernetesDeploymentModeNative).Obj(),
		},
		"standalone mode": {
			flink:    base.Clone().Mode(flinkv1beta1.KubernetesDeploymentModeStandalone).Obj(),
			wantErrs: []string{"spec.mode Unsupported value"},
		},
		"reactive mode": {
			flink:    base.Clone().FlinkConfiguration(map[string]any{"scheduler-mode": "REACTIVE"}).Obj(),
			wantErrs: []string{"spec.flinkConfiguration[scheduler-mode] Invalid value"},
		},
		"autoscaler enabled": {
			flink:    base.Clone().FlinkConfiguration(map[string]any{"job.autoscaler.enabled": "true"}).Obj(),
			wantErrs: []string{"spec.flinkConfiguration[job.autoscaler.enabled] Invalid value"},
		},
		"autoscaler enabled with nested keys and the old prefix": {
			flink: base.Clone().FlinkConfiguration(map[string]any{
				"kubernetes": map[string]any{"operator": map[string]any{"job": map[string]any{"autoscaler": map[string]any{"enabled": true}}}},
			}).Obj(),
			wantErrs: []string{"spec.flinkConfiguration[kubernetes.operator.job.autoscaler.enabled] Invalid value"},
		},
		"autoscaler disabled": {
			flink: base.Clone().FlinkConfiguration(map[string]any{"job.autoscaler.enabled": "false"}).Obj(),
		},
		"passive autoscaler (scaling.enabled=false) is allowed": {
			flink: base.Clone().FlinkConfiguration(map[string]any{
				"job.autoscaler.enabled":         "true",
				"job.autoscaler.scaling.enabled": "false",
			}).Obj(),
		},
		"active autoscaler with scaling.enabled=true is rejected": {
			flink: base.Clone().FlinkConfiguration(map[string]any{
				"job.autoscaler.enabled":         "true",
				"job.autoscaler.scaling.enabled": "true",
			}).Obj(),
			wantErrs: []string{"spec.flinkConfiguration[job.autoscaler.enabled] Invalid value"},
		},
		"missing TaskManager resource and resources": {
			flink:    base.Clone().TaskManagerResource(nil).Obj(),
			wantErrs: []string{"spec.taskManager.resource Required value"},
		},
		"missing JobManager resource and resources": {
			flink:    base.Clone().JobManagerResource(nil).Obj(),
			wantErrs: []string{"spec.jobManager.resource Required value"},
		},
		"only resources": {
			flink: base.Clone().
				JobManagerResource(nil).JobManagerResources(&corev1.ResourceRequirements{Requests: resourceList("1", "1Gi")}).
				TaskManagerResource(nil).TaskManagerResources(&corev1.ResourceRequirements{Limits: resourceList("1", "2Gi")}).Obj(),
		},
		"both resource and resources": {
			flink: base.Clone().
				JobManagerResources(&corev1.ResourceRequirements{Requests: resourceList("1", "1Gi")}).
				TaskManagerResources(&corev1.ResourceRequirements{Requests: resourceList("1", "2Gi")}).Obj(),
		},
		"resources wins over an invalid resource": {
			flink: base.Clone().
				TaskManagerResource(&flinkv1beta1.Resource{Memory: "lots"}).
				TaskManagerResources(&corev1.ResourceRequirements{Requests: resourceList("1", "2Gi")}).Obj(),
		},
		"incomplete TaskManager resources": {
			flink: base.Clone().TaskManagerResources(
				&corev1.ResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1")}}).Obj(),
			wantErrs: []string{"spec.taskManager.resources.requests[memory] Required value"},
		},
		"zero JobManager cpu in resources": {
			flink:    base.Clone().JobManagerResources(&corev1.ResourceRequirements{Requests: resourceList("0", "1Gi")}).Obj(),
			wantErrs: []string{"spec.jobManager.resources.requests[cpu] Invalid value"},
		},
		"negative extended resource in TaskManager resources": {
			flink: base.Clone().TaskManagerResources(&corev1.ResourceRequirements{
				Requests: resourceList("1", "2Gi"),
				Limits:   corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("-4")},
			}).Obj(),
			wantErrs: []string{"spec.taskManager.resources.limits[nvidia.com/gpu] Invalid value"},
		},
		"invalid JobManager memory": {
			flink:    base.Clone().JobManagerResource(&flinkv1beta1.Resource{CPU: new(1.0), Memory: "lots"}).Obj(),
			wantErrs: []string{"spec.jobManager.resource.memory Invalid value"},
		},
		"zero TaskManager replicas": {
			flink:    base.Clone().TaskManagerReplicas(0).Obj(),
			wantErrs: []string{"spec.taskManager.replicas Invalid value"},
		},
		"zero parallelism without TaskManager replicas": {
			flink:    base.Clone().Parallelism(0).Obj(),
			wantErrs: []string{"spec.job.parallelism Invalid value"},
		},
		"zero parallelism with parallelism.default in flinkConfiguration is still rejected": {
			flink:    base.Clone().Parallelism(0).FlinkConfiguration(map[string]any{"parallelism.default": "4"}).Obj(),
			wantErrs: []string{"spec.job.parallelism Invalid value"},
		},
		"zero parallelism with explicit TaskManager replicas is allowed": {
			flink: base.Clone().Parallelism(0).TaskManagerReplicas(2).Obj(),
		},
		"invalid task slots": {
			flink:    base.Clone().FlinkConfiguration(map[string]any{"taskmanager.numberOfTaskSlots": "0"}).Obj(),
			wantErrs: []string{"spec.flinkConfiguration[taskmanager.numberOfTaskSlots] Invalid value"},
		},
		"unmanaged job skips shape checks": {
			flink: testingflink.MakeFlinkDeployment("flink", "ns").Mode(flinkv1beta1.KubernetesDeploymentModeStandalone).Obj(),
		},
		"stateless upgrade mode warns": {
			flink:        base.Clone().UpgradeMode(flinkv1beta1.UpgradeModeStateless).Obj(),
			wantWarnings: admission.Warnings{statelessUpgradeModeWarning},
		},
		"omitted upgrade mode warns": {
			flink:        base.Clone().UpgradeMode("").Obj(),
			wantWarnings: admission.Warnings{omittedUpgradeModeWarning},
		},
		"omitted upgrade mode without a queue name does not warn": {
			flink: testingflink.MakeFlinkDeployment("flink", "ns").UpgradeMode("").Obj(),
		},
		"savepoint upgrade mode does not warn": {
			flink: base.Clone().UpgradeMode(flinkv1beta1.UpgradeModeSavepoint).Obj(),
		},
		"last-state upgrade mode without high availability warns": {
			flink:        base.Clone().UpgradeMode(flinkv1beta1.UpgradeModeLastState).Obj(),
			wantWarnings: admission.Warnings{lastStateWithoutHAWarning},
		},
		"last-state upgrade mode with high availability type NONE warns": {
			flink: base.Clone().UpgradeMode(flinkv1beta1.UpgradeModeLastState).
				FlinkConfiguration(map[string]any{confHAType: "NONE"}).Obj(),
			wantWarnings: admission.Warnings{lastStateWithoutHAWarning},
		},
		"last-state upgrade mode with high availability type standalone warns": {
			flink: base.Clone().UpgradeMode(flinkv1beta1.UpgradeModeLastState).
				FlinkConfiguration(map[string]any{confOldHAType: "Standalone"}).Obj(),
			wantWarnings: admission.Warnings{lastStateWithoutHAWarning},
		},
		"last-state upgrade mode with an unreadable flinkConfiguration does not warn": {
			flink:    unflattenableConf,
			wantErrs: []string{"spec.flinkConfiguration Invalid value"},
		},
		"last-state upgrade mode with high availability does not warn": {
			flink: base.Clone().UpgradeMode(flinkv1beta1.UpgradeModeLastState).
				FlinkConfiguration(map[string]any{confHAType: "kubernetes"}).Obj(),
		},
		"last-state upgrade mode with nested high availability does not warn": {
			flink: base.Clone().UpgradeMode(flinkv1beta1.UpgradeModeLastState).
				FlinkConfiguration(map[string]any{
					"high-availability": map[string]any{"type": "kubernetes"},
				}).Obj(),
		},
		"last-state upgrade mode with the deprecated high availability key does not warn": {
			flink: base.Clone().UpgradeMode(flinkv1beta1.UpgradeModeLastState).
				FlinkConfiguration(map[string]any{confOldHAType: "zookeeper"}).Obj(),
		},
		"unmanaged last-state upgrade mode without high availability does not warn": {
			flink: testingflink.MakeFlinkDeployment("flink", "ns").UpgradeMode(flinkv1beta1.UpgradeModeLastState).Obj(),
		},
		"non-zero JobManager shutdown TTL warns": {
			flink:        base.Clone().FlinkConfiguration(map[string]any{confJMShutdownTTL: "10 min"}).Obj(),
			wantWarnings: admission.Warnings{jmShutdownTTLWarning},
		},
		"nested non-zero JobManager shutdown TTL warns": {
			flink: base.Clone().FlinkConfiguration(map[string]any{
				"kubernetes": map[string]any{"operator": map[string]any{"jm-deployment": map[string]any{"shutdown-ttl": 60000}}},
			}).Obj(),
			wantWarnings: admission.Warnings{jmShutdownTTLWarning},
		},
		"zero JobManager shutdown TTL does not warn": {
			flink: base.Clone().FlinkConfiguration(map[string]any{confJMShutdownTTL: "0 ms"}).Obj(),
		},
		"unmanaged job with a JobManager shutdown TTL does not warn": {
			flink: testingflink.MakeFlinkDeployment("flink", "ns").FlinkConfiguration(map[string]any{confJMShutdownTTL: "1 d"}).Obj(),
		},
		"invalid topology request on the TaskManager": {
			flink: base.Clone().TaskManagerPodTemplate(&corev1.PodTemplateSpec{Annotations: map[string]string{
				kueue.PodSetRequiredTopologyAnnotation:  "zone",
				kueue.PodSetPreferredTopologyAnnotation: "zone",
			}}).Obj(),
			tas:      true,
			wantErrs: []string{"spec.taskManager.podTemplate.metadata.annotations Invalid value"},
		},
		"topology request inherited from spec.podTemplate": {
			flink: base.Clone().PodTemplate(&corev1.PodTemplateSpec{Annotations: map[string]string{
				kueue.PodSetRequiredTopologyAnnotation:      "zone",
				kueue.PodSetUnconstrainedTopologyAnnotation: "true",
			}}).Obj(),
			tas: true,
			wantErrs: []string{
				"spec.jobManager.podTemplate.metadata.annotations Invalid value",
				"spec.taskManager.podTemplate.metadata.annotations Invalid value",
			},
		},
		"valid TAS podset grouping across JobManager and TaskManagers": {
			flink: base.Clone().
				JobManagerReplicas(1).
				JobManagerPodTemplate(&corev1.PodTemplateSpec{Annotations: map[string]string{
					kueue.PodSetRequiredTopologyAnnotation: "rack",
					kueue.PodSetGroupName:                  "flink-group",
				}}).
				TaskManagerReplicas(2).
				TaskManagerPodTemplate(&corev1.PodTemplateSpec{Annotations: map[string]string{
					kueue.PodSetRequiredTopologyAnnotation: "rack",
					kueue.PodSetGroupName:                  "flink-group",
				}}).Obj(),
			tas: true,
		},
		"one-sided TAS podset grouping rejected": {
			flink: base.Clone().
				TaskManagerPodTemplate(&corev1.PodTemplateSpec{Annotations: map[string]string{
					kueue.PodSetRequiredTopologyAnnotation: "rack",
					kueue.PodSetGroupName:                  "flink-group",
				}}).Obj(),
			tas:      true,
			wantErrs: []string{"spec.taskManager.podTemplate.metadata.annotations[kueue.x-k8s.io/podset-group-name] Invalid value"},
		},
		"HA JobManager and multiple TaskManagers in same TAS podset group rejected": {
			flink: base.Clone().
				JobManagerReplicas(2).
				JobManagerPodTemplate(&corev1.PodTemplateSpec{Annotations: map[string]string{
					kueue.PodSetRequiredTopologyAnnotation: "rack",
					kueue.PodSetGroupName:                  "flink-group",
				}}).
				TaskManagerReplicas(2).
				TaskManagerPodTemplate(&corev1.PodTemplateSpec{Annotations: map[string]string{
					kueue.PodSetRequiredTopologyAnnotation: "rack",
					kueue.PodSetGroupName:                  "flink-group",
				}}).Obj(),
			tas: true,
			wantErrs: []string{
				"spec.jobManager.podTemplate.metadata.annotations[kueue.x-k8s.io/podset-group-name] Invalid value",
				"spec.taskManager.podTemplate.metadata.annotations[kueue.x-k8s.io/podset-group-name] Invalid value",
			},
		},
		"invalid queue name": {
			flink:    testingflink.MakeFlinkDeployment("flink", "ns").Queue("Invalid_Queue").Obj(),
			wantErrs: []string{"metadata.labels[" + controllerconstants.QueueLabel + "] Invalid value"},
		},
	}
	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			features.SetFeatureGateDuringTest(t, features.TopologyAwareScheduling, tc.tas)
			ctx, _ := utiltesting.ContextWithLog(t)
			w := &flinkDeploymentWebhook{manageJobsWithoutQueueName: tc.manageJobsWithoutQueueName}

			gotErrs := w.validateCreate(fromObject(tc.flink), nil)
			if diff := cmp.Diff(tc.wantErrs, errSummary(gotErrs)); diff != "" {
				t.Errorf("validateCreate() errors mismatch (-want +got):\n%s", diff)
			}

			warnings, err := w.ValidateCreate(ctx, tc.flink)
			if (err != nil) != (len(tc.wantErrs) > 0) {
				t.Errorf("ValidateCreate() error = %v, want an error: %v", err, len(tc.wantErrs) > 0)
			}
			if diff := cmp.Diff(tc.wantWarnings, warnings); diff != "" {
				t.Errorf("ValidateCreate() warnings mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func TestValidateUpdate(t *testing.T) {
	base := testingflink.MakeFlinkDeployment("flink", "ns").Queue("lq")
	unlabelled := testingflink.MakeFlinkDeployment("flink", "ns").JobState(flinkv1beta1.JobStateSuspended)
	testCases := map[string]struct {
		oldFlink     *flinkv1beta1.FlinkDeployment
		newFlink     *flinkv1beta1.FlinkDeployment
		wantErr      bool
		wantWarnings admission.Warnings
	}{
		"queue name added with a non-zero JobManager shutdown TTL warns": {
			oldFlink:     unlabelled.Clone().FlinkConfiguration(map[string]any{confJMShutdownTTL: "10 min"}).Obj(),
			newFlink:     base.Clone().JobState(flinkv1beta1.JobStateSuspended).FlinkConfiguration(map[string]any{confJMShutdownTTL: "10 min"}).Obj(),
			wantWarnings: admission.Warnings{jmShutdownTTLWarning},
		},
		"queue name added with the default JobManager shutdown TTL does not warn": {
			oldFlink: unlabelled.Clone().Obj(),
			newFlink: base.Clone().JobState(flinkv1beta1.JobStateSuspended).FlinkConfiguration(map[string]any{confJMShutdownTTL: defaultJMShutdownTTL}).Obj(),
		},
		"queue name added with upgradeMode omitted warns": {
			oldFlink:     unlabelled.Clone().UpgradeMode("").Obj(),
			newFlink:     base.Clone().JobState(flinkv1beta1.JobStateSuspended).UpgradeMode("").FlinkConfiguration(map[string]any{confJMShutdownTTL: defaultJMShutdownTTL}).Obj(),
			wantWarnings: admission.Warnings{omittedUpgradeModeWarning},
		},
		"update of a managed job with a non-zero JobManager shutdown TTL does not warn again": {
			oldFlink: base.Clone().JobState(flinkv1beta1.JobStateSuspended).FlinkConfiguration(map[string]any{confJMShutdownTTL: "10 min"}).Obj(),
			newFlink: base.Clone().JobState(flinkv1beta1.JobStateSuspended).FlinkConfiguration(map[string]any{confJMShutdownTTL: "10 min"}).Obj(),
		},
		"queue name change while suspended": {
			oldFlink: base.Clone().JobState(flinkv1beta1.JobStateSuspended).Obj(),
			newFlink: base.Clone().JobState(flinkv1beta1.JobStateSuspended).Queue("lq2").Obj(),
		},
		"queue name change while running": {
			oldFlink: base.Clone().JobState(flinkv1beta1.JobStateRunning).Obj(),
			newFlink: base.Clone().JobState(flinkv1beta1.JobStateRunning).Queue("lq2").Obj(),
			wantErr:  true,
		},
		"switch to reactive mode": {
			oldFlink: base.Clone().Obj(),
			newFlink: base.Clone().FlinkConfiguration(map[string]any{"scheduler-mode": "reactive"}).Obj(),
			wantErr:  true,
		},
		"remove spec.job": {
			oldFlink: base.Clone().Obj(),
			newFlink: base.Clone().SessionCluster().Obj(),
			wantErr:  true,
		},
		"unmanaged job": {
			oldFlink: testingflink.MakeFlinkDeployment("flink", "ns").Obj(),
			newFlink: testingflink.MakeFlinkDeployment("flink", "ns").SessionCluster().Obj(),
		},
	}
	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			ctx, _ := utiltesting.ContextWithLog(t)
			cli := utiltesting.NewClientBuilder().Build()
			w := &flinkDeploymentWebhook{client: cli}
			warnings, err := w.ValidateUpdate(ctx, tc.oldFlink, tc.newFlink)
			if (err != nil) != tc.wantErr {
				t.Errorf("ValidateUpdate() error = %v, wantErr %v", err, tc.wantErr)
			}
			if diff := cmp.Diff(tc.wantWarnings, warnings); diff != "" {
				t.Errorf("ValidateUpdate() warnings mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func TestDefault(t *testing.T) {
	managedNamespace := utiltesting.MakeNamespaceWrapper("ns").Label(corev1.LabelMetadataName, "ns")
	unmanagedNamespace := utiltesting.MakeNamespaceWrapper("ns-unmanaged").Label(corev1.LabelMetadataName, "ns-unmanaged")
	clusterQueue := utiltestingapi.MakeClusterQueue("cluster-queue").Obj()
	localQueue := utiltestingapi.MakeLocalQueue("local-queue", managedNamespace.Name).ClusterQueue(clusterQueue.Name)
	base := testingflink.MakeFlinkDeployment("flink", managedNamespace.Name).JobState(flinkv1beta1.JobStateRunning)
	defaultConf := map[string]any{
		confJMShutdownTTL:     defaultJMShutdownTTL,
		confTaskSlots:         defaultTaskSlots,
		confAutoscalerEnabled: defaultAutoscalerEnabled,
	}

	testCases := map[string]struct {
		flink                      *flinkv1beta1.FlinkDeployment
		namespaceSelector          labels.Selector
		manageJobsWithoutQueueName bool
		withDefaultLocalQueue      bool
		want                       *flinkv1beta1.FlinkDeployment
	}{
		"suspends a FlinkDeployment with a queue name": {
			flink: base.Clone().Queue(localQueue.Name).Obj(),
			want: base.Clone().Queue(localQueue.Name).JobState(flinkv1beta1.JobStateSuspended).
				FlinkConfiguration(defaultConf).Obj(),
		},
		"adds missing defaults while preserving user configuration": {
			flink: base.Clone().Queue(localQueue.Name).
				FlinkConfiguration(map[string]any{"taskmanager.numberOfTaskSlots": "2", "state": map[string]any{"backend": "rocksdb"}}).Obj(),
			want: base.Clone().Queue(localQueue.Name).JobState(flinkv1beta1.JobStateSuspended).
				FlinkConfiguration(map[string]any{
					"taskmanager.numberOfTaskSlots": "2",
					"state":                         map[string]any{"backend": "rocksdb"},
					confJMShutdownTTL:               defaultJMShutdownTTL,
					confAutoscalerEnabled:           defaultAutoscalerEnabled,
				}).Obj(),
		},
		"keeps nested JobManager shutdown TTL and adds other defaults": {
			flink: base.Clone().Queue(localQueue.Name).
				FlinkConfiguration(map[string]any{"kubernetes": map[string]any{"operator": map[string]any{"jm-deployment": map[string]any{"shutdown-ttl": "1 h"}}}}).Obj(),
			want: base.Clone().Queue(localQueue.Name).JobState(flinkv1beta1.JobStateSuspended).
				FlinkConfiguration(map[string]any{
					"kubernetes":          map[string]any{"operator": map[string]any{"jm-deployment": map[string]any{"shutdown-ttl": "1 h"}}},
					confTaskSlots:         defaultTaskSlots,
					confAutoscalerEnabled: defaultAutoscalerEnabled,
				}).Obj(),
		},
		"skips default task slots when TaskManager replicas is explicitly set": {
			flink: base.Clone().Queue(localQueue.Name).TaskManagerReplicas(3).Obj(),
			want: base.Clone().Queue(localQueue.Name).TaskManagerReplicas(3).JobState(flinkv1beta1.JobStateSuspended).
				FlinkConfiguration(map[string]any{
					confJMShutdownTTL:     defaultJMShutdownTTL,
					confAutoscalerEnabled: defaultAutoscalerEnabled,
				}).Obj(),
		},
		"keeps user passive autoscaler configuration": {
			flink: base.Clone().Queue(localQueue.Name).
				FlinkConfiguration(map[string]any{
					confAutoscalerEnabled:        "true",
					confAutoscalerScalingEnabled: "false",
					confTaskSlots:                "4",
				}).Obj(),
			want: base.Clone().Queue(localQueue.Name).JobState(flinkv1beta1.JobStateSuspended).
				FlinkConfiguration(map[string]any{
					confAutoscalerEnabled:        "true",
					confAutoscalerScalingEnabled: "false",
					confTaskSlots:                "4",
					confJMShutdownTTL:            defaultJMShutdownTTL,
				}).Obj(),
		},
		"keeps deprecated autoscaler key when set by user": {
			flink: base.Clone().Queue(localQueue.Name).
				FlinkConfiguration(map[string]any{
					confOldAutoscalerEnabled: "false",
					confTaskSlots:            "2",
					confJMShutdownTTL:        "0s",
				}).Obj(),
			want: base.Clone().Queue(localQueue.Name).JobState(flinkv1beta1.JobStateSuspended).
				FlinkConfiguration(map[string]any{
					confOldAutoscalerEnabled: "false",
					confTaskSlots:            "2",
					confJMShutdownTTL:        "0s",
				}).Obj(),
		},
		"does not suspend a FlinkDeployment without a queue name": {
			flink: base.Clone().Obj(),
			want:  base.Clone().Obj(),
		},
		"suspends a FlinkDeployment without a queue name with manageJobsWithoutQueueName": {
			flink:                      base.Clone().Obj(),
			manageJobsWithoutQueueName: true,
			want:                       base.Clone().JobState(flinkv1beta1.JobStateSuspended).FlinkConfiguration(defaultConf).Obj(),
		},
		"does not suspend a FlinkDeployment in an unmanaged namespace": {
			flink: testingflink.MakeFlinkDeployment("flink", unmanagedNamespace.Name).
				JobState(flinkv1beta1.JobStateRunning).Obj(),
			namespaceSelector:          labels.SelectorFromSet(labels.Set{corev1.LabelMetadataName: managedNamespace.Name}),
			manageJobsWithoutQueueName: true,
			want: testingflink.MakeFlinkDeployment("flink", unmanagedNamespace.Name).
				JobState(flinkv1beta1.JobStateRunning).Obj(),
		},
		"sets the default local queue and suspends": {
			flink:                 base.Clone().Obj(),
			withDefaultLocalQueue: true,
			want:                  base.Clone().Queue("default").JobState(flinkv1beta1.JobStateSuspended).FlinkConfiguration(defaultConf).Obj(),
		},
		"leaves a session cluster unchanged": {
			flink: base.Clone().SessionCluster().Queue(localQueue.Name).Obj(),
			want:  base.Clone().SessionCluster().Queue(localQueue.Name).Obj(),
		},
		"keeps the containers of pod templates without containers a list": {
			flink: base.Clone().Queue(localQueue.Name).
				PodTemplate(&corev1.PodTemplateSpec{Labels: map[string]string{"team": "demo"}}).
				JobManagerPodTemplate(&corev1.PodTemplateSpec{Spec: corev1.PodSpec{NodeSelector: map[string]string{"disk": "ssd"}}}).
				TaskManagerPodTemplate(&corev1.PodTemplateSpec{Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: mainContainerName}}}}).Obj(),
			want: base.Clone().Queue(localQueue.Name).JobState(flinkv1beta1.JobStateSuspended).FlinkConfiguration(defaultConf).
				PodTemplate(&corev1.PodTemplateSpec{
					Labels: map[string]string{"team": "demo"},
					Spec:   corev1.PodSpec{Containers: []corev1.Container{}},
				}).
				JobManagerPodTemplate(&corev1.PodTemplateSpec{Spec: corev1.PodSpec{
					NodeSelector: map[string]string{"disk": "ssd"},
					Containers:   []corev1.Container{},
				}}).
				TaskManagerPodTemplate(&corev1.PodTemplateSpec{Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: mainContainerName}}}}).Obj(),
		},
		"leaves the pod templates of an unchanged FlinkDeployment as they are": {
			flink: base.Clone().
				PodTemplate(&corev1.PodTemplateSpec{Labels: map[string]string{"team": "demo"}}).Obj(),
			want: base.Clone().
				PodTemplate(&corev1.PodTemplateSpec{Labels: map[string]string{"team": "demo"}}).Obj(),
		},
	}
	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			ctx, _ := utiltesting.ContextWithLog(t)
			builder := utiltesting.NewClientBuilder().WithObjects(managedNamespace.Obj(), unmanagedNamespace.Obj(), localQueue.Obj())
			if tc.withDefaultLocalQueue {
				builder = builder.WithObjects(utiltestingapi.MakeLocalQueue("default", managedNamespace.Name).
					ClusterQueue(clusterQueue.Name).Obj())
			}
			cli := builder.Build()
			im := &jobframework.IntegrationManager{}
			if err := RegisterIntegration(im); err != nil {
				t.Fatalf("RegisterIntegration: %v", err)
			}
			w := &flinkDeploymentWebhook{
				integrationManager:           im,
				client:                       cli,
				manageJobsWithoutQueueName:   tc.manageJobsWithoutQueueName,
				managedJobsNamespaceSelector: tc.namespaceSelector,
			}
			request := userJSON(t, tc.flink)
			if err := w.Default(ctx, tc.flink); err != nil {
				t.Fatalf("Default() error: %v", err)
			}
			if diff := cmp.Diff(tc.want, tc.flink); diff != "" {
				t.Errorf("Default() mismatch (-want +got):\n%s", diff)
			}

			scheme := runtime.NewScheme()
			if err := flinkv1beta1.AddToScheme(scheme); err != nil {
				t.Fatalf("Adding the Flink API to the scheme: %v", err)
			}
			resp := admission.WithDefaulter(scheme, w).Handle(ctx, admission.Request{
				Operation: admissionv1.Create,
				Object:    runtime.RawExtension{Raw: request},
			})
			if !resp.Allowed {
				t.Fatalf("Handle() denied the request: %v", resp.Result)
			}
			for _, op := range resp.Patches {
				if op.Operation != "remove" && op.Value == nil {
					t.Errorf("Handle() patch %s %s sets null, which the FlinkDeployment CRD rejects", op.Operation, op.Path)
				}
			}
		})
	}
}

func TestDefaultOnUpdate(t *testing.T) {
	defaultConf := map[string]any{
		confJMShutdownTTL:     defaultJMShutdownTTL,
		confTaskSlots:         defaultTaskSlots,
		confAutoscalerEnabled: defaultAutoscalerEnabled,
	}
	userTTL := map[string]any{confJMShutdownTTL: "1 h"}
	unlabelled := testingflink.MakeFlinkDeployment("flink", "ns").JobState(flinkv1beta1.JobStateSuspended)
	labelled := unlabelled.Clone().Queue("lq")

	testCases := map[string]struct {
		old                        *flinkv1beta1.FlinkDeployment
		new                        *flinkv1beta1.FlinkDeployment
		manageJobsWithoutQueueName bool
		want                       *flinkv1beta1.FlinkDeployment
	}{
		"sets default configuration when a suspended job gets a queue name": {
			old:  unlabelled.Clone().Obj(),
			new:  labelled.Clone().Obj(),
			want: labelled.Clone().FlinkConfiguration(defaultConf).Obj(),
		},
		"keeps the other configuration when a suspended job gets a queue name": {
			old: unlabelled.Clone().FlinkConfiguration(map[string]any{"taskmanager.numberOfTaskSlots": "2"}).Obj(),
			new: labelled.Clone().FlinkConfiguration(map[string]any{"taskmanager.numberOfTaskSlots": "2"}).Obj(),
			want: labelled.Clone().FlinkConfiguration(map[string]any{
				"taskmanager.numberOfTaskSlots": "2",
				confJMShutdownTTL:               defaultJMShutdownTTL,
				confAutoscalerEnabled:           defaultAutoscalerEnabled,
			}).Obj(),
		},
		"keeps the JobManager shutdown TTL the job sets when it gets a queue name": {
			old: unlabelled.Clone().FlinkConfiguration(userTTL).Obj(),
			new: labelled.Clone().FlinkConfiguration(userTTL).Obj(),
			want: labelled.Clone().FlinkConfiguration(map[string]any{
				confJMShutdownTTL:     "1 h",
				confTaskSlots:         defaultTaskSlots,
				confAutoscalerEnabled: defaultAutoscalerEnabled,
			}).Obj(),
		},
		"leaves a running job that gets a queue name as it is": {
			old:  unlabelled.Clone().JobState(flinkv1beta1.JobStateRunning).Obj(),
			new:  labelled.Clone().JobState(flinkv1beta1.JobStateRunning).Obj(),
			want: labelled.Clone().JobState(flinkv1beta1.JobStateRunning).Obj(),
		},
		"leaves a job that is already managed as it is": {
			old:  labelled.Clone().Obj(),
			new:  labelled.Clone().Obj(),
			want: labelled.Clone().Obj(),
		},
		"leaves a job that stays unmanaged as it is": {
			old:  unlabelled.Clone().Obj(),
			new:  unlabelled.Clone().Obj(),
			want: unlabelled.Clone().Obj(),
		},
		"leaves a job as it is with manageJobsWithoutQueueName": {
			old:                        unlabelled.Clone().Obj(),
			new:                        unlabelled.Clone().Obj(),
			manageJobsWithoutQueueName: true,
			want:                       unlabelled.Clone().Obj(),
		},
	}
	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			ctx, _ := utiltesting.ContextWithLog(t)
			oldRaw, err := json.Marshal(tc.old)
			if err != nil {
				t.Fatalf("Encoding the old FlinkDeployment: %v", err)
			}
			ctx = admission.NewContextWithRequest(ctx, admission.Request{
				Operation: admissionv1.Update,
				OldObject: runtime.RawExtension{Raw: oldRaw}})
			w := &flinkDeploymentWebhook{manageJobsWithoutQueueName: tc.manageJobsWithoutQueueName}
			if err := w.Default(ctx, tc.new); err != nil {
				t.Fatalf("Default() error: %v", err)
			}
			if diff := cmp.Diff(tc.want, tc.new); diff != "" {
				t.Errorf("Default() mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

// userJSON encodes a FlinkDeployment as a user sends it: without the
// "containers": null that corev1.PodSpec encodes for a pod template without
// containers.
func userJSON(t *testing.T, flink *flinkv1beta1.FlinkDeployment) []byte {
	t.Helper()
	obj := flink.DeepCopy()
	obj.APIVersion, obj.Kind = flinkv1beta1.GroupVersion.String(), "FlinkDeployment"
	encoded, err := json.Marshal(obj)
	if err != nil {
		t.Fatalf("Encoding the FlinkDeployment: %v", err)
	}
	var m map[string]any
	if err := json.Unmarshal(encoded, &m); err != nil {
		t.Fatalf("Decoding the FlinkDeployment: %v", err)
	}
	spec, _ := m["spec"].(map[string]any)
	templates := []any{spec["podTemplate"]}
	for _, component := range []string{"jobManager", "taskManager"} {
		if c, ok := spec[component].(map[string]any); ok {
			templates = append(templates, c["podTemplate"])
		}
	}
	for _, template := range templates {
		if template, ok := template.(map[string]any); ok {
			if podSpec, ok := template["spec"].(map[string]any); ok && podSpec["containers"] == nil {
				delete(podSpec, "containers")
			}
		}
	}
	out, err := json.Marshal(m)
	if err != nil {
		t.Fatalf("Encoding the FlinkDeployment: %v", err)
	}
	return out
}

func TestStandaloneDefaultLocalQueueWithoutCache(t *testing.T) {
	testCases := map[string]struct {
		withDefaultLQ bool
		wantQueue     string
		wantSuspended bool
	}{
		"default LocalQueue exists": {
			withDefaultLQ: true,
			wantQueue:     string(controllerconstants.DefaultLocalQueueName),
			wantSuspended: true,
		},
		"default LocalQueue missing": {
			withDefaultLQ: false,
			wantQueue:     "",
			wantSuspended: false,
		},
	}
	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			ctx, _ := utiltesting.ContextWithLog(t)
			builder := utiltesting.NewClientBuilder().WithObjects(&corev1.Namespace{Name: "ns"})
			if tc.withDefaultLQ {
				builder = builder.WithObjects(utiltestingapi.MakeLocalQueue(string(controllerconstants.DefaultLocalQueueName), "ns").ClusterQueue("cq").Obj())
			}
			cli := builder.Build()
			im := &jobframework.IntegrationManager{}
			if err := RegisterIntegration(im); err != nil {
				t.Fatalf("RegisterIntegration: %v", err)
			}
			w := &flinkDeploymentWebhook{
				integrationManager: im,
				client:             cli,
			}
			obj := testingflink.MakeFlinkDeployment("flink", "ns").JobState(flinkv1beta1.JobStateRunning).Obj()
			if err := w.Default(ctx, obj); err != nil {
				t.Fatalf("Default() error: %v", err)
			}
			if got := obj.Labels[controllerconstants.QueueLabel]; got != tc.wantQueue {
				t.Errorf("queue-name label = %q, want %q", got, tc.wantQueue)
			}
			if got := fromObject(obj).IsSuspended(); got != tc.wantSuspended {
				t.Errorf("IsSuspended() = %v, want %v", got, tc.wantSuspended)
			}
		})
	}
}

func TestUnmanagedNamespaceSkipped(t *testing.T) {
	ctx, _ := utiltesting.ContextWithLog(t)
	unmanagedNS := utiltesting.MakeNamespaceWrapper("kueue-system").Label(corev1.LabelMetadataName, "kueue-system")
	cli := utiltesting.NewClientBuilder().WithObjects(unmanagedNS.Obj()).Build()
	selector := labels.SelectorFromSet(labels.Set{"kueue.x-k8s.io/managed": "true"})
	w := &flinkDeploymentWebhook{
		client:                       cli,
		manageJobsWithoutQueueName:   true,
		managedJobsNamespaceSelector: selector,
	}

	t.Run("ValidateCreate skips session cluster in unmanaged namespace", func(t *testing.T) {
		session := testingflink.MakeFlinkDeployment("flink", unmanagedNS.Name).Queue("lq").SessionCluster().Obj()
		warnings, err := w.ValidateCreate(ctx, session)
		if err != nil {
			t.Fatalf("ValidateCreate() unexpected error: %v", err)
		}
		if len(warnings) > 0 {
			t.Errorf("ValidateCreate() unexpected warnings: %v", warnings)
		}
	})

	t.Run("Default on update skips shutdown TTL in unmanaged namespace", func(t *testing.T) {
		oldObj := testingflink.MakeFlinkDeployment("flink", unmanagedNS.Name).JobState(flinkv1beta1.JobStateSuspended).Obj()
		newObj := testingflink.MakeFlinkDeployment("flink", unmanagedNS.Name).JobState(flinkv1beta1.JobStateSuspended).Queue("lq").Obj()
		oldRaw, err := json.Marshal(oldObj)
		if err != nil {
			t.Fatalf("Marshal oldObj: %v", err)
		}
		updateCtx := admission.NewContextWithRequest(ctx, admission.Request{
			Operation: admissionv1.Update,
			OldObject: runtime.RawExtension{Raw: oldRaw},
		})
		wh := &flinkDeploymentWebhook{
			client:                       cli,
			managedJobsNamespaceSelector: selector,
		}
		if err := wh.Default(updateCtx, newObj); err != nil {
			t.Fatalf("Default() unexpected error: %v", err)
		}
		if newObj.Spec.FlinkConfiguration != nil {
			t.Errorf("Default() mutated Spec.FlinkConfiguration in unmanaged namespace: %s", string(newObj.Spec.FlinkConfiguration.Raw))
		}
	})

	t.Run("ValidateUpdate skips unsupported update in unmanaged namespace", func(t *testing.T) {
		oldObj := testingflink.MakeFlinkDeployment("flink", unmanagedNS.Name).Queue("lq").JobState(flinkv1beta1.JobStateRunning).Obj()
		newObj := testingflink.MakeFlinkDeployment("flink", unmanagedNS.Name).Queue("lq2").SessionCluster().Obj()
		warnings, err := w.ValidateUpdate(ctx, oldObj, newObj)
		if err != nil {
			t.Fatalf("ValidateUpdate() unexpected error: %v", err)
		}
		if len(warnings) > 0 {
			t.Errorf("ValidateUpdate() unexpected warnings: %v", warnings)
		}
	})
}
