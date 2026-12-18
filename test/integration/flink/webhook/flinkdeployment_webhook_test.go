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

package webhook

import (
	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	"sigs.k8s.io/controller-runtime/pkg/client"

	flinkv1beta1 "sigs.k8s.io/kueue-addons/integrations/flink/apis/v1beta1"
	"sigs.k8s.io/kueue-addons/integrations/flink/pkg/flinkdeployment"
	"sigs.k8s.io/kueue-addons/integrations/flink/pkg/testingflink"
	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta2"
	controllerconstants "sigs.k8s.io/kueue/pkg/controller/constants"
	"sigs.k8s.io/kueue/pkg/features"
	"sigs.k8s.io/kueue/test/util/behavioral"
	"sigs.k8s.io/kueue/test/util/behavioral/integration"
)

var _ = ginkgo.Describe("FlinkDeployment Webhook", ginkgo.Label("job:flinkdeployment", "area:jobs"), func() {
	var ns *corev1.Namespace

	ginkgo.When("With manageJobsWithoutQueueName disabled", func() {
		ginkgo.BeforeEach(func() {
			fwk.StartManager(ctx, cfg, managerSetup(flinkdeployment.SetupWebhook))
			ns = behavioral.CreateNamespaceFromPrefixWithLog(ctx, k8sClient, "flinkdeployment-")
		})

		ginkgo.AfterEach(func() {
			gomega.Expect(behavioral.DeleteNamespace(ctx, k8sClient, ns)).To(gomega.Succeed())
			fwk.StopManager(ctx)
		})

		ginkgo.It("should suspend a FlinkDeployment with a queue name on create and set the JobManager shutdown TTL", func() {
			flink := testingflink.MakeFlinkDeployment("flink", ns.Name).Queue("queue-name").JobState(flinkv1beta1.JobStateRunning).
				FlinkConfiguration(map[string]any{"taskmanager.numberOfTaskSlots": "2"}).Obj()
			behavioral.MustCreate(ctx, k8sClient, flink)

			created := &flinkv1beta1.FlinkDeployment{}
			gomega.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(flink), created)).Should(gomega.Succeed())
			gomega.Expect(created.Spec.Job.State).Should(gomega.Equal(flinkv1beta1.JobStateSuspended))
			gomega.Expect(created.Spec.FlinkConfiguration).ShouldNot(gomega.BeNil())
			gomega.Expect(string(created.Spec.FlinkConfiguration.Raw)).Should(gomega.MatchJSON(
				`{"taskmanager.numberOfTaskSlots": "2", "kubernetes.operator.jm-deployment.shutdown-ttl": "0s"}`))
		})

		ginkgo.DescribeTable("should set the JobManager shutdown TTL as the job gets a queue name",
			func(config map[string]any, wantConfig string) {
				flink := testingflink.MakeFlinkDeployment("flink", ns.Name).JobState(flinkv1beta1.JobStateSuspended).FlinkConfiguration(config).Obj()
				behavioral.MustCreate(ctx, k8sClient, flink)

				gomega.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(flink), flink)).Should(gomega.Succeed())
				flink.Labels = map[string]string{controllerconstants.QueueLabel: "queue-name"}
				gomega.Expect(k8sClient.Update(ctx, flink)).Should(gomega.Succeed())

				updated := &flinkv1beta1.FlinkDeployment{}
				gomega.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(flink), updated)).Should(gomega.Succeed())
				gomega.Expect(updated.Spec.Job.State).Should(gomega.Equal(flinkv1beta1.JobStateSuspended))
				gomega.Expect(string(updated.Spec.FlinkConfiguration.Raw)).Should(gomega.MatchJSON(wantConfig))
			},
			ginkgo.Entry("unset TTL", map[string]any{"taskmanager.numberOfTaskSlots": "2"},
				`{"taskmanager.numberOfTaskSlots": "2", "kubernetes.operator.jm-deployment.shutdown-ttl": "0s"}`),
			ginkgo.Entry("TTL set by the user", map[string]any{"kubernetes.operator.jm-deployment.shutdown-ttl": "1 h"},
				`{"kubernetes.operator.jm-deployment.shutdown-ttl": "1 h"}`),
		)

		ginkgo.It("should leave a FlinkDeployment without a queue name running", func() {
			flink := testingflink.MakeFlinkDeployment("flink", ns.Name).JobState(flinkv1beta1.JobStateRunning).Obj()
			behavioral.MustCreate(ctx, k8sClient, flink)

			created := &flinkv1beta1.FlinkDeployment{}
			gomega.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(flink), created)).Should(gomega.Succeed())
			gomega.Expect(created.Spec.Job.State).Should(gomega.Equal(flinkv1beta1.JobStateRunning))
			gomega.Expect(created.Spec.FlinkConfiguration).Should(gomega.BeNil())
		})

		ginkgo.DescribeTable("should reject an unsupported FlinkDeployment with a field error",
			func(tas bool, build func(*testingflink.FlinkDeploymentWrapper) *testingflink.FlinkDeploymentWrapper, wantField string) {
				features.SetFeatureGateDuringTest(ginkgo.GinkgoTB(), features.TopologyAwareScheduling, tas)
				flink := build(testingflink.MakeFlinkDeployment("flink", ns.Name).Queue("queue-name")).Obj()
				err := k8sClient.Create(ctx, flink)
				gomega.Expect(err).Should(integration.BeForbiddenErrorWithMessage(wantField))
			},
			ginkgo.Entry("session mode", false, func(w *testingflink.FlinkDeploymentWrapper) *testingflink.FlinkDeploymentWrapper {
				return w.SessionCluster()
			}, "spec.job"),
			ginkgo.Entry("standalone mode", false, func(w *testingflink.FlinkDeploymentWrapper) *testingflink.FlinkDeploymentWrapper {
				return w.Mode(flinkv1beta1.KubernetesDeploymentModeStandalone)
			}, "spec.mode"),
			ginkgo.Entry("reactive mode", false, func(w *testingflink.FlinkDeploymentWrapper) *testingflink.FlinkDeploymentWrapper {
				return w.FlinkConfiguration(map[string]any{"scheduler-mode": "reactive"})
			}, "spec.flinkConfiguration[scheduler-mode]"),
			ginkgo.Entry("autoscaler enabled", false, func(w *testingflink.FlinkDeploymentWrapper) *testingflink.FlinkDeploymentWrapper {
				return w.FlinkConfiguration(map[string]any{"job.autoscaler.enabled": "true"})
			}, "spec.flinkConfiguration[job.autoscaler.enabled]"),
			ginkgo.Entry("invalid topology request", true, func(w *testingflink.FlinkDeploymentWrapper) *testingflink.FlinkDeploymentWrapper {
				return w.TaskManagerPodTemplate(&corev1.PodTemplateSpec{Annotations: map[string]string{
					kueue.PodSetRequiredTopologyAnnotation:  "zone",
					kueue.PodSetPreferredTopologyAnnotation: "zone",
				}})
			}, "spec.taskManager.podTemplate.metadata.annotations"),
		)

		ginkgo.It("should reject a queue name change on a running FlinkDeployment", func() {
			flink := testingflink.MakeFlinkDeployment("flink", ns.Name).Queue("queue-name").Obj()
			behavioral.MustCreate(ctx, k8sClient, flink)

			created := &flinkv1beta1.FlinkDeployment{}
			gomega.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(flink), created)).Should(gomega.Succeed())
			created.Spec.Job.State = flinkv1beta1.JobStateRunning
			gomega.Expect(k8sClient.Update(ctx, created)).Should(gomega.Succeed())

			gomega.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(flink), created)).Should(gomega.Succeed())
			created.Labels[controllerconstants.QueueLabel] = "another-queue"
			err := k8sClient.Update(ctx, created)
			gomega.Expect(err).Should(integration.BeForbiddenErrorWithMessage("metadata.labels[" + controllerconstants.QueueLabel + "]"))
		})

		ginkgo.It("should accept a FlinkDeployment with container-less podTemplate and gate elastic TaskManagers", func() {
			features.SetFeatureGateDuringTest(ginkgo.GinkgoTB(), features.ElasticJobsViaWorkloadSlices, true)
			flink := testingflink.MakeFlinkDeployment("flink-elastic", ns.Name).
				Queue("queue-name").
				JobState(flinkv1beta1.JobStateRunning).
				PodTemplate(&corev1.PodTemplateSpec{Labels: map[string]string{"team": "stream"}}).
				Obj()
			flink.Annotations = map[string]string{"kueue.x-k8s.io/elastic-job": "true"}
			behavioral.MustCreate(ctx, k8sClient, flink)

			created := &flinkv1beta1.FlinkDeployment{}
			gomega.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(flink), created)).Should(gomega.Succeed())
			gomega.Expect(created.Spec.Job.State).Should(gomega.Equal(flinkv1beta1.JobStateSuspended))
			gomega.Expect(created.Spec.TaskManager.PodTemplate).ShouldNot(gomega.BeNil())
			gomega.Expect(created.Spec.TaskManager.PodTemplate.Spec.SchedulingGates).Should(gomega.ContainElement(
				corev1.PodSchedulingGate{Name: kueue.ElasticJobSchedulingGate},
			))
		})

		ginkgo.It("should preserve v1.16+ ResourceRequirements and nested YAML flinkConfiguration", func() {
			jmRes := &corev1.ResourceRequirements{
				Requests: corev1.ResourceList{
					corev1.ResourceCPU:    resource.MustParse("1"),
					corev1.ResourceMemory: resource.MustParse("2Gi"),
				},
			}
			tmRes := &corev1.ResourceRequirements{
				Requests: corev1.ResourceList{
					corev1.ResourceCPU:    resource.MustParse("2"),
					corev1.ResourceMemory: resource.MustParse("4Gi"),
				},
			}
			flink := testingflink.MakeFlinkDeployment("flink-v116", ns.Name).
				Queue("queue-name").
				JobState(flinkv1beta1.JobStateRunning).
				JobManagerResource(nil).
				JobManagerResources(jmRes).
				TaskManagerResource(nil).
				TaskManagerResources(tmRes).
				FlinkConfiguration(map[string]any{
					"taskmanager": map[string]any{"numberOfTaskSlots": 2},
				}).
				Obj()
			behavioral.MustCreate(ctx, k8sClient, flink)

			created := &flinkv1beta1.FlinkDeployment{}
			gomega.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(flink), created)).Should(gomega.Succeed())
			gomega.Expect(created.Spec.Job.State).Should(gomega.Equal(flinkv1beta1.JobStateSuspended))
			gomega.Expect(created.Spec.JobManager.Resources).Should(gomega.Equal(jmRes))
			gomega.Expect(created.Spec.TaskManager.Resources).Should(gomega.Equal(tmRes))
			gomega.Expect(created.Spec.FlinkConfiguration).ShouldNot(gomega.BeNil())
			gomega.Expect(string(created.Spec.FlinkConfiguration.Raw)).Should(gomega.MatchJSON(
				`{"taskmanager": {"numberOfTaskSlots": 2}, "kubernetes.operator.jm-deployment.shutdown-ttl": "0s"}`))
		})
	})
})
