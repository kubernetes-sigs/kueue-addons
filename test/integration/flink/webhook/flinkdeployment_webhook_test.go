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

	ginkgo.When("With manageJobsWithoutQueueName disabled", ginkgo.Ordered, ginkgo.ContinueOnFailure, func() {
		ginkgo.BeforeAll(func() {
			fwk.StartManager(ctx, cfg, managerSetup(flinkdeployment.SetupWebhook))
		})

		ginkgo.AfterAll(func() {
			fwk.StopManager(ctx)
		})

		ginkgo.BeforeEach(func() {
			ns = behavioral.CreateNamespaceFromPrefixWithLog(ctx, k8sClient, "flinkdeployment-")
		})

		ginkgo.AfterEach(func() {
			gomega.Expect(behavioral.DeleteNamespace(ctx, k8sClient, ns)).To(gomega.Succeed())
		})

		ginkgo.It("should suspend a FlinkDeployment with a queue name on create and set default Flink configuration", func() {
			ginkgo.By("creating a running FlinkDeployment with a queue name")
			flink := testingflink.MakeFlinkDeployment("flink", ns.Name).Queue("queue-name").JobState(flinkv1beta1.JobStateRunning).
				FlinkConfiguration(map[string]any{"taskmanager.numberOfTaskSlots": "2"}).Obj()
			behavioral.MustCreate(ctx, k8sClient, flink)

			ginkgo.By("checking the job is suspended and missing defaults are injected")
			created := &flinkv1beta1.FlinkDeployment{}
			gomega.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(flink), created)).Should(gomega.Succeed())
			gomega.Expect(created.Spec.Job.State).Should(gomega.Equal(flinkv1beta1.JobStateSuspended))
			gomega.Expect(created.Spec.FlinkConfiguration).ShouldNot(gomega.BeNil())
			gomega.Expect(string(created.Spec.FlinkConfiguration.Raw)).Should(gomega.MatchJSON(
				`{"taskmanager.numberOfTaskSlots": "2", "kubernetes.operator.jm-deployment.shutdown-ttl": "0s", "job.autoscaler.enabled": "false"}`))
		})

		ginkgo.It("should set default Flink configuration when a suspended job gets a queue name", func() {
			ginkgo.By("creating an unmanaged suspended FlinkDeployment")
			flink := testingflink.MakeFlinkDeployment("flink", ns.Name).JobState(flinkv1beta1.JobStateSuspended).
				FlinkConfiguration(map[string]any{"taskmanager.numberOfTaskSlots": "2"}).Obj()
			behavioral.MustCreate(ctx, k8sClient, flink)

			ginkgo.By("adding a queue name on update")
			gomega.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(flink), flink)).Should(gomega.Succeed())
			flink.Labels = map[string]string{controllerconstants.QueueLabel: "queue-name"}
			gomega.Expect(k8sClient.Update(ctx, flink)).Should(gomega.Succeed())

			ginkgo.By("checking missing defaults are added while preserving user slots")
			updated := &flinkv1beta1.FlinkDeployment{}
			gomega.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(flink), updated)).Should(gomega.Succeed())
			gomega.Expect(updated.Spec.Job.State).Should(gomega.Equal(flinkv1beta1.JobStateSuspended))
			gomega.Expect(string(updated.Spec.FlinkConfiguration.Raw)).Should(gomega.MatchJSON(
				`{"taskmanager.numberOfTaskSlots": "2", "kubernetes.operator.jm-deployment.shutdown-ttl": "0s", "job.autoscaler.enabled": "false"}`))
		})

		ginkgo.It("should preserve user JobManager shutdown TTL when a suspended job gets a queue name", func() {
			ginkgo.By("creating an unmanaged suspended FlinkDeployment with an explicit shutdown TTL")
			flink := testingflink.MakeFlinkDeployment("flink", ns.Name).JobState(flinkv1beta1.JobStateSuspended).
				FlinkConfiguration(map[string]any{"kubernetes.operator.jm-deployment.shutdown-ttl": "1 h"}).Obj()
			behavioral.MustCreate(ctx, k8sClient, flink)

			ginkgo.By("adding a queue name on update")
			gomega.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(flink), flink)).Should(gomega.Succeed())
			flink.Labels = map[string]string{controllerconstants.QueueLabel: "queue-name"}
			gomega.Expect(k8sClient.Update(ctx, flink)).Should(gomega.Succeed())

			ginkgo.By("checking user TTL is kept and other defaults are injected")
			updated := &flinkv1beta1.FlinkDeployment{}
			gomega.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(flink), updated)).Should(gomega.Succeed())
			gomega.Expect(updated.Spec.Job.State).Should(gomega.Equal(flinkv1beta1.JobStateSuspended))
			gomega.Expect(string(updated.Spec.FlinkConfiguration.Raw)).Should(gomega.MatchJSON(
				`{"kubernetes.operator.jm-deployment.shutdown-ttl": "1 h", "taskmanager.numberOfTaskSlots": "1", "job.autoscaler.enabled": "false"}`))
		})

		ginkgo.It("should leave a FlinkDeployment without a queue name running", func() {
			ginkgo.By("creating a running FlinkDeployment without a queue name")
			flink := testingflink.MakeFlinkDeployment("flink", ns.Name).JobState(flinkv1beta1.JobStateRunning).Obj()
			behavioral.MustCreate(ctx, k8sClient, flink)

			ginkgo.By("checking state and flinkConfiguration are untouched")
			created := &flinkv1beta1.FlinkDeployment{}
			gomega.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(flink), created)).Should(gomega.Succeed())
			gomega.Expect(created.Spec.Job.State).Should(gomega.Equal(flinkv1beta1.JobStateRunning))
			gomega.Expect(created.Spec.FlinkConfiguration).Should(gomega.BeNil())
		})

		ginkgo.It("should reject a session cluster FlinkDeployment", func() {
			ginkgo.By("creating a managed FlinkDeployment without spec.job")
			flink := testingflink.MakeFlinkDeployment("flink", ns.Name).Queue("queue-name").SessionCluster().Obj()
			err := k8sClient.Create(ctx, flink)
			gomega.Expect(err).Should(integration.BeForbiddenErrorWithMessage("spec.job"))
		})

		ginkgo.It("should reject a standalone mode FlinkDeployment", func() {
			ginkgo.By("creating a managed FlinkDeployment in standalone mode")
			flink := testingflink.MakeFlinkDeployment("flink", ns.Name).Queue("queue-name").Mode(flinkv1beta1.KubernetesDeploymentModeStandalone).Obj()
			err := k8sClient.Create(ctx, flink)
			gomega.Expect(err).Should(integration.BeForbiddenErrorWithMessage("spec.mode"))
		})

		ginkgo.It("should reject a reactive mode FlinkDeployment", func() {
			ginkgo.By("creating a managed FlinkDeployment with reactive scheduler mode")
			flink := testingflink.MakeFlinkDeployment("flink", ns.Name).Queue("queue-name").
				FlinkConfiguration(map[string]any{"scheduler-mode": "reactive"}).Obj()
			err := k8sClient.Create(ctx, flink)
			gomega.Expect(err).Should(integration.BeForbiddenErrorWithMessage("spec.flinkConfiguration[scheduler-mode]"))
		})

		ginkgo.It("should reject a FlinkDeployment with active autoscaler enabled", func() {
			ginkgo.By("creating a managed FlinkDeployment with job.autoscaler.enabled=true")
			flink := testingflink.MakeFlinkDeployment("flink", ns.Name).Queue("queue-name").
				FlinkConfiguration(map[string]any{"job.autoscaler.enabled": "true"}).Obj()
			err := k8sClient.Create(ctx, flink)
			gomega.Expect(err).Should(integration.BeForbiddenErrorWithMessage("spec.flinkConfiguration[job.autoscaler.enabled]"))
		})

		ginkgo.It("should reject a FlinkDeployment with zero parallelism and no TaskManager replicas", func() {
			ginkgo.By("creating a managed FlinkDeployment with spec.job.parallelism=0")
			flink := testingflink.MakeFlinkDeployment("flink", ns.Name).Queue("queue-name").Parallelism(0).Obj()
			err := k8sClient.Create(ctx, flink)
			gomega.Expect(err).Should(integration.BeForbiddenErrorWithMessage("spec.job.parallelism"))
		})

		ginkgo.It("should reject a FlinkDeployment with an invalid topology request", func() {
			features.SetFeatureGateDuringTest(ginkgo.GinkgoTB(), features.TopologyAwareScheduling, true)
			ginkgo.By("creating a managed FlinkDeployment with conflicting required and preferred topology annotations")
			flink := testingflink.MakeFlinkDeployment("flink", ns.Name).Queue("queue-name").
				TaskManagerPodTemplate(&corev1.PodTemplateSpec{Annotations: map[string]string{
					kueue.PodSetRequiredTopologyAnnotation:  "zone",
					kueue.PodSetPreferredTopologyAnnotation: "zone",
				}}).Obj()
			err := k8sClient.Create(ctx, flink)
			gomega.Expect(err).Should(integration.BeForbiddenErrorWithMessage("spec.taskManager.podTemplate.metadata.annotations"))
		})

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

		ginkgo.It("should accept a FlinkDeployment with container-less podTemplate", func() {
			flink := testingflink.MakeFlinkDeployment("flink-podtemplate", ns.Name).
				Queue("queue-name").
				JobState(flinkv1beta1.JobStateRunning).
				PodTemplate(&corev1.PodTemplateSpec{Labels: map[string]string{"team": "stream"}}).
				Obj()
			behavioral.MustCreate(ctx, k8sClient, flink)

			created := &flinkv1beta1.FlinkDeployment{}
			gomega.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(flink), created)).Should(gomega.Succeed())
			gomega.Expect(created.Spec.Job.State).Should(gomega.Equal(flinkv1beta1.JobStateSuspended))
			gomega.Expect(created.Spec.PodTemplate).ShouldNot(gomega.BeNil())
			gomega.Expect(created.Spec.PodTemplate.Labels).Should(gomega.HaveKeyWithValue("team", "stream"))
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
				`{"taskmanager": {"numberOfTaskSlots": 2}, "kubernetes.operator.jm-deployment.shutdown-ttl": "0s", "job.autoscaler.enabled": "false"}`))
		})
	})
})
