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

package flink

import (
	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	flinkv1beta1 "sigs.k8s.io/kueue-addons/integrations/flink/apis/v1beta1"
	"sigs.k8s.io/kueue-addons/integrations/flink/pkg/flinkdeployment"
	"sigs.k8s.io/kueue-addons/integrations/flink/pkg/testingflink"
	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta2"
	"sigs.k8s.io/kueue/pkg/controller/constants"
	utiltesting "sigs.k8s.io/kueue/pkg/util/testing"
	utiltestingapi "sigs.k8s.io/kueue/pkg/util/testing/v1beta2"
	"sigs.k8s.io/kueue/test/util/behavioral"
	"sigs.k8s.io/kueue/test/util/behavioral/integration"
)

const (
	flinkVersion         = "v1_20"
	flinkBatchJarURI     = "local:///opt/flink/examples/streaming/WordCount.jar"
	flinkStreamingJarURI = "local:///opt/flink/examples/streaming/StateMachineExample.jar"
	flinkNodeLabelKey    = "kubernetes.io/os"
	flinkNodeLabelValue  = "linux"
)

var _ = ginkgo.Describe("FlinkDeployment integration", ginkgo.Label("feature:flink"), ginkgo.Ordered, func() {
	var (
		ns *corev1.Namespace
		sa *corev1.ServiceAccount
		rf *kueue.ResourceFlavor
		cq *kueue.ClusterQueue
		lq *kueue.LocalQueue
	)

	ginkgo.BeforeEach(func() {
		ns = behavioral.CreateNamespaceFromPrefixWithLog(ctx, k8sClient, "flinkdeployment-e2e-")

		sa = &corev1.ServiceAccount{Name: "flink", Namespace: ns.Name}
		behavioral.MustCreate(ctx, k8sClient, sa)
		behavioral.MustCreate(ctx, k8sClient, &rbacv1.RoleBinding{
			Name:      "flink-edit",
			Namespace: ns.Name,
			Subjects:  []rbacv1.Subject{{Kind: rbacv1.ServiceAccountKind, Name: sa.Name, Namespace: ns.Name}},
			RoleRef:   rbacv1.RoleRef{Kind: "ClusterRole", Name: "edit", APIGroup: rbacv1.GroupName},
		})

		rf = utiltestingapi.MakeResourceFlavor("flinkdeployment-rf-"+ns.Name).NodeLabel(flinkNodeLabelKey, flinkNodeLabelValue).Obj()
		behavioral.MustCreate(ctx, k8sClient, rf)

		// Room for one job: a JobManager (500m, 1Gi) and one TaskManager (500m, 1536Mi).
		cq = utiltestingapi.MakeClusterQueue("flinkdeployment-cq-" + ns.Name).
			ResourceGroup(*utiltestingapi.MakeFlavorQuotas(rf.Name).
				Resource(corev1.ResourceCPU, "1").
				Resource(corev1.ResourceMemory, "3Gi").
				Obj()).
			Preemption(kueue.ClusterQueuePreemption{WithinClusterQueue: kueue.PreemptionPolicyLowerPriority}).
			Obj()
		behavioral.MustCreate(ctx, k8sClient, cq)

		lq = utiltestingapi.MakeLocalQueue("flinkdeployment-lq", ns.Name).ClusterQueue(cq.Name).Obj()
		behavioral.MustCreate(ctx, k8sClient, lq)
	})

	ginkgo.AfterEach(func() {
		gomega.Expect(k8sClient.DeleteAllOf(ctx, &flinkv1beta1.FlinkDeployment{}, client.InNamespace(ns.Name))).To(gomega.Succeed())
		behavioral.ExpectAllPodsInNamespaceDeleted(ctx, k8sClient, ns)
		gomega.Expect(behavioral.DeleteWorkloadsInNamespace(ctx, k8sClient, ns)).To(gomega.Succeed())
		behavioral.ExpectObjectToBeDeleted(ctx, k8sClient, lq, true)
		behavioral.ExpectObjectToBeDeleted(ctx, k8sClient, cq, true)
		behavioral.ExpectObjectToBeDeleted(ctx, k8sClient, rf, true)
		behavioral.ExpectObjectToBeDeleted(ctx, k8sClient, ns, true)
	})

	makeFlink := func(name string) *testingflink.FlinkDeploymentWrapper {
		return testingflink.MakeFlinkDeployment(name, ns.Name).
			Queue(lq.Name).
			UpgradeMode(flinkv1beta1.UpgradeModeStateless).
			FlinkConfiguration(map[string]any{"taskmanager.numberOfTaskSlots": "1"}).
			JobManagerResource(&flinkv1beta1.Resource{CPU: new(0.5), Memory: "1024m"}).
			TaskManagerResource(&flinkv1beta1.Resource{CPU: new(0.5), Memory: "1536m"})
	}

	// createFlink creates the job with the operator fields Kueue does not model.
	createFlink := func(w *testingflink.FlinkDeploymentWrapper, jarURI string) *flinkv1beta1.FlinkDeployment {
		ginkgo.GinkgoHelper()
		u, err := w.Unstructured(map[string]string{
			"spec.image":          flinkTestImage(),
			"spec.flinkVersion":   flinkVersion,
			"spec.serviceAccount": sa.Name,
			"spec.job.jarURI":     jarURI,
		})
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		behavioral.MustCreate(ctx, k8sClient, u)
		created := &flinkv1beta1.FlinkDeployment{}
		gomega.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(u), created)).To(gomega.Succeed())
		return created
	}

	workloadKey := func(flink *flinkv1beta1.FlinkDeployment) types.NamespacedName {
		return types.NamespacedName{
			Name:      flinkdeployment.GetWorkloadNameForFlinkDeployment(flink.Name, flink.UID),
			Namespace: flink.Namespace,
		}
	}

	runningPods := func(g gomega.Gomega, name, component string) int {
		pods := &corev1.PodList{}
		g.Expect(k8sClient.List(ctx, pods, client.InNamespace(ns.Name), client.MatchingLabels{"app": name, "component": component})).To(gomega.Succeed())
		running := 0
		for _, pod := range pods.Items {
			if pod.Status.Phase == corev1.PodRunning {
				running++
			}
		}
		return running
	}

	expectJobRunning := func(flink *flinkv1beta1.FlinkDeployment, taskManagers int) {
		ginkgo.GinkgoHelper()
		created := &flinkv1beta1.FlinkDeployment{}
		gomega.Eventually(func(g gomega.Gomega) {
			g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(flink), created)).To(gomega.Succeed())
			g.Expect(created.Spec.Job.State).To(gomega.Equal(flinkv1beta1.JobStateRunning))
			g.Expect(created.Status.JobStatus.State).To(gomega.Equal(flinkv1beta1.FlinkJobStateRunning))
			g.Expect(runningPods(g, flink.Name, "jobmanager")).To(gomega.Equal(1))
			g.Expect(runningPods(g, flink.Name, "taskmanager")).To(gomega.Equal(taskManagers))
		}, behavioral.VeryLongTimeout, behavioral.Interval).Should(gomega.Succeed())
	}

	ginkgo.It("should run an admitted batch job to FINISHED and finish its Workload", func() {
		flink := createFlink(makeFlink("flink-batch"), flinkBatchJarURI)

		ginkgo.By("checking the Workload has the JobManager and TaskManager PodSets")
		wl := &kueue.Workload{}
		gomega.Eventually(func(g gomega.Gomega) {
			g.Expect(k8sClient.Get(ctx, workloadKey(flink), wl)).To(gomega.Succeed())
			g.Expect(wl.Spec.PodSets).To(gomega.HaveLen(2))
			g.Expect(wl.Spec.PodSets[0].Name).To(gomega.Equal(kueue.PodSetReference("jobmanager")))
			g.Expect(wl.Spec.PodSets[0].Count).To(gomega.Equal(int32(1)))
			g.Expect(wl.Spec.PodSets[1].Name).To(gomega.Equal(kueue.PodSetReference("taskmanager")))
			g.Expect(wl.Spec.PodSets[1].Count).To(gomega.Equal(int32(1)))
		}, behavioral.LongTimeout, behavioral.Interval).Should(gomega.Succeed())
		behavioral.ExpectWorkloadsToBeAdmittedByKeys(ctx, k8sClient, workloadKey(flink))

		ginkgo.By("checking the job reaches FINISHED and the Workload finishes")
		created := &flinkv1beta1.FlinkDeployment{}
		gomega.Eventually(func(g gomega.Gomega) {
			g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(flink), created)).To(gomega.Succeed())
			g.Expect(created.Status.JobStatus.State).To(gomega.Equal(flinkv1beta1.FlinkJobStateFinished))
		}, behavioral.VeryLongTimeout, behavioral.Interval).Should(gomega.Succeed())
		behavioral.ExpectWorkloadToFinish(ctx, k8sClient, workloadKey(flink))

		ginkgo.By("checking the operator removes the JobManager of the finished job")
		gomega.Eventually(func(g gomega.Gomega) {
			g.Expect(runningPods(g, flink.Name, "jobmanager")).To(gomega.Equal(0))
		}, behavioral.VeryLongTimeout, behavioral.Interval).Should(gomega.Succeed())
	})

	ginkgo.It("should keep a second job suspended until the first one frees quota", func() {
		first := createFlink(makeFlink("flink-first"), flinkStreamingJarURI)
		behavioral.ExpectWorkloadsToBeAdmittedByKeys(ctx, k8sClient, workloadKey(first))

		ginkgo.By("checking the TaskManager count derived from parallelism matches the running pods")
		expectJobRunning(first, 1)

		second := createFlink(makeFlink("flink-second"), flinkStreamingJarURI)
		behavioral.ExpectWorkloadsToBePendingByKeys(ctx, k8sClient, workloadKey(second))
		created := &flinkv1beta1.FlinkDeployment{}
		gomega.Consistently(func(g gomega.Gomega) {
			g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(second), created)).To(gomega.Succeed())
			g.Expect(created.Spec.Job.State).To(gomega.Equal(flinkv1beta1.JobStateSuspended))
			g.Expect(runningPods(g, second.Name, "jobmanager")).To(gomega.Equal(0))
		}, behavioral.ConsistentDuration, behavioral.Interval).Should(gomega.Succeed())

		ginkgo.By("deleting the first job and checking its Workload is deleted")
		behavioral.ExpectObjectToBeDeleted(ctx, k8sClient, first, true)
		gomega.Eventually(func(g gomega.Gomega) {
			g.Expect(k8sClient.Get(ctx, workloadKey(first), &kueue.Workload{})).To(utiltesting.BeNotFoundError())
		}, behavioral.LongTimeout, behavioral.Interval).Should(gomega.Succeed())

		ginkgo.By("checking the second job is admitted and runs")
		behavioral.ExpectWorkloadsToBeAdmittedByKeys(ctx, k8sClient, workloadKey(second))
		expectJobRunning(second, 1)
	})

	ginkgo.It("should suspend a preempted job, remove its pods and resume it when admitted again", func() {
		lowPriority := utiltestingapi.MakeWorkloadPriorityClass("flink-low-" + ns.Name).PriorityValue(100).Obj()
		behavioral.MustCreate(ctx, k8sClient, lowPriority)
		ginkgo.DeferCleanup(func() {
			behavioral.ExpectObjectToBeDeleted(ctx, k8sClient, lowPriority, true)
		})
		highPriority := utiltestingapi.MakeWorkloadPriorityClass("flink-high-" + ns.Name).PriorityValue(1000).Obj()
		behavioral.MustCreate(ctx, k8sClient, highPriority)
		ginkgo.DeferCleanup(func() {
			behavioral.ExpectObjectToBeDeleted(ctx, k8sClient, highPriority, true)
		})

		low := createFlink(makeFlink("flink-low").Label(constants.WorkloadPriorityClassLabel, lowPriority.Name), flinkStreamingJarURI)
		behavioral.ExpectWorkloadsToBeAdmittedByKeys(ctx, k8sClient, workloadKey(low))
		expectJobRunning(low, 1)

		high := createFlink(makeFlink("flink-high").Label(constants.WorkloadPriorityClassLabel, highPriority.Name), flinkStreamingJarURI)

		ginkgo.By("checking the low priority job is suspended, its pods go away and its PodSet info is restored")
		behavioral.ExpectWorkloadsToBePreemptedByKeys(ctx, k8sClient, workloadKey(low))
		created := &flinkv1beta1.FlinkDeployment{}
		gomega.Eventually(func(g gomega.Gomega) {
			g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(low), created)).To(gomega.Succeed())
			g.Expect(created.Spec.Job.State).To(gomega.Equal(flinkv1beta1.JobStateSuspended))
			for _, template := range []*corev1.PodTemplateSpec{created.Spec.JobManager.PodTemplate, created.Spec.TaskManager.PodTemplate} {
				if template != nil {
					g.Expect(template.Spec.NodeSelector).NotTo(gomega.HaveKey(flinkNodeLabelKey))
				}
			}
			g.Expect(runningPods(g, low.Name, "jobmanager")).To(gomega.Equal(0))
			g.Expect(runningPods(g, low.Name, "taskmanager")).To(gomega.Equal(0))
		}, behavioral.VeryLongTimeout, behavioral.Interval).Should(gomega.Succeed())

		ginkgo.By("checking the high priority job runs")
		behavioral.ExpectWorkloadsToBeAdmittedByKeys(ctx, k8sClient, workloadKey(high))
		expectJobRunning(high, 1)

		ginkgo.By("deleting the high priority job and checking the low priority job resumes")
		behavioral.ExpectObjectToBeDeleted(ctx, k8sClient, high, true)
		behavioral.ExpectWorkloadsToBeAdmittedByKeys(ctx, k8sClient, workloadKey(low))
		expectJobRunning(low, 1)
	})

	ginkgo.DescribeTable("should reject an unsupported FlinkDeployment",
		func(build func(*testingflink.FlinkDeploymentWrapper) *testingflink.FlinkDeploymentWrapper, wantField string) {
			err := k8sClient.Create(ctx, build(makeFlink("flink-rejected")).Obj())
			gomega.Expect(err).To(integration.BeForbiddenErrorWithMessage(wantField))
		},
		ginkgo.Entry("session mode", func(w *testingflink.FlinkDeploymentWrapper) *testingflink.FlinkDeploymentWrapper {
			return w.SessionCluster()
		}, "spec.job"),
		ginkgo.Entry("standalone mode", func(w *testingflink.FlinkDeploymentWrapper) *testingflink.FlinkDeploymentWrapper {
			return w.Mode(flinkv1beta1.KubernetesDeploymentModeStandalone)
		}, "spec.mode"),
		ginkgo.Entry("reactive mode", func(w *testingflink.FlinkDeploymentWrapper) *testingflink.FlinkDeploymentWrapper {
			return w.FlinkConfiguration(map[string]any{"scheduler-mode": "reactive"})
		}, "spec.flinkConfiguration[scheduler-mode]"),
		ginkgo.Entry("autoscaler enabled", func(w *testingflink.FlinkDeploymentWrapper) *testingflink.FlinkDeploymentWrapper {
			return w.FlinkConfiguration(map[string]any{"job.autoscaler.enabled": "true"})
		}, "spec.flinkConfiguration[job.autoscaler.enabled]"),
	)
})
