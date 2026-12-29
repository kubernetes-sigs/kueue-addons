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
	"strings"

	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	flinkv1beta1 "sigs.k8s.io/kueue-addons/integrations/flink/apis/v1beta1"
	workloadflinkdeployment "sigs.k8s.io/kueue-addons/integrations/flink/pkg/flinkdeployment"
	"sigs.k8s.io/kueue-addons/integrations/flink/pkg/testingflink"
	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta2"
	"sigs.k8s.io/kueue/pkg/controller/constants"
	utiltesting "sigs.k8s.io/kueue/pkg/util/testing"
	utiltestingapi "sigs.k8s.io/kueue/pkg/util/testing/v1beta2"
	"sigs.k8s.io/kueue/test/util/behavioral"
)

const (
	jobName     = "test-job"
	instanceKey = "cloud.provider.com/instance"
)

func workloadKey(flink *flinkv1beta1.FlinkDeployment) types.NamespacedName {
	return types.NamespacedName{
		Name:      workloadflinkdeployment.GetWorkloadNameForFlinkDeployment(flink.Name, flink.UID),
		Namespace: flink.Namespace,
	}
}

func setFlinkStatus(key client.ObjectKey, jobState flinkv1beta1.FlinkJobState, lifecycle flinkv1beta1.ResourceLifecycleState, jm flinkv1beta1.JobManagerDeploymentStatus) {
	ginkgo.GinkgoHelper()
	flink := &flinkv1beta1.FlinkDeployment{}
	gomega.Eventually(func(g gomega.Gomega) {
		g.Expect(k8sClient.Get(ctx, key, flink)).Should(gomega.Succeed())
		flink.Status.JobStatus.State = jobState
		flink.Status.LifecycleState = lifecycle
		flink.Status.JobManagerDeploymentStatus = jm
		g.Expect(k8sClient.Status().Update(ctx, flink)).Should(gomega.Succeed())
	}, behavioral.Timeout, behavioral.Interval).Should(gomega.Succeed())
}

func expectFlinkRunningOnFlavor(key client.ObjectKey, flavor string) {
	ginkgo.GinkgoHelper()
	flink := &flinkv1beta1.FlinkDeployment{}
	gomega.Eventually(func(g gomega.Gomega) {
		g.Expect(k8sClient.Get(ctx, key, flink)).Should(gomega.Succeed())
		g.Expect(flink.Spec.Job.State).Should(gomega.Equal(flinkv1beta1.JobStateRunning))
		g.Expect(flink.Spec.JobManager.PodTemplate).ShouldNot(gomega.BeNil())
		g.Expect(flink.Spec.JobManager.PodTemplate.Spec.NodeSelector).Should(gomega.HaveKeyWithValue(instanceKey, flavor))
		g.Expect(flink.Spec.TaskManager.PodTemplate).ShouldNot(gomega.BeNil())
		g.Expect(flink.Spec.TaskManager.PodTemplate.Spec.NodeSelector).Should(gomega.HaveKeyWithValue(instanceKey, flavor))
	}, behavioral.Timeout, behavioral.Interval).Should(gomega.Succeed())
}

func expectFlinkSuspendedAndRestored(key client.ObjectKey) {
	ginkgo.GinkgoHelper()
	flink := &flinkv1beta1.FlinkDeployment{}
	gomega.Eventually(func(g gomega.Gomega) {
		g.Expect(k8sClient.Get(ctx, key, flink)).Should(gomega.Succeed())
		g.Expect(flink.Spec.Job.State).Should(gomega.Equal(flinkv1beta1.JobStateSuspended))
		for _, template := range []*corev1.PodTemplateSpec{flink.Spec.JobManager.PodTemplate, flink.Spec.TaskManager.PodTemplate} {
			if template != nil {
				g.Expect(template.Spec.NodeSelector).ShouldNot(gomega.HaveKey(instanceKey))
			}
		}
	}, behavioral.Timeout, behavioral.Interval).Should(gomega.Succeed())
}

var _ = ginkgo.Describe("FlinkDeployment controller", ginkgo.Label("job:flinkdeployment", "area:jobs"), ginkgo.Ordered, ginkgo.ContinueOnFailure, func() {
	ginkgo.BeforeAll(func() {
		fwk.StartManager(ctx, cfg, managerSetup())
	})

	ginkgo.AfterAll(func() {
		fwk.StopManager(ctx)
	})

	var ns *corev1.Namespace
	ginkgo.BeforeEach(func() {
		ns = behavioral.CreateNamespaceFromPrefixWithLog(ctx, k8sClient, "flink-")
	})
	ginkgo.AfterEach(func() {
		gomega.Expect(behavioral.DeleteNamespace(ctx, k8sClient, ns)).To(gomega.Succeed())
	})

	ginkgo.It("Should create a suspended job and a Workload with JobManager and TaskManager PodSets", func() {
		flink := testingflink.MakeFlinkDeployment(jobName, ns.Name).
			Queue("local-queue").
			JobState(flinkv1beta1.JobStateRunning).
			Parallelism(4).
			FlinkConfiguration(map[string]any{"taskmanager.numberOfTaskSlots": "2"}).
			Obj()
		behavioral.MustCreate(ctx, k8sClient, flink)

		created := &flinkv1beta1.FlinkDeployment{}
		gomega.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(flink), created)).Should(gomega.Succeed())
		gomega.Expect(created.Spec.Job.State).Should(gomega.Equal(flinkv1beta1.JobStateSuspended))

		wl := &kueue.Workload{}
		gomega.Eventually(func(g gomega.Gomega) {
			g.Expect(k8sClient.Get(ctx, workloadKey(flink), wl)).Should(gomega.Succeed())
		}, behavioral.Timeout, behavioral.Interval).Should(gomega.Succeed())

		gomega.Expect(wl.Spec.QueueName).Should(gomega.Equal(kueue.LocalQueueName("local-queue")))
		gomega.Expect(wl.Spec.PodSets).Should(gomega.HaveLen(2))
		wantPodSets := []struct {
			name   kueue.PodSetReference
			count  int32
			memory string
		}{
			{name: "jobmanager", count: 1, memory: "1Gi"},
			{name: "taskmanager", count: 2, memory: "2Gi"},
		}
		for i, want := range wantPodSets {
			ps := wl.Spec.PodSets[i]
			gomega.Expect(ps.Name).Should(gomega.Equal(want.name))
			gomega.Expect(ps.Count).Should(gomega.Equal(want.count))
			gomega.Expect(ps.Template.Spec.Containers).Should(gomega.HaveLen(1))
			requests := ps.Template.Spec.Containers[0].Resources.Requests
			gomega.Expect(requests.Cpu().Cmp(resource.MustParse("1"))).Should(gomega.Equal(0), "PodSet %s cpu", ps.Name)
			gomega.Expect(requests.Memory().Cmp(resource.MustParse(want.memory))).Should(gomega.Equal(0), "PodSet %s memory", ps.Name)
		}
	})

	ginkgo.It("Should not manage a job without a queue name", func() {
		flink := testingflink.MakeFlinkDeployment(jobName, ns.Name).JobState(flinkv1beta1.JobStateRunning).Obj()
		behavioral.MustCreate(ctx, k8sClient, flink)

		created := &flinkv1beta1.FlinkDeployment{}
		wl := &kueue.Workload{}
		gomega.Consistently(func(g gomega.Gomega) {
			g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(flink), created)).Should(gomega.Succeed())
			g.Expect(created.Spec.Job.State).Should(gomega.Equal(flinkv1beta1.JobStateRunning))
			g.Expect(k8sClient.Get(ctx, workloadKey(created), wl)).Should(utiltesting.BeNotFoundError())
		}, behavioral.ConsistentDuration, behavioral.ShortInterval).Should(gomega.Succeed())
	})
})

var _ = ginkgo.Describe("FlinkDeployment controller interacting with scheduler", ginkgo.Label("job:flinkdeployment", "area:jobs"), ginkgo.Ordered, ginkgo.ContinueOnFailure, func() {
	var (
		ns             *corev1.Namespace
		onDemandFlavor *kueue.ResourceFlavor
		clusterQueue   *kueue.ClusterQueue
		localQueue     *kueue.LocalQueue
	)

	ginkgo.BeforeAll(func() {
		fwk.StartManager(ctx, cfg, managerAndSchedulerSetup())
	})

	ginkgo.AfterAll(func() {
		fwk.StopManager(ctx)
	})

	ginkgo.BeforeEach(func() {
		ns = behavioral.CreateNamespaceFromPrefixWithLog(ctx, k8sClient, "flink-")

		onDemandFlavor = utiltestingapi.MakeResourceFlavor("on-demand").NodeLabel(instanceKey, "on-demand").Obj()
		behavioral.MustCreate(ctx, k8sClient, onDemandFlavor)

		// Room for one job: a JobManager (1 CPU, 1Gi) and one TaskManager (1 CPU, 2Gi).
		clusterQueue = utiltestingapi.MakeClusterQueue("flink-cq").
			ResourceGroup(*utiltestingapi.MakeFlavorQuotas(onDemandFlavor.Name).
				Resource(corev1.ResourceCPU, "2").
				Resource(corev1.ResourceMemory, "4Gi").
				Obj()).
			Preemption(kueue.ClusterQueuePreemption{WithinClusterQueue: kueue.PreemptionPolicyLowerPriority}).
			Obj()
		behavioral.MustCreate(ctx, k8sClient, clusterQueue)

		localQueue = utiltestingapi.MakeLocalQueue("local-queue", ns.Name).ClusterQueue(clusterQueue.Name).Obj()
		behavioral.MustCreate(ctx, k8sClient, localQueue)
	})

	ginkgo.AfterEach(func() {
		gomega.Expect(behavioral.DeleteNamespace(ctx, k8sClient, ns)).To(gomega.Succeed())
		behavioral.ExpectObjectToBeDeleted(ctx, k8sClient, clusterQueue, true)
		behavioral.ExpectObjectToBeDeleted(ctx, k8sClient, onDemandFlavor, true)
	})

	ginkgo.It("Should admit a job, run it and finish its Workload", func() {
		flink := testingflink.MakeFlinkDeployment(jobName, ns.Name).Queue(localQueue.Name).Obj()
		behavioral.MustCreate(ctx, k8sClient, flink)
		key := client.ObjectKeyFromObject(flink)

		ginkgo.By("checking the job is admitted and unsuspended on the flavor")
		behavioral.ExpectWorkloadsToBeAdmittedByKeys(ctx, k8sClient, workloadKey(flink))
		expectFlinkRunningOnFlavor(key, onDemandFlavor.Name)

		ginkgo.By("finishing the job")
		setFlinkStatus(key, flinkv1beta1.FlinkJobStateRunning, flinkv1beta1.ResourceLifecycleStateStable, flinkv1beta1.JobManagerDeploymentStatusReady)
		setFlinkStatus(key, flinkv1beta1.FlinkJobStateFinished, flinkv1beta1.ResourceLifecycleStateStable, flinkv1beta1.JobManagerDeploymentStatusReady)
		behavioral.ExpectWorkloadToFinish(ctx, k8sClient, workloadKey(flink))
	})

	ginkgo.It("Should finish the Workload when the job is canceled", func() {
		flink := testingflink.MakeFlinkDeployment(jobName, ns.Name).Queue(localQueue.Name).Obj()
		behavioral.MustCreate(ctx, k8sClient, flink)
		key := client.ObjectKeyFromObject(flink)

		behavioral.ExpectWorkloadsToBeAdmittedByKeys(ctx, k8sClient, workloadKey(flink))
		expectFlinkRunningOnFlavor(key, onDemandFlavor.Name)

		setFlinkStatus(key, flinkv1beta1.FlinkJobStateCanceled, flinkv1beta1.ResourceLifecycleStateStable, flinkv1beta1.JobManagerDeploymentStatusReady)
		behavioral.ExpectWorkloadToFinish(ctx, k8sClient, workloadKey(flink))
	})

	ginkgo.It("Should keep the operator fields Kueue does not model when it starts and stops the job", func() {
		operatorFields := map[string]string{
			"spec.image":          "flink:1.20",
			"spec.flinkVersion":   "v1_20",
			"spec.serviceAccount": "flink",
			"spec.job.jarURI":     "local:///opt/flink/examples/streaming/StateMachineExample.jar",
		}
		u, err := testingflink.MakeFlinkDeployment(jobName, ns.Name).Queue(localQueue.Name).Unstructured(operatorFields)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		behavioral.MustCreate(ctx, k8sClient, u)
		key := client.ObjectKeyFromObject(u)

		flink := &flinkv1beta1.FlinkDeployment{}
		gomega.Expect(k8sClient.Get(ctx, key, flink)).Should(gomega.Succeed())

		ginkgo.By("admitting the job and checking unmodeled operator fields are preserved")
		behavioral.ExpectWorkloadsToBeAdmittedByKeys(ctx, k8sClient, workloadKey(flink))
		expectFlinkRunningOnFlavor(key, onDemandFlavor.Name)
		got := &unstructured.Unstructured{}
		got.SetGroupVersionKind(u.GroupVersionKind())
		gomega.Expect(k8sClient.Get(ctx, key, got)).Should(gomega.Succeed())
		for path, want := range operatorFields {
			value, found, err := unstructured.NestedString(got.Object, strings.Split(path, ".")...)
			gomega.Expect(err).NotTo(gomega.HaveOccurred())
			gomega.Expect(found).Should(gomega.BeTrue(), "field %s", path)
			gomega.Expect(value).Should(gomega.Equal(want), "field %s", path)
		}

		ginkgo.By("deactivating the Workload and checking unmodeled operator fields are preserved")
		behavioral.DeactivateWorkload(ctx, k8sClient, workloadKey(flink))
		expectFlinkSuspendedAndRestored(key)
		got = &unstructured.Unstructured{}
		got.SetGroupVersionKind(u.GroupVersionKind())
		gomega.Expect(k8sClient.Get(ctx, key, got)).Should(gomega.Succeed())
		for path, want := range operatorFields {
			value, found, err := unstructured.NestedString(got.Object, strings.Split(path, ".")...)
			gomega.Expect(err).NotTo(gomega.HaveOccurred())
			gomega.Expect(found).Should(gomega.BeTrue(), "field %s", path)
			gomega.Expect(value).Should(gomega.Equal(want), "field %s", path)
		}
	})

	ginkgo.It("Should keep a second job suspended until the first one frees quota", func() {
		first := testingflink.MakeFlinkDeployment("first", ns.Name).Queue(localQueue.Name).Obj()
		behavioral.MustCreate(ctx, k8sClient, first)
		behavioral.ExpectWorkloadsToBeAdmittedByKeys(ctx, k8sClient, workloadKey(first))

		second := testingflink.MakeFlinkDeployment("second", ns.Name).Queue(localQueue.Name).Obj()
		behavioral.MustCreate(ctx, k8sClient, second)

		ginkgo.By("checking the second job stays suspended")
		behavioral.ExpectWorkloadsToBePendingByKeys(ctx, k8sClient, workloadKey(second))
		created := &flinkv1beta1.FlinkDeployment{}
		gomega.Consistently(func(g gomega.Gomega) {
			g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(second), created)).Should(gomega.Succeed())
			g.Expect(created.Spec.Job.State).Should(gomega.Equal(flinkv1beta1.JobStateSuspended))
		}, behavioral.ConsistentDuration, behavioral.ShortInterval).Should(gomega.Succeed())

		ginkgo.By("finishing the first job")
		setFlinkStatus(client.ObjectKeyFromObject(first), flinkv1beta1.FlinkJobStateFinished, flinkv1beta1.ResourceLifecycleStateStable, flinkv1beta1.JobManagerDeploymentStatusReady)
		behavioral.ExpectWorkloadToFinish(ctx, k8sClient, workloadKey(first))

		ginkgo.By("checking the second job is admitted")
		behavioral.ExpectWorkloadsToBeAdmittedByKeys(ctx, k8sClient, workloadKey(second))
		expectFlinkRunningOnFlavor(client.ObjectKeyFromObject(second), onDemandFlavor.Name)
	})

	ginkgo.It("Should suspend a job when its Workload is deactivated and resume it when reactivated", func() {
		flink := testingflink.MakeFlinkDeployment(jobName, ns.Name).Queue(localQueue.Name).Obj()
		behavioral.MustCreate(ctx, k8sClient, flink)
		key := client.ObjectKeyFromObject(flink)
		wlKey := workloadKey(flink)

		behavioral.ExpectWorkloadsToBeAdmittedByKeys(ctx, k8sClient, wlKey)
		expectFlinkRunningOnFlavor(key, onDemandFlavor.Name)
		setFlinkStatus(key, flinkv1beta1.FlinkJobStateRunning, flinkv1beta1.ResourceLifecycleStateStable, flinkv1beta1.JobManagerDeploymentStatusReady)

		ginkgo.By("deactivating the Workload")
		behavioral.DeactivateWorkload(ctx, k8sClient, wlKey)
		expectFlinkSuspendedAndRestored(key)

		ginkgo.By("simulating the operator tearing the cluster down")
		setFlinkStatus(key, "", flinkv1beta1.ResourceLifecycleStateSuspended, flinkv1beta1.JobManagerDeploymentStatusMissing)

		ginkgo.By("reactivating the Workload")
		wl := &kueue.Workload{}
		gomega.Eventually(func(g gomega.Gomega) {
			g.Expect(k8sClient.Get(ctx, wlKey, wl)).Should(gomega.Succeed())
			wl.Spec.Active = new(true)
			g.Expect(k8sClient.Update(ctx, wl)).Should(gomega.Succeed())
		}, behavioral.Timeout, behavioral.Interval).Should(gomega.Succeed())
		behavioral.ExpectWorkloadsToBeAdmittedByKeys(ctx, k8sClient, wlKey)
		expectFlinkRunningOnFlavor(key, onDemandFlavor.Name)
	})

	ginkgo.It("Should preempt a stateless lower priority job and admit it again after the higher priority job finishes", func() {
		lowPriority := utiltestingapi.MakeWorkloadPriorityClass("low").PriorityValue(100).Obj()
		behavioral.MustCreate(ctx, k8sClient, lowPriority)
		ginkgo.DeferCleanup(func() {
			behavioral.ExpectObjectToBeDeleted(ctx, k8sClient, lowPriority, true)
		})
		highPriority := utiltestingapi.MakeWorkloadPriorityClass("high").PriorityValue(1000).Obj()
		behavioral.MustCreate(ctx, k8sClient, highPriority)
		ginkgo.DeferCleanup(func() {
			behavioral.ExpectObjectToBeDeleted(ctx, k8sClient, highPriority, true)
		})

		ginkgo.By("creating and admitting a stateless low priority job")
		low := testingflink.MakeFlinkDeployment("low", ns.Name).
			Queue(localQueue.Name).
			Label(constants.WorkloadPriorityClassLabel, lowPriority.Name).
			UpgradeMode(flinkv1beta1.UpgradeModeStateless).
			Obj()
		behavioral.MustCreate(ctx, k8sClient, low)
		lowKey := client.ObjectKeyFromObject(low)
		behavioral.ExpectWorkloadsToBeAdmittedByKeys(ctx, k8sClient, workloadKey(low))
		expectFlinkRunningOnFlavor(lowKey, onDemandFlavor.Name)
		setFlinkStatus(lowKey, flinkv1beta1.FlinkJobStateRunning, flinkv1beta1.ResourceLifecycleStateStable, flinkv1beta1.JobManagerDeploymentStatusReady)

		ginkgo.By("creating a higher priority job")
		high := testingflink.MakeFlinkDeployment("high", ns.Name).
			Queue(localQueue.Name).
			Label(constants.WorkloadPriorityClassLabel, highPriority.Name).
			Obj()
		behavioral.MustCreate(ctx, k8sClient, high)

		ginkgo.By("checking the low priority job is preempted and suspended")
		behavioral.ExpectWorkloadsToBePreemptedByKeys(ctx, k8sClient, workloadKey(low))
		expectFlinkSuspendedAndRestored(lowKey)

		ginkgo.By("simulating the operator deleting the JobManager for stateless suspend")
		setFlinkStatus(lowKey, flinkv1beta1.FlinkJobState(""), flinkv1beta1.ResourceLifecycleStateSuspended, flinkv1beta1.JobManagerDeploymentStatusMissing)

		ginkgo.By("checking the high priority job is admitted")
		behavioral.ExpectWorkloadsToBeAdmittedByKeys(ctx, k8sClient, workloadKey(high))
		expectFlinkRunningOnFlavor(client.ObjectKeyFromObject(high), onDemandFlavor.Name)
		behavioral.ExpectWorkloadsToBePendingByKeys(ctx, k8sClient, workloadKey(low))

		ginkgo.By("finishing the high priority job")
		setFlinkStatus(client.ObjectKeyFromObject(high), flinkv1beta1.FlinkJobStateFinished, flinkv1beta1.ResourceLifecycleStateStable, flinkv1beta1.JobManagerDeploymentStatusReady)
		behavioral.ExpectWorkloadToFinish(ctx, k8sClient, workloadKey(high))

		ginkgo.By("checking the low priority job is admitted again")
		behavioral.ExpectWorkloadsToBeAdmittedByKeys(ctx, k8sClient, workloadKey(low))
		expectFlinkRunningOnFlavor(lowKey, onDemandFlavor.Name)
	})

	ginkgo.It("Should preempt a savepoint lower priority job and admit it again after the higher priority job finishes", func() {
		lowPriority := utiltestingapi.MakeWorkloadPriorityClass("low").PriorityValue(100).Obj()
		behavioral.MustCreate(ctx, k8sClient, lowPriority)
		ginkgo.DeferCleanup(func() {
			behavioral.ExpectObjectToBeDeleted(ctx, k8sClient, lowPriority, true)
		})
		highPriority := utiltestingapi.MakeWorkloadPriorityClass("high").PriorityValue(1000).Obj()
		behavioral.MustCreate(ctx, k8sClient, highPriority)
		ginkgo.DeferCleanup(func() {
			behavioral.ExpectObjectToBeDeleted(ctx, k8sClient, highPriority, true)
		})

		ginkgo.By("creating and admitting a savepoint low priority job")
		low := testingflink.MakeFlinkDeployment("low", ns.Name).
			Queue(localQueue.Name).
			Label(constants.WorkloadPriorityClassLabel, lowPriority.Name).
			UpgradeMode(flinkv1beta1.UpgradeModeSavepoint).
			Obj()
		behavioral.MustCreate(ctx, k8sClient, low)
		lowKey := client.ObjectKeyFromObject(low)
		behavioral.ExpectWorkloadsToBeAdmittedByKeys(ctx, k8sClient, workloadKey(low))
		expectFlinkRunningOnFlavor(lowKey, onDemandFlavor.Name)
		setFlinkStatus(lowKey, flinkv1beta1.FlinkJobStateRunning, flinkv1beta1.ResourceLifecycleStateStable, flinkv1beta1.JobManagerDeploymentStatusReady)

		ginkgo.By("creating a higher priority job")
		high := testingflink.MakeFlinkDeployment("high", ns.Name).
			Queue(localQueue.Name).
			Label(constants.WorkloadPriorityClassLabel, highPriority.Name).
			Obj()
		behavioral.MustCreate(ctx, k8sClient, high)

		ginkgo.By("checking the low priority job is preempted and suspended")
		behavioral.ExpectWorkloadsToBePreemptedByKeys(ctx, k8sClient, workloadKey(low))
		expectFlinkSuspendedAndRestored(lowKey)

		ginkgo.By("simulating the operator keeping the JobManager until shutdown TTL for savepoint suspend")
		setFlinkStatus(lowKey, flinkv1beta1.FlinkJobStateFinished, flinkv1beta1.ResourceLifecycleStateSuspended, flinkv1beta1.JobManagerDeploymentStatusReady)

		ginkgo.By("checking the high priority job is admitted")
		behavioral.ExpectWorkloadsToBeAdmittedByKeys(ctx, k8sClient, workloadKey(high))
		expectFlinkRunningOnFlavor(client.ObjectKeyFromObject(high), onDemandFlavor.Name)
		behavioral.ExpectWorkloadsToBePendingByKeys(ctx, k8sClient, workloadKey(low))

		ginkgo.By("finishing the high priority job")
		setFlinkStatus(client.ObjectKeyFromObject(high), flinkv1beta1.FlinkJobStateFinished, flinkv1beta1.ResourceLifecycleStateStable, flinkv1beta1.JobManagerDeploymentStatusReady)
		behavioral.ExpectWorkloadToFinish(ctx, k8sClient, workloadKey(high))

		ginkgo.By("checking the low priority job is admitted again")
		behavioral.ExpectWorkloadsToBeAdmittedByKeys(ctx, k8sClient, workloadKey(low))
		expectFlinkRunningOnFlavor(lowKey, onDemandFlavor.Name)
	})
})
