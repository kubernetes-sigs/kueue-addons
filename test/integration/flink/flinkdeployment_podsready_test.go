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
	"time"

	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	flinkv1beta1 "sigs.k8s.io/kueue-addons/integrations/flink/apis/v1beta1"
	"sigs.k8s.io/kueue-addons/integrations/flink/pkg/testingflink"
	configapi "sigs.k8s.io/kueue/apis/config/v1beta2"
	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta2"
	schdcache "sigs.k8s.io/kueue/pkg/cache/scheduler"
	"sigs.k8s.io/kueue/pkg/controller/jobframework"
	utiltestingapi "sigs.k8s.io/kueue/pkg/util/testing/v1beta2"
	"sigs.k8s.io/kueue/test/util/behavioral"
	"sigs.k8s.io/kueue/test/util/behavioral/integration"
)

var _ = ginkgo.Describe("FlinkDeployment controller when waitForPodsReady enabled", ginkgo.Label("job:flinkdeployment", "area:jobs"), ginkgo.Ordered, ginkgo.ContinueOnFailure, func() {
	const taskManagers = 2

	var (
		ns            *corev1.Namespace
		defaultFlavor = utiltestingapi.MakeResourceFlavor("default").NodeLabel(instanceKey, "default").Obj()
	)

	ginkgo.BeforeAll(func() {
		fwk.StartManager(ctx, cfg, managerSetup(
			jobframework.WithWaitForPodsReady(&configapi.WaitForPodsReady{UnscheduledTimeout: &metav1.Duration{Duration: time.Minute}}),
			jobframework.WithCache(schdcache.New(k8sClient)),
		))
		behavioral.MustCreate(ctx, k8sClient, defaultFlavor)
	})

	ginkgo.AfterAll(func() {
		behavioral.ExpectObjectToBeDeleted(ctx, k8sClient, defaultFlavor, true)
		fwk.StopManager(ctx)
	})

	ginkgo.BeforeEach(func() {
		ns = behavioral.CreateNamespaceFromPrefixWithLog(ctx, k8sClient, "flink-")
	})

	ginkgo.AfterEach(func() {
		gomega.Expect(behavioral.DeleteNamespace(ctx, k8sClient, ns)).To(gomega.Succeed())
	})

	// startJob admits a job with two TaskManagers and reports it RUNNING, as
	// Flink does while the TaskManagers are still to be scheduled.
	startJob := func() (client.ObjectKey, client.ObjectKey) {
		ginkgo.GinkgoHelper()
		flink := testingflink.MakeFlinkDeployment(jobName, ns.Name).Queue("local-queue").TaskManagerReplicas(taskManagers).Obj()
		behavioral.MustCreate(ctx, k8sClient, flink)
		key := client.ObjectKeyFromObject(flink)
		wlKey := workloadKey(flink)

		createdWorkload := &kueue.Workload{}
		gomega.Eventually(func(g gomega.Gomega) {
			g.Expect(k8sClient.Get(ctx, wlKey, createdWorkload)).Should(gomega.Succeed())
		}, behavioral.Timeout, behavioral.Interval).Should(gomega.Succeed())

		assignment := func(name string, count int32) kueue.PodSetAssignment {
			return kueue.PodSetAssignment{
				Name:    kueue.NewPodSetReference(name),
				Flavors: map[corev1.ResourceName]kueue.ResourceFlavorReference{corev1.ResourceCPU: "default"},
				Count:   &count,
			}
		}
		integration.SetQuotaReservation(ctx, k8sClient, wlKey,
			utiltestingapi.MakeAdmission("cq").PodSets(assignment("jobmanager", 1), assignment("taskmanager", taskManagers)).Obj())
		integration.SyncAdmittedConditionForWorkloads(ctx, k8sClient, createdWorkload)
		expectFlinkRunningOnFlavor(key, defaultFlavor.Name)

		setFlinkStatus(key, flinkv1beta1.FlinkJobStateRunning, flinkv1beta1.ResourceLifecycleStateStable, flinkv1beta1.JobManagerDeploymentStatusReady)
		return key, wlKey
	}

	expectPodsReady := func(wlKey client.ObjectKey, status metav1.ConditionStatus, reason string) {
		ginkgo.GinkgoHelper()
		wl := &kueue.Workload{}
		gomega.Eventually(func(g gomega.Gomega) {
			g.Expect(k8sClient.Get(ctx, wlKey, wl)).Should(gomega.Succeed())
			cond := apimeta.FindStatusCondition(wl.Status.Conditions, kueue.WorkloadPodsReady)
			g.Expect(cond).ShouldNot(gomega.BeNil())
			g.Expect(cond.Status).Should(gomega.Equal(status))
			g.Expect(cond.Reason).Should(gomega.Equal(reason))
		}, behavioral.Timeout, behavioral.Interval).Should(gomega.Succeed())
	}

	createTaskManagerPod := func(name string) *corev1.Pod {
		ginkgo.GinkgoHelper()
		pod := &corev1.Pod{
			Name:      name,
			Namespace: ns.Name,
			Labels: map[string]string{
				"app":       jobName,
				"type":      "flink-native-kubernetes",
				"component": "taskmanager",
			},
			Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "flink-main-container", Image: "flink"}}},
		}
		behavioral.MustCreate(ctx, k8sClient, pod)
		setTaskManagerPodStatus(client.ObjectKeyFromObject(pod), corev1.PodPending, corev1.PodCondition{
			Type:   corev1.PodScheduled,
			Status: corev1.ConditionFalse,
			Reason: corev1.PodReasonUnschedulable,
		})
		return pod
	}

	ginkgo.It("Should not report PodsReady for a RUNNING job while a TaskManager is unschedulable", func() {
		_, wlKey := startJob()

		ginkgo.By("checking PodsReady stays false while no TaskManager pod exists")
		expectPodsReady(wlKey, metav1.ConditionFalse, kueue.WorkloadWaitForStart)

		ginkgo.By("creating one ready and one unschedulable TaskManager pod")
		ready := createTaskManagerPod("tm-1")
		pending := createTaskManagerPod("tm-2")
		setTaskManagerPodStatus(client.ObjectKeyFromObject(ready), corev1.PodRunning, corev1.PodCondition{Type: corev1.PodReady, Status: corev1.ConditionTrue})
		gomega.Consistently(func(g gomega.Gomega) {
			wl := &kueue.Workload{}
			g.Expect(k8sClient.Get(ctx, wlKey, wl)).Should(gomega.Succeed())
			g.Expect(apimeta.IsStatusConditionTrue(wl.Status.Conditions, kueue.WorkloadPodsReady)).Should(gomega.BeFalse())
		}, behavioral.ConsistentDuration, behavioral.ShortInterval).Should(gomega.Succeed())

		ginkgo.By("checking PodsReady turns true once the pending TaskManager is ready")
		setTaskManagerPodStatus(client.ObjectKeyFromObject(pending), corev1.PodRunning, corev1.PodCondition{Type: corev1.PodReady, Status: corev1.ConditionTrue})
		expectPodsReady(wlKey, metav1.ConditionTrue, kueue.WorkloadStarted)
	})

	ginkgo.It("Should ignore the pods of another job and the JobManager", func() {
		_, wlKey := startJob()

		for _, labels := range []map[string]string{
			{"app": "other-job", "type": "flink-native-kubernetes", "component": "taskmanager"},
			{"app": jobName, "type": "flink-native-kubernetes", "component": "jobmanager"},
		} {
			pod := &corev1.Pod{
				GenerateName: "other-", Namespace: ns.Name, Labels: labels,
				Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "flink-main-container", Image: "flink"}}},
			}
			behavioral.MustCreate(ctx, k8sClient, pod)
			setTaskManagerPodStatus(client.ObjectKeyFromObject(pod), corev1.PodRunning, corev1.PodCondition{Type: corev1.PodReady, Status: corev1.ConditionTrue})
		}

		gomega.Consistently(func(g gomega.Gomega) {
			wl := &kueue.Workload{}
			g.Expect(k8sClient.Get(ctx, wlKey, wl)).Should(gomega.Succeed())
			g.Expect(apimeta.IsStatusConditionTrue(wl.Status.Conditions, kueue.WorkloadPodsReady)).Should(gomega.BeFalse())
		}, behavioral.ConsistentDuration, behavioral.ShortInterval).Should(gomega.Succeed())
	})
})

func setTaskManagerPodStatus(key client.ObjectKey, phase corev1.PodPhase, condition corev1.PodCondition) {
	ginkgo.GinkgoHelper()
	pod := &corev1.Pod{}
	gomega.Eventually(func(g gomega.Gomega) {
		g.Expect(k8sClient.Get(ctx, key, pod)).Should(gomega.Succeed())
		pod.Status.Phase = phase
		pod.Status.Conditions = []corev1.PodCondition{condition}
		g.Expect(k8sClient.Status().Update(ctx, pod)).Should(gomega.Succeed())
	}, behavioral.Timeout, behavioral.Interval).Should(gomega.Succeed())
}
