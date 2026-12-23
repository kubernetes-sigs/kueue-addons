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
	"strings"
	"testing"

	spark "github.com/kubeflow/spark-operator/v2/api/v1alpha1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta2"
	"sigs.k8s.io/kueue/pkg/workload"
)

func sparkConnectWithServer() (*spark.SparkConnect, *corev1.Pod) {
	connect := &spark.SparkConnect{
		Name: "sample", Namespace: "ns", UID: "connect-id", Labels: map[string]string{"kueue.x-k8s.io/queue-name": "local"},
		Spec: spark.SparkConnectSpec{
			Image:     new("apache/spark:4.1.3"),
			SparkConf: map[string]string{"spark.executor.memoryOverhead": "384m"},
			Executor: spark.ExecutorSpec{
				Instances: new(int32(2)),
				SparkPodSpec: spark.SparkPodSpec{
					CoreRequest: new(resource.MustParse("200m")),
					Memory:      new("512m"),
				},
			},
		},
	}
	server := &corev1.Pod{
		Name: "sample-server", Namespace: "ns", UID: "server-id",
		OwnerReferences: []metav1.OwnerReference{*metav1.NewControllerRef(connect, sparkConnectGVK)},
		Spec: corev1.PodSpec{
			SchedulingGates: []corev1.PodSchedulingGate{{Name: admissionGate}, {Name: "other.example.org/gate"}},
			Containers: []corev1.Container{{
				Name: "spark-kubernetes-driver", Image: "apache/spark:4.1.3",
				Resources: corev1.ResourceRequirements{Requests: corev1.ResourceList{
					corev1.ResourceCPU: resource.MustParse("250m"), corev1.ResourceMemory: resource.MustParse("1200Mi"),
				}},
			}},
		},
	}
	return connect, server
}

func newTestClient(t *testing.T, objects ...client.Object) client.Client {
	t.Helper()
	scheme := runtime.NewScheme()
	for _, add := range []func(*runtime.Scheme) error{corev1.AddToScheme, spark.AddToScheme, kueue.AddToScheme} {
		if err := add(scheme); err != nil {
			t.Fatal(err)
		}
	}
	return fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(&kueue.Workload{}).WithObjects(objects...).Build()
}

func TestReconcileInitialAdmission(t *testing.T) {
	ctx := t.Context()
	connect, server := sparkConnectWithServer()
	flavor := &kueue.ResourceFlavor{
		Name: "server-pool",
		Spec: kueue.ResourceFlavorSpec{NodeLabels: map[string]string{"pool": "server"}},
	}
	c := newTestClient(t, connect, server, flavor)
	r := Reconciler{Client: c, APIReader: c}
	req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(connect)}
	reconcile := func() {
		t.Helper()
		if _, err := r.Reconcile(ctx, req); err != nil {
			t.Fatal(err)
		}
	}
	checkGates := func(want int) {
		t.Helper()
		if err := c.Get(ctx, client.ObjectKeyFromObject(server), server); err != nil {
			t.Fatal(err)
		}
		if got := len(server.Spec.SchedulingGates); got != want {
			t.Fatalf("got %d scheduling gates, want %d: %v", got, want, server.Spec.SchedulingGates)
		}
	}
	reconcile()
	var wl kueue.Workload
	if err := c.Get(ctx, client.ObjectKey{Namespace: connect.Namespace, Name: workloadName(connect)}, &wl); err != nil {
		t.Fatal(err)
	}
	sets := wl.Spec.PodSets
	if !metav1.IsControlledBy(&wl, connect) || wl.Spec.QueueName != "local" || len(sets) != 2 {
		t.Fatalf("unexpected Workload: %+v", wl)
	}
	if sets[0].Name != serverPodSet || sets[0].Count != 1 || sets[1].Name != executorPodSet || sets[1].Count != 2 {
		t.Fatalf("unexpected PodSets: %+v", sets)
	}
	requests := sets[1].Template.Spec.Containers[0].Resources.Requests
	if !requests.Cpu().Equal(resource.MustParse("200m")) || !requests.Memory().Equal(resource.MustParse("896Mi")) {
		t.Fatalf("unexpected executor resource requests: %v", requests)
	}
	reconcile()
	checkGates(2)

	wl.Status.Admission = &kueue.Admission{PodSetAssignments: []kueue.PodSetAssignment{
		{Name: serverPodSet, Flavors: map[corev1.ResourceName]kueue.ResourceFlavorReference{corev1.ResourceCPU: "server-pool"}},
		{Name: executorPodSet},
	}}
	for _, condition := range []string{kueue.WorkloadQuotaReserved, kueue.WorkloadAdmitted} {
		apimeta.SetStatusCondition(&wl.Status.Conditions, metav1.Condition{Type: condition, Status: metav1.ConditionTrue, Reason: "Test"})
	}
	if err := c.Status().Update(ctx, &wl); err != nil {
		t.Fatal(err)
	}
	reconcile()
	checkGates(2)

	reconcile()
	checkGates(1)
	if server.Spec.SchedulingGates[0].Name != "other.example.org/gate" || server.Spec.NodeSelector["pool"] != "server" {
		t.Fatalf("expected original gate and assigned node selector: %+v", server.Spec)
	}
}

func TestReconcilePreemptionWaitsForOldExecutors(t *testing.T) {
	ctx := t.Context()
	connect, server := sparkConnectWithServer()
	replacement := server.DeepCopy()
	replacement.UID = "replacement-server"
	wl, err := NewWorkload(connect, server)
	if err != nil {
		t.Fatal(err)
	}
	wl.Annotations = map[string]string{admittedServerUIDAnnotation: string(server.UID)}
	wl.Status.Admission = &kueue.Admission{ClusterQueue: "queue", PodSetAssignments: []kueue.PodSetAssignment{
		{Name: serverPodSet}, {Name: executorPodSet},
	}}
	for _, condition := range []metav1.Condition{
		{Type: kueue.WorkloadQuotaReserved, Status: metav1.ConditionTrue, Reason: "Test"},
		{Type: kueue.WorkloadAdmitted, Status: metav1.ConditionTrue, Reason: "Test"},
		{Type: kueue.WorkloadEvicted, Status: metav1.ConditionTrue, Reason: kueue.WorkloadEvictedByPreemption},
	} {
		apimeta.SetStatusCondition(&wl.Status.Conditions, condition)
	}
	server.Spec.SchedulingGates = nil
	oldExecutor := executorFor(connect, server.UID, "old-executor")
	oldExecutor.Spec.SchedulingGates = nil
	c := newTestClient(t, connect, server, wl, oldExecutor)
	webhook := executorWebhook{reader: c, client: c}
	if err := webhook.placeExecutor(ctx, connect.Namespace, connect.Name, executorFor(connect, server.UID, "evicted-executor")); err == nil || !strings.Contains(err.Error(), "no active admission") {
		t.Fatalf("expected an executor creation for the evicted Workload to be rejected, got %v", err)
	}
	req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(connect)}
	reconcile := func() {
		t.Helper()
		r := Reconciler{Client: c, APIReader: c}
		if _, err := r.Reconcile(ctx, req); err != nil {
			t.Fatal(err)
		}
	}
	checkQuota := func(want bool) {
		t.Helper()
		if err := c.Get(ctx, client.ObjectKeyFromObject(wl), wl); err != nil {
			t.Fatal(err)
		}
		if got := workload.HasQuotaReservation(wl); got != want {
			t.Fatalf("Workload has quota %t, want %t", got, want)
		}
	}
	reconcile()
	var liveServer corev1.Pod
	if err := c.Get(ctx, client.ObjectKeyFromObject(server), &liveServer); !apierrors.IsNotFound(err) {
		t.Fatalf("expected the old Server to be deleted, got %v", err)
	}
	checkQuota(true)
	if err := c.Create(ctx, replacement); err != nil {
		t.Fatal(err)
	}
	reconcile()
	checkQuota(true)
	if err := c.Delete(ctx, oldExecutor); err != nil {
		t.Fatal(err)
	}
	reconcile()
	checkQuota(false)
	if !apimeta.IsStatusConditionTrue(wl.Status.Conditions, kueue.WorkloadRequeued) {
		t.Fatal("expected the Workload to requeue after preemption")
	}
	if err := c.Get(ctx, client.ObjectKeyFromObject(replacement), replacement); err != nil {
		t.Fatal(err)
	}
	if !hasGate(replacement, admissionGate) {
		t.Fatal("replacement Server started before a fresh admission")
	}

	apimeta.SetStatusCondition(&wl.Status.Conditions, metav1.Condition{Type: kueue.WorkloadEvicted, Status: metav1.ConditionFalse, Reason: "Test"})
	for _, condition := range []string{kueue.WorkloadAdmitted, kueue.WorkloadQuotaReserved} {
		apimeta.SetStatusCondition(&wl.Status.Conditions, metav1.Condition{Type: condition, Status: metav1.ConditionTrue, Reason: "Test"})
	}
	wl.Status.Admission = &kueue.Admission{ClusterQueue: "queue", PodSetAssignments: []kueue.PodSetAssignment{
		{Name: serverPodSet}, {Name: executorPodSet},
	}}
	if err := c.Status().Update(ctx, wl); err != nil {
		t.Fatal(err)
	}
	reconcile()
	reconcile()
	newExecutor := executorFor(connect, replacement.UID, "new-executor")
	newExecutor.Spec.SchedulingGates = nil
	if err := webhook.placeExecutor(ctx, connect.Namespace, connect.Name, newExecutor); err != nil {
		t.Fatal(err)
	}
	if !hasGate(newExecutor, executorAdmissionGate) {
		t.Fatal("the webhook must gate a new executor until the controller releases it")
	}
	lateExecutor := executorFor(connect, server.UID, "late-executor")
	for _, pod := range []*corev1.Pod{newExecutor, lateExecutor} {
		if err := c.Create(ctx, pod); err != nil {
			t.Fatal(err)
		}
	}
	reconcile()
	for _, tc := range []struct {
		pod      *corev1.Pod
		wantGate bool
	}{{newExecutor, false}, {lateExecutor, true}} {
		if err := c.Get(ctx, client.ObjectKeyFromObject(tc.pod), tc.pod); err != nil {
			t.Fatal(err)
		}
		if got := hasGate(tc.pod, executorAdmissionGate); got != tc.wantGate {
			t.Fatalf("executor %s has scheduling gate %t, want %t", tc.pod.Name, got, tc.wantGate)
		}
	}
}

func executorFor(connect *spark.SparkConnect, serverUID types.UID, name string) *corev1.Pod {
	return &corev1.Pod{
		Name:      name,
		Namespace: connect.Namespace,
		Labels:    map[string]string{connectNameLabel: connect.Name, sparkRoleLabel: "executor"},
		OwnerReferences: []metav1.OwnerReference{{
			APIVersion: "v1", Kind: "Pod", Name: connect.Name + "-server", UID: serverUID, Controller: new(true),
		}},
		Spec: corev1.PodSpec{SchedulingGates: []corev1.PodSchedulingGate{{Name: executorAdmissionGate}}},
	}
}

func TestNewWorkloadRejectsDynamicAllocation(t *testing.T) {
	connect, server := sparkConnectWithServer()
	connect.Spec.SparkConf["spark.dynamicAllocation.enabled"] = "true"
	if _, err := NewWorkload(connect, server); err == nil {
		t.Fatal("created a Workload for a dynamically sized SparkConnect")
	}
}
