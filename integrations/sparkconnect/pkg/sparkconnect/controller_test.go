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
	"encoding/json"
	"strings"
	"testing"

	spark "github.com/kubeflow/spark-operator/v2/api/v1alpha1"
	admissionv1 "k8s.io/api/admission/v1"
	corev1 "k8s.io/api/core/v1"
	schedulingv1 "k8s.io/api/scheduling/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/events"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta2"
	"sigs.k8s.io/kueue/pkg/controller/core/indexer"
	"sigs.k8s.io/kueue/pkg/controller/jobframework"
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
	addServerGate(connect)
	return connect, server
}

func newTestClient(t *testing.T, objects ...client.Object) client.Client {
	t.Helper()
	scheme := runtime.NewScheme()
	for _, add := range []func(*runtime.Scheme) error{corev1.AddToScheme, schedulingv1.AddToScheme, spark.AddToScheme, kueue.AddToScheme} {
		if err := add(scheme); err != nil {
			t.Fatal(err)
		}
	}
	return fake.NewClientBuilder().
		WithScheme(scheme).
		WithStatusSubresource(&kueue.Workload{}).
		WithIndex(&kueue.Workload{}, jobframework.OwnerReferenceIndexKey(sparkConnectGVK), indexer.WorkloadOwnerIndexFunc(sparkConnectGVK)).
		WithObjects(&corev1.Namespace{Name: "ns"}).
		WithObjects(objects...).
		Build()
}

func TestReconcileInitialAdmission(t *testing.T) {
	ctx := t.Context()
	connect, server := sparkConnectWithServer()
	flavor := &kueue.ResourceFlavor{
		Name: "server-pool",
		Spec: kueue.ResourceFlavorSpec{NodeLabels: map[string]string{"pool": "server"}},
	}
	c := newTestClient(t, connect, server, flavor)
	r := NewReconciler(c, c, events.NewFakeRecorder(32))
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
	checkGates(1)
	reconcile()
	checkGates(1)
	if server.Spec.SchedulingGates[0].Name != "other.example.org/gate" || server.Spec.NodeSelector["pool"] != "server" {
		t.Fatalf("expected original gate and assigned node selector: %+v", server.Spec)
	}
}

func TestReconcilePreemptionWaitsForOldExecutors(t *testing.T) {
	ctx := t.Context()
	connect, server := sparkConnectWithServer()
	// The ServiceAccount admission plugin generates a new volume name for each Pod.
	server.Spec.Containers[0].VolumeMounts = []corev1.VolumeMount{{Name: "kube-api-access-abcde", MountPath: "/var/run/secrets/kubernetes.io/serviceaccount"}}
	replacement := server.DeepCopy()
	replacement.UID = "replacement-server"
	replacement.Spec.Containers[0].VolumeMounts[0].Name = "kube-api-access-fghij"
	wl, err := jobframework.ConstructWorkload(ctx, newTestClient(t), &sparkConnectJob{SparkConnect: *connect, server: server}, nil, nil)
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
		r := NewReconciler(c, c, events.NewFakeRecorder(32))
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

	// Once the old reservation is released, reconcile the new Pod template.
	reconcile()
	checkQuota(false)
	if got := wl.Spec.PodSets[0].Template.Spec.Containers[0].VolumeMounts[0].Name; got != "kube-api-access-fghij" {
		t.Fatalf("replacement server template was not refreshed: %q", got)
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

func TestExecutorPodSetRejectsDynamicAllocation(t *testing.T) {
	connect, _ := sparkConnectWithServer()
	connect.Spec.SparkConf["spark.dynamicAllocation.enabled"] = "true"
	if _, err := executorPodSetFor(connect); err == nil {
		t.Fatal("created a Workload for a dynamically sized SparkConnect")
	}
}

func TestTopologyAssignmentFailsBeforeUngating(t *testing.T) {
	ctx := t.Context()
	connect, server := sparkConnectWithServer()
	c := newTestClient(t, connect, server)
	r := NewReconciler(c, c, events.NewFakeRecorder(32))
	req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(connect)}
	if _, err := r.Reconcile(ctx, req); err != nil {
		t.Fatal(err)
	}
	var wl kueue.Workload
	key := client.ObjectKey{Namespace: connect.Namespace, Name: workloadName(connect)}
	if err := c.Get(ctx, key, &wl); err != nil {
		t.Fatal(err)
	}
	wl.Status.Admission = &kueue.Admission{ClusterQueue: "cq", PodSetAssignments: []kueue.PodSetAssignment{
		{Name: serverPodSet}, {Name: executorPodSet, TopologyAssignment: &kueue.TopologyAssignment{}},
	}}
	for _, typ := range []string{kueue.WorkloadQuotaReserved, kueue.WorkloadAdmitted} {
		apimeta.SetStatusCondition(&wl.Status.Conditions, metav1.Condition{Type: typ, Status: metav1.ConditionTrue, Reason: "Test"})
	}
	if err := c.Status().Update(ctx, &wl); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Reconcile(ctx, req); err != nil {
		t.Fatal(err)
	}
	if err := c.Get(ctx, key, &wl); err != nil {
		t.Fatal(err)
	}
	cond := apimeta.FindStatusCondition(wl.Status.Conditions, kueue.WorkloadFinished)
	if cond == nil || cond.Status != metav1.ConditionTrue || cond.Reason != jobframework.FailedToStartFinishedReason || !strings.Contains(cond.Message, "topology assignments") {
		t.Fatalf("missing explicit topology failure: %+v", cond)
	}
	if err := c.Get(ctx, client.ObjectKeyFromObject(server), server); err != nil {
		t.Fatal(err)
	}
	if !hasGate(server, admissionGate) {
		t.Fatal("server started with an unsupported topology assignment")
	}
}

func TestExistingUngatedServiceIsNotStopped(t *testing.T) {
	ctx := t.Context()
	connect, server := sparkConnectWithServer()
	connect.Spec.Server.Template = nil
	server.Spec.SchedulingGates = nil
	c := newTestClient(t, connect, server)
	r := NewReconciler(c, c, events.NewFakeRecorder(32))
	if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(connect)}); err != nil {
		t.Fatal(err)
	}
	if err := c.Get(ctx, client.ObjectKeyFromObject(server), server); err != nil {
		t.Fatal(err)
	}
}

func rawConnect(t *testing.T, obj *spark.SparkConnect) runtime.RawExtension {
	t.Helper()
	data, err := json.Marshal(obj)
	if err != nil {
		t.Fatal(err)
	}
	return runtime.RawExtension{Raw: data}
}

func TestAddingPriorityAfterReservation(t *testing.T) {
	connect, server := sparkConnectWithServer()
	wl, err := jobframework.ConstructWorkload(t.Context(), newTestClient(t), &sparkConnectJob{SparkConnect: *connect, server: server}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	apimeta.SetStatusCondition(&wl.Status.Conditions, metav1.Condition{Type: kueue.WorkloadQuotaReserved, Status: metav1.ConditionTrue, Reason: "Test"})
	updated := connect.DeepCopy()
	updated.Labels["kueue.x-k8s.io/priority-class"] = "urgent"
	w := serverWebhook{reader: newTestClient(t, wl)}
	resp := w.Handle(t.Context(), admission.Request{Operation: admissionv1.Update, OldObject: rawConnect(t, connect), Object: rawConnect(t, updated)})
	if resp.Allowed || resp.Result == nil || !strings.Contains(resp.Result.Message, "priority-class") {
		t.Fatalf("expected rejection of a new priority class after reservation, got %+v", resp)
	}
}

func TestExistingUngatedServiceWebhooks(t *testing.T) {
	connect, server := sparkConnectWithServer()
	connect.Spec.Server.Template = nil
	server.Spec.SchedulingGates = nil
	c := newTestClient(t, connect, server)
	t.Run("metadata update", func(t *testing.T) {
		updated := connect.DeepCopy()
		updated.Annotations = map[string]string{"example.com/note": "legacy"}
		resp := (serverWebhook{reader: c}).Handle(t.Context(), admission.Request{
			Operation: admissionv1.Update, OldObject: rawConnect(t, connect), Object: rawConnect(t, updated),
		})
		if !resp.Allowed || len(resp.Patches) != 0 {
			t.Fatalf("expected unchanged update, got %+v", resp)
		}
	})
	t.Run("replacement executor", func(t *testing.T) {
		pod := executorFor(connect, server.UID, "replacement")
		pod.Spec.SchedulingGates = nil
		pod.Labels["kueue.x-k8s.io/queue-name"] = "local"
		w := executorWebhook{reader: c, client: c}
		if err := w.placeExecutor(t.Context(), connect.Namespace, connect.Name, pod); err != nil {
			t.Fatal(err)
		}
		if hasGate(pod, executorAdmissionGate) {
			t.Fatal("gated an executor for an unmanaged server")
		}
	})
}

func TestUnsupportedSparkConf(t *testing.T) {
	for _, key := range []string{
		"spark.executor.resource.gpu.amount",
		"spark.executor.resource.fpga.discoveryScript",
		"spark.executor.resource.gpu.discoveryScript",
		"spark.kubernetes.node.selector.region",
		"spark.kubernetes.executor.node.selector.pool",
		"spark.kubernetes.executor.podTemplateFile",
	} {
		t.Run(key, func(t *testing.T) {
			connect, _ := sparkConnectWithServer()
			connect.Spec.SparkConf[key] = "1"
			if _, err := executorPodSetFor(connect); err == nil || !strings.Contains(err.Error(), key) {
				t.Fatalf("expected error identifying %q, got %v", key, err)
			}
		})
	}
}

func TestStructuredExecutorGPU(t *testing.T) {
	connect, _ := sparkConnectWithServer()
	connect.Spec.Executor.GPU = &spark.GPUSpec{Name: "nvidia.com/gpu", Quantity: 2}
	connect.Spec.SparkConf["spark.executor.resource.gpu.discoveryScript"] = "/opt/spark/gpu.sh"
	ps, err := executorPodSetFor(connect)
	if err != nil {
		t.Fatal(err)
	}
	gpu := ps.Template.Spec.Containers[0].Resources.Requests["nvidia.com/gpu"]
	if gpu.Value() != 2 || ps.Count != 2 {
		t.Fatalf("expected two GPUs for each of two executors, got %s x %d", gpu.String(), ps.Count)
	}
	connect.Spec.SparkConf["spark.executor.resource.gpu.amount"] = "8"
	if _, err := executorPodSetFor(connect); err == nil {
		t.Fatal("expected the GPU quantity override to be rejected")
	}
}
