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
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"strings"
	"testing"
	"time"

	spark "github.com/kubeflow/spark-operator/v2/api/v1alpha1"
	"github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	yamlutil "k8s.io/apimachinery/pkg/util/yaml"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/config"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"
	"sigs.k8s.io/controller-runtime/pkg/webhook"
	"sigs.k8s.io/yaml"

	addon "sigs.k8s.io/kueue-addons/integrations/sparkconnect/pkg/sparkconnect"
	configapi "sigs.k8s.io/kueue/apis/config/v1beta2"
	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta2"
	"sigs.k8s.io/kueue/pkg/controller/jobframework"
	"sigs.k8s.io/kueue/pkg/workload"
)

const integrationDir = "../../../integrations/sparkconnect/"

// Use the shipped Role and binding for the manager. Only the test driver
// uses envtest's admin client to create Pods and update Workload status.
func installRBAC(t *testing.T, c client.Client) {
	t.Helper()
	g := gomega.NewWithT(t)
	for _, file := range []string{"role.yaml", "role_binding.yaml"} {
		data, err := os.ReadFile(integrationDir + "config/rbac/" + file)
		g.Expect(err).NotTo(gomega.HaveOccurred())
		decoder := yamlutil.NewYAMLOrJSONDecoder(bytes.NewReader(data), 4096)
		for {
			var obj unstructured.Unstructured
			err := decoder.Decode(&obj)
			if errors.Is(err, io.EOF) {
				break
			}
			g.Expect(err).NotTo(gomega.HaveOccurred())
			if obj.GetNamespace() == "" && obj.GetName() == "kueue-sparkconnect" {
				g.Expect(c.Create(t.Context(), &obj)).To(gomega.Succeed())
			}
		}
	}
}

func startManager(t *testing.T) client.Client {
	t.Helper()
	g := gomega.NewWithT(t)
	ctrl.SetLogger(zap.New(zap.UseDevMode(true)))
	scheme := runtime.NewScheme()
	g.Expect(clientgoscheme.AddToScheme(scheme)).To(gomega.Succeed())
	g.Expect(spark.AddToScheme(scheme)).To(gomega.Succeed())
	g.Expect(kueue.AddToScheme(scheme)).To(gomega.Succeed())
	env := &envtest.Environment{
		CRDDirectoryPaths:     []string{"../../../config/components/crd/_output"},
		ErrorIfCRDPathMissing: true,
		WebhookInstallOptions: envtest.WebhookInstallOptions{Paths: []string{integrationDir + "config/webhook/manifests.yaml"}},
	}
	cfg, err := env.Start()
	g.Expect(err).NotTo(gomega.HaveOccurred())
	t.Cleanup(func() { g.Expect(env.Stop()).To(gomega.Succeed()) })
	c, err := client.New(cfg, client.Options{Scheme: scheme})
	g.Expect(err).NotTo(gomega.HaveOccurred())
	installRBAC(t, c)
	managerConfig := rest.CopyConfig(cfg)
	managerConfig.Impersonate = rest.ImpersonationConfig{UserName: "system:serviceaccount:kueue-system:kueue-sparkconnect"}
	opts := env.WebhookInstallOptions
	mgr, err := ctrl.NewManager(managerConfig, ctrl.Options{
		// Repeated test runs in one process reuse the controller name.
		Controller: config.Controller{SkipNameValidation: new(true)},
		Scheme:     scheme, Metrics: metricsserver.Options{BindAddress: "0"},
		WebhookServer: webhook.NewServer(webhook.Options{Host: opts.LocalServingHost, Port: opts.LocalServingPort, CertDir: opts.LocalServingCertDir}),
	})
	g.Expect(err).NotTo(gomega.HaveOccurred())
	ctx, cancel := context.WithCancel(t.Context())
	selector := labels.SelectorFromSet(labels.Set{corev1.LabelMetadataName: "default"})
	reconciler := addon.NewReconciler(mgr.GetClient(), mgr.GetAPIReader(), mgr.GetEventRecorder("sparkconnect"),
		jobframework.WithManagedJobsNamespaceSelector(selector), jobframework.WithWaitForPodsReady(&configapi.WaitForPodsReady{}))
	g.Expect(reconciler.SetupWithManager(ctx, mgr)).To(gomega.Succeed())
	addon.SetupWebhooks(mgr, selector)
	done := make(chan error, 1)
	go func() { done <- mgr.Start(ctx) }()
	t.Cleanup(func() { cancel(); g.Expect(<-done).To(gomega.Succeed()) })
	g.Eventually(func(g gomega.Gomega) { g.Expect(mgr.GetWebhookServer().StartedChecker()(nil)).To(gomega.Succeed()) }, 10*time.Second).Should(gomega.Succeed())
	return c
}

// envtest runs the API server and the addon's real webhooks and controller.
// The test plays the roles of Spark Operator, Kueue scheduler and kubelet.
func TestSparkConnectLifecycle(t *testing.T) {
	c := startManager(t)
	ctx := t.Context()
	g := gomega.NewWithT(t)
	eventually := func(check func(gomega.Gomega)) {
		t.Helper()
		g.Eventually(check, 10*time.Second, 100*time.Millisecond).Should(gomega.Succeed())
	}
	g.Expect(c.Create(ctx, &kueue.WorkloadPriorityClass{Name: "urgent", Value: 42})).To(gomega.Succeed())
	data, err := os.ReadFile(integrationDir + "examples/sparkconnect.yaml")
	g.Expect(err).NotTo(gomega.HaveOccurred())
	var connect spark.SparkConnect
	g.Expect(yaml.Unmarshal(data, &connect)).To(gomega.Succeed())
	connect.Namespace = "default"
	connect.Labels["kueue.x-k8s.io/priority-class"] = "urgent"
	excluded := connect.DeepCopy()
	excluded.Namespace = "excluded"
	g.Expect(c.Create(ctx, &corev1.Namespace{Name: excluded.Namespace})).To(gomega.Succeed())
	g.Expect(c.Create(ctx, excluded)).To(gomega.Succeed())
	g.Expect(excluded.Spec.Server.Template.Spec.SchedulingGates).To(gomega.BeEmpty())
	for key, value := range map[string]string{
		"spark.executor.resource.gpu.amount":           "2",
		"spark.kubernetes.node.selector.pool":          "gpu",
		"spark.kubernetes.executor.node.selector.pool": "cpu",
		"spark.kubernetes.executor.podTemplateFile":    "local:///opt/spark/executor.yaml",
	} {
		bad := connect.DeepCopy()
		bad.Spec.SparkConf[key] = value
		g.Expect(c.Create(ctx, bad)).To(gomega.MatchError(gomega.ContainSubstring(key)))
	}
	t.Run("reject invalid Kueue metadata before creating a gated server", func(t *testing.T) {
		for _, tc := range []struct{ name, key, value string }{
			{"invalid-queue", "kueue.x-k8s.io/queue-name", "Shared_Queue"},
			{"invalid-time", "kueue.x-k8s.io/max-exec-time-seconds", "0"},
			{"prebuilt", "kueue.x-k8s.io/prebuilt-workload-name", "other"},
		} {
			bad := connect.DeepCopy()
			bad.Name = tc.name
			if tc.name == "prebuilt" {
				bad.Annotations = map[string]string{tc.key: tc.value}
			} else {
				bad.Labels[tc.key] = tc.value
			}
			if err := c.Create(ctx, bad, client.DryRunAll); err == nil || !strings.Contains(err.Error(), tc.key) {
				t.Errorf("expected rejection of %s, got %v", tc.key, err)
			}
		}
	})
	g.Expect(c.Create(ctx, &connect)).To(gomega.Succeed())
	changed := connect.DeepCopy()
	changed.Labels["kueue.x-k8s.io/queue-name"] = "other"
	g.Expect(c.Update(ctx, changed)).To(gomega.MatchError(gomega.ContainSubstring("recreate SparkConnect to change its queue")))
	changed = connect.DeepCopy()
	changed.Spec.Executor.Instances = new(int32(3))
	g.Expect(c.Update(ctx, changed)).To(gomega.MatchError(gomega.ContainSubstring("recreate SparkConnect to change settings")))
	changed = connect.DeepCopy()
	changed.Spec.SparkConf["spark.executor.resource.gpu.amount"] = "2"
	g.Expect(c.Update(ctx, changed)).To(gomega.MatchError(gomega.ContainSubstring("spark.executor.resource.gpu.amount")))

	template := connect.Spec.Server.Template
	g.Expect(template.Spec.SchedulingGates).To(gomega.ContainElement(corev1.PodSchedulingGate{Name: "sparkconnect.kueue.x-k8s.io/admission"}))
	newServer := func() *corev1.Pod {
		server := &corev1.Pod{Name: connect.Name + "-server", Namespace: connect.Namespace,
			OwnerReferences: []metav1.OwnerReference{*metav1.NewControllerRef(&connect, spark.GroupVersion.WithKind("SparkConnect"))}, Spec: *template.Spec.DeepCopy()}
		g.Expect(c.Create(ctx, server)).To(gomega.Succeed())
		return server
	}
	server := newServer()
	key := client.ObjectKey{Namespace: connect.Namespace, Name: jobframework.GetWorkloadNameForOwnerWithGVK(connect.Name, connect.UID, spark.GroupVersion.WithKind("SparkConnect"))}
	var wl kueue.Workload
	eventually(func(g gomega.Gomega) {
		g.Expect(c.Get(ctx, key, &wl)).To(gomega.Succeed())
		g.Expect(wl.Spec.Priority).To(gomega.HaveValue(gomega.Equal(int32(42))))
		g.Expect(wl.Spec.PodSets).To(gomega.HaveLen(2))
	})
	// The time limit can still change before quota reservation.
	connect.Labels["kueue.x-k8s.io/max-exec-time-seconds"] = "7200"
	g.Expect(c.Update(ctx, &connect)).To(gomega.Succeed())
	eventually(func(g gomega.Gomega) {
		g.Expect(c.Get(ctx, key, &wl)).To(gomega.Succeed())
		g.Expect(wl.Spec.MaximumExecutionTimeSeconds).To(gomega.HaveValue(gomega.Equal(int32(7200))))
	})
	update := func(mutate func()) {
		t.Helper()
		eventually(func(g gomega.Gomega) {
			g.Expect(c.Get(ctx, key, &wl)).To(gomega.Succeed())
			mutate()
			g.Expect(c.Status().Update(ctx, &wl)).To(gomega.Succeed())
		})
	}
	admit := func() {
		update(func() {
			wl.Status.Admission = &kueue.Admission{ClusterQueue: "cq", PodSetAssignments: []kueue.PodSetAssignment{
				{Name: "server", Count: new(int32(1))}, {Name: "executor", Count: new(int32(2))},
			}}
			wl.Status.AdmissionChecks = []kueue.AdmissionCheckState{{Name: "provision", State: kueue.CheckStateReady, LastTransitionTime: metav1.Now(),
				PodSetUpdates: []kueue.PodSetUpdate{{Name: "server", NodeSelector: map[string]string{"pool": "driver"}}, {Name: "executor", NodeSelector: map[string]string{"pool": "workers"}}},
			}}
			for _, typ := range []string{kueue.WorkloadQuotaReserved, kueue.WorkloadAdmitted} {
				apimeta.SetStatusCondition(&wl.Status.Conditions, metav1.Condition{Type: typ, Status: metav1.ConditionTrue, Reason: "Test"})
			}
			apimeta.SetStatusCondition(&wl.Status.Conditions, metav1.Condition{Type: kueue.WorkloadEvicted, Status: metav1.ConditionFalse, Reason: "Test"})
		})
	}
	checkRunning := func(p *corev1.Pod, pool string) {
		t.Helper()
		eventually(func(g gomega.Gomega) {
			g.Expect(c.Get(ctx, client.ObjectKeyFromObject(p), p)).To(gomega.Succeed())
			g.Expect(p.Spec.SchedulingGates).To(gomega.BeEmpty())
			g.Expect(p.Spec.NodeSelector).To(gomega.HaveKeyWithValue("pool", pool))
		})
		p.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}}
		g.Expect(c.Status().Update(ctx, p)).To(gomega.Succeed())
	}
	admit()
	checkRunning(server, "driver")
	executor := func(name string) *corev1.Pod {
		pod := &corev1.Pod{Name: name, Namespace: connect.Namespace,
			Labels:          map[string]string{"kueue.x-k8s.io/queue-name": "shared", "spark-role": "executor", "sparkoperator.k8s.io/connect-name": connect.Name},
			OwnerReferences: []metav1.OwnerReference{*metav1.NewControllerRef(server, corev1.SchemeGroupVersion.WithKind("Pod"))},
			Spec:            corev1.PodSpec{Containers: []corev1.Container{{Name: "executor", Image: *connect.Spec.Image}}},
		}
		g.Expect(c.Create(ctx, pod)).To(gomega.Succeed())
		checkRunning(pod, "workers")
		return pod
	}
	first := executor("executor-1")
	eventually(func(g gomega.Gomega) {
		g.Expect(c.Get(ctx, key, &wl)).To(gomega.Succeed())
		g.Expect(apimeta.IsStatusConditionFalse(wl.Status.Conditions, kueue.WorkloadPodsReady)).To(gomega.BeTrue())
	})
	second := executor("executor-2")
	eventually(func(g gomega.Gomega) {
		g.Expect(c.Get(ctx, key, &wl)).To(gomega.Succeed())
		g.Expect(apimeta.IsStatusConditionTrue(wl.Status.Conditions, kueue.WorkloadPodsReady)).To(gomega.BeTrue())
	})
	// A metadata update must not invalidate the running server's reservation.
	connect.Annotations = map[string]string{"example.org/note": "running"}
	g.Expect(c.Update(ctx, &connect)).To(gomega.Succeed())
	changed = connect.DeepCopy()
	changed.Labels["kueue.x-k8s.io/max-exec-time-seconds"] = "3600"
	g.Expect(c.Update(ctx, changed)).To(gomega.MatchError(gomega.ContainSubstring("max-exec-time-seconds")))
	changed = connect.DeepCopy()
	changed.Annotations["kueue.x-k8s.io/prebuilt-workload-name"] = "other"
	g.Expect(c.Update(ctx, changed)).To(gomega.MatchError(gomega.ContainSubstring("prebuilt-workload-name")))
	g.Expect(c.Get(ctx, client.ObjectKeyFromObject(server), server)).To(gomega.Succeed())
	g.Expect(server.DeletionTimestamp).To(gomega.BeNil())
	g.Expect(c.Get(ctx, key, &wl)).To(gomega.Succeed())
	g.Expect(workload.HasQuotaReservation(&wl)).To(gomega.BeTrue())
	update(func() {
		apimeta.SetStatusCondition(&wl.Status.Conditions, metav1.Condition{Type: kueue.WorkloadEvicted, Status: metav1.ConditionTrue, Reason: kueue.WorkloadEvictedByPreemption})
	})
	waitForStop := func() {
		t.Helper()
		eventually(func(g gomega.Gomega) {
			g.Expect(apierrors.IsNotFound(c.Get(ctx, client.ObjectKeyFromObject(server), &corev1.Pod{}))).To(gomega.BeTrue())
			g.Expect(c.Get(ctx, key, &wl)).To(gomega.Succeed())
			g.Expect(workload.HasQuotaReservation(&wl)).To(gomega.BeTrue())
		})
	}
	waitForStop()
	changed = connect.DeepCopy()
	delete(changed.Labels, "kueue.x-k8s.io/max-exec-time-seconds")
	g.Expect(c.Update(ctx, changed)).To(gomega.MatchError(gomega.ContainSubstring("max-exec-time-seconds")))
	server = newServer()
	g.Consistently(func(g gomega.Gomega) {
		g.Expect(c.Get(ctx, key, &wl)).To(gomega.Succeed())
		g.Expect(workload.HasQuotaReservation(&wl)).To(gomega.BeTrue())
		g.Expect(c.Get(ctx, client.ObjectKeyFromObject(server), server)).To(gomega.Succeed())
		g.Expect(server.Spec.SchedulingGates).NotTo(gomega.BeEmpty())
	}, 1200*time.Millisecond, 100*time.Millisecond).Should(gomega.Succeed())
	g.Expect(c.Delete(ctx, first)).To(gomega.Succeed())
	g.Expect(c.Delete(ctx, second)).To(gomega.Succeed())
	eventually(func(g gomega.Gomega) {
		g.Expect(c.Get(ctx, key, &wl)).To(gomega.Succeed())
		g.Expect(workload.HasQuotaReservation(&wl)).To(gomega.BeFalse())
		g.Expect(c.Get(ctx, client.ObjectKeyFromObject(server), server)).To(gomega.Succeed())
		g.Expect(server.Spec.SchedulingGates).NotTo(gomega.BeEmpty())
	})
	admit()
	checkRunning(server, "driver")
	last := executor("executor-3")
	g.Expect(c.Delete(ctx, &wl)).To(gomega.Succeed())
	waitForStop()
	g.Consistently(func(g gomega.Gomega) {
		g.Expect(c.Get(ctx, key, &wl)).To(gomega.Succeed())
		g.Expect(wl.DeletionTimestamp).NotTo(gomega.BeNil())
		g.Expect(workload.HasQuotaReservation(&wl)).To(gomega.BeTrue())
	}, 1200*time.Millisecond, 100*time.Millisecond).Should(gomega.Succeed())
	g.Expect(c.Delete(ctx, last)).To(gomega.Succeed())
	eventually(func(g gomega.Gomega) {
		g.Expect(apierrors.IsNotFound(c.Get(ctx, key, &wl))).To(gomega.BeTrue())
	})
}
