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
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"slices"

	spark "github.com/kubeflow/spark-operator/v2/api/v1alpha1"
	admissionv1 "k8s.io/api/admission/v1"
	corev1 "k8s.io/api/core/v1"
	apiequality "k8s.io/apimachinery/pkg/api/equality"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta2"
	"sigs.k8s.io/kueue/pkg/controller/jobframework"
	"sigs.k8s.io/kueue/pkg/podset"
)

const (
	connectNameLabel = "sparkoperator.k8s.io/connect-name"
	sparkRoleLabel   = "spark-role"
)

func SetupWebhooks(mgr ctrl.Manager) {
	server := mgr.GetWebhookServer()
	server.Register("/mutate-sparkconnect", &admission.Webhook{Handler: admission.HandlerFunc(gateServerTemplate)})
	server.Register("/mutate-executor", &admission.Webhook{Handler: executorWebhook{reader: mgr.GetAPIReader(), client: mgr.GetClient()}})
}

func gateServerTemplate(_ context.Context, req admission.Request) admission.Response {
	var connect spark.SparkConnect
	if err := json.Unmarshal(req.Object.Raw, &connect); err != nil {
		return admission.Errored(http.StatusBadRequest, err)
	}
	queue := jobframework.QueueNameForObject(&connect)
	var old spark.SparkConnect
	if req.Operation == admissionv1.Update {
		if err := json.Unmarshal(req.OldObject.Raw, &old); err != nil {
			return admission.Errored(http.StatusBadRequest, err)
		}
		if queue != jobframework.QueueNameForObject(&old) {
			return admission.Denied("recreate SparkConnect to change its queue")
		}
	}
	if queue == "" {
		return admission.Allowed("")
	}
	if _, err := executorPodSetFor(&connect); err != nil {
		return admission.Denied(err.Error())
	}
	if req.Operation == admissionv1.Update {
		addServerGate(&connect)
		if !sameQuotaInputs(&old, &connect) {
			return admission.Denied("recreate SparkConnect to change settings that affect its Workload")
		}
	}
	// Preserve fields understood by other Spark Operator versions.
	var object map[string]any
	if err := json.Unmarshal(req.Object.Raw, &object); err != nil {
		return admission.Errored(http.StatusBadRequest, err)
	}
	fields := []string{"spec", "server", "template", "spec", "schedulingGates"}
	gates, _, err := unstructured.NestedSlice(object, fields...)
	if err != nil {
		return admission.Errored(http.StatusBadRequest, err)
	}
	for _, entry := range gates {
		if gate, ok := entry.(map[string]any); ok && gate["name"] == admissionGate {
			return admission.Allowed("")
		}
	}
	if err := unstructured.SetNestedSlice(object, append(gates, map[string]any{"name": admissionGate}), fields...); err != nil {
		return admission.Errored(http.StatusBadRequest, err)
	}
	return patchObject(req, object)
}

func addServerGate(connect *spark.SparkConnect) {
	if connect.Spec.Server.Template == nil {
		connect.Spec.Server.Template = &corev1.PodTemplateSpec{}
	}
	server := &connect.Spec.Server.Template.Spec
	gate := corev1.PodSchedulingGate{Name: admissionGate}
	if !slices.Contains(server.SchedulingGates, gate) {
		server.SchedulingGates = append(server.SchedulingGates, gate)
	}
}

func sameQuotaInputs(old, current *spark.SparkConnect) bool {
	return old.Spec.SparkVersion == current.Spec.SparkVersion &&
		apiequality.Semantic.DeepEqual(old.Spec.Image, current.Spec.Image) &&
		apiequality.Semantic.DeepEqual(old.Spec.Server.SparkPodSpec, current.Spec.Server.SparkPodSpec) &&
		apiequality.Semantic.DeepEqual(old.Spec.Executor, current.Spec.Executor) &&
		apiequality.Semantic.DeepEqual(old.Spec.DynamicAllocation, current.Spec.DynamicAllocation) &&
		maps.Equal(old.Spec.SparkConf, current.Spec.SparkConf)
}

type executorWebhook struct {
	reader client.Reader
	client client.Client
}

func (w executorWebhook) Handle(ctx context.Context, req admission.Request) admission.Response {
	var pod corev1.Pod
	if err := json.Unmarshal(req.Object.Raw, &pod); err != nil {
		return admission.Errored(http.StatusBadRequest, err)
	}
	connectName := pod.Labels[connectNameLabel]
	if pod.Labels[sparkRoleLabel] != "executor" || connectName == "" || jobframework.QueueNameForObject(&pod) == "" {
		return admission.Allowed("")
	}
	if err := w.placeExecutor(ctx, req.Namespace, connectName, &pod); err != nil {
		return admission.Denied(err.Error())
	}
	return patchObject(req, &pod)
}

func (w executorWebhook) placeExecutor(ctx context.Context, namespace, connectName string, pod *corev1.Pod) error {
	serverRef := metav1.GetControllerOf(pod)
	if serverRef == nil || serverRef.Kind != "Pod" || serverRef.APIVersion != "v1" || serverRef.Name != connectName+"-server" {
		return fmt.Errorf("executor %q has no SparkConnect Server Pod owner", pod.Name)
	}
	var server corev1.Pod
	if err := w.reader.Get(ctx, client.ObjectKey{Namespace: namespace, Name: serverRef.Name}, &server); err != nil {
		return err
	}
	if server.UID != serverRef.UID || !server.DeletionTimestamp.IsZero() {
		return fmt.Errorf("executor %q belongs to a retired Server Pod", pod.Name)
	}
	var connect spark.SparkConnect
	if err := w.reader.Get(ctx, client.ObjectKey{Namespace: namespace, Name: connectName}, &connect); err != nil {
		return err
	}
	if !metav1.IsControlledBy(&server, &connect) || !connect.DeletionTimestamp.IsZero() || jobframework.QueueNameForObject(&connect) == "" {
		return fmt.Errorf("server pod %q has no active managed SparkConnect owner", server.Name)
	}
	var wl kueue.Workload
	if err := w.reader.Get(ctx, client.ObjectKey{Namespace: namespace, Name: workloadName(&connect)}, &wl); err != nil {
		return err
	}
	if !metav1.IsControlledBy(&wl, &connect) || !hasActiveAdmission(&wl) || wl.Annotations[admittedServerUIDAnnotation] != string(server.UID) {
		return errors.New("no active admission for the SparkConnect Workload")
	}
	info, err := assignedPodSet(ctx, w.client, &wl, executorPodSet)
	if err != nil {
		return err
	}
	if err := podset.Merge(ctrl.LoggerFrom(ctx), &pod.ObjectMeta, &pod.Spec, info); err != nil {
		return err
	}
	// Even if this request passes admission just before preemption, the Pod
	// waits for the controller to verify its owner against the active admission.
	if !hasGate(pod, executorAdmissionGate) {
		pod.Spec.SchedulingGates = append(pod.Spec.SchedulingGates, corev1.PodSchedulingGate{Name: executorAdmissionGate})
	}
	return nil
}

func patchObject(req admission.Request, obj any) admission.Response {
	patched, err := json.Marshal(obj)
	if err != nil {
		return admission.Errored(http.StatusInternalServerError, err)
	}
	return admission.PatchResponseFromRaw(req.Object.Raw, patched)
}
