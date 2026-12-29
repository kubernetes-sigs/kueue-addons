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
	"k8s.io/apimachinery/pkg/labels"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta2"
	"sigs.k8s.io/kueue/pkg/controller/constants"
	"sigs.k8s.io/kueue/pkg/controller/jobframework"
	"sigs.k8s.io/kueue/pkg/podset"
	"sigs.k8s.io/kueue/pkg/workload"
)

const (
	connectNameLabel = "sparkoperator.k8s.io/connect-name"
	sparkRoleLabel   = "spark-role"
)

// +kubebuilder:webhookconfiguration:mutating=true,name=kueue-sparkconnect
// +kubebuilder:webhook:path=/mutate-sparkconnect,mutating=true,failurePolicy=fail,sideEffects=None,groups=sparkoperator.k8s.io,resources=sparkconnects,verbs=create;update,versions=v1alpha1,name=sparkconnect.kueue.x-k8s.io,admissionReviewVersions=v1,timeoutSeconds=5,serviceName=kueue-sparkconnect-webhook,serviceNamespace=kueue-system,patch=`{"objectSelector":{"matchExpressions":[{"key":"kueue.x-k8s.io/queue-name","operator":"Exists"}]}}`
// +kubebuilder:webhook:path=/mutate-executor,mutating=true,failurePolicy=fail,sideEffects=None,groups=core,resources=pods,verbs=create,versions=v1,name=executor.sparkconnect.kueue.x-k8s.io,admissionReviewVersions=v1,timeoutSeconds=5,serviceName=kueue-sparkconnect-webhook,serviceNamespace=kueue-system,patch=`{"objectSelector":{"matchLabels":{"spark-role":"executor"},"matchExpressions":[{"key":"sparkoperator.k8s.io/connect-name","operator":"Exists"},{"key":"kueue.x-k8s.io/queue-name","operator":"Exists"}]}}`

func SetupWebhooks(mgr ctrl.Manager, selector labels.Selector, opts ...jobframework.Option) {
	// Apply the same namespace filter as jobframework before adding any gates.
	managed := func(next admission.Handler) *admission.Webhook {
		return &admission.Webhook{Handler: admission.HandlerFunc(func(ctx context.Context, req admission.Request) admission.Response {
			if !selector.Empty() {
				var ns corev1.Namespace
				if err := mgr.GetClient().Get(ctx, client.ObjectKey{Name: req.Namespace}, &ns); err != nil {
					return admission.Errored(http.StatusInternalServerError, err)
				}
				if !selector.Matches(labels.Set(ns.Labels)) {
					return admission.Allowed("")
				}
			}
			return next.Handle(ctx, req)
		})}
	}

	server := mgr.GetWebhookServer()
	server.Register("/mutate-sparkconnect", managed(serverWebhook{
		reader:               mgr.GetAPIReader(),
		maxTimeoutOnWorkload: jobframework.ProcessOptions(opts...).MaxTimeoutOnWorkload,
	}))
	server.Register("/mutate-executor", managed(executorWebhook{reader: mgr.GetAPIReader(), client: mgr.GetClient()}))
}

type serverWebhook struct {
	reader               client.Reader
	maxTimeoutOnWorkload *metav1.Duration
}

// The server template stays gated even while its Pod runs. For update
// validation, protect the entire reservation, including executor shutdown.
type jobForValidation struct {
	*sparkConnectJob
	reserved bool
}

func (j jobForValidation) IsSuspended() bool { return !j.reserved }

func (w serverWebhook) validateUpdate(ctx context.Context, old, current *spark.SparkConnect) admission.Response {
	before := jobForValidation{sparkConnectJob: &sparkConnectJob{SparkConnect: *old}}
	after := jobForValidation{sparkConnectJob: &sparkConnectJob{SparkConnect: *current}}
	// Only changes whose validation depends on suspension need a live read.
	if old.Labels[constants.MaxExecTimeSecondsLabel] != current.Labels[constants.MaxExecTimeSecondsLabel] ||
		jobframework.WorkloadPriorityClassName(old) != jobframework.WorkloadPriorityClassName(current) {
		wl, err := before.workload(ctx, w.reader)
		if err != nil {
			return admission.Errored(http.StatusInternalServerError, err)
		}
		before.reserved = wl != nil && workload.HasQuotaReservation(wl)
		after.reserved = before.reserved
	}
	// Queue changes, including removal of the queue label, were rejected above.
	if errs := jobframework.ValidateJobOnUpdate(before, after, func(string) bool { return false }, w.maxTimeoutOnWorkload); len(errs) != 0 {
		return admission.Denied(errs.ToAggregate().Error())
	}
	addServerGate(current)
	if !sameQuotaInputs(old, current) {
		return admission.Denied("recreate SparkConnect to change settings that affect its Workload")
	}
	return admission.Allowed("")
}

func (w serverWebhook) Handle(ctx context.Context, req admission.Request) admission.Response {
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
		// The reconciler skips services that predate the addon. Do not opt
		// them in on update while an ungated server is already running.
		if !hasServerGate(&old) {
			if hasServerGate(&connect) {
				return admission.Denied("recreate SparkConnect to enable Kueue admission")
			}
			return admission.Allowed("")
		}
	}
	if queue == "" {
		return admission.Allowed("")
	}
	if _, err := executorPodSetFor(&connect); err != nil {
		return admission.Denied(err.Error())
	}
	if req.Operation == admissionv1.Update {
		if response := w.validateUpdate(ctx, &old, &connect); !response.Allowed {
			return response
		}
	} else if errs := jobframework.ValidateJobOnCreate(&sparkConnectJob{SparkConnect: connect}, w.maxTimeoutOnWorkload); len(errs) != 0 {
		return admission.Denied(errs.ToAggregate().Error())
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

func hasServerGate(connect *spark.SparkConnect) bool {
	t := connect.Spec.Server.Template
	return t != nil && slices.Contains(t.Spec.SchedulingGates, corev1.PodSchedulingGate{Name: admissionGate})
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
	if !hasGate(&pod, executorAdmissionGate) {
		return admission.Allowed("")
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
	if !hasServerGate(&connect) {
		return nil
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
