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

package testingflink

import (
	"encoding/json"
	"strings"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"

	flinkv1beta1 "sigs.k8s.io/kueue-addons/integrations/flink/apis/v1beta1"
	controllerconstants "sigs.k8s.io/kueue/pkg/controller/constants"
)

// FlinkDeploymentWrapper wraps a FlinkDeployment.
type FlinkDeploymentWrapper struct {
	flinkv1beta1.FlinkDeployment
}

// MakeFlinkDeployment creates a wrapper for an application mode
// FlinkDeployment with one JobManager and one TaskManager.
func MakeFlinkDeployment(name, ns string) *FlinkDeploymentWrapper {
	return &FlinkDeploymentWrapper{flinkv1beta1.FlinkDeployment{
		Name: name, Namespace: ns,
		Spec: flinkv1beta1.FlinkDeploymentSpec{
			Job: &flinkv1beta1.JobSpec{
				Parallelism: 1,
				UpgradeMode: flinkv1beta1.UpgradeModeSavepoint,
			},
			JobManager: &flinkv1beta1.JobManagerSpec{
				Resource: &flinkv1beta1.Resource{CPU: new(1.0), Memory: "1024m"},
			},
			TaskManager: &flinkv1beta1.TaskManagerSpec{
				Resource: &flinkv1beta1.Resource{CPU: new(1.0), Memory: "2048m"},
			},
		},
	}}
}

// Clone creates a deep copy of the FlinkDeploymentWrapper.
func (w *FlinkDeploymentWrapper) Clone() *FlinkDeploymentWrapper {
	return &FlinkDeploymentWrapper{*w.DeepCopy()}
}

// Obj returns the inner FlinkDeployment.
func (w *FlinkDeploymentWrapper) Obj() *flinkv1beta1.FlinkDeployment {
	return &w.FlinkDeployment
}

// Label sets a label of the FlinkDeployment.
func (w *FlinkDeploymentWrapper) Label(key, value string) *FlinkDeploymentWrapper {
	if w.Labels == nil {
		w.Labels = make(map[string]string)
	}
	w.Labels[key] = value
	return w
}

// Queue sets the queue name label of the FlinkDeployment.
func (w *FlinkDeploymentWrapper) Queue(lq string) *FlinkDeploymentWrapper {
	return w.Label(controllerconstants.QueueLabel, lq)
}

// SessionCluster removes spec.job.
func (w *FlinkDeploymentWrapper) SessionCluster() *FlinkDeploymentWrapper {
	w.Spec.Job = nil
	return w
}

// Mode sets spec.mode.
func (w *FlinkDeploymentWrapper) Mode(mode flinkv1beta1.KubernetesDeploymentMode) *FlinkDeploymentWrapper {
	w.Spec.Mode = mode
	return w
}

// JobState sets spec.job.state.
func (w *FlinkDeploymentWrapper) JobState(state flinkv1beta1.JobState) *FlinkDeploymentWrapper {
	w.Spec.Job.State = state
	return w
}

// Parallelism sets spec.job.parallelism.
func (w *FlinkDeploymentWrapper) Parallelism(p int32) *FlinkDeploymentWrapper {
	w.Spec.Job.Parallelism = p
	return w
}

// UpgradeMode sets spec.job.upgradeMode.
func (w *FlinkDeploymentWrapper) UpgradeMode(mode flinkv1beta1.UpgradeMode) *FlinkDeploymentWrapper {
	w.Spec.Job.UpgradeMode = mode
	return w
}

// FlinkConfiguration sets spec.flinkConfiguration.
func (w *FlinkDeploymentWrapper) FlinkConfiguration(conf map[string]any) *FlinkDeploymentWrapper {
	raw, err := json.Marshal(conf)
	if err != nil {
		panic(err)
	}
	w.Spec.FlinkConfiguration = &runtime.RawExtension{Raw: raw}
	return w
}

// PodTemplate sets spec.podTemplate.
func (w *FlinkDeploymentWrapper) PodTemplate(t *corev1.PodTemplateSpec) *FlinkDeploymentWrapper {
	w.Spec.PodTemplate = t
	return w
}

// JobManagerReplicas sets spec.jobManager.replicas.
func (w *FlinkDeploymentWrapper) JobManagerReplicas(n int32) *FlinkDeploymentWrapper {
	w.Spec.JobManager.Replicas = n
	return w
}

// JobManagerResource sets spec.jobManager.resource.
func (w *FlinkDeploymentWrapper) JobManagerResource(r *flinkv1beta1.Resource) *FlinkDeploymentWrapper {
	w.Spec.JobManager.Resource = r
	return w
}

// JobManagerResources sets spec.jobManager.resources.
func (w *FlinkDeploymentWrapper) JobManagerResources(r *corev1.ResourceRequirements) *FlinkDeploymentWrapper {
	w.Spec.JobManager.Resources = r
	return w
}

// JobManagerPodTemplate sets spec.jobManager.podTemplate.
func (w *FlinkDeploymentWrapper) JobManagerPodTemplate(t *corev1.PodTemplateSpec) *FlinkDeploymentWrapper {
	w.Spec.JobManager.PodTemplate = t
	return w
}

// TaskManagerReplicas sets spec.taskManager.replicas.
func (w *FlinkDeploymentWrapper) TaskManagerReplicas(n int32) *FlinkDeploymentWrapper {
	w.Spec.TaskManager.Replicas = new(n)
	return w
}

// TaskManagerResource sets spec.taskManager.resource.
func (w *FlinkDeploymentWrapper) TaskManagerResource(r *flinkv1beta1.Resource) *FlinkDeploymentWrapper {
	w.Spec.TaskManager.Resource = r
	return w
}

// TaskManagerResources sets spec.taskManager.resources.
func (w *FlinkDeploymentWrapper) TaskManagerResources(r *corev1.ResourceRequirements) *FlinkDeploymentWrapper {
	w.Spec.TaskManager.Resources = r
	return w
}

// TaskManagerPodTemplate sets spec.taskManager.podTemplate.
func (w *FlinkDeploymentWrapper) TaskManagerPodTemplate(t *corev1.PodTemplateSpec) *FlinkDeploymentWrapper {
	w.Spec.TaskManager.PodTemplate = t
	return w
}

// Status sets the job state, the lifecycle state and the JobManager
// deployment status.
func (w *FlinkDeploymentWrapper) Status(jobState flinkv1beta1.FlinkJobState, lifecycle flinkv1beta1.ResourceLifecycleState, jm flinkv1beta1.JobManagerDeploymentStatus) *FlinkDeploymentWrapper {
	w.FlinkDeployment.Status.JobStatus.State = jobState
	w.FlinkDeployment.Status.LifecycleState = lifecycle
	w.FlinkDeployment.Status.JobManagerDeploymentStatus = jm
	return w
}

// StatusError sets status.error.
func (w *FlinkDeploymentWrapper) StatusError(msg string) *FlinkDeploymentWrapper {
	w.FlinkDeployment.Status.Error = msg
	return w
}

// Unstructured returns the FlinkDeployment as an unstructured object. It
// also sets the operator fields Kueue does not model, such as spec.image and
// spec.job.jarURI. The keys of operatorFields are dot-separated paths.
func (w *FlinkDeploymentWrapper) Unstructured(operatorFields map[string]string) (*unstructured.Unstructured, error) {
	content, err := runtime.DefaultUnstructuredConverter.ToUnstructured(&w.FlinkDeployment)
	if err != nil {
		return nil, err
	}
	u := &unstructured.Unstructured{Object: content}
	u.SetGroupVersionKind(flinkv1beta1.GroupVersion.WithKind("FlinkDeployment"))
	for path, value := range operatorFields {
		if err := unstructured.SetNestedField(u.Object, value, strings.Split(path, ".")...); err != nil {
			return nil, err
		}
	}
	return u, nil
}
