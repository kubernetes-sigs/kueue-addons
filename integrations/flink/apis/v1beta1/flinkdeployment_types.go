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

package v1beta1

import (
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
)

type KubernetesDeploymentMode string

const (
	KubernetesDeploymentModeNative     KubernetesDeploymentMode = "native"
	KubernetesDeploymentModeStandalone KubernetesDeploymentMode = "standalone"
)

type JobState string

const (
	JobStateRunning   JobState = "running"
	JobStateSuspended JobState = "suspended"
)

type UpgradeMode string

const (
	UpgradeModeSavepoint UpgradeMode = "savepoint"
	UpgradeModeLastState UpgradeMode = "last-state"
	UpgradeModeStateless UpgradeMode = "stateless"
)

// FlinkJobState is the state of the Flink job, as reported by Flink.
type FlinkJobState string

const (
	FlinkJobStateRunning  FlinkJobState = "RUNNING"
	FlinkJobStateFinished FlinkJobState = "FINISHED"
	FlinkJobStateFailed   FlinkJobState = "FAILED"
	FlinkJobStateCanceled FlinkJobState = "CANCELED"
)

type ResourceLifecycleState string

const (
	ResourceLifecycleStateDeployed   ResourceLifecycleState = "DEPLOYED"
	ResourceLifecycleStateStable     ResourceLifecycleState = "STABLE"
	ResourceLifecycleStateRolledBack ResourceLifecycleState = "ROLLED_BACK"
	ResourceLifecycleStateFailed     ResourceLifecycleState = "FAILED"
	ResourceLifecycleStateSuspended  ResourceLifecycleState = "SUSPENDED"
)

type JobManagerDeploymentStatus string

const (
	JobManagerDeploymentStatusReady   JobManagerDeploymentStatus = "READY"
	JobManagerDeploymentStatusMissing JobManagerDeploymentStatus = "MISSING"
	JobManagerDeploymentStatusError   JobManagerDeploymentStatus = "ERROR"
)

// +kubebuilder:object:root=true

type FlinkDeployment struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   FlinkDeploymentSpec   `json:"spec,omitzero"`
	Status FlinkDeploymentStatus `json:"status,omitzero"`
}

type FlinkDeploymentSpec struct {
	// Job is set in application mode and nil for a session cluster.
	Job *JobSpec `json:"job,omitempty"`
	// FlinkConfiguration is kept raw: newer operators accept nested YAML
	// objects and non-string values in it.
	FlinkConfiguration *runtime.RawExtension    `json:"flinkConfiguration,omitempty"`
	Mode               KubernetesDeploymentMode `json:"mode,omitempty"`
	// PodTemplate is merged into the JobManager and TaskManager pod templates.
	PodTemplate *corev1.PodTemplateSpec `json:"podTemplate,omitempty"`
	JobManager  *JobManagerSpec         `json:"jobManager,omitempty"`
	TaskManager *TaskManagerSpec        `json:"taskManager,omitempty"`
}

type JobSpec struct {
	Parallelism int32       `json:"parallelism,omitempty"`
	State       JobState    `json:"state,omitempty"`
	UpgradeMode UpgradeMode `json:"upgradeMode,omitempty"`
}

type Resource struct {
	CPU              *float64 `json:"cpu,omitempty"`
	Memory           string   `json:"memory,omitempty"`
	EphemeralStorage string   `json:"ephemeralStorage,omitempty"`
}

type JobManagerSpec struct {
	// Resource is the legacy cpu and memory block.
	Resource *Resource `json:"resource,omitempty"`
	// Resources holds the Kubernetes resource requirements of the component.
	Resources *corev1.ResourceRequirements `json:"resources,omitempty"`
	// Replicas defaults to 1 in the operator.
	Replicas    int32                   `json:"replicas,omitempty"`
	PodTemplate *corev1.PodTemplateSpec `json:"podTemplate,omitempty"`
}

type TaskManagerSpec struct {
	// Resource is the legacy cpu and memory block.
	Resource *Resource `json:"resource,omitempty"`
	// Resources holds the Kubernetes resource requirements of the component.
	Resources   *corev1.ResourceRequirements `json:"resources,omitempty"`
	Replicas    *int32                       `json:"replicas,omitempty"`
	PodTemplate *corev1.PodTemplateSpec      `json:"podTemplate,omitempty"`
}

type FlinkDeploymentStatus struct {
	JobStatus                  JobStatus                  `json:"jobStatus,omitzero"`
	LifecycleState             ResourceLifecycleState     `json:"lifecycleState,omitempty"`
	JobManagerDeploymentStatus JobManagerDeploymentStatus `json:"jobManagerDeploymentStatus,omitempty"`
	Error                      string                     `json:"error,omitempty"`
}

type JobStatus struct {
	JobID string        `json:"jobId,omitempty"`
	State FlinkJobState `json:"state,omitempty"`
}

// +kubebuilder:object:root=true

type FlinkDeploymentList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []FlinkDeployment `json:"items"`
}
