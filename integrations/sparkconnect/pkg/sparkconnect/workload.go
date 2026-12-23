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
	"errors"
	"fmt"
	"maps"
	"math"
	"slices"
	"strconv"
	"strings"

	spark "github.com/kubeflow/spark-operator/v2/api/v1alpha1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"

	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta2"
	"sigs.k8s.io/kueue/pkg/controller/jobframework"
)

const (
	serverPodSet   kueue.PodSetReference = "server"
	executorPodSet kueue.PodSetReference = "executor"
	admissionGate                        = "sparkconnect.kueue.x-k8s.io/admission"
	executorName                         = "spark-kubernetes-executor"
	bytesPerMiB    int64                 = 1 << 20
)

var sparkConnectGVK = spark.GroupVersion.WithKind("SparkConnect")

func workloadName(connect *spark.SparkConnect) string {
	return jobframework.GetWorkloadNameForOwnerWithGVK(connect.Name, connect.UID, sparkConnectGVK)
}

// NewWorkload builds the quota request from the gated Server Pod and the
// fixed-size executor configuration. Using the live Server Pod accounts for
// requests that the Spark Operator and Kubernetes have already defaulted.
func NewWorkload(connect *spark.SparkConnect, server *corev1.Pod) (*kueue.Workload, error) {
	queue := jobframework.QueueNameForObject(connect)
	if queue == "" {
		return nil, fmt.Errorf("SparkConnect %q has no local queue", connect.Name)
	}
	if server.Namespace != connect.Namespace || connect.UID == "" || !metav1.IsControlledBy(server, connect) {
		return nil, fmt.Errorf("expected a Server Pod owned by SparkConnect %q", connect.Name)
	}
	if server.Spec.NodeName != "" || !slices.Contains(server.Spec.SchedulingGates, corev1.PodSchedulingGate{Name: admissionGate}) {
		return nil, fmt.Errorf("expected a gated Server Pod owned by SparkConnect %q", connect.Name)
	}
	executor, err := executorPodSetFor(connect)
	if err != nil {
		return nil, err
	}
	var priorityClassRef *kueue.PriorityClassRef
	if server.Spec.PriorityClassName != "" {
		priorityClassRef = kueue.NewPodPriorityClassRef(server.Spec.PriorityClassName)
	}
	return &kueue.Workload{
		Name:            workloadName(connect),
		Namespace:       connect.Namespace,
		OwnerReferences: []metav1.OwnerReference{*metav1.NewControllerRef(connect, sparkConnectGVK)},
		Spec: kueue.WorkloadSpec{
			QueueName:        queue,
			Priority:         new(ptr.Deref(server.Spec.Priority, 0)),
			PriorityClassRef: priorityClassRef,
			PodSets: []kueue.PodSet{
				{
					Name:  serverPodSet,
					Count: 1,
					Template: corev1.PodTemplateSpec{
						ObjectMeta: metav1.ObjectMeta{Labels: maps.Clone(server.Labels), Annotations: maps.Clone(server.Annotations)},
						Spec:       *server.Spec.DeepCopy(),
					},
				},
				executor,
			},
		},
	}, nil
}

func executorPodSetFor(connect *spark.SparkConnect) (kueue.PodSet, error) {
	if alloc := connect.Spec.DynamicAllocation; alloc != nil && alloc.Enabled {
		return kueue.PodSet{}, errors.New("dynamic allocation is not supported")
	}
	if enabled := connect.Spec.SparkConf["spark.dynamicAllocation.enabled"]; enabled != "" && !strings.EqualFold(enabled, "false") {
		return kueue.PodSet{}, errors.New("dynamic allocation is not supported")
	}
	count := connect.Spec.Executor.Instances
	if count == nil || *count < 1 {
		return kueue.PodSet{}, errors.New("spec.executor.instances must specify a positive, fixed executor count")
	}
	template, err := executorTemplate(connect)
	if err != nil {
		return kueue.PodSet{}, err
	}
	return kueue.PodSet{Name: executorPodSet, Count: *count, Template: *template}, nil
}

func executorTemplate(connect *spark.SparkConnect) (*corev1.PodTemplateSpec, error) {
	executor := &connect.Spec.Executor
	if executor.CoreRequest == nil || executor.CoreRequest.Sign() <= 0 || executor.Memory == nil {
		return nil, errors.New("spec.executor.coreRequest and spec.executor.memory must be set")
	}
	conf := connect.Spec.SparkConf
	if (conf["spark.memory.offHeap.enabled"] != "" && !strings.EqualFold(conf["spark.memory.offHeap.enabled"], "false")) || conf["spark.executor.pyspark.memory"] != "" {
		return nil, errors.New("separate off-heap or PySpark executor memory is not supported")
	}
	heapMiB, err := sparkMemoryMiB(*executor.Memory)
	if err != nil {
		return nil, fmt.Errorf("spec.executor.memory: %w", err)
	}
	overheadMiB, err := sparkMemoryMiB(conf["spark.executor.memoryOverhead"])
	if err != nil {
		return nil, fmt.Errorf("spec.sparkConf[spark.executor.memoryOverhead]: %w", err)
	}
	if overheadMiB > math.MaxInt64/bytesPerMiB-heapMiB {
		return nil, errors.New("executor memory and overhead are too large")
	}

	template := executor.Template.DeepCopy()
	if template == nil {
		template = &corev1.PodTemplateSpec{}
	}
	// Spark uses a named primary container when one is set and otherwise
	// takes the first template container. Without a template it creates one.
	if len(template.Spec.Containers) == 0 {
		template.Spec.Containers = []corev1.Container{{Name: executorName}}
	}
	containerIndex := max(slices.IndexFunc(template.Spec.Containers, func(c corev1.Container) bool { return c.Name == executorName }), 0)
	container := &template.Spec.Containers[containerIndex]
	if container.Image == "" {
		container.Image = ptr.Deref(connect.Spec.Image, "")
	}
	if container.Image == "" {
		return nil, errors.New("no executor image is set")
	}
	if container.Resources.Requests == nil {
		container.Resources.Requests = corev1.ResourceList{}
	}
	container.Resources.Requests[corev1.ResourceCPU] = executor.CoreRequest.DeepCopy()
	container.Resources.Requests[corev1.ResourceMemory] = *resource.NewQuantity((heapMiB+overheadMiB)*bytesPerMiB, resource.BinarySI)
	if executor.GPU != nil {
		container.Resources.Requests[corev1.ResourceName(executor.GPU.Name)] = *resource.NewQuantity(executor.GPU.Quantity, resource.DecimalSI)
	}
	return template, nil
}

func sparkMemoryMiB(input string) (int64, error) {
	value := strings.ToLower(strings.TrimSpace(input))
	multiplier := int64(1)
	switch {
	case strings.HasSuffix(value, "g"):
		multiplier = 1024
		value = strings.TrimSuffix(value, "g")
	case strings.HasSuffix(value, "m"):
		value = strings.TrimSuffix(value, "m")
	}
	amount, err := strconv.ParseInt(value, 10, 64)
	if err != nil || amount <= 0 || amount > math.MaxInt64/bytesPerMiB/multiplier {
		return 0, fmt.Errorf("expected a positive memory size in MiB or GiB, got %q", input)
	}
	return amount * multiplier, nil
}
