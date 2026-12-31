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
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta2"
	"sigs.k8s.io/kueue/pkg/controller/jobframework"
	"sigs.k8s.io/kueue/pkg/podset"
	"sigs.k8s.io/kueue/pkg/workload"
)

const (
	serverPodSet   kueue.PodSetReference = "server"
	executorPodSet kueue.PodSetReference = "executor"
	admissionGate                        = "sparkconnect.kueue.x-k8s.io/admission"
	executorName                         = "spark-kubernetes-executor"
	bytesPerMiB    int64                 = 1 << 20
)

// The Kueue manager needs read-only access to the external Workload owner.
// +kubebuilder:rbac:groups=sparkoperator.k8s.io,resources=sparkconnects,verbs=get;list;watch

var sparkConnectGVK = spark.GroupVersion.WithKind("SparkConnect")

func workloadName(connect *spark.SparkConnect) string {
	return jobframework.GetWorkloadNameForOwnerWithGVK(connect.Name, connect.UID, sparkConnectGVK)
}

var errWaitingForServer = errors.New("waiting for SparkConnect server")

// PodSets accounts for defaults injected into the server by the Spark
// Operator and Kubernetes. The executor template stays unchanged in the CR.
func (j *sparkConnectJob) PodSets(ctx context.Context, c client.Client) ([]kueue.PodSet, error) {
	wl, err := j.workload(ctx, c)
	if err != nil {
		return nil, err
	}
	if !j.ownsServer() {
		if wl == nil {
			return nil, errWaitingForServer
		}
		return wl.Spec.DeepCopy().PodSets, nil
	}
	if j.IsSuspended() && wl != nil && workload.HasQuotaReservation(wl) {
		// A replacement Pod can differ even in generated volume names. Matching
		// it now could delete the old reservation before Stop drains executors.
		if workload.IsEvicted(wl) || !wl.DeletionTimestamp.IsZero() {
			return wl.Spec.DeepCopy().PodSets, nil
		}
		if uid := types.UID(wl.Annotations[admittedServerUIDAnnotation]); uid != "" && uid != j.server.UID {
			remaining, err := j.hasServerDependents(ctx, uid)
			if err != nil {
				return nil, err
			}
			if remaining {
				return nil, errDraining
			}
		}
	}
	server := j.server
	executor, err := executorPodSetFor(&j.SparkConnect)
	if err != nil {
		return nil, err
	}
	if !j.IsSuspended() {
		// Match the placement applied by the executor webhook when jobframework
		// compares the running job to its admitted Workload.
		if wl != nil && wl.Status.Admission != nil {
			j.running = hasActiveAdmission(wl) && wl.Annotations[admittedServerUIDAnnotation] == string(server.UID)
			info, err := assignedPodSet(ctx, c, wl, executorPodSet)
			if err != nil {
				return nil, err
			}
			if err := podset.Merge(ctrl.LoggerFrom(ctx), &executor.Template.ObjectMeta, &executor.Template.Spec, info); err != nil {
				return nil, err
			}
		}
	}
	return []kueue.PodSet{{
		Name: serverPodSet, Count: 1,
		Template: corev1.PodTemplateSpec{
			ObjectMeta: metav1.ObjectMeta{Labels: maps.Clone(server.Labels), Annotations: maps.Clone(server.Annotations)},
			Spec:       *server.Spec.DeepCopy(),
		},
	}, executor}, nil
}

func executorPodSetFor(connect *spark.SparkConnect) (kueue.PodSet, error) {
	// These options change the Pods Spark creates after Kueue has reserved
	// quota. Require the corresponding structured fields instead.
	for _, key := range slices.Sorted(maps.Keys(connect.Spec.SparkConf)) {
		switch {
		case key == "spark.executor.resource.gpu.discoveryScript" && connect.Spec.Executor.GPU != nil:
			// Discovery identifies the GPUs requested through spec.executor.gpu.
			continue
		case strings.HasPrefix(key, "spark.executor.resource."):
			return kueue.PodSet{}, fmt.Errorf("unsupported spec.sparkConf[%s]: use spec.executor.gpu for GPUs", key)
		case strings.HasPrefix(key, "spark.kubernetes.node.selector."), strings.HasPrefix(key, "spark.kubernetes.executor.node.selector."):
			return kueue.PodSet{}, fmt.Errorf("unsupported spec.sparkConf[%s]: set nodeSelector in the Pod templates", key)
		case key == "spark.kubernetes.executor.podTemplateFile":
			return kueue.PodSet{}, fmt.Errorf("unsupported spec.sparkConf[%s]: use spec.executor.template", key)
		}
	}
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
