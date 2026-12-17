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

package flinkdeployment

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/validation/field"
	"sigs.k8s.io/controller-runtime/pkg/client"

	flinkv1beta1 "sigs.k8s.io/kueue-addons/integrations/flink/apis/v1beta1"
	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta2"
)

const (
	mainContainerName = "flink-main-container"

	confDefaultParallelism               = "parallelism.default"
	confTaskSlots                        = "taskmanager.numberOfTaskSlots"
	confSchedulerMode                    = "scheduler-mode"
	confAutoscalerEnabled                = "job.autoscaler.enabled"
	confOldAutoscalerEnabled             = "kubernetes.operator.job.autoscaler.enabled"
	confAutoscalerScalingEnabled         = "job.autoscaler.scaling.enabled"
	confOldAutoscalerScalingEnabled      = "kubernetes.operator.job.autoscaler.scaling.enabled"
	confAutoscalerMemoryTuningEnabled    = "job.autoscaler.memory.tuning.enabled"
	confOldAutoscalerMemoryTuningEnabled = "kubernetes.operator.job.autoscaler.memory.tuning.enabled"
	confMergeArraysByName                = "kubernetes.operator.pod-template.merge-arrays-by-name"
	confJMShutdownTTL                    = "kubernetes.operator.jm-deployment.shutdown-ttl"
	confHAType                           = "high-availability.type"
	confOldHAType                        = "high-availability"

	maxConfigDepth = 16
	maxConfigKeys  = 1024
)

var (
	specPath               = field.NewPath("spec")
	jobPath                = specPath.Child("job")
	flinkConfigurationPath = specPath.Child("flinkConfiguration")
	jobManagerPath         = specPath.Child("jobManager")
	taskManagerPath        = specPath.Child("taskManager")
)

func (j *flinkDeployment) buildPodSets(ctx context.Context) ([]kueue.PodSet, field.ErrorList) {
	podSets, fieldErrs, _ := j.buildPodSetsForClient(ctx, nil)
	return podSets, fieldErrs
}

func (j *flinkDeployment) buildPodSetsForClient(ctx context.Context, c client.Client) ([]kueue.PodSet, field.ErrorList, error) {
	conf, err := flattenFlinkConfiguration(j.Spec.FlinkConfiguration)
	if err != nil {
		return nil, field.ErrorList{field.Invalid(flinkConfigurationPath, "", err.Error())}, nil
	}
	byName := strings.EqualFold(conf[confMergeArraysByName], "true")

	var errs field.ErrorList
	podSets := make([]kueue.PodSet, podSetsCount)

	var jm flinkv1beta1.JobManagerSpec
	if j.Spec.JobManager != nil {
		jm = *j.Spec.JobManager
	}
	jmTemplate, jmErrs := buildPodTemplate(jobManagerPath, j.Spec.PodTemplate, jm.PodTemplate, jm.Resources, jm.Resource, byName)
	errs = append(errs, jmErrs...)
	podSets[jobManagerPodSetIndex] = kueue.PodSet{
		Name:     jobManagerPodSetName,
		Template: jmTemplate,
		Count:    max(jm.Replicas, 1),
	}

	var tm flinkv1beta1.TaskManagerSpec
	if j.Spec.TaskManager != nil {
		tm = *j.Spec.TaskManager
	}
	tmTemplate, tmErrs := buildPodTemplate(taskManagerPath, j.Spec.PodTemplate, tm.PodTemplate, tm.Resources, tm.Resource, byName)
	errs = append(errs, tmErrs...)
	tmCount, countErr, listErr := j.numTaskManagers(ctx, c, conf)
	if listErr != nil {
		return nil, nil, listErr
	}
	if countErr != nil {
		errs = append(errs, countErr)
	}
	podSets[taskManagerPodSetIndex] = kueue.PodSet{
		Name:     taskManagerPodSetName,
		Template: tmTemplate,
		Count:    tmCount,
	}

	if len(errs) > 0 {
		return nil, errs, nil
	}
	return podSets, nil, nil
}

// taskManagerCount follows the operator: without replicas, the TaskManagers
// are as many as needed to give each parallel task a slot.
func (j *flinkDeployment) taskManagerCount(conf map[string]string) (int32, *field.Error) {
	if j.Spec.TaskManager != nil && j.Spec.TaskManager.Replicas != nil {
		replicas := *j.Spec.TaskManager.Replicas
		if replicas < 1 {
			return 0, field.Invalid(taskManagerPath.Child("replicas"), replicas, "must be greater than or equal to 1")
		}
		return replicas, nil
	}

	var parallelism int32
	if j.Spec.Job != nil {
		parallelism = j.Spec.Job.Parallelism
	}
	if parallelism <= 0 {
		var err *field.Error
		if parallelism, err = positiveConfInt(conf, confDefaultParallelism); err != nil {
			return 0, err
		}
	}
	slots, err := positiveConfInt(conf, confTaskSlots)
	if err != nil {
		return 0, err
	}
	return (parallelism-1)/slots + 1, nil
}

func positiveConfInt(conf map[string]string, key string) (int32, *field.Error) {
	value, found := conf[key]
	if !found {
		return 1, nil
	}
	n, err := strconv.ParseInt(strings.TrimSpace(value), 10, 32)
	if err != nil || n < 1 {
		return 0, field.Invalid(flinkConfigurationPath.Key(key), value, "must be a positive integer")
	}
	return int32(n), nil
}

func buildPodTemplate(
	path *field.Path,
	common, component *corev1.PodTemplateSpec,
	resources *corev1.ResourceRequirements,
	resource *flinkv1beta1.Resource,
	byName bool,
) (corev1.PodTemplateSpec, field.ErrorList) {
	template, err := mergePodTemplates(common, component, byName)
	if err != nil {
		return corev1.PodTemplateSpec{}, field.ErrorList{field.Invalid(path.Child("podTemplate"), "", err.Error())}
	}
	requests, limits, errs := componentResources(path, resources, resource)
	if len(errs) > 0 {
		return corev1.PodTemplateSpec{}, errs
	}

	idx := -1
	for i := range template.Spec.Containers {
		if template.Spec.Containers[i].Name == mainContainerName {
			idx = i
			break
		}
	}
	if idx < 0 {
		template.Spec.Containers = append([]corev1.Container{{Name: mainContainerName}}, template.Spec.Containers...)
		idx = 0
	}
	setResources(&template.Spec.Containers[idx].Resources, requests, limits)
	return template, nil
}

// mergePodTemplates merges the component template into the common one the way
// the operator does: objects merge key by key, the component wins on scalars,
// and arrays are concatenated, or merged by element name when byName is set.
func mergePodTemplates(common, component *corev1.PodTemplateSpec, byName bool) (corev1.PodTemplateSpec, error) {
	var merged map[string]any
	for _, t := range []*corev1.PodTemplateSpec{common, component} {
		if t == nil {
			continue
		}
		m, err := toJSONMap(t)
		if err != nil {
			return corev1.PodTemplateSpec{}, err
		}
		if merged == nil {
			merged = m
		} else {
			mergeJSON(merged, m, byName)
		}
	}
	var out corev1.PodTemplateSpec
	if merged == nil {
		return out, nil
	}
	raw, err := json.Marshal(merged)
	if err != nil {
		return out, err
	}
	err = json.Unmarshal(raw, &out)
	return out, err
}

func toJSONMap(v any) (map[string]any, error) {
	raw, err := json.Marshal(v)
	if err != nil {
		return nil, err
	}
	var m map[string]any
	err = json.Unmarshal(raw, &m)
	return m, err
}

func mergeJSON(to, from map[string]any, byName bool) {
	for k, fromValue := range from {
		if fromValue == nil {
			continue
		}
		switch fv := fromValue.(type) {
		case map[string]any:
			if tv, ok := to[k].(map[string]any); ok {
				mergeJSON(tv, fv, byName)
				continue
			}
		case []any:
			if tv, ok := to[k].([]any); ok {
				to[k] = mergeJSONArrays(tv, fv, byName)
				continue
			}
		}
		to[k] = fromValue
	}
}

func mergeJSONArrays(to, from []any, byName bool) []any {
	if !byName {
		return append(to, from...)
	}
	named := make(map[string]map[string]any)
	for _, e := range to {
		if obj, ok := e.(map[string]any); ok {
			if name, ok := obj["name"].(string); ok {
				named[name] = obj
			}
		}
	}
	for _, e := range from {
		if obj, ok := e.(map[string]any); ok {
			if name, ok := obj["name"].(string); ok {
				if target, found := named[name]; found {
					mergeJSON(target, obj, byName)
					continue
				}
			}
		}
		to = append(to, e)
	}
	return to
}

// flattenFlinkConfiguration returns the configuration with dotted keys and
// string values. The operator accepts both "a.b: v" and nested "a: {b: v}".
func flattenFlinkConfiguration(conf *runtime.RawExtension) (map[string]string, error) {
	out := make(map[string]string)
	if conf == nil || len(conf.Raw) == 0 || bytes.Equal(conf.Raw, []byte("null")) {
		return out, nil
	}
	dec := json.NewDecoder(bytes.NewReader(conf.Raw))
	dec.UseNumber()
	var m map[string]any
	if err := dec.Decode(&m); err != nil {
		return nil, err
	}
	if dec.More() {
		return nil, errors.New("unexpected trailing tokens in flinkConfiguration")
	}
	if err := flattenInto(out, "", m, 0); err != nil {
		return nil, err
	}
	return out, nil
}

func flattenInto(out map[string]string, prefix string, m map[string]any, depth int) error {
	if depth > maxConfigDepth {
		return errors.New("flinkConfiguration exceeds maximum nesting depth")
	}
	for k, v := range m {
		key := prefix + k
		switch tv := v.(type) {
		case map[string]any:
			if err := flattenInto(out, key+".", tv, depth+1); err != nil {
				return err
			}
		case string:
			if err := putFlattenedKey(out, key, tv); err != nil {
				return err
			}
		case json.Number:
			if err := putFlattenedKey(out, key, tv.String()); err != nil {
				return err
			}
		case bool:
			if err := putFlattenedKey(out, key, strconv.FormatBool(tv)); err != nil {
				return err
			}
		}
	}
	return nil
}

func putFlattenedKey(out map[string]string, key, value string) error {
	if _, exists := out[key]; exists {
		return fmt.Errorf("duplicate flinkConfiguration key %q", key)
	}
	if len(out) >= maxConfigKeys {
		return errors.New("flinkConfiguration exceeds maximum key count")
	}
	out[key] = value
	return nil
}
