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
	"errors"
	"maps"
	"math"
	"slices"
	"strconv"
	"strings"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/apimachinery/pkg/util/validation/field"

	flinkv1beta1 "sigs.k8s.io/kueue-addons/integrations/flink/apis/v1beta1"
)

var flinkMemoryUnits = map[string]int64{
	"":          1,
	"b":         1,
	"bytes":     1,
	"k":         1 << 10,
	"kb":        1 << 10,
	"kibibytes": 1 << 10,
	"m":         1 << 20,
	"mb":        1 << 20,
	"mebibytes": 1 << 20,
	"g":         1 << 30,
	"gb":        1 << 30,
	"gibibytes": 1 << 30,
	"t":         1 << 40,
	"tb":        1 << 40,
	"tebibytes": 1 << 40,
}

var errInvalidMemorySize = errors.New("invalid memory size")

// componentResources returns the requests and limits of a component's main
// container. A non-empty resources wins over the legacy resource, which is
// read only when resources has no requests and no limits.
func componentResources(path *field.Path, resources *corev1.ResourceRequirements, legacy *flinkv1beta1.Resource) (requests, limits corev1.ResourceList, errs field.ErrorList) {
	if resources != nil && len(resources.Requests)+len(resources.Limits) > 0 {
		return resourcesRequirements(path.Child("resources"), resources)
	}
	requests, errs = resourceRequests(path.Child("resource"), legacy)
	return requests, requests, errs
}

// resourcesRequirements reads Kubernetes resource requirements. A resource
// missing from requests defaults to its limit, as in a pod. cpu and memory
// are required and must be greater than 0. Other quantities must not be negative.
func resourcesRequirements(path *field.Path, res *corev1.ResourceRequirements) (requests, limits corev1.ResourceList, errs field.ErrorList) {
	requests = res.Requests.DeepCopy()
	if requests == nil {
		requests = corev1.ResourceList{}
	}
	for name, quantity := range res.Limits {
		if _, found := requests[name]; !found {
			requests[name] = quantity.DeepCopy()
		}
	}
	for _, name := range []corev1.ResourceName{corev1.ResourceCPU, corev1.ResourceMemory} {
		if _, found := requests[name]; !found {
			errs = append(errs, field.Required(path.Child("requests").Key(string(name)), "set it in requests or limits"))
		}
	}
	errs = append(errs, validQuantities(path.Child("requests"), res.Requests)...)
	errs = append(errs, validQuantities(path.Child("limits"), res.Limits)...)
	return requests, res.Limits.DeepCopy(), errs
}

func validQuantities(path *field.Path, list corev1.ResourceList) field.ErrorList {
	var errs field.ErrorList
	for _, name := range slices.Sorted(maps.Keys(list)) {
		quantity := list[name]
		switch {
		case (name == corev1.ResourceCPU || name == corev1.ResourceMemory) && quantity.Sign() <= 0:
			errs = append(errs, field.Invalid(path.Key(string(name)), quantity.String(), "must be greater than 0"))
		case quantity.Sign() < 0:
			errs = append(errs, field.Invalid(path.Key(string(name)), quantity.String(), "must not be negative"))
		}
	}
	return errs
}

// resourceRequests returns the container requests the operator sets for a
// component: cpu and memory are required, ephemeral storage is optional.
func resourceRequests(path *field.Path, res *flinkv1beta1.Resource) (corev1.ResourceList, field.ErrorList) {
	if res == nil {
		return nil, field.ErrorList{field.Required(path, "cpu and memory must be set in resources or resource")}
	}
	var errs field.ErrorList
	requests := corev1.ResourceList{}

	switch {
	case res.CPU == nil:
		errs = append(errs, field.Required(path.Child("cpu"), ""))
	case *res.CPU <= 0 || math.IsInf(*res.CPU, 0) || math.IsNaN(*res.CPU):
		errs = append(errs, field.Invalid(path.Child("cpu"), *res.CPU, "must be greater than 0"))
	default:
		cpu, err := resource.ParseQuantity(strconv.FormatFloat(*res.CPU, 'f', -1, 64))
		if err != nil {
			errs = append(errs, field.Invalid(path.Child("cpu"), *res.CPU, err.Error()))
		} else {
			requests[corev1.ResourceCPU] = cpu
		}
	}

	if res.Memory == "" {
		errs = append(errs, field.Required(path.Child("memory"), ""))
	} else if memory, err := parseMemory(res.Memory); err != nil {
		errs = append(errs, field.Invalid(path.Child("memory"), res.Memory, err.Error()))
	} else {
		requests[corev1.ResourceMemory] = memory
	}

	if res.EphemeralStorage != "" {
		storage, err := resource.ParseQuantity(res.EphemeralStorage)
		switch {
		case err != nil:
			errs = append(errs, field.Invalid(path.Child("ephemeralStorage"), res.EphemeralStorage, err.Error()))
		case storage.Sign() < 0:
			errs = append(errs, field.Invalid(path.Child("ephemeralStorage"), res.EphemeralStorage, "must not be negative"))
		default:
			requests[corev1.ResourceEphemeralStorage] = storage
		}
	}
	return requests, errs
}

// parseMemory reads a Flink memory size ("2048m", "2 gb") and falls back to a
// Kubernetes quantity ("2Gi"). Like the operator, it requests whole MiB.
func parseMemory(s string) (resource.Quantity, error) {
	bytes, err := parseFlinkMemorySize(s)
	if err != nil {
		q, qErr := resource.ParseQuantity(s)
		if qErr != nil {
			return resource.Quantity{}, errInvalidMemorySize
		}
		bytes = q.Value()
	}
	if mib := bytes >> 20; mib > 0 {
		return *resource.NewQuantity(mib<<20, resource.BinarySI), nil
	}
	return resource.Quantity{}, errInvalidMemorySize
}

func parseFlinkMemorySize(s string) (int64, error) {
	s = strings.TrimSpace(s)
	end := 0
	for end < len(s) && s[end] >= '0' && s[end] <= '9' {
		end++
	}
	if end == 0 {
		return 0, errInvalidMemorySize
	}
	n, err := strconv.ParseInt(s[:end], 10, 64)
	if err != nil {
		return 0, errInvalidMemorySize
	}
	unit, found := flinkMemoryUnits[strings.ToLower(strings.TrimSpace(s[end:]))]
	if !found || n > math.MaxInt64/unit {
		return 0, errInvalidMemorySize
	}
	return n * unit, nil
}

// setResources sets the component's requests and limits over the values of the
// pod template.
func setResources(r *corev1.ResourceRequirements, requests, limits corev1.ResourceList) {
	if r.Requests == nil {
		r.Requests = corev1.ResourceList{}
	}
	maps.Copy(r.Requests, requests)
	if len(limits) == 0 {
		return
	}
	if r.Limits == nil {
		r.Limits = corev1.ResourceList{}
	}
	maps.Copy(r.Limits, limits)
}
