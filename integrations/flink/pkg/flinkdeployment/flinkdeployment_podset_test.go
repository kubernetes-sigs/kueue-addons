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
	"fmt"
	"testing"

	"github.com/google/go-cmp/cmp"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/apimachinery/pkg/runtime"

	flinkv1beta1 "sigs.k8s.io/kueue-addons/integrations/flink/apis/v1beta1"
	"sigs.k8s.io/kueue-addons/integrations/flink/pkg/testingflink"
)

func mainContainer(cpu, memory string) corev1.Container {
	resources := corev1.ResourceList{
		corev1.ResourceCPU:    resource.MustParse(cpu),
		corev1.ResourceMemory: resource.MustParse(memory),
	}
	return corev1.Container{
		Name:      mainContainerName,
		Resources: corev1.ResourceRequirements{Requests: resources, Limits: resources.DeepCopy()},
	}
}

func TestBuildPodSetsCounts(t *testing.T) {
	testCases := map[string]struct {
		flink           *flinkv1beta1.FlinkDeployment
		wantJobManagers int32
		wantTaskManager int32
	}{
		"defaults": {
			flink:           testingflink.MakeFlinkDeployment("flink", "ns").Obj(),
			wantJobManagers: 1,
			wantTaskManager: 1,
		},
		"explicit replicas": {
			flink:           testingflink.MakeFlinkDeployment("flink", "ns").JobManagerReplicas(2).TaskManagerReplicas(5).Parallelism(100).Obj(),
			wantJobManagers: 2,
			wantTaskManager: 5,
		},
		"derived from parallelism and task slots": {
			flink: testingflink.MakeFlinkDeployment("flink", "ns").Parallelism(10).
				FlinkConfiguration(map[string]any{"taskmanager.numberOfTaskSlots": "4"}).Obj(),
			wantJobManagers: 1,
			wantTaskManager: 3,
		},
		"derived from nested taskmanager slots": {
			flink: testingflink.MakeFlinkDeployment("flink", "ns").Parallelism(6).
				FlinkConfiguration(map[string]any{
					"taskmanager": map[string]any{"numberOfTaskSlots": 2},
				}).Obj(),
			wantJobManagers: 1,
			wantTaskManager: 3,
		},
		"explicit replicas with zero parallelism": {
			flink:           testingflink.MakeFlinkDeployment("flink", "ns").TaskManagerReplicas(2).Parallelism(0).Obj(),
			wantJobManagers: 1,
			wantTaskManager: 2,
		},
	}
	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			podSets, errs := fromObject(tc.flink).buildPodSets()
			if len(errs) > 0 {
				t.Fatalf("buildPodSets() errors: %v", errs)
			}
			if got := podSets[jobManagerPodSetIndex]; got.Name != jobManagerPodSetName || got.Count != tc.wantJobManagers {
				t.Errorf("JobManager PodSet = %s x%d, want %s x%d", got.Name, got.Count, jobManagerPodSetName, tc.wantJobManagers)
			}
			if got := podSets[taskManagerPodSetIndex]; got.Name != taskManagerPodSetName || got.Count != tc.wantTaskManager {
				t.Errorf("TaskManager PodSet = %s x%d, want %s x%d", got.Name, got.Count, taskManagerPodSetName, tc.wantTaskManager)
			}
		})
	}
}

func TestBuildPodSetsTemplates(t *testing.T) {
	sidecar := corev1.Container{Name: "sidecar", Image: "sidecar"}
	flink := testingflink.MakeFlinkDeployment("flink", "ns").
		JobManagerResource(&flinkv1beta1.Resource{CPU: new(0.5), Memory: "1g", EphemeralStorage: "1Gi"}).
		PodTemplate(&corev1.PodTemplateSpec{
			Labels: map[string]string{"team": "a", "tier": "common"},
			Spec: corev1.PodSpec{
				NodeSelector: map[string]string{"disk": "ssd"},
				Containers:   []corev1.Container{{Name: mainContainerName, Image: "flink"}},
			},
		}).
		TaskManagerPodTemplate(&corev1.PodTemplateSpec{
			Labels: map[string]string{"tier": "tm"},
			Spec:   corev1.PodSpec{Containers: []corev1.Container{sidecar}},
		}).Obj()

	podSets, errs := fromObject(flink).buildPodSets()
	if len(errs) > 0 {
		t.Fatalf("buildPodSets() errors: %v", errs)
	}

	jmMain := mainContainer("500m", "1Gi")
	jmMain.Image = "flink"
	jmMain.Resources.Requests[corev1.ResourceEphemeralStorage] = resource.MustParse("1Gi")
	jmMain.Resources.Limits[corev1.ResourceEphemeralStorage] = resource.MustParse("1Gi")
	wantJM := corev1.PodTemplateSpec{
		Labels: map[string]string{"team": "a", "tier": "common"},
		Spec: corev1.PodSpec{
			NodeSelector: map[string]string{"disk": "ssd"},
			Containers:   []corev1.Container{jmMain},
		},
	}
	tmMain := mainContainer("1", "2Gi")
	tmMain.Image = "flink"
	wantTM := corev1.PodTemplateSpec{
		Labels: map[string]string{"team": "a", "tier": "tm"},
		Spec: corev1.PodSpec{
			NodeSelector: map[string]string{"disk": "ssd"},
			Containers:   []corev1.Container{tmMain, sidecar},
		},
	}
	if diff := cmp.Diff(wantJM, podSets[jobManagerPodSetIndex].Template); diff != "" {
		t.Errorf("JobManager template mismatch (-want +got):\n%s", diff)
	}
	if diff := cmp.Diff(wantTM, podSets[taskManagerPodSetIndex].Template); diff != "" {
		t.Errorf("TaskManager template mismatch (-want +got):\n%s", diff)
	}
}

func TestMergePodTemplatesByName(t *testing.T) {
	common := &corev1.PodTemplateSpec{Spec: corev1.PodSpec{Containers: []corev1.Container{
		{Name: mainContainerName, Image: "flink", Env: []corev1.EnvVar{{Name: "A", Value: "1"}}},
	}}}
	component := &corev1.PodTemplateSpec{Spec: corev1.PodSpec{Containers: []corev1.Container{
		{Name: mainContainerName, Env: []corev1.EnvVar{{Name: "A", Value: "2"}, {Name: "B", Value: "3"}}},
	}}}
	testCases := map[string]struct {
		byName bool
		want   []corev1.Container
	}{
		"concatenate": {
			want: []corev1.Container{
				{Name: mainContainerName, Image: "flink", Env: []corev1.EnvVar{{Name: "A", Value: "1"}}},
				{Name: mainContainerName, Env: []corev1.EnvVar{{Name: "A", Value: "2"}, {Name: "B", Value: "3"}}},
			},
		},
		"by name": {
			byName: true,
			want: []corev1.Container{
				{Name: mainContainerName, Image: "flink", Env: []corev1.EnvVar{{Name: "A", Value: "2"}, {Name: "B", Value: "3"}}},
			},
		},
	}
	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			got, err := mergePodTemplates(common, component, tc.byName)
			if err != nil {
				t.Fatalf("mergePodTemplates() error: %v", err)
			}
			if diff := cmp.Diff(tc.want, got.Spec.Containers); diff != "" {
				t.Errorf("containers mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func TestParseMemory(t *testing.T) {
	testCases := map[string]struct {
		in      string
		want    string
		wantErr bool
	}{
		"flink mebibytes":                        {in: "2048m", want: "2Gi"},
		"flink gibibytes":                        {in: "2 gb", want: "2Gi"},
		"flink rounds down":                      {in: "1536k", want: "1Mi"},
		"flink bytes":                            {in: "1073741824", want: "1Gi"},
		"kubernetes quantity":                    {in: "1.5Gi", want: "1536Mi"},
		"kubernetes quantity rounds down":        {in: "1.5G", want: "1430Mi"},
		"kubernetes quantity below one mebibyte": {in: "512Ki", wantErr: true},
		"below one mebibyte":                     {in: "512k", wantErr: true},
		"unknown unit":                           {in: "2 parsecs", wantErr: true},
		"zero quantity":                          {in: "0Gi", wantErr: true},
		"garbage":                                {in: "lots", wantErr: true},
	}
	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			got, err := parseMemory(tc.in)
			if tc.wantErr {
				if err == nil {
					t.Errorf("parseMemory(%q) = %s, want an error", tc.in, got.String())
				}
				return
			}
			if err != nil {
				t.Fatalf("parseMemory(%q) error: %v", tc.in, err)
			}
			if want := resource.MustParse(tc.want); !got.Equal(want) {
				t.Errorf("parseMemory(%q) = %s, want %s", tc.in, got.String(), want.String())
			}
		})
	}
}

func TestResourceRequestsErrors(t *testing.T) {
	path := taskManagerPath.Child("resource")
	testCases := map[string]struct {
		res  *flinkv1beta1.Resource
		want []string
	}{
		"missing":  {want: []string{"spec.taskManager.resource Required value"}},
		"no cpu":   {res: &flinkv1beta1.Resource{Memory: "1g"}, want: []string{"spec.taskManager.resource.cpu Required value"}},
		"zero cpu": {res: &flinkv1beta1.Resource{CPU: new(0.0), Memory: "1g"}, want: []string{"spec.taskManager.resource.cpu Invalid value"}},
		"bad ephemeral storage": {
			res:  &flinkv1beta1.Resource{CPU: new(1.0), Memory: "1g", EphemeralStorage: "big"},
			want: []string{"spec.taskManager.resource.ephemeralStorage Invalid value"},
		},
	}
	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			_, errs := resourceRequests(path, tc.res)
			if diff := cmp.Diff(tc.want, errSummary(errs)); diff != "" {
				t.Errorf("resourceRequests() errors mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func resourceList(cpu, memory string) corev1.ResourceList {
	return corev1.ResourceList{
		corev1.ResourceCPU:    resource.MustParse(cpu),
		corev1.ResourceMemory: resource.MustParse(memory),
	}
}

func TestBuildPodSetsResourceFields(t *testing.T) {
	legacy := &flinkv1beta1.Resource{CPU: new(1.0), Memory: "1g"}
	legacyWant := corev1.ResourceRequirements{Requests: resourceList("1", "1Gi"), Limits: resourceList("1", "1Gi")}
	withStorage := resourceList("2", "2Gi")
	withStorage[corev1.ResourceEphemeralStorage] = resource.MustParse("1Gi")
	testCases := map[string]struct {
		resource  *flinkv1beta1.Resource
		resources *corev1.ResourceRequirements
		want      corev1.ResourceRequirements
		wantErrs  []string
	}{
		"only resource": {
			resource: legacy,
			want:     legacyWant,
		},
		"only resources, requests and limits": {
			resources: &corev1.ResourceRequirements{Requests: resourceList("2", "2Gi"), Limits: resourceList("3", "4Gi")},
			want:      corev1.ResourceRequirements{Requests: resourceList("2", "2Gi"), Limits: resourceList("3", "4Gi")},
		},
		"only resources, requests without limits": {
			resources: &corev1.ResourceRequirements{Requests: resourceList("2", "2Gi")},
			want:      corev1.ResourceRequirements{Requests: resourceList("2", "2Gi")},
		},
		"only resources, limits without requests": {
			resources: &corev1.ResourceRequirements{Limits: resourceList("2", "2Gi")},
			want:      corev1.ResourceRequirements{Requests: resourceList("2", "2Gi"), Limits: resourceList("2", "2Gi")},
		},
		"only resources, ephemeral storage": {
			resources: &corev1.ResourceRequirements{Requests: withStorage},
			want:      corev1.ResourceRequirements{Requests: withStorage},
		},
		"both set, resources wins": {
			resource:  legacy,
			resources: &corev1.ResourceRequirements{Requests: resourceList("2", "2Gi")},
			want:      corev1.ResourceRequirements{Requests: resourceList("2", "2Gi")},
		},
		"both set, an invalid resource is ignored": {
			resource:  &flinkv1beta1.Resource{Memory: "lots"},
			resources: &corev1.ResourceRequirements{Requests: resourceList("2", "2Gi")},
			want:      corev1.ResourceRequirements{Requests: resourceList("2", "2Gi")},
		},
		"empty resources falls back to resource": {
			resource:  legacy,
			resources: &corev1.ResourceRequirements{},
			want:      legacyWant,
		},
		"both set, an incomplete resources is reported": {
			resource:  legacy,
			resources: &corev1.ResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("2")}},
			wantErrs:  []string{"%s.resources.requests[memory] Required value"},
		},
		"resources with a zero cpu": {
			resources: &corev1.ResourceRequirements{Requests: resourceList("0", "2Gi")},
			wantErrs:  []string{"%s.resources.requests[cpu] Invalid value"},
		},
		"resources with a zero memory limit": {
			resources: &corev1.ResourceRequirements{Requests: resourceList("1", "2Gi"), Limits: resourceList("1", "0")},
			wantErrs:  []string{"%s.resources.limits[memory] Invalid value"},
		},
		"only an invalid resource is reported on resource": {
			resource: &flinkv1beta1.Resource{CPU: new(2.0), Memory: "lots"},
			wantErrs: []string{"%s.resource.memory Invalid value"},
		},
		"neither": {
			wantErrs: []string{"%s.resource Required value"},
		},
	}
	for name, tc := range testCases {
		for _, component := range []string{"jobManager", "taskManager"} {
			t.Run(name+"/"+component, func(t *testing.T) {
				wrapper := testingflink.MakeFlinkDeployment("flink", "ns")
				podSetIndex := jobManagerPodSetIndex
				if component == "jobManager" {
					wrapper.JobManagerResource(tc.resource).JobManagerResources(tc.resources)
				} else {
					podSetIndex = taskManagerPodSetIndex
					wrapper.TaskManagerResource(tc.resource).TaskManagerResources(tc.resources)
				}

				podSets, errs := fromObject(wrapper.Obj()).buildPodSets()
				var wantErrs []string
				for _, e := range tc.wantErrs {
					wantErrs = append(wantErrs, fmt.Sprintf(e, "spec."+component))
				}
				if diff := cmp.Diff(wantErrs, errSummary(errs)); diff != "" {
					t.Fatalf("buildPodSets() errors mismatch (-want +got):\n%s", diff)
				}
				if len(wantErrs) > 0 {
					return
				}
				want := corev1.Container{Name: mainContainerName, Resources: tc.want}
				if diff := cmp.Diff(want, podSets[podSetIndex].Template.Spec.Containers[0]); diff != "" {
					t.Errorf("main container mismatch (-want +got):\n%s", diff)
				}
			})
		}
	}
}

func TestTaskManagerCountNoOverflow(t *testing.T) {
	cases := map[string]struct {
		parallelism int32
		slots       string
		want        int32
	}{
		"max int32 parallelism and slots": {parallelism: 2147483647, slots: "2147483647", want: 1},
		"max int32 parallelism, 2 slots":  {parallelism: 2147483647, slots: "2", want: 1073741824},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			flink := testingflink.MakeFlinkDeployment("flink", "ns").
				Parallelism(tc.parallelism).
				FlinkConfiguration(map[string]any{confTaskSlots: tc.slots}).Obj()
			podSets, errs := fromObject(flink).buildPodSets()
			if len(errs) > 0 {
				t.Fatalf("buildPodSets() unexpected errors: %v", errs)
			}
			if diff := cmp.Diff(tc.want, podSets[taskManagerPodSetIndex].Count); diff != "" {
				t.Errorf("TaskManager count mismatch (-want,+got):\n%s", diff)
			}
		})
	}
}

func TestFlattenFlinkConfigurationValidation(t *testing.T) {
	cases := map[string]struct {
		raw     string
		wantErr bool
	}{
		"duplicate flat and nested key": {
			raw:     `{"job.autoscaler.enabled":"false","job":{"autoscaler":{"enabled":"true"}}}`,
			wantErr: true,
		},
		"deeply nested config rejected": {
			raw:     `{"a":{"b":{"c":{"d":{"e":{"f":{"g":{"h":{"i":{"j":{"k":{"l":{"m":{"n":{"o":{"p":{"q":{"r":"1"}}}}}}}}}}}}}}}}}}`,
			wantErr: true,
		},
		"trailing json tokens rejected": {
			raw:     `{"a":"1"}{"b":"2"}`,
			wantErr: true,
		},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			flink := testingflink.MakeFlinkDeployment("flink", "ns").Obj()
			flink.Spec.FlinkConfiguration = &runtime.RawExtension{Raw: []byte(tc.raw)}
			_, errs := fromObject(flink).buildPodSets()
			if (len(errs) > 0) != tc.wantErr {
				t.Errorf("buildPodSets() errs = %v, wantErr = %v", errs, tc.wantErr)
			}
		})
	}
}

func TestLegacyNegativeEphemeralStorageRejected(t *testing.T) {
	flink := testingflink.MakeFlinkDeployment("flink", "ns").
		TaskManagerResource(&flinkv1beta1.Resource{CPU: new(1.0), Memory: "1024m", EphemeralStorage: "-1Gi"}).Obj()
	_, errs := fromObject(flink).buildPodSets()
	if diff := cmp.Diff([]string{"spec.taskManager.resource.ephemeralStorage Invalid value"}, errSummary(errs)); diff != "" {
		t.Errorf("errors mismatch (-want,+got):\n%s", diff)
	}
}
