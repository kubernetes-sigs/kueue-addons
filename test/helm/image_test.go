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

package helm

import (
	"testing"

	chart "helm.sh/helm/v4/pkg/chart/v2"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

// populatorManager is the manager container of the Populator Deployment.
const populatorManager = "kueue-populator-kueue-populator.manager"

// oldPackagedPopulatorChart and newPackagedPopulatorChart stand in for two
// packaged Populator chart releases.
func oldPackagedPopulatorChart(t *testing.T) *chart.Chart {
	t.Helper()
	return packagedPopulatorChart(t, "v0.0.1")
}

func newPackagedPopulatorChart(t *testing.T) *chart.Chart {
	t.Helper()
	return packagedPopulatorChart(t, "v0.0.2")
}

// packagedPopulatorChart stands in for a packaged Populator chart release,
// which has an empty image tag so that the image follows the chart's appVersion.
func packagedPopulatorChart(t *testing.T, appVersion string) *chart.Chart {
	t.Helper()
	c := populatorChart(t)
	c.Metadata.AppVersion = appVersion
	if err := unstructured.SetNestedField(c.Values, "", "kueuePopulator", "image", "tag"); err != nil {
		t.Fatalf("Setting the Populator image tag: %v", err)
	}
	return c
}

const (
	// priorityBoosterRelease is the release name that the Priority Booster
	// chart README installs with.
	priorityBoosterRelease = "kueue-priority-booster"
	// priorityBoosterManager is the manager container of the Priority Booster Deployment.
	priorityBoosterManager = "kueue-priority-booster-kueue-priority-booster.manager"
)

// oldPackagedPriorityBoosterChart and newPackagedPriorityBoosterChart stand in
// for two packaged Priority Booster chart releases.
func oldPackagedPriorityBoosterChart(t *testing.T) *chart.Chart {
	t.Helper()
	return packagedPriorityBoosterChart(t, "v0.0.1")
}

func newPackagedPriorityBoosterChart(t *testing.T) *chart.Chart {
	t.Helper()
	return packagedPriorityBoosterChart(t, "v0.0.2")
}

// packagedPriorityBoosterChart stands in for a packaged Priority Booster chart
// release, which has an empty image tag so that the image follows the chart's
// appVersion.
func packagedPriorityBoosterChart(t *testing.T, appVersion string) *chart.Chart {
	t.Helper()
	c := priorityBoosterChart(t)
	c.Metadata.AppVersion = appVersion
	if err := unstructured.SetNestedField(c.Values, "", "kueuePriorityBooster", "image", "tag"); err != nil {
		t.Fatalf("Setting the Priority Booster image tag: %v", err)
	}
	return c
}

func TestImageTagsAcrossUpgrades(t *testing.T) {
	runCases(t, map[string]upgradeCase{
		"Populator default tag follows the new appVersion with --reuse-values": {
			steps: []step{
				install(oldPackagedPopulatorChart, ""),
				reuseValues(newPackagedPopulatorChart, ""),
			},
			images: map[string]string{
				populatorManager: "us-central1-docker.pkg.dev/k8s-staging-images/kueue-addons/kueue-populator:v0.0.2",
			},
		},
		"Populator preserves an explicit image tag": {
			steps: []step{
				install(oldPackagedPopulatorChart, `kueuePopulator: {image: {tag: custom}}`),
				reuseValues(newPackagedPopulatorChart, ""),
			},
			images: map[string]string{
				populatorManager: "us-central1-docker.pkg.dev/k8s-staging-images/kueue-addons/kueue-populator:custom",
			},
		},
		"Populator preserves a zero image tag": {
			steps: []step{
				install(oldPackagedPopulatorChart, `kueuePopulator: {image: {tag: 0}}`),
			},
			images: map[string]string{
				populatorManager: "us-central1-docker.pkg.dev/k8s-staging-images/kueue-addons/kueue-populator:0",
			},
		},
		"Priority Booster default tag follows the new appVersion with --reuse-values": {
			release: priorityBoosterRelease,
			steps: []step{
				install(oldPackagedPriorityBoosterChart, ""),
				reuseValues(newPackagedPriorityBoosterChart, ""),
			},
			images: map[string]string{
				priorityBoosterManager: "us-central1-docker.pkg.dev/k8s-staging-images/kueue-addons/kueue-priority-booster:v0.0.2",
			},
		},
		"Priority Booster preserves an explicit image tag": {
			release: priorityBoosterRelease,
			steps: []step{
				install(oldPackagedPriorityBoosterChart, `kueuePriorityBooster: {image: {tag: custom}}`),
				reuseValues(newPackagedPriorityBoosterChart, ""),
			},
			images: map[string]string{
				priorityBoosterManager: "us-central1-docker.pkg.dev/k8s-staging-images/kueue-addons/kueue-priority-booster:custom",
			},
		},
		"Priority Booster preserves a zero image tag": {
			release: priorityBoosterRelease,
			steps: []step{
				install(oldPackagedPriorityBoosterChart, `kueuePriorityBooster: {image: {tag: 0}}`),
			},
			images: map[string]string{
				priorityBoosterManager: "us-central1-docker.pkg.dev/k8s-staging-images/kueue-addons/kueue-priority-booster:0",
			},
		},
	})
}
