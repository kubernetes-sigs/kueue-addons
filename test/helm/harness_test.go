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

// Package helm tests how configuration values and image tags carry across Helm
// upgrades of the charts in charts/. It runs Helm's install and upgrade actions
// with in-memory release storage and a fake Kubernetes client, so no cluster is
// needed.
package helm

import (
	"fmt"
	"io"
	"log/slog"
	"path/filepath"
	"strings"
	"testing"

	"github.com/google/go-cmp/cmp"
	"helm.sh/helm/v4/pkg/action"
	"helm.sh/helm/v4/pkg/chart/common"
	chart "helm.sh/helm/v4/pkg/chart/v2"
	"helm.sh/helm/v4/pkg/chart/v2/loader"
	kubefake "helm.sh/helm/v4/pkg/kube/fake"
	release "helm.sh/helm/v4/pkg/release/v1"
	releaseutil "helm.sh/helm/v4/pkg/release/v1/util"
	"helm.sh/helm/v4/pkg/storage"
	"helm.sh/helm/v4/pkg/storage/driver"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"sigs.k8s.io/yaml"
)

const (
	// releaseName is the release name that the Populator chart README installs
	// with. Cases for other charts set upgradeCase.release.
	releaseName = "kueue-populator"
	namespace   = "kueue-system"
	absent      = "<absent>"

	// The Kueue chart uses the release name as its full name when the release
	// name contains "kueue".
	kueueConfigMap     = "kueue-populator-manager-config"
	populatorConfigMap = "kueue-populator-kueue-populator-config"
)

var (
	populatorDir       = filepath.Join("..", "..", "charts", "kueue-populator")
	priorityBoosterDir = filepath.Join("..", "..", "charts", "kueue-priority-booster")
)

// A chartBuilder returns a fresh chart for each step, because upgrades with
// reuse flags replace a chart's values in place.
type chartBuilder func(t *testing.T) *chart.Chart

// populatorChart loads the Populator chart with the Kueue chart that
// `helm dependency build` downloaded into its charts directory.
func populatorChart(t *testing.T) *chart.Chart {
	t.Helper()
	return loadChart(t, populatorDir)
}

// priorityBoosterChart loads the Priority Booster chart with the Kueue chart
// that `helm dependency build` downloaded into its charts directory.
func priorityBoosterChart(t *testing.T) *chart.Chart {
	t.Helper()
	return loadChart(t, priorityBoosterDir)
}

func loadChart(t *testing.T, dir string) *chart.Chart {
	t.Helper()
	c, err := loader.Load(dir)
	if err != nil {
		t.Fatalf("Loading the chart in %s: %v", dir, err)
	}
	if len(c.Dependencies()) == 0 {
		t.Fatalf("The chart in %s has no Kueue dependency; run make helm-unit-test, or helm dependency build %s", dir, dir)
	}
	return c
}

// kueueChart is the Kueue chart that the Populator chart depends on.
func kueueChart(t *testing.T) *chart.Chart {
	t.Helper()
	for _, d := range populatorChart(t).Dependencies() {
		if d.Name() == "kueue" {
			return d
		}
	}
	t.Fatal("The Populator chart has no kueue dependency")
	return nil
}

// legacyYAMLChart stands in for a Kueue chart release before structured
// overrides, whose values shipped the manager configuration as a YAML string.
func legacyYAMLChart(t *testing.T) *chart.Chart {
	t.Helper()
	c := kueueChart(t)
	c.Values["managerConfig"] = map[string]any{"controllerManagerConfigYaml": `apiVersion: config.kueue.x-k8s.io/v1beta2
kind: Configuration
clientConnection:
  qps: 50
  burst: 100
`}
	return c
}

// legacyPopulatorChart is the Populator chart with a Kueue dependency from
// before structured overrides.
func legacyPopulatorChart(t *testing.T) *chart.Chart {
	t.Helper()
	c := populatorChart(t)
	c.SetDependencies(legacyYAMLChart(t))
	return c
}

// wrapperDefaultChart is the Populator chart with a structured override in
// its own values, as a wrapper chart would ship.
func wrapperDefaultChart(t *testing.T) *chart.Chart {
	t.Helper()
	c := populatorChart(t)
	kueueValues, ok := c.Values["kueue"].(map[string]any)
	if !ok {
		t.Fatalf("Populator values.kueue is %T, want a map", c.Values["kueue"])
	}
	kueueValues["managerConfig"] = map[string]any{
		"structuredOverrides": map[string]any{"clientConnection": map[string]any{"qps": 600}},
	}
	return c
}

type helmCommand int

const (
	installCommand helmCommand = iota
	reuseValuesCommand
	resetThenReuseValuesCommand
)

func (c helmCommand) String() string {
	return [...]string{
		"install",
		"upgrade --reuse-values",
		"upgrade --reset-then-reuse-values",
	}[c]
}

type step struct {
	command helmCommand
	chart   chartBuilder
	values  string
}

func install(c chartBuilder, values string) step { return step{installCommand, c, values} }

func reuseValues(c chartBuilder, values string) step { return step{reuseValuesCommand, c, values} }

func resetThenReuseValues(c chartBuilder, values string) step {
	return step{resetThenReuseValuesCommand, c, values}
}

// upgradeCase runs its steps against one release and checks dotted paths in
// the rendered Kueue and Populator manager configurations and container
// images of the last release. The release is named release, or releaseName.
// With noKueueConfig, the Kueue manager ConfigMap must not be rendered.
type upgradeCase struct {
	release           string
	steps             []step
	config, populator map[string]string
	images            map[string]string
	noKueueConfig     bool
}

func runCases(t *testing.T, cases map[string]upgradeCase) {
	t.Helper()
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			runCase(t, tc)
		})
	}
}

func runCase(t *testing.T, tc upgradeCase) {
	t.Helper()
	cfg := action.NewConfiguration(action.ConfigurationSetLogger(slog.DiscardHandler))
	cfg.Releases = storage.Init(driver.NewMemory())
	cfg.KubeClient = &kubefake.FailingKubeClient{Out: io.Discard}
	cfg.Capabilities = common.DefaultCapabilities

	name := tc.release
	if name == "" {
		name = releaseName
	}
	var rel *release.Release
	for _, s := range tc.steps {
		var err error
		rel, err = run(t, cfg, name, s)
		if err != nil {
			t.Fatalf("Running %v with values %q: %v", s.command, s.values, err)
		}
	}
	configMaps := managerConfigs(t, rel.Manifest)
	if _, rendered := configMaps[kueueConfigMap]; tc.noKueueConfig && rendered {
		t.Errorf("Kueue manager ConfigMap %s rendered, want none", kueueConfigMap)
	}
	check(t, "Kueue manager configuration", tc.config, configMaps[kueueConfigMap])
	check(t, "Populator configuration", tc.populator, configMaps[populatorConfigMap])
	check(t, "container images", tc.images, containerImages(t, rel.Manifest))
}

func run(t *testing.T, cfg *action.Configuration, name string, s step) (*release.Release, error) {
	t.Helper()
	values, err := common.ReadValues([]byte(s.values))
	if err != nil {
		t.Fatalf("Parsing values %q: %v", s.values, err)
	}
	var r any
	if s.command == installCommand {
		i := action.NewInstall(cfg)
		i.ReleaseName = name
		i.Namespace = namespace
		r, err = i.Run(s.chart(t), values)
	} else {
		u := action.NewUpgrade(cfg)
		u.Namespace = namespace
		u.ReuseValues = s.command == reuseValuesCommand
		u.ResetThenReuseValues = s.command == resetThenReuseValuesCommand
		r, err = u.Run(name, s.chart(t), values)
	}
	if err != nil {
		return nil, err
	}
	rel, ok := r.(*release.Release)
	if !ok {
		t.Fatalf("Running %v returned %T, want *release.Release", s.command, r)
	}
	return rel, nil
}

// managerConfigs returns the parsed controller_manager_config.yaml of each
// rendered ConfigMap, keyed by ConfigMap name.
func managerConfigs(t *testing.T, manifest string) map[string]map[string]any {
	t.Helper()
	configs := map[string]map[string]any{}
	for _, doc := range releaseutil.SplitManifests(manifest) {
		var cm struct {
			Kind     string
			Metadata struct{ Name string }
			Data     map[string]string
		}
		if err := yaml.Unmarshal([]byte(doc), &cm); err != nil {
			t.Fatalf("Parsing a rendered manifest: %v", err)
		}
		data, ok := cm.Data["controller_manager_config.yaml"]
		if cm.Kind != "ConfigMap" || !ok {
			continue
		}
		config := map[string]any{}
		if err := yaml.Unmarshal([]byte(data), &config); err != nil {
			t.Fatalf("Parsing %s: %v", cm.Metadata.Name, err)
		}
		configs[cm.Metadata.Name] = config
	}
	return configs
}

// containerImages returns container images keyed by Deployment and container name.
func containerImages(t *testing.T, manifest string) map[string]any {
	t.Helper()
	images := map[string]any{}
	for _, doc := range releaseutil.SplitManifests(manifest) {
		var deployment struct {
			Kind     string
			Metadata struct{ Name string }
			Spec     struct {
				Template struct {
					Spec struct {
						Containers []struct {
							Name  string
							Image string
						}
					}
				}
			}
		}
		if err := yaml.Unmarshal([]byte(doc), &deployment); err != nil {
			t.Fatalf("Parsing a rendered manifest: %v", err)
		}
		if deployment.Kind != "Deployment" {
			continue
		}
		containers := map[string]any{}
		for _, container := range deployment.Spec.Template.Spec.Containers {
			containers[container.Name] = container.Image
		}
		images[deployment.Metadata.Name] = containers
	}
	return images
}

func check(t *testing.T, what string, want map[string]string, got map[string]any) {
	t.Helper()
	if want == nil {
		return
	}
	if got == nil {
		t.Fatalf("No %s rendered", what)
	}
	gotPaths := map[string]string{}
	for path := range want {
		gotPaths[path] = lookup(t, got, path)
	}
	if diff := cmp.Diff(want, gotPaths); diff != "" {
		t.Errorf("Unexpected %s (-want,+got):\n%s", what, diff)
	}
}

func lookup(t *testing.T, m map[string]any, path string) string {
	t.Helper()
	v, found, err := unstructured.NestedFieldNoCopy(m, strings.Split(path, ".")...)
	if err != nil {
		t.Fatalf("Looking up %q: %v", path, err)
	}
	if !found {
		return absent
	}
	return fmt.Sprint(v)
}
