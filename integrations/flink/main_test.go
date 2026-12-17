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

package main

import (
	"bytes"
	"crypto/tls"
	"flag"
	"os"
	"path/filepath"
	"testing"

	"github.com/google/go-cmp/cmp"
	appsv1 "k8s.io/api/apps/v1"
	"k8s.io/apimachinery/pkg/labels"
	"sigs.k8s.io/yaml"

	flinkv1beta1 "sigs.k8s.io/kueue-addons/integrations/flink/apis/v1beta1"
	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta2"
	"sigs.k8s.io/kueue/pkg/controller/jobframework"
	utiltesting "sigs.k8s.io/kueue/pkg/util/testing"
)

func TestSchemeRegistersRequiredTypes(t *testing.T) {
	if !scheme.Recognizes(flinkv1beta1.GroupVersion.WithKind("FlinkDeployment")) {
		t.Error("scheme does not recognize FlinkDeployment")
	}
	if !scheme.Recognizes(kueue.SchemeGroupVersion.WithKind("Workload")) {
		t.Error("scheme does not recognize Kueue Workload")
	}
}

func TestBindFlagsAndBuildOptions(t *testing.T) {
	var cfg managerConfig
	fs := flag.NewFlagSet("flink-integration", flag.ContinueOnError)
	bindFlags(fs, &cfg)

	err := fs.Parse([]string{
		"--metrics-bind-address=:9443",
		"--webhook-port=8443",
		"--leader-elect=true",
		"--enable-http2=true",
		"--manage-jobs-without-queue-name=true",
		"--managed-jobs-namespace-selector=kueue.x-k8s.io/managed=true",
		"--wait-for-pods-ready=true",
		"--feature-gates=ElasticJobsViaWorkloadSlices=true",
	})
	if err != nil {
		t.Fatalf("Parse() error: %v", err)
	}
	wantCfg := managerConfig{
		metricsAddr:                  ":9443",
		probeAddr:                    ":8081",
		webhookPort:                  8443,
		webhookCertDir:               "/tmp/k8s-webhook-server/serving-certs",
		enableLeaderElection:         true,
		enableHTTP2:                  true,
		manageJobsWithoutQueueName:   true,
		managedJobsNamespaceSelector: "kueue.x-k8s.io/managed=true",
		waitForPodsReady:             true,
		featureGates:                 "ElasticJobsViaWorkloadSlices=true",
	}
	if diff := cmp.Diff(wantCfg, cfg, cmp.AllowUnexported(managerConfig{})); diff != "" {
		t.Fatalf("parsed config mismatch (-want,+got):\n%s", diff)
	}

	nsSelector, err := parseNamespaceSelector(cfg.managedJobsNamespaceSelector)
	if err != nil {
		t.Fatalf("parseNamespaceSelector() error: %v", err)
	}
	if !nsSelector.Matches(labels.Set{"kueue.x-k8s.io/managed": "true"}) {
		t.Error("selector did not match namespace with kueue.x-k8s.io/managed=true label")
	}
	if nsSelector.Matches(labels.Set{}) {
		t.Error("selector unexpectedly matched namespace without kueue.x-k8s.io/managed label")
	}

	im := jobframework.NewIntegrationManager()
	cli := utiltesting.NewClientBuilder().Build()
	opts := jobframework.ProcessOptions(buildJobFrameworkOptions(im, cli, nsSelector, cfg)...)
	if opts.IntegrationManager != im {
		t.Error("IntegrationManager was not wired into jobframework options")
	}
	if opts.Cache == nil {
		t.Error("Cache was not wired into jobframework options")
	}
	if !opts.ManageJobsWithoutQueueName {
		t.Error("ManageJobsWithoutQueueName = false, want true")
	}
	if opts.ManagedJobsNamespaceSelector == nil {
		t.Error("ManagedJobsNamespaceSelector = nil, want non-nil selector")
	}
	if !opts.WaitForPodsReady {
		t.Error("WaitForPodsReady = false, want true")
	}
}

func TestBuildTLSOptions(t *testing.T) {
	testCases := map[string]struct {
		enableHTTP2 bool
		wantProtos  []string
	}{
		"http2 disabled by default": {
			enableHTTP2: false,
			wantProtos:  []string{"http/1.1"},
		},
		"http2 enabled": {
			enableHTTP2: true,
			wantProtos:  nil,
		},
	}
	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			tlsCfg := &tls.Config{}
			for _, fn := range buildTLSOptions(tc.enableHTTP2) {
				fn(tlsCfg)
			}
			if diff := cmp.Diff(uint16(tls.VersionTLS12), tlsCfg.MinVersion); diff != "" {
				t.Errorf("MinVersion mismatch (-want,+got):\n%s", diff)
			}
			if diff := cmp.Diff(tc.wantProtos, tlsCfg.NextProtos); diff != "" {
				t.Errorf("NextProtos mismatch (-want,+got):\n%s", diff)
			}
		})
	}
}

func TestManagerManifestWebhookCertReadableByNonRoot(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join("config", "manager.yaml"))
	if err != nil {
		t.Fatalf("failed to read config/manager.yaml: %v", err)
	}
	var deploy appsv1.Deployment
	found := false
	for doc := range bytes.SplitSeq(raw, []byte("\n---\n")) {
		var candidate appsv1.Deployment
		if err := yaml.Unmarshal(doc, &candidate); err == nil && candidate.Kind == "Deployment" {
			deploy = candidate
			found = true
			break
		}
	}
	if !found {
		t.Fatal("Deployment not found in config/manager.yaml")
	}
	var certMode *int32
	for _, v := range deploy.Spec.Template.Spec.Volumes {
		if v.Name == "cert" && v.Secret != nil {
			certMode = v.Secret.DefaultMode
			break
		}
	}
	if certMode == nil {
		t.Fatal("cert secret volume defaultMode is not set in config/manager.yaml")
	}
	// Secret volumes are root-owned; a non-root container without fsGroup needs world-read (0o004).
	if (*certMode)&0o004 == 0 {
		t.Errorf("cert secret volume defaultMode = %d (0%o); must be readable by non-root user", *certMode, *certMode)
	}
}
