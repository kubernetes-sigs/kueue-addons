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
	"github.com/open-policy-agent/cert-controller/pkg/rotator"
	appsv1 "k8s.io/api/apps/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/sets"
	"sigs.k8s.io/controller-runtime/pkg/webhook"
	"sigs.k8s.io/yaml"

	flinkv1beta1 "sigs.k8s.io/kueue-addons/integrations/flink/apis/v1beta1"
	configapi "sigs.k8s.io/kueue/apis/config/v1beta2"
	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta2"
	kueueconfig "sigs.k8s.io/kueue/pkg/config"
	"sigs.k8s.io/kueue/pkg/controller/jobframework"
	"sigs.k8s.io/kueue/pkg/features"
	utiltesting "sigs.k8s.io/kueue/pkg/util/testing"
)

func TestSchemeRegistersRequiredTypes(t *testing.T) {
	if !scheme.Recognizes(flinkv1beta1.GroupVersion.WithKind("FlinkDeployment")) {
		t.Error("scheme does not recognize FlinkDeployment")
	}
	if !scheme.Recognizes(kueue.SchemeGroupVersion.WithKind("Workload")) {
		t.Error("scheme does not recognize Kueue Workload")
	}
	if !scheme.Recognizes(configapi.SchemeGroupVersion.WithKind("Configuration")) {
		t.Error("scheme does not recognize Kueue Configuration")
	}
}

func TestBindFlags(t *testing.T) {
	var fl managerFlags
	fs := flag.NewFlagSet("kueue-flink", flag.ContinueOnError)
	bindFlags(fs, &fl)

	err := fs.Parse([]string{
		"--config=/etc/kueue/controller_manager_config.yaml",
		"--feature-gates=TopologyAwareScheduling=false",
		"--webhook-service-name=custom-flink-webhook-service",
		"--webhook-secret-name=custom-flink-cert",
	})
	if err != nil {
		t.Fatalf("Parse() error: %v", err)
	}
	want := managerFlags{
		configFile:         "/etc/kueue/controller_manager_config.yaml",
		featureGates:       "TopologyAwareScheduling=false",
		webhookServiceName: "custom-flink-webhook-service",
		webhookSecretName:  "custom-flink-cert",
	}
	if diff := cmp.Diff(want, fl, cmp.AllowUnexported(managerFlags{})); diff != "" {
		t.Fatalf("parsed flags mismatch (-want,+got):\n%s", diff)
	}
}

func TestLoadConfigurationAndBuildOptions(t *testing.T) {
	features.SetFeatureGateDuringTest(t, features.AnnotationKeysToCopy, true)

	configPath := filepath.Join(t.TempDir(), "controller_manager_config.yaml")
	content := `apiVersion: config.kueue.x-k8s.io/v1beta2
kind: Configuration
namespace: custom-kueue
manageJobsWithoutQueueName: true
managedJobsNamespaceSelector:
  matchLabels:
    kueue.x-k8s.io/managed: "true"
waitForPodsReady:
  timeout: 5m
objectRetentionPolicies:
  workloads:
    afterDeactivatedByKueue: 10m
integrations:
  labelKeysToCopy:
    - team
    - cost-center
  annotationKeysToCopy:
    - example.com/owner
leaderElection:
  leaderElect: true
  resourceName: kueue-core-lease
internalCertManagement:
  enable: true
`
	if err := os.WriteFile(configPath, []byte(content), 0o600); err != nil {
		t.Fatalf("WriteFile() error: %v", err)
	}

	options, cfg, err := kueueconfig.Load(scheme, configPath)
	if err != nil {
		t.Fatalf("kueueconfig.Load() error: %v", err)
	}
	log := utiltesting.NewLogger(t)
	if err := configureManagerOptions(log, &options, &cfg); err != nil {
		t.Fatalf("configureManagerOptions() error: %v", err)
	}

	if options.LeaderElectionID != defaultLeaderElectionID {
		t.Errorf("LeaderElectionID = %q, want %q", options.LeaderElectionID, defaultLeaderElectionID)
	}
	if !options.LeaderElection {
		t.Error("LeaderElection = false, want true")
	}
	if !options.Metrics.SecureServing {
		t.Error("Metrics.SecureServing = false, want true")
	}
	if options.WebhookServer == nil {
		t.Error("WebhookServer = nil, want non-nil")
	}

	im := jobframework.NewIntegrationManager()
	cli := utiltesting.NewClientBuilder().Build()
	jfOpts, err := buildJobFrameworkOptions(log, im, cli, &cfg)
	if err != nil {
		t.Fatalf("buildJobFrameworkOptions() error: %v", err)
	}
	opts := jobframework.ProcessOptions(jfOpts...)
	if opts.IntegrationManager != im {
		t.Error("IntegrationManager was not wired into jobframework options")
	}
	if opts.Cache == nil {
		t.Error("Cache was not wired into jobframework options")
	}
	if !opts.ManageJobsWithoutQueueName {
		t.Error("ManageJobsWithoutQueueName = false, want true")
	}
	if !opts.WaitForPodsReady {
		t.Error("WaitForPodsReady = false, want true")
	}
	if opts.WorkloadRetentionPolicy.AfterDeactivatedByKueue == nil || opts.WorkloadRetentionPolicy.AfterDeactivatedByKueue.Minutes() != 10 {
		t.Errorf("WorkloadRetentionPolicy.AfterDeactivatedByKueue = %v, want 10m", opts.WorkloadRetentionPolicy.AfterDeactivatedByKueue)
	}
	if diff := cmp.Diff(sets.New("team", "cost-center"), opts.LabelKeysToCopy); diff != "" {
		t.Errorf("LabelKeysToCopy mismatch (-want,+got):\n%s", diff)
	}
	if diff := cmp.Diff(sets.New("example.com/owner"), opts.AnnotationsToCopy); diff != "" {
		t.Errorf("AnnotationsToCopy mismatch (-want,+got):\n%s", diff)
	}
	if opts.ManagedJobsNamespaceSelector == nil || !opts.ManagedJobsNamespaceSelector.Matches(labels.Set{"kueue.x-k8s.io/managed": "true"}) {
		t.Error("ManagedJobsNamespaceSelector did not match expected namespace label")
	}
	if opts.ManagedJobsNamespaceSelector.Matches(labels.Set{}) {
		t.Error("ManagedJobsNamespaceSelector unexpectedly matched unlabeled namespace")
	}
}

func TestBuildCertRotatorConfig(t *testing.T) {
	cfg := &configapi.Configuration{
		Namespace: new("kueue-system"),
	}
	fl := managerFlags{
		webhookServiceName: defaultWebhookServiceName,
		webhookSecretName:  defaultWebhookSecretName,
	}
	ready := make(chan struct{})
	rc := buildCertRotatorConfig(cfg, fl, "kueue-flink-cert-rotator", ready)

	wantSecret := types.NamespacedName{Namespace: "kueue-system", Name: defaultWebhookSecretName}
	if diff := cmp.Diff(wantSecret, rc.SecretKey); diff != "" {
		t.Errorf("SecretKey mismatch (-want,+got):\n%s", diff)
	}
	if rc.DNSName != "kueue-flink-webhook-service.kueue-system.svc" {
		t.Errorf("DNSName = %q, want kueue-flink-webhook-service.kueue-system.svc", rc.DNSName)
	}
	wantWebhooks := []rotator.WebhookInfo{
		{Type: rotator.Validating, Name: "kueue-flink-validating-webhook-configuration"},
		{Type: rotator.Mutating, Name: "kueue-flink-mutating-webhook-configuration"},
	}
	if diff := cmp.Diff(wantWebhooks, rc.Webhooks); diff != "" {
		t.Errorf("Webhooks mismatch (-want,+got):\n%s", diff)
	}
	if !internalCertManagementEnabled(cfg) {
		t.Error("internalCertManagementEnabled() = false for default config, want true")
	}
	cfg.InternalCertManagement = &configapi.InternalCertManagement{Enable: new(false)}
	if internalCertManagementEnabled(cfg) {
		t.Error("internalCertManagementEnabled() = true when disabled, want false")
	}
}

func TestConfigureManagerOptionsTLS(t *testing.T) {
	features.SetFeatureGateDuringTest(t, features.TLSOptions, true)

	configPath := filepath.Join(t.TempDir(), "controller_manager_config.yaml")
	content := `apiVersion: config.kueue.x-k8s.io/v1beta2
kind: Configuration
tls:
  minVersion: VersionTLS13
`
	if err := os.WriteFile(configPath, []byte(content), 0o600); err != nil {
		t.Fatalf("WriteFile() error: %v", err)
	}

	options, cfg, err := kueueconfig.Load(scheme, configPath)
	if err != nil {
		t.Fatalf("kueueconfig.Load() error: %v", err)
	}
	if err := configureManagerOptions(utiltesting.NewLogger(t), &options, &cfg); err != nil {
		t.Fatalf("configureManagerOptions() error: %v", err)
	}

	metricsTLS := &tls.Config{}
	for _, fn := range options.Metrics.TLSOpts {
		fn(metricsTLS)
	}
	if diff := cmp.Diff(uint16(tls.VersionTLS13), metricsTLS.MinVersion); diff != "" {
		t.Errorf("Metrics MinVersion mismatch (-want,+got):\n%s", diff)
	}

	ws, ok := options.WebhookServer.(*webhook.DefaultServer)
	if !ok {
		t.Fatalf("WebhookServer type = %T, want *webhook.DefaultServer", options.WebhookServer)
	}
	webhookTLS := &tls.Config{}
	for _, fn := range ws.Options.TLSOpts {
		fn(webhookTLS)
	}
	if diff := cmp.Diff(uint16(tls.VersionTLS13), webhookTLS.MinVersion); diff != "" {
		t.Errorf("Webhook MinVersion mismatch (-want,+got):\n%s", diff)
	}
}

func TestManagerManifestWebhookCertReadableByNonRoot(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join("config", "manager", "manager.yaml"))
	if err != nil {
		t.Fatalf("failed to read config/manager/manager.yaml: %v", err)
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
		t.Fatal("Deployment not found in config/manager/manager.yaml")
	}
	var certMode *int32
	for _, v := range deploy.Spec.Template.Spec.Volumes {
		if v.Name == "cert" && v.Secret != nil {
			certMode = v.Secret.DefaultMode
			break
		}
	}
	if certMode == nil {
		t.Fatal("cert secret volume defaultMode is not set in config/manager/manager.yaml")
	}
	// Secret volumes are root-owned; a non-root container without fsGroup needs world-read (0o004).
	if (*certMode)&0o004 == 0 {
		t.Errorf("cert secret volume defaultMode = %d (0%o); must be readable by non-root user", *certMode, *certMode)
	}
}
