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
	"crypto/tls"
	"flag"
	"os"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	utilfeature "k8s.io/apiserver/pkg/util/feature"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/healthz"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
	"sigs.k8s.io/controller-runtime/pkg/metrics/filters"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"
	"sigs.k8s.io/controller-runtime/pkg/webhook"

	flinkv1beta1 "sigs.k8s.io/kueue-addons/integrations/flink/apis/v1beta1"
	"sigs.k8s.io/kueue-addons/integrations/flink/pkg/flinkdeployment"
	configapi "sigs.k8s.io/kueue/apis/config/v1beta2"
	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta2"
	schdcache "sigs.k8s.io/kueue/pkg/cache/scheduler"
	"sigs.k8s.io/kueue/pkg/constants"
	coreindexer "sigs.k8s.io/kueue/pkg/controller/core/indexer"
	"sigs.k8s.io/kueue/pkg/controller/jobframework"
	"sigs.k8s.io/kueue/pkg/features"
	"sigs.k8s.io/kueue/pkg/version"
)

var scheme = runtime.NewScheme()

func init() {
	utilruntime.Must(clientgoscheme.AddToScheme(scheme))
	utilruntime.Must(kueue.AddToScheme(scheme))
	utilruntime.Must(flinkv1beta1.AddToScheme(scheme))
}

type managerConfig struct {
	metricsAddr                  string
	probeAddr                    string
	webhookPort                  int
	webhookCertDir               string
	enableLeaderElection         bool
	enableHTTP2                  bool
	manageJobsWithoutQueueName   bool
	managedJobsNamespaceSelector string
	waitForPodsReady             bool
	featureGates                 string
}

func bindFlags(fs *flag.FlagSet, cfg *managerConfig) {
	fs.StringVar(&cfg.metricsAddr, "metrics-bind-address", ":8443", "Address the secured metrics endpoint binds to.")
	fs.StringVar(&cfg.probeAddr, "health-probe-bind-address", ":8081", "Address the health probe endpoint binds to.")
	fs.IntVar(&cfg.webhookPort, "webhook-port", 9443, "Port the webhook server binds to.")
	fs.StringVar(&cfg.webhookCertDir, "webhook-cert-dir", "/tmp/k8s-webhook-server/serving-certs", "Directory containing the webhook TLS cert and key.")
	fs.BoolVar(&cfg.enableLeaderElection, "leader-elect", false, "Enable leader election for the controller manager.")
	fs.BoolVar(&cfg.enableHTTP2, "enable-http2", false, "Enable HTTP/2 for the metrics and webhook servers.")
	fs.BoolVar(&cfg.manageJobsWithoutQueueName, "manage-jobs-without-queue-name", false, "Manage FlinkDeployments even without a queue-name label.")
	fs.StringVar(&cfg.managedJobsNamespaceSelector, "managed-jobs-namespace-selector", "", "Label selector for namespaces whose FlinkDeployments are managed (empty matches all namespaces).")
	fs.BoolVar(&cfg.waitForPodsReady, "wait-for-pods-ready", false, "Track PodsReady on Workloads owned by FlinkDeployments.")
	fs.StringVar(&cfg.featureGates, "feature-gates", "", "Comma-separated key=value Kueue feature gates (e.g. ElasticJobsViaWorkloadSlices=true).")
}

func parseNamespaceSelector(raw string) (labels.Selector, error) {
	if raw == "" {
		return labels.Everything(), nil
	}
	return labels.Parse(raw)
}

func buildTLSOptions(enableHTTP2 bool) []func(*tls.Config) {
	return []func(*tls.Config){
		func(c *tls.Config) {
			c.MinVersion = tls.VersionTLS12
			if !enableHTTP2 {
				c.NextProtos = []string{"http/1.1"}
			}
		},
	}
}

func buildJobFrameworkOptions(im *jobframework.IntegrationManager, c client.Client, nsSelector labels.Selector, cfg managerConfig) []jobframework.Option {
	opts := []jobframework.Option{
		jobframework.WithIntegrationManager(im),
		jobframework.WithCache(schdcache.New(c)),
		jobframework.WithManageJobsWithoutQueueName(cfg.manageJobsWithoutQueueName),
		jobframework.WithManagedJobsNamespaceSelector(nsSelector),
	}
	if cfg.waitForPodsReady {
		opts = append(opts, jobframework.WithWaitForPodsReady(&configapi.WaitForPodsReady{}))
	}
	return opts
}

func main() {
	var cfg managerConfig
	bindFlags(flag.CommandLine, &cfg)

	zapOpts := zap.Options{Development: false}
	zapOpts.BindFlags(flag.CommandLine)
	flag.Parse()

	ctrl.SetLogger(zap.New(zap.UseFlagOptions(&zapOpts)))
	setupLog := ctrl.Log.WithName("setup")

	if cfg.featureGates != "" {
		if err := utilfeature.DefaultMutableFeatureGate.Set(cfg.featureGates); err != nil {
			setupLog.Error(err, "Unable to parse feature gates", "featureGates", cfg.featureGates)
			os.Exit(1)
		}
	}

	nsSelector, err := parseNamespaceSelector(cfg.managedJobsNamespaceSelector)
	if err != nil {
		setupLog.Error(err, "Unable to parse managed-jobs-namespace-selector", "selector", cfg.managedJobsNamespaceSelector)
		os.Exit(1)
	}

	tlsOpts := buildTLSOptions(cfg.enableHTTP2)

	mgr, err := ctrl.NewManager(ctrl.GetConfigOrDie(), ctrl.Options{
		Scheme: scheme,
		Cache: cache.Options{
			DefaultTransform: cache.TransformStripManagedFields(),
			ByObject: map[client.Object]cache.ByObject{
				&corev1.Pod{}: {
					Label: labels.SelectorFromSet(labels.Set{
						"type":      "flink-native-kubernetes",
						"component": "taskmanager",
					}),
				},
			},
		},
		Metrics: metricsserver.Options{
			BindAddress:    cfg.metricsAddr,
			SecureServing:  true,
			FilterProvider: filters.WithAuthenticationAndAuthorization,
			TLSOpts:        tlsOpts,
		},
		HealthProbeBindAddress: cfg.probeAddr,
		LeaderElection:         cfg.enableLeaderElection,
		LeaderElectionID:       "flink-integration.kueue.x-k8s.io",
		WebhookServer: webhook.NewServer(webhook.Options{
			Port:    cfg.webhookPort,
			CertDir: cfg.webhookCertDir,
			TLSOpts: tlsOpts,
		}),
	})
	if err != nil {
		setupLog.Error(err, "Unable to create manager")
		os.Exit(1)
	}

	ctx := ctrl.SetupSignalHandler()

	im := jobframework.NewIntegrationManager()
	if err := flinkdeployment.RegisterIntegration(im); err != nil {
		setupLog.Error(err, "Unable to register FlinkDeployment integration")
		os.Exit(1)
	}

	if err := flinkdeployment.SetupIndexes(ctx, mgr.GetFieldIndexer()); err != nil {
		setupLog.Error(err, "Unable to set up field indexes")
		os.Exit(1)
	}
	if features.Enabled(features.ElasticJobsViaWorkloadSlices) {
		if err := mgr.GetFieldIndexer().IndexField(ctx, &kueue.Workload{}, coreindexer.WorkloadSliceNameKey, coreindexer.IndexWorkloadSliceName); err != nil {
			setupLog.Error(err, "Unable to set up Workload slice name field index")
			os.Exit(1)
		}
		if err := mgr.GetFieldIndexer().IndexField(ctx, &corev1.Pod{}, coreindexer.WorkloadSliceNameKey, coreindexer.IndexPodWorkloadSliceName); err != nil {
			setupLog.Error(err, "Unable to set up Pod workload slice name field index")
			os.Exit(1)
		}
	}

	jfOpts := buildJobFrameworkOptions(im, mgr.GetClient(), nsSelector, cfg)

	reconciler, err := flinkdeployment.NewReconciler(
		ctx,
		mgr.GetClient(),
		mgr.GetFieldIndexer(),
		mgr.GetEventRecorder(constants.JobControllerName),
		jfOpts...,
	)
	if err != nil {
		setupLog.Error(err, "Unable to create FlinkDeployment reconciler")
		os.Exit(1)
	}
	if err := reconciler.SetupWithManager(mgr); err != nil {
		setupLog.Error(err, "Unable to set up FlinkDeployment reconciler")
		os.Exit(1)
	}

	if err := flinkdeployment.SetupWebhook(mgr, jfOpts...); err != nil {
		setupLog.Error(err, "Unable to set up FlinkDeployment webhook")
		os.Exit(1)
	}

	if err := mgr.AddHealthzCheck("healthz", healthz.Ping); err != nil {
		setupLog.Error(err, "Unable to set up health check")
		os.Exit(1)
	}
	if err := mgr.AddReadyzCheck("readyz", healthz.Ping); err != nil {
		setupLog.Error(err, "Unable to set up ready check")
		os.Exit(1)
	}

	setupLog.V(1).Info("Starting Flink integration manager",
		"version", version.GitVersion,
		"commit", version.GitCommit,
		"manageJobsWithoutQueueName", cfg.manageJobsWithoutQueueName,
		"managedJobsNamespaceSelector", nsSelector.String(),
		"waitForPodsReady", cfg.waitForPodsReady,
		"elasticJobsEnabled", features.Enabled(features.ElasticJobsViaWorkloadSlices),
	)
	if err := mgr.Start(ctx); err != nil {
		setupLog.Error(err, "Manager exited with error")
		os.Exit(1)
	}
}
