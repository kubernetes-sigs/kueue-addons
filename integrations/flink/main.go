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
	"context"
	"crypto/tls"
	"errors"
	"flag"
	"fmt"
	"os"
	"strings"

	"github.com/open-policy-agent/cert-controller/pkg/rotator"
	"go.uber.org/zap/zapcore"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	utilfeature "k8s.io/apiserver/pkg/util/feature"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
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
	kueueconfig "sigs.k8s.io/kueue/pkg/config"
	"sigs.k8s.io/kueue/pkg/constants"
	"sigs.k8s.io/kueue/pkg/controller/jobframework"
	"sigs.k8s.io/kueue/pkg/version"
)

const (
	defaultLeaderElectionID   = "kueue-flink.kueue.x-k8s.io"
	defaultWebhookServiceName = "kueue-flink-webhook-service"
	defaultWebhookSecretName  = "kueue-flink-webhook-server-cert"
	defaultWebhookCertDir     = "/tmp/k8s-webhook-server/serving-certs"
	defaultWebhookPort        = 9443
	defaultMetricsBindAddress = ":8443"
	defaultNamespace          = "kueue-system"

	certCAName         = "kueue-flink-ca"
	certCAOrganization = "kueue-flink"
)

var scheme = runtime.NewScheme()

func init() {
	utilruntime.Must(clientgoscheme.AddToScheme(scheme))
	utilruntime.Must(kueue.AddToScheme(scheme))
	utilruntime.Must(configapi.AddToScheme(scheme))
	utilruntime.Must(flinkv1beta1.AddToScheme(scheme))
}

type managerFlags struct {
	configFile         string
	enableHTTP2        bool
	webhookServiceName string
	webhookSecretName  string
}

func bindFlags(fs *flag.FlagSet, fl *managerFlags) {
	fs.StringVar(&fl.configFile, "config", "",
		"Path to a Kueue Configuration file (e.g. mounted kueue-manager-config). "+
			"Omit to use Kueue's default Configuration values.")
	fs.BoolVar(&fl.enableHTTP2, "enable-http2", false, "Enable HTTP/2 for the metrics and webhook servers.")
	fs.StringVar(&fl.webhookServiceName, "webhook-service-name", defaultWebhookServiceName,
		"Name of the webhook Service, used for TLS DNS SAN and webhook configuration names.")
	fs.StringVar(&fl.webhookSecretName, "webhook-secret-name", defaultWebhookSecretName,
		"Name of the Secret holding the webhook TLS certificate and key.")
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

func configureManagerOptions(options *ctrl.Options, cfg *configapi.Configuration, enableHTTP2 bool) {
	tlsOpts := buildTLSOptions(enableHTTP2)

	// Always use a dedicated leader-election lease so mounting Kueue's own
	// kueue-manager-config never collides with kueue-controller-manager.
	options.LeaderElectionID = defaultLeaderElectionID

	if options.Cache.DefaultTransform == nil {
		options.Cache.DefaultTransform = cache.TransformStripManagedFields()
	}
	if options.Cache.ByObject == nil {
		options.Cache.ByObject = make(map[client.Object]cache.ByObject)
	}
	options.Cache.ByObject[&corev1.Pod{}] = cache.ByObject{
		Label: labels.SelectorFromSet(labels.Set{
			"type":      "flink-native-kubernetes",
			"component": "taskmanager",
		}),
	}

	metricsAddr := options.Metrics.BindAddress
	if metricsAddr == "" {
		metricsAddr = defaultMetricsBindAddress
	}
	options.Metrics = metricsserver.Options{
		BindAddress:    metricsAddr,
		SecureServing:  true,
		FilterProvider: filters.WithAuthenticationAndAuthorization,
		TLSOpts:        tlsOpts,
	}

	port := defaultWebhookPort
	if cfg.Webhook.Port != nil {
		port = *cfg.Webhook.Port
	}
	certDir := defaultWebhookCertDir
	if cfg.Webhook.CertDir != "" {
		certDir = cfg.Webhook.CertDir
	}
	options.WebhookServer = webhook.NewServer(webhook.Options{
		Host:    cfg.Webhook.Host,
		Port:    port,
		CertDir: certDir,
		TLSOpts: tlsOpts,
	})
}

func buildJobFrameworkOptions(
	im *jobframework.IntegrationManager,
	c client.Client,
	cfg *configapi.Configuration,
) ([]jobframework.Option, error) {
	nsSelector := labels.Everything()
	if cfg.ManagedJobsNamespaceSelector != nil {
		var err error
		nsSelector, err = metav1.LabelSelectorAsSelector(cfg.ManagedJobsNamespaceSelector)
		if err != nil {
			return nil, fmt.Errorf("invalid managedJobsNamespaceSelector: %w", err)
		}
	}
	opts := []jobframework.Option{
		jobframework.WithIntegrationManager(im),
		jobframework.WithCache(schdcache.New(c)),
		jobframework.WithManageJobsWithoutQueueName(cfg.ManageJobsWithoutQueueName),
		jobframework.WithManagedJobsNamespaceSelector(nsSelector),
		jobframework.WithWaitForPodsReady(cfg.WaitForPodsReady),
	}
	return opts, nil
}

func internalCertManagementEnabled(cfg *configapi.Configuration) bool {
	if cfg.InternalCertManagement == nil || cfg.InternalCertManagement.Enable == nil {
		return true
	}
	return *cfg.InternalCertManagement.Enable
}

func configuredNamespace(cfg *configapi.Configuration) string {
	if cfg.Namespace != nil && *cfg.Namespace != "" {
		return *cfg.Namespace
	}
	return defaultNamespace
}

func buildCertRotatorConfig(
	cfg *configapi.Configuration,
	fl managerFlags,
	controllerName string,
	certsReady chan struct{},
) *rotator.CertRotator {
	ns := configuredNamespace(cfg)
	certDir := defaultWebhookCertDir
	if cfg.Webhook.CertDir != "" {
		certDir = cfg.Webhook.CertDir
	}
	baseName := strings.TrimSuffix(fl.webhookServiceName, "-webhook-service")
	return &rotator.CertRotator{
		SecretKey: types.NamespacedName{
			Namespace: ns,
			Name:      fl.webhookSecretName,
		},
		CertDir:        certDir,
		CAName:         certCAName,
		CAOrganization: certCAOrganization,
		DNSName:        fmt.Sprintf("%s.%s.svc", fl.webhookServiceName, ns),
		IsReady:        certsReady,
		ControllerName: controllerName,
		Webhooks: []rotator.WebhookInfo{
			{
				Type: rotator.Validating,
				Name: baseName + "-validating-webhook-configuration",
			},
			{
				Type: rotator.Mutating,
				Name: baseName + "-mutating-webhook-configuration",
			},
		},
		EnableReadinessCheck: true,
	}
}

func bootstrapCerts(ctx context.Context, kubeConfig *rest.Config, cfg *configapi.Configuration, fl managerFlags) error {
	log := ctrl.LoggerFrom(ctx).WithName("cert-bootstrap")
	ns := configuredNamespace(cfg)

	bootstrapMgr, err := ctrl.NewManager(kubeConfig, ctrl.Options{
		Scheme: scheme,
		Cache: cache.Options{
			ByObject: map[client.Object]cache.ByObject{
				&corev1.Secret{}: {
					Namespaces: map[string]cache.Config{ns: {}},
				},
			},
		},
		Metrics:                metricsserver.Options{BindAddress: "0"},
		HealthProbeBindAddress: cfg.Health.HealthProbeBindAddress,
		LivenessEndpointName:   cfg.Health.LivenessEndpointName,
	})
	if err != nil {
		return fmt.Errorf("unable to create cert bootstrap manager: %w", err)
	}
	if err := bootstrapMgr.AddHealthzCheck("healthz", healthz.Ping); err != nil {
		return fmt.Errorf("unable to set up health check for cert bootstrap manager: %w", err)
	}

	certsReady := make(chan struct{})
	if err := rotator.AddRotator(bootstrapMgr, buildCertRotatorConfig(cfg, fl, "kueue-flink-cert-bootstrap", certsReady)); err != nil {
		return fmt.Errorf("unable to add cert rotator to bootstrap manager: %w", err)
	}

	bootstrapCtx, bootstrapCancel := context.WithCancel(ctx)
	defer bootstrapCancel()

	managerStopped := make(chan struct{})
	go func() {
		if err := bootstrapMgr.Start(bootstrapCtx); err != nil {
			log.Error(err, "Cert bootstrap manager failed")
		}
		close(managerStopped)
	}()

	select {
	case <-certsReady:
	case <-managerStopped:
		return errors.New("cert bootstrap manager stopped before webhook certificates were ready")
	case <-ctx.Done():
		return ctx.Err()
	}

	bootstrapCancel()
	<-managerStopped
	log.V(1).Info("Webhook certificates bootstrapped and CA bundles injected")
	return nil
}

// +kubebuilder:rbac:groups=coordination.k8s.io,resources=leases,namespace=kueue-system,verbs=create
// +kubebuilder:rbac:groups=coordination.k8s.io,resources=leases,namespace=kueue-system,resourceNames=kueue-flink.kueue.x-k8s.io,verbs=get;patch;update
// +kubebuilder:rbac:groups="",resources=secrets,namespace=kueue-system,verbs=list;watch
// +kubebuilder:rbac:groups="",resources=secrets,namespace=kueue-system,resourceNames=kueue-flink-webhook-server-cert,verbs=get;update

func main() {
	var fl managerFlags
	bindFlags(flag.CommandLine, &fl)

	zapOpts := zap.Options{
		Development: false,
		TimeEncoder: zapcore.RFC3339NanoTimeEncoder,
	}
	zapOpts.BindFlags(flag.CommandLine)
	flag.Parse()

	ctrl.SetLogger(zap.New(zap.UseFlagOptions(&zapOpts)))
	setupLog := ctrl.Log.WithName("setup")

	options, cfg, err := kueueconfig.Load(scheme, fl.configFile)
	if err != nil {
		setupLog.Error(err, "Unable to load Kueue configuration", "configFile", fl.configFile)
		os.Exit(1)
	}
	if len(cfg.FeatureGates) > 0 {
		if err := utilfeature.DefaultMutableFeatureGate.SetFromMap(cfg.FeatureGates); err != nil {
			setupLog.Error(err, "Unable to set feature gates from configuration")
			os.Exit(1)
		}
	}

	configureManagerOptions(&options, &cfg, fl.enableHTTP2)

	kubeConfig := ctrl.GetConfigOrDie()
	if options.LeaderElection {
		kueueconfig.SetLeaderElectionConfig(&options, kubeConfig, &cfg)
	}

	ctx := ctrl.SetupSignalHandler()

	if internalCertManagementEnabled(&cfg) {
		if err := bootstrapCerts(ctx, kubeConfig, &cfg, fl); err != nil {
			setupLog.Error(err, "Unable to bootstrap webhook certificates")
			os.Exit(1)
		}
	}

	mgr, err := ctrl.NewManager(kubeConfig, options)
	if err != nil {
		setupLog.Error(err, "Unable to create manager")
		os.Exit(1)
	}

	if internalCertManagementEnabled(&cfg) {
		rotatorReady := make(chan struct{})
		if err := rotator.AddRotator(mgr, buildCertRotatorConfig(&cfg, fl, "kueue-flink-cert-rotator", rotatorReady)); err != nil {
			setupLog.Error(err, "Unable to set up cert rotator")
			os.Exit(1)
		}
	}

	im := jobframework.NewIntegrationManager()
	if err := flinkdeployment.RegisterIntegration(im); err != nil {
		setupLog.Error(err, "Unable to register FlinkDeployment integration")
		os.Exit(1)
	}

	if err := flinkdeployment.SetupIndexes(ctx, mgr.GetFieldIndexer()); err != nil {
		setupLog.Error(err, "Unable to set up field indexes")
		os.Exit(1)
	}

	jfOpts, err := buildJobFrameworkOptions(im, mgr.GetClient(), &cfg)
	if err != nil {
		setupLog.Error(err, "Unable to build jobframework options")
		os.Exit(1)
	}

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
	if err := mgr.AddReadyzCheck("readyz", mgr.GetWebhookServer().StartedChecker()); err != nil {
		setupLog.Error(err, "Unable to set up ready check")
		os.Exit(1)
	}

	setupLog.V(1).Info("Starting kueue-flink manager",
		"version", version.GitVersion,
		"commit", version.GitCommit,
		"namespace", configuredNamespace(&cfg),
		"manageJobsWithoutQueueName", cfg.ManageJobsWithoutQueueName,
		"internalCertManagement", internalCertManagementEnabled(&cfg),
	)
	if err := mgr.Start(ctx); err != nil {
		setupLog.Error(err, "Manager exited with error")
		os.Exit(1)
	}
}
