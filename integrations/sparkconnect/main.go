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
	"context"
	"crypto/tls"
	"errors"
	"flag"
	"log"
	"os"
	"path/filepath"
	"time"

	spark "github.com/kubeflow/spark-operator/v2/api/v1alpha1"
	"github.com/open-policy-agent/cert-controller/pkg/rotator"
	admissionregistrationv1 "k8s.io/api/admissionregistration/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	"k8s.io/apimachinery/pkg/util/wait"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/healthz"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"
	"sigs.k8s.io/controller-runtime/pkg/webhook"

	"sigs.k8s.io/kueue-addons/integrations/sparkconnect/pkg/sparkconnect"
	configapi "sigs.k8s.io/kueue/apis/config/v1beta2"
	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta2"
	kueueconfig "sigs.k8s.io/kueue/pkg/config"
	"sigs.k8s.io/kueue/pkg/controller/jobframework"
	"sigs.k8s.io/kueue/pkg/features"
)

const (
	addonName      = "kueue-sparkconnect"
	addonNamespace = "kueue-system"
	leaseName      = addonName + ".kueue.x-k8s.io"
)

// The Secret is initially empty. Let the manager start leader election and
// certificate rotation while each replica waits for its projected key pair
// and for the API server to trust the CA. Only the leader runs the rotator.
// Once started, controller-runtime watches the files for rotations.
type servingWebhook struct {
	webhook.Server
	certDir string
	reader  client.Reader
}

func (s *servingWebhook) Start(ctx context.Context) error {
	cert, key := filepath.Join(s.certDir, "tls.crt"), filepath.Join(s.certDir, "tls.key")
	err := wait.PollUntilContextCancel(ctx, time.Second, true, func(ctx context.Context) (bool, error) {
		if _, err := tls.LoadX509KeyPair(cert, key); err != nil {
			ctrl.LoggerFrom(ctx).V(1).Info("Waiting for the webhook key pair", "reason", err)
			return false, nil
		}
		ca, err := os.ReadFile(filepath.Join(s.certDir, "ca.crt"))
		if err != nil || len(ca) == 0 {
			ctrl.LoggerFrom(ctx).V(1).Info("Waiting for the webhook CA certificate", "reason", err)
			return false, nil
		}
		var config admissionregistrationv1.MutatingWebhookConfiguration
		if err := s.reader.Get(ctx, client.ObjectKey{Name: addonName}, &config); err != nil {
			ctrl.LoggerFrom(ctx).Error(err, "Waiting for webhook CA injection")
			return false, nil
		}
		for _, hook := range config.Webhooks {
			if !bytes.Equal(hook.ClientConfig.CABundle, ca) {
				return false, nil
			}
		}
		return len(config.Webhooks) > 0, nil
	})
	if errors.Is(err, context.Canceled) {
		return nil
	}
	if err != nil {
		return err
	}
	return s.Server.Start(ctx)
}

func certificateRotator(certDir string) *rotator.CertRotator {
	return &rotator.CertRotator{
		SecretKey:             types.NamespacedName{Namespace: addonNamespace, Name: addonName + "-webhook-cert"},
		CertDir:               certDir,
		CAName:                addonName + "-ca",
		CAOrganization:        addonName,
		DNSName:               addonName + "-webhook." + addonNamespace + ".svc",
		IsReady:               make(chan struct{}),
		RequireLeaderElection: true,
		Webhooks:              []rotator.WebhookInfo{{Type: rotator.Mutating, Name: addonName}},
	}
}

// +kubebuilder:rbac:groups=sparkoperator.k8s.io,resources=sparkconnects,verbs=get;list;watch;patch
// +kubebuilder:rbac:groups=sparkoperator.k8s.io,resources=sparkconnects/finalizers,verbs=update
// +kubebuilder:rbac:groups="",resources=pods,verbs=get;list;watch;patch;delete
// +kubebuilder:rbac:groups="",resources=namespaces,verbs=get;list;watch
// +kubebuilder:rbac:groups=events.k8s.io,resources=events,verbs=create;patch
// +kubebuilder:rbac:groups="",resources=events,namespace=kueue-system,verbs=create;patch
// +kubebuilder:rbac:groups=scheduling.k8s.io,resources=priorityclasses,verbs=get;list;watch
// +kubebuilder:rbac:groups=kueue.x-k8s.io,resources=workloads,verbs=get;list;watch;create;patch;update;delete
// +kubebuilder:rbac:groups=kueue.x-k8s.io,resources=workloads/status,verbs=patch
// +kubebuilder:rbac:groups=kueue.x-k8s.io,resources=resourceflavors;workloadpriorityclasses;admissionchecks,verbs=get;list;watch
// +kubebuilder:rbac:groups=coordination.k8s.io,resources=leases,namespace=kueue-system,verbs=create
// +kubebuilder:rbac:groups=coordination.k8s.io,resources=leases,namespace=kueue-system,resourceNames=kueue-sparkconnect.kueue.x-k8s.io,verbs=get;update;patch
// +kubebuilder:rbac:groups="",resources=secrets,namespace=kueue-system,verbs=list;watch
// +kubebuilder:rbac:groups="",resources=secrets,namespace=kueue-system,resourceNames=kueue-sparkconnect-webhook-cert,verbs=get;update
// +kubebuilder:rbac:groups=admissionregistration.k8s.io,resources=mutatingwebhookconfigurations,verbs=list;watch
// +kubebuilder:rbac:groups=admissionregistration.k8s.io,resources=mutatingwebhookconfigurations,resourceNames=kueue-sparkconnect,verbs=get;update

func main() {
	certDir := flag.String("webhook-cert-dir", "/tmp/k8s-webhook-server/serving-certs", "Directory containing the webhook TLS certificate and key.")
	configFile := flag.String("config", "", "Path to the Kueue manager configuration.")
	flag.Parse()
	ctrl.SetLogger(zap.New())
	scheme := runtime.NewScheme()
	utilruntime.Must(clientgoscheme.AddToScheme(scheme))
	utilruntime.Must(spark.AddToScheme(scheme))
	utilruntime.Must(kueue.AddToScheme(scheme))

	utilruntime.Must(configapi.AddToScheme(scheme))
	_, cfg, err := kueueconfig.Load(scheme, *configFile)
	if err != nil {
		log.Fatal(err)
	}
	if errs := features.LoadAndValidateFeatureGates("", cfg.FeatureGates); len(errs) > 0 {
		log.Fatal(errs.ToAggregate())
	}
	selector := labels.Everything()
	if cfg.ManagedJobsNamespaceSelector != nil {
		selector, err = metav1.LabelSelectorAsSelector(cfg.ManagedJobsNamespaceSelector)
		if err != nil {
			log.Fatal(err)
		}
	}
	server := &servingWebhook{Server: webhook.NewServer(webhook.Options{Port: 9443, CertDir: *certDir}), certDir: *certDir}
	mgr, err := ctrl.NewManager(ctrl.GetConfigOrDie(), ctrl.Options{
		Scheme:                  scheme,
		Metrics:                 metricsserver.Options{BindAddress: "0"},
		WebhookServer:           server,
		LeaderElection:          true,
		LeaderElectionID:        leaseName,
		LeaderElectionNamespace: addonNamespace,
		HealthProbeBindAddress:  ":8081",
	})
	if err != nil {
		log.Fatal(err)
	}
	server.reader = mgr.GetAPIReader()
	if err := rotator.AddRotator(mgr, certificateRotator(*certDir)); err != nil {
		log.Fatal(err)
	}
	if err := mgr.AddHealthzCheck("ping", healthz.Ping); err != nil {
		log.Fatal(err)
	}
	if err := mgr.AddReadyzCheck("webhook", mgr.GetWebhookServer().StartedChecker()); err != nil {
		log.Fatal(err)
	}
	ctx := ctrl.SetupSignalHandler()
	opts := []jobframework.Option{jobframework.WithWaitForPodsReady(cfg.WaitForPodsReady), jobframework.WithManagedJobsNamespaceSelector(selector)}
	reconciler := sparkconnect.NewReconciler(mgr.GetClient(), mgr.GetAPIReader(), mgr.GetEventRecorder(addonName), opts...)
	if err := reconciler.SetupWithManager(ctx, mgr); err != nil {
		log.Fatal(err)
	}
	sparkconnect.SetupWebhooks(mgr, selector, opts...)
	if err := mgr.Start(ctx); err != nil {
		log.Fatal(err)
	}
}
