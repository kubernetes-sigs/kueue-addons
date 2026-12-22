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

package flink

import (
	"context"
	"path/filepath"
	"testing"

	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/manager"

	flinkv1beta1 "sigs.k8s.io/kueue-addons/integrations/flink/apis/v1beta1"
	workloadflinkdeployment "sigs.k8s.io/kueue-addons/integrations/flink/pkg/flinkdeployment"
	config "sigs.k8s.io/kueue/apis/config/v1beta2"
	qcache "sigs.k8s.io/kueue/pkg/cache/queue"
	schdcache "sigs.k8s.io/kueue/pkg/cache/scheduler"
	"sigs.k8s.io/kueue/pkg/constants"
	"sigs.k8s.io/kueue/pkg/controller/core"
	"sigs.k8s.io/kueue/pkg/controller/core/indexer"
	"sigs.k8s.io/kueue/pkg/controller/jobframework"
	"sigs.k8s.io/kueue/pkg/scheduler"
	preemptexpectations "sigs.k8s.io/kueue/pkg/scheduler/preemption/expectations"
	"sigs.k8s.io/kueue/pkg/webhooks"
	"sigs.k8s.io/kueue/test/integration/framework"
	"sigs.k8s.io/kueue/test/util/behavioral"
	"sigs.k8s.io/kueue/test/util/behavioral/integration"
)

var (
	cfg       *rest.Config
	k8sClient client.Client
	ctx       context.Context
	fwk       *framework.Framework
)

func TestAPIs(t *testing.T) {
	behavioral.RunSuite(t, "FlinkDeployment Controller Suite")
}

var _ = ginkgo.BeforeSuite(func() {
	fwk = &framework.Framework{
		DepCRDPaths: []string{filepath.Join(behavioral.ProjectBaseDir, "test", "testdata", "flink")},
		WebhookPath: filepath.Join(behavioral.ProjectBaseDir, "integrations", "flink", "config", "webhook", "manifests.yaml"),
	}
	cfg = fwk.Init()
	ctx, k8sClient = fwk.SetupClient(cfg)
	gomega.Expect(flinkv1beta1.AddToScheme(k8sClient.Scheme())).To(gomega.Succeed())
})

var _ = ginkgo.AfterSuite(func() {
	fwk.Teardown()
})

func managerSetup(opts ...jobframework.Option) framework.ManagerSetup {
	ginkgo.GinkgoHelper()
	return func(ctx context.Context, mgr manager.Manager) {
		im := jobframework.NewIntegrationManager()
		gomega.Expect(workloadflinkdeployment.RegisterIntegration(im)).To(gomega.Succeed())
		allOpts := append([]jobframework.Option{jobframework.WithIntegrationManager(im)}, opts...)

		reconciler, err := workloadflinkdeployment.NewReconciler(
			ctx,
			mgr.GetClient(),
			mgr.GetFieldIndexer(),
			mgr.GetEventRecorder(constants.JobControllerName),
			allOpts...)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		err = workloadflinkdeployment.SetupIndexes(ctx, mgr.GetFieldIndexer())
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		err = reconciler.SetupWithManager(mgr)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		err = workloadflinkdeployment.SetupWebhook(mgr, allOpts...)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		failedWebhook, err := webhooks.Setup(mgr, nil)
		gomega.Expect(err).ToNot(gomega.HaveOccurred(), "webhook", failedWebhook)
	}
}

func managerAndSchedulerSetup(opts ...jobframework.Option) framework.ManagerSetup {
	ginkgo.GinkgoHelper()
	return func(ctx context.Context, mgr manager.Manager) {
		managerSetup(opts...)(ctx, mgr)

		err := indexer.Setup(ctx, mgr.GetFieldIndexer())
		gomega.Expect(err).NotTo(gomega.HaveOccurred())

		cCache := schdcache.New(mgr.GetClient())
		preemptionExpectations := preemptexpectations.New()
		queueOptions := []qcache.Option{qcache.WithPreemptionExpectations(preemptionExpectations)}
		queues := integration.NewManager(ctx, mgr.GetClient(), cCache, queueOptions...)

		configuration := &config.Configuration{
			Integrations: &config.Integrations{
				ExternalFrameworks: []string{"FlinkDeployment.v1beta1.flink.apache.org"},
			},
		}
		mgr.GetScheme().Default(configuration)

		failedCtrl, err := core.SetupControllers(
			mgr,
			queues,
			cCache,
			configuration,
			core.SetupControllersOpts{PreemptionExpectations: preemptionExpectations},
		)
		gomega.Expect(err).ToNot(gomega.HaveOccurred(), "controller", failedCtrl)

		sched := scheduler.New(
			queues,
			cCache,
			mgr.GetClient(),
			mgr.GetEventRecorder(constants.AdmissionName),
			scheduler.WithPreemptionExpectations(preemptionExpectations),
		)
		err = mgr.Add(sched)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
	}
}
