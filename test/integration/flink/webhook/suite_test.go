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

package webhook

import (
	"context"
	"path/filepath"
	"testing"

	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"
	"k8s.io/client-go/rest"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/manager"

	flinkv1beta1 "sigs.k8s.io/kueue-addons/integrations/flink/apis/v1beta1"
	"sigs.k8s.io/kueue-addons/integrations/flink/pkg/flinkdeployment"
	"sigs.k8s.io/kueue/pkg/controller/jobframework"
	"sigs.k8s.io/kueue/test/integration/framework"
	"sigs.k8s.io/kueue/test/util/behavioral"
)

var (
	cfg       *rest.Config
	k8sClient client.Client
	ctx       context.Context
	fwk       *framework.Framework
)

func TestAPIs(t *testing.T) {
	behavioral.RunSuite(t, "FlinkDeployment Webhook Suite")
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

func managerSetup(setupWebhook func(ctrl.Manager, ...jobframework.Option) error, opts ...jobframework.Option) framework.ManagerSetup {
	ginkgo.GinkgoHelper()
	return func(_ context.Context, mgr manager.Manager) {
		im := jobframework.NewIntegrationManager()
		gomega.Expect(flinkdeployment.RegisterIntegration(im)).To(gomega.Succeed())
		allOpts := append([]jobframework.Option{jobframework.WithIntegrationManager(im)}, opts...)
		gomega.Expect(setupWebhook(mgr, allOpts...)).To(gomega.Succeed())
	}
}
