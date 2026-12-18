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
	"os"
	"testing"

	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	"k8s.io/apimachinery/pkg/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"

	flinkv1beta1 "sigs.k8s.io/kueue-addons/integrations/flink/apis/v1beta1"
	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta2"
	"sigs.k8s.io/kueue/test/util/behavioral"
)

const defaultFlinkTestImage = "flink:1.20.1-scala_2.12-java17"

var (
	k8sClient client.Client
	ctx       context.Context
)

func TestE2E(t *testing.T) {
	behavioral.RunSuite(t, "FlinkDeployment E2E Suite")
}

func flinkTestImage() string {
	if img := os.Getenv("FLINK_E2E_IMAGE"); img != "" {
		return img
	}
	return defaultFlinkTestImage
}

var _ = ginkgo.BeforeSuite(func() {
	ctrl.SetLogger(zap.New(zap.WriteTo(ginkgo.GinkgoWriter), zap.UseDevMode(true)))
	ctx = context.Background()
	cfg, err := ctrl.GetConfig()
	gomega.Expect(err).NotTo(gomega.HaveOccurred())

	scheme := runtime.NewScheme()
	gomega.Expect(clientgoscheme.AddToScheme(scheme)).To(gomega.Succeed())
	gomega.Expect(corev1.AddToScheme(scheme)).To(gomega.Succeed())
	gomega.Expect(rbacv1.AddToScheme(scheme)).To(gomega.Succeed())
	gomega.Expect(kueue.AddToScheme(scheme)).To(gomega.Succeed())
	gomega.Expect(flinkv1beta1.AddToScheme(scheme)).To(gomega.Succeed())

	k8sClient, err = client.New(cfg, client.Options{Scheme: scheme})
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
})
