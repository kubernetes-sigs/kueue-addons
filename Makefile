# Copyright 2026 The Kubernetes Authors.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

GO_CMD ?= go
GO_BUILD_ENV ?=

GIT_TAG ?= $(shell git describe --tags --dirty --always)
GIT_COMMIT ?= $(shell git rev-parse HEAD)
# The latest release on this branch, and the branch, which tags its staging
# images. make prepare-release updates both.
RELEASE_VERSION ?= v0.0.1
RELEASE_BRANCH ?= main

PLATFORMS ?= linux/amd64,linux/arm64,linux/s390x,linux/ppc64le
HOST_IMAGE_PLATFORM ?= linux/$(shell $(GO_CMD) env GOARCH)
DOCKER_BUILDX_CMD ?= docker buildx
IMAGE_BUILD_CMD ?= $(DOCKER_BUILDX_CMD) build
IMAGE_BUILD_EXTRA_OPTS ?=

STAGING_IMAGE_REGISTRY := us-central1-docker.pkg.dev/k8s-staging-images/kueue-addons
IMAGE_REGISTRY ?= $(STAGING_IMAGE_REGISTRY)
HELM_CHART_REPO ?= $(STAGING_IMAGE_REGISTRY)/charts

REGISTRY_RETRIABLE_ERRORS := context deadline exceeded|unexpected status from HEAD request to .*: 401 Unauthorized|502:? Bad Gateway|connection reset by peer|too ?many ?requests|ref .* locked for .*: unavailable|tls handshake timeout|stream error: stream ID [0-9]+; INTERNAL_ERROR|http2: server sent GOAWAY|500:? Internal Server Error|503:? Service Unavailable|i/o timeout

PROJECT_DIR := $(shell dirname $(abspath $(lastword $(MAKEFILE_LIST))))
BIN_DIR ?= $(PROJECT_DIR)/bin
ARTIFACTS ?= $(PROJECT_DIR)/artifacts
RELEASE_ARTIFACTS ?= $(PROJECT_DIR)/release-artifacts
TOOLS_DIR := $(PROJECT_DIR)/tools
EXTENSIONS_DIR := $(PROJECT_DIR)/extensions
INTEGRATIONS_DIR := $(PROJECT_DIR)/integrations
HACK_DIR := $(PROJECT_DIR)/hack
HACK_TOOLS_DIR := $(HACK_DIR)/tools

# Setting SHELL to bash allows bash commands to be executed by recipes.
# Options are set to exit when a recipe line exits non-zero or a piped command fails.
SHELL = /usr/bin/env bash -o pipefail
.SHELLFLAGS = -ec

# Base images are pinned in hack/images so that dependabot can update them.
BASE_IMAGE ?= $(shell grep '^FROM' "$(HACK_DIR)/images/distroless/Dockerfile" | awk '{print $$2}')
BUILDER_IMAGE ?= $(shell grep '^FROM' "$(HACK_DIR)/images/golang/Dockerfile" | awk '{print $$2}')
CGO_ENABLED ?= 0

# The importer reports the version of the build in its User-Agent through the
# kueue version package.
version_pkg = sigs.k8s.io/kueue/pkg/version
LD_FLAGS += -X '$(version_pkg).GitVersion=$(GIT_TAG)'
LD_FLAGS += -X '$(version_pkg).GitCommit=$(GIT_COMMIT)'
LD_FLAGS += -X '$(version_pkg).BuildDate=$(shell date -u +%Y-%m-%dT%H:%M:%SZ)'

# Tools, pinned in hack/tools/go.mod.
GINKGO = $(BIN_DIR)/ginkgo
GOTESTSUM = $(BIN_DIR)/gotestsum
ENVTEST = $(BIN_DIR)/setup-envtest
KUSTOMIZE = $(BIN_DIR)/kustomize
GOLANGCI_LINT = $(BIN_DIR)/golangci-lint
KIND = $(BIN_DIR)/kind
KUBECTL = $(BIN_DIR)/kubectl
HELM = $(BIN_DIR)/helm
# helm is downloaded, as in kueue; hack/tools/go.mod only pins its version.
HELM_VERSION ?= $(shell $(GO_CMD) -C $(HACK_TOOLS_DIR) list -m -f '{{.Version}}' helm.sh/helm/v4)
# The helm-unittest plugin is installed with helm; hack/tools/pinversion.go pins its version.
HELM_PLUGINS_DIR = $(BIN_DIR)/helm-plugins
HELM_TEST_DIR = $(PROJECT_DIR)/test/helm
HELM_UNITTEST_VERSION ?= $(shell $(GO_CMD) -C $(HACK_TOOLS_DIR) list -m -f '{{.Version}}' github.com/helm-unittest/helm-unittest)
CONTROLLER_GEN = $(BIN_DIR)/controller-gen
# yaml-processor generates Helm chart templates from the extension manifests.
# hack/tools/go.mod pins the kueue hack/tools commit of the kueue release in go.mod.
YAML_PROCESSOR = $(BIN_DIR)/yaml-processor
YAML_PROCESSOR_LOG_LEVEL ?= info
YQ = $(BIN_DIR)/yq

GO_FMT ?= gofmt

# ENVTEST_K8S_VERSION refers to the version of kubebuilder assets to be downloaded by envtest binary.
ENVTEST_K8S_VERSION ?= 1.37
ifeq ($(CI),true)
GO_TEST_FLAGS ?= -race -count 3
else
GO_TEST_FLAGS ?= -race
endif
UNIT_TEST_TIMEOUT ?= 11m
TEST_LOG_LEVEL ?= -3
INTEGRATION_NPROCS ?= 4
INTEGRATION_TARGET ?= ./test/integration/...
# Verbosity level for apiserver logging. The logging is disabled if 0.
INTEGRATION_API_LOG_LEVEL ?= 0

# E2E tests run on a kind cluster with this node image, and install the Kueue
# release that go.mod depends on, so that they test the Kueue the code is built with.
E2E_KIND_VERSION ?= kindest/node:v1.37.0
KUBECTL_VERSION ?= $(subst kindest/node:,,$(E2E_KIND_VERSION))
# The Kueue version that kueue-addons is built and tested with. make
# sync-kueue-version copies it to the charts and the README.
KUEUE_VERSION ?= $(shell $(GO_CMD) list -m -f '{{.Version}}' sigs.k8s.io/kueue)
E2E_KUEUE_VERSION ?= $(KUEUE_VERSION)
E2E_ENV = ARTIFACTS=$(ARTIFACTS) E2E_KIND_VERSION=$(E2E_KIND_VERSION) E2E_KUEUE_VERSION=$(E2E_KUEUE_VERSION)

# Kueue CRDs used by the integration tests, taken from the kueue Go module.
KUEUE_MODULE_DIR = $(shell $(GO_CMD) mod download sigs.k8s.io/kueue && $(GO_CMD) list -m -f '{{.Dir}}' sigs.k8s.io/kueue)
CRD_OUTPUT_DIR := $(PROJECT_DIR)/config/components/crd/_output

.PHONY: all
all: help

##@ General

.PHONY: help
help: ## Display this help.
	@awk 'BEGIN {FS = ":.*##"; printf "\nUsage:\n  make \033[36m<target>\033[0m\n"} /^[a-zA-Z_0-9-]+:.*?##/ { printf "  \033[36m%-30s\033[0m %s\n", $$1, $$2 } /^##@/ { printf "\n\033[1m%s\033[0m\n", substr($$0, 5) } ' $(MAKEFILE_LIST)

##@ Development

.PHONY: fmt
fmt: ## Run go fmt against code.
	$(GO_CMD) fmt ./...

.PHONY: vet
vet: ## Run go vet against code.
	$(GO_CMD) vet ./...

.PHONY: test
test: gotestsum ## Run unit tests.
	mkdir -p "$(ARTIFACTS)"
# GORACE log_path makes the race detector write each report to $(ARTIFACTS)/race.<pid>
# so it is archived as a CI artifact. Otherwise the report only goes to stderr, which
# gotestsum discards when a package fails under -race without an attributed test failure
# (kubernetes-sigs/kueue#13290). The file is written only when a race is detected.
# Use abspath because each package test binary runs with its package directory as CWD.
	GORACE="log_path=$(abspath $(ARTIFACTS))/race" $(GOTESTSUM) --junitfile "$(ARTIFACTS)/junit.xml" -- \
		-timeout=$(UNIT_TEST_TIMEOUT) $(GO_TEST_FLAGS) \
		$(shell $(GO_CMD) list ./... | grep -vE '/test/(integration|e2e)/') \
		-coverprofile "$(ARTIFACTS)/cover.out"

.PHONY: test-integration
test-integration: kueue-crds flink-crd envtest ginkgo ## Run integration tests.
	mkdir -p $(ARTIFACTS)
	KUBEBUILDER_ASSETS="$$($(ENVTEST) use $(ENVTEST_K8S_VERSION) -p path)" \
	PROJECT_DIR=$(PROJECT_DIR)/ \
	TEST_LOG_LEVEL=$(TEST_LOG_LEVEL) API_LOG_LEVEL=$(INTEGRATION_API_LOG_LEVEL) \
	$(GINKGO) $(GINKGO_ARGS) -procs=$(INTEGRATION_NPROCS) --race --junit-report=junit.xml --output-dir=$(ARTIFACTS) -v $(INTEGRATION_TARGET)

.PHONY: test-e2e
test-e2e: kueue-populator-test-e2e ## Run all e2e tests.

.PHONY: manifests
manifests: kueue-populator-manifests kueue-priority-booster-manifests kueue-flink-manifests ## Generate manifests and deepcopy code of all extensions and integrations.

.PHONY: update-helm
update-helm: kueue-priority-booster-update-helm ## Generate the Helm chart templates of all extensions from their manifests.

# Run when sigs.k8s.io/kueue changes in go.mod; the Dependabot Version Sync
# workflow runs it on the dependabot pull requests.
.PHONY: sync-kueue-version
sync-kueue-version: ## Set the Kueue version of the chart dependencies and the README to KUEUE_VERSION.
	@if ! echo '$(KUEUE_VERSION)' | grep -qE '^v[0-9]+\.[0-9]+\.[0-9]+$$'; then \
		echo "KUEUE_VERSION must be a Kueue release like v0.21.1; got \"$(KUEUE_VERSION)\"." >&2; \
		exit 1; \
	fi
	@for chart in $(PROJECT_DIR)/charts/*/Chart.yaml; do \
		perl -0pi -e 's/(\n\s*- name: kueue\n\s+version: )"[^"\n]*"/$${1}"~$(KUEUE_VERSION:v%=%)"/ or die "$$ARGV: no version of the kueue dependency found\n"' $$chart || exit 1; \
	done
	@perl -0pi -e 's/tested with \*\*Kueue v[0-9]+\.[0-9]+\.[0-9]+\*\*/tested with **Kueue $(KUEUE_VERSION)**/ or die "$$ARGV: no tested Kueue version found\n"' $(PROJECT_DIR)/README.md

.PHONY: kueue-crds
kueue-crds: kustomize ## Render the kueue CRDs used by the integration tests.
	@mkdir -p $(CRD_OUTPUT_DIR)
	$(KUSTOMIZE) build $(KUEUE_MODULE_DIR)/config/components/crd > $(CRD_OUTPUT_DIR)/crds-with-webhooks.yaml
	$(KUSTOMIZE) build $(KUEUE_MODULE_DIR)/config/components/crd/alpha > $(CRD_OUTPUT_DIR)/crds-alpha.yaml

##@ Verify

.PHONY: verify
verify: gomod-verify fmt-verify ci-lint shell-lint retry-test release-utils-test manifests-verify kueue-version-verify helm-verify helm-unit-test verify-artifacts ## Run all verification checks.

.PHONY: gomod-verify
gomod-verify: ## Verify go.mod / go.sum are tidy and unchanged.
	$(GO_CMD) mod tidy
	$(GO_CMD) -C $(HACK_TOOLS_DIR) mod tidy
	$(GO_CMD) -C $(HELM_TEST_DIR) mod tidy
	git --no-pager diff --exit-code go.mod go.sum $(HACK_TOOLS_DIR)/go.mod $(HACK_TOOLS_DIR)/go.sum $(HELM_TEST_DIR)/go.mod $(HELM_TEST_DIR)/go.sum

.PHONY: fmt-verify
fmt-verify: ## Verify Go code formatting (no changes allowed).
	@out=`$(GO_FMT) -l -d $$(git ls-files '*.go')` || [ -n "$$out" ] || exit 1; \
	if [ -n "$$out" ]; then \
		echo "$$out"; \
		exit 1; \
	fi

.PHONY: ci-lint
ci-lint: golangci-lint ## Run golangci-lint.
	$(GOLANGCI_LINT) run -v $(GOLANGCI_LINT_FIX) --timeout 15m0s --config "$(PROJECT_DIR)/.golangci.yaml" ./...
	cd $(HELM_TEST_DIR) && $(GOLANGCI_LINT) run -v $(GOLANGCI_LINT_FIX) --timeout 15m0s --config "$(PROJECT_DIR)/.golangci.yaml" ./...

.PHONY: lint-fix
lint-fix: GOLANGCI_LINT_FIX=--fix
lint-fix: ci-lint ## Fix issues found by golangci-lint where possible.

.PHONY: manifests-verify
manifests-verify: manifests update-helm ## Verify the generated manifests, deepcopy code, and Helm chart templates are up to date.
	@if [ -n "$$(git status --porcelain -- $(EXTENSIONS_DIR)/*/config $(INTEGRATIONS_DIR)/*/config $(INTEGRATIONS_DIR)/*/apis $(PROJECT_DIR)/charts/*/templates)" ]; then \
		git status --short -- $(EXTENSIONS_DIR)/*/config $(INTEGRATIONS_DIR)/*/config $(INTEGRATIONS_DIR)/*/apis $(PROJECT_DIR)/charts/*/templates; \
		git --no-pager diff $(EXTENSIONS_DIR)/*/config $(INTEGRATIONS_DIR)/*/config $(INTEGRATIONS_DIR)/*/apis $(PROJECT_DIR)/charts/*/templates; \
		echo "The generated manifests are out of date; run make manifests update-helm." >&2; \
		exit 1; \
	fi

.PHONY: kueue-version-verify
kueue-version-verify: sync-kueue-version ## Verify the charts and the README use the Kueue version in go.mod.
	@if [ -n "$$(git status --porcelain -- $(PROJECT_DIR)/charts/*/Chart.yaml $(PROJECT_DIR)/README.md)" ]; then \
		git --no-pager diff $(PROJECT_DIR)/charts/*/Chart.yaml $(PROJECT_DIR)/README.md; \
		echo "The Kueue version differs from go.mod; run make sync-kueue-version." >&2; \
		exit 1; \
	fi

.PHONY: helm-verify
helm-verify: helm ## Lint the Helm charts and verify they render.
	for chart in $(PROJECT_DIR)/charts/*/; do \
		$(HELM) dependency build "$$chart"; \
		$(HELM) lint "$$chart"; \
		$(HELM) template "$$chart" > /dev/null; \
	done

.PHONY: helm-unit-test
helm-unit-test: helm-unittest-plugin ## Run the Helm chart unit and upgrade tests.
	for chart in $(PROJECT_DIR)/charts/*/; do \
		$(HELM) dependency build "$$chart"; \
		if [ -d "$$chart/tests" ]; then \
			HELM_PLUGINS=$(HELM_PLUGINS_DIR) $(HELM) unittest --strict "$$chart"; \
		fi; \
	done
	cd $(HELM_TEST_DIR) && $(GO_CMD) test -count=1 ./...

.PHONY: shell-lint
shell-lint: ## Run shell script linting (via shellcheck).
	$(HACK_DIR)/testing/shellcheck/verify.sh

.PHONY: retry-test
retry-test: ## Validate retry.sh defaults and overrides without network or waiting.
	bash $(HACK_DIR)/testing/retry_test.sh

.PHONY: release-utils-test
release-utils-test: ## Run release utility Python unit tests.
	@venv_dir=$$(mktemp -d); \
	trap 'rm -r "$$venv_dir"' EXIT; \
	python3 -m venv "$$venv_dir"; \
	"$$venv_dir/bin/python" -m pip install \
		--disable-pip-version-check \
		--no-deps \
		--only-binary=:all: \
		--require-hashes \
		--requirement $(HACK_DIR)/releasing/requirements.txt; \
	PYTHONPATH=$(HACK_DIR)/releasing "$$venv_dir/bin/python" -m unittest discover \
		-s $(HACK_DIR)/releasing \
		-p '*_test.py'

##@ Dependencies

$(BIN_DIR):
	mkdir -p $(BIN_DIR)

.PHONY: ginkgo
ginkgo: $(BIN_DIR) ## Build the pinned Ginkgo test runner.
	$(GO_CMD) -C $(HACK_TOOLS_DIR) build -o $(GINKGO) github.com/onsi/ginkgo/v2/ginkgo

.PHONY: gotestsum
gotestsum: $(BIN_DIR) ## Build the pinned gotestsum test runner.
	$(GO_CMD) -C $(HACK_TOOLS_DIR) build -o $(GOTESTSUM) gotest.tools/gotestsum

.PHONY: golangci-lint
golangci-lint: $(BIN_DIR) ## Build the pinned golangci-lint tool.
	$(GO_CMD) -C $(HACK_TOOLS_DIR) build -o $(GOLANGCI_LINT) github.com/golangci/golangci-lint/v2/cmd/golangci-lint

.PHONY: envtest
envtest: $(BIN_DIR) ## Build the pinned setup-envtest tool.
	$(GO_CMD) -C $(HACK_TOOLS_DIR) build -o $(ENVTEST) sigs.k8s.io/controller-runtime/tools/setup-envtest

.PHONY: kustomize
kustomize: $(BIN_DIR) ## Build the pinned kustomize tool.
	$(GO_CMD) -C $(HACK_TOOLS_DIR) build -o $(KUSTOMIZE) sigs.k8s.io/kustomize/kustomize/v5

.PHONY: controller-gen
controller-gen: $(BIN_DIR) ## Build the pinned controller-gen tool.
	$(GO_CMD) -C $(HACK_TOOLS_DIR) build -o $(CONTROLLER_GEN) sigs.k8s.io/controller-tools/cmd/controller-gen

.PHONY: yaml-processor
yaml-processor: $(BIN_DIR) ## Build the pinned yaml-processor tool from kueue.
	$(GO_CMD) -C $(HACK_TOOLS_DIR) build -o $(YAML_PROCESSOR) sigs.k8s.io/kueue/hack/tools/yaml-processor

.PHONY: yq
yq: $(BIN_DIR) ## Build the pinned yq tool.
	$(GO_CMD) -C $(HACK_TOOLS_DIR) build -o $(YQ) github.com/mikefarah/yq/v4

.PHONY: helm-unittest-plugin
helm-unittest-plugin: helm ## Install the pinned helm-unittest plugin if necessary.
	@# Helm registers the plugin before running its install hook, so plugin list can include an unusable plugin.
	@if [ "$$(HELM_PLUGINS=$(HELM_PLUGINS_DIR) $(HELM) plugin list 2>/dev/null | awk '$$1 == "unittest" {print $$2}')" != "$(HELM_UNITTEST_VERSION:v%=%)" ] || \
		! HELM_PLUGINS=$(HELM_PLUGINS_DIR) $(HELM) unittest --help >/dev/null 2>&1; then \
		rm -rf $(HELM_PLUGINS_DIR)/helm-unittest*; \
		$(HACK_DIR)/testing/retry.sh --cleanup 'rm -rf $(HELM_PLUGINS_DIR)/helm-unittest*' -- \
			env HELM_PLUGINS=$(HELM_PLUGINS_DIR) $(HELM) plugin install https://github.com/helm-unittest/helm-unittest.git \
			--version $(HELM_UNITTEST_VERSION) --verify=false; \
	fi

.PHONY: kind
kind: $(BIN_DIR) ## Build the pinned kind tool.
	$(GO_CMD) -C $(HACK_TOOLS_DIR) build -o $(KIND) sigs.k8s.io/kind

.PHONY: kubectl
kubectl: $(BIN_DIR) ## Download the pinned kubectl if necessary.
	@if [ "$$($(KUBECTL) version --client 2>/dev/null | sed -n 's/^Client Version: //p')" = "$(KUBECTL_VERSION)" ]; then exit 0; fi; \
	echo "Downloading kubectl $(KUBECTL_VERSION)..."; \
	tmp_dir=$$(mktemp -d); \
	trap 'rm -r "$$tmp_dir"' EXIT; \
	url="https://dl.k8s.io/release/$(KUBECTL_VERSION)/bin/$$($(GO_CMD) env GOOS)/$$($(GO_CMD) env GOARCH)/kubectl"; \
	$(HACK_DIR)/testing/retry.sh -- curl -fsSL -o "$$tmp_dir/kubectl" "$$url"; \
	$(HACK_DIR)/testing/retry.sh -- curl -fsSL -o "$$tmp_dir/kubectl.sha256" "$$url.sha256"; \
	if command -v sha256sum >/dev/null; then \
		(cd "$$tmp_dir" && echo "$$(cat kubectl.sha256)  kubectl" | sha256sum --check -); \
	else \
		(cd "$$tmp_dir" && echo "$$(cat kubectl.sha256)  kubectl" | shasum -a 256 --check -); \
	fi; \
	install -m 0755 "$$tmp_dir/kubectl" "$(KUBECTL)"

.PHONY: helm
helm: $(BIN_DIR) ## Download the pinned helm if necessary.
	@if [ "$$($(HELM) version --template '{{.Version}}' 2>/dev/null)" = "$(HELM_VERSION)" ]; then exit 0; fi; \
	echo "Downloading helm $(HELM_VERSION)..."; \
	platform="$$($(GO_CMD) env GOOS)-$$($(GO_CMD) env GOARCH)"; \
	tmp_dir=$$(mktemp -d); \
	trap 'rm -r "$$tmp_dir"' EXIT; \
	archive="helm-$(HELM_VERSION)-$$platform.tar.gz"; \
	$(HACK_DIR)/testing/retry.sh -- curl -fsSL -o "$$tmp_dir/$$archive" "https://get.helm.sh/$$archive"; \
	$(HACK_DIR)/testing/retry.sh -- curl -fsSL -o "$$tmp_dir/$$archive.sha256sum" "https://get.helm.sh/$$archive.sha256sum"; \
	if command -v sha256sum >/dev/null; then \
		(cd "$$tmp_dir" && sha256sum -c "$$archive.sha256sum"); \
	else \
		(cd "$$tmp_dir" && shasum -a 256 -c "$$archive.sha256sum"); \
	fi; \
	tar -xzf "$$tmp_dir/$$archive" -C "$$tmp_dir"; \
	install -m 0755 "$$tmp_dir/$$platform/helm" "$(HELM)"

##@ Images

# Build all images for all PLATFORMS without pushing them, so that a broken
# Dockerfile fails before merge. The builds share one temporary BuildKit builder,
# which is removed when the command finishes or a build fails.
.PHONY: image-presubmit
image-presubmit: ## Build all images without pushing them.
	@builder=$$($(DOCKER_BUILDX_CMD) create --driver docker-container) || exit $$?; \
	trap 'status=$$?; $(DOCKER_BUILDX_CMD) rm "$$builder" || status=1; exit $$status' EXIT; \
	BUILDX_BUILDER="$$builder" $(MAKE) -j1 debug-image-build importer-image-build kueue-populator-image-build kueue-priority-booster-image-build kueue-flink-image-build

# Build and push all images with the shared builder of image-presubmit, then
# push the Helm charts once every image push succeeds.
.PHONY: image-pushing-postsubmit
image-pushing-postsubmit: ## Build and push all images and Helm charts.
	$(MAKE) image-presubmit PUSH=--push
	$(MAKE) helm-chart-push

# Build all images for the host platform, load them into the local docker and
# scan them with Trivy. Fails on any fixed OS or Go library vulnerability.
.PHONY: trivy-scan
trivy-scan: PLATFORMS=$(HOST_IMAGE_PLATFORM)
trivy-scan: PUSH=--load
trivy-scan: debug-image-build importer-image-build kueue-populator-image-build kueue-priority-booster-image-build kueue-flink-image-build ## Build all images for the host platform and scan them for fixed vulnerabilities with Trivy.
	$(HACK_DIR)/testing/trivy/scan.sh \
		$(IMAGE_REGISTRY)/debug:$(GIT_TAG) \
		$(IMAGE_REGISTRY)/importer:$(GIT_TAG) \
		$(IMAGE_REGISTRY)/kueue-populator:$(GIT_TAG) \
		$(IMAGE_REGISTRY)/kueue-priority-booster:$(GIT_TAG) \
		$(IMAGE_REGISTRY)/kueue-flink:$(GIT_TAG)

##@ Release

.PHONY: helm-chart-package
helm-chart-package: helm yq ## Package the Helm charts as versioned archives in DEST_CHART_DIR (default bin/charts).
	DEST_CHART_DIR="$(DEST_CHART_DIR)" GIT_TAG="$(GIT_TAG)" \
		STAGING_IMAGE_REGISTRY="$(STAGING_IMAGE_REGISTRY)" IMAGE_REGISTRY="$(IMAGE_REGISTRY)" \
		HELM_CHART_REPO="$(HELM_CHART_REPO)" HELM_CHART_PUSH="$(HELM_CHART_PUSH)" \
		HELM="$(HELM)" YQ="$(YQ)" REGISTRY_RETRIABLE_ERRORS="$(REGISTRY_RETRIABLE_ERRORS)" \
		$(HACK_DIR)/helm-chart-package.sh

.PHONY: helm-chart-push
helm-chart-push: HELM_CHART_PUSH=true
helm-chart-push: helm-chart-package ## Package the Helm charts and push them to HELM_CHART_REPO.

.PHONY: release-artifacts
release-artifacts: kustomize ## Generate the files to attach to a GitHub release in RELEASE_ARTIFACTS.
	rm -rf "$(RELEASE_ARTIFACTS)"
	mkdir -p "$(RELEASE_ARTIFACTS)"
	$(MAKE) helm-chart-package DEST_CHART_DIR="$(RELEASE_ARTIFACTS)"
	@tmp_dir=$$(mktemp -d); \
	trap 'rm -rf "$$tmp_dir"' EXIT; \
	for config in $(EXTENSIONS_DIR)/*/config; do \
		name=$$(basename "$$(dirname "$$config")"); \
		cp -R "$$config" "$$tmp_dir/$$name" || exit $$?; \
		(cd "$$tmp_dir/$$name" && $(KUSTOMIZE) edit set image controller=$(IMAGE_REGISTRY)/$$name:$(GIT_TAG)) || exit $$?; \
		$(KUSTOMIZE) build "$$tmp_dir/$$name" > "$(RELEASE_ARTIFACTS)/$$name.yaml" || exit $$?; \
		echo "Wrote $(RELEASE_ARTIFACTS)/$$name.yaml"; \
	done

# As verify-artifacts in Kueue: build the release files in ARTIFACTS on every
# pull request, without publishing them. main has no release tags, so use a
# fixed GIT_TAG.
.PHONY: verify-artifacts
verify-artifacts: ## Build the release files in ARTIFACTS, as for a release, without publishing them.
	$(MAKE) release-artifacts GIT_TAG=v0.0.0 RELEASE_ARTIFACTS="$(ARTIFACTS)"

# hack/releasing/prepare_pull.sh runs this in the pull requests that prepare a
# release, with RELEASE_BRANCH=release-X.Y for the release branch and
# RELEASE_BRANCH=main for main. The staging images of a branch are tagged with
# its name.
.PHONY: prepare-release
prepare-release: yq ## Set the versions to RELEASE_VERSION (vX.Y.Z) and the staging image tags to RELEASE_BRANCH.
	@if ! echo '$(RELEASE_VERSION)' | grep -qE '^v[0-9]+\.[0-9]+\.[0-9]+$$'; then \
		echo "Set RELEASE_VERSION to a release version like v0.1.0; got \"$(RELEASE_VERSION)\"." >&2; \
		exit 1; \
	fi
	@if ! echo '$(RELEASE_BRANCH)' | grep -qE '^(main|release-[0-9]+\.[0-9]+)$$'; then \
		echo "Set RELEASE_BRANCH to main or release-X.Y; got \"$(RELEASE_BRANCH)\"." >&2; \
		exit 1; \
	fi
	perl -pi -e 's/^RELEASE_VERSION \?= .*/RELEASE_VERSION ?= $(RELEASE_VERSION)/; s/^RELEASE_BRANCH \?= .*/RELEASE_BRANCH ?= $(RELEASE_BRANCH)/' \
		$(PROJECT_DIR)/Makefile
	for chart in $(PROJECT_DIR)/charts/*/; do \
		$(YQ) e '.version = "$(RELEASE_VERSION:v%=%)" | .appVersion = "$(RELEASE_VERSION)"' -i "$$chart/Chart.yaml"; \
		$(YQ) e 'with(.[] | select(tag == "!!map" and has("image")); .image.tag = "$(RELEASE_BRANCH)")' -i "$$chart/values.yaml"; \
	done
	perl -pi -e 's/^(\s*newTag:) .*/$$1 $(RELEASE_BRANCH)/' $(EXTENSIONS_DIR)/*/config/kustomization.yaml
	perl -pi -e 's/--version [0-9]+\.[0-9]+\.[0-9]+/--version $(RELEASE_VERSION:v%=%)/g' \
		$(PROJECT_DIR)/charts/*/README.md $(EXTENSIONS_DIR)/*/README.md

##@ Debug

# Build an image that can be used with kubectl debug.
# Developers don't need to build this image, as it is available as
# us-central1-docker.pkg.dev/k8s-staging-images/kueue-addons/debug:main
.PHONY: debug-image-build
debug-image-build: ## Build the debug image.
	$(IMAGE_BUILD_CMD) \
		-t $(IMAGE_REGISTRY)/debug:$(GIT_TAG) \
		-t $(IMAGE_REGISTRY)/debug:$(RELEASE_BRANCH) \
		--platform=$(PLATFORMS) \
		$(PUSH) \
		$(IMAGE_BUILD_EXTRA_OPTS) \
		$(TOOLS_DIR)/debug

.PHONY: debug-image-push
debug-image-push: PUSH=--push
debug-image-push: debug-image-build ## Build and push the debug image to the registry.

##@ Importer

.PHONY: importer-build
importer-build: ## Build the importer binary.
	$(GO_BUILD_ENV) $(GO_CMD) build -ldflags="$(LD_FLAGS)" -o $(BIN_DIR)/importer ./tools/importer

.PHONY: importer-image-build
importer-image-build: ## Build the importer image.
	$(IMAGE_BUILD_CMD) \
		-t $(IMAGE_REGISTRY)/importer:$(GIT_TAG) \
		-t $(IMAGE_REGISTRY)/importer:$(RELEASE_BRANCH) \
		--platform=$(PLATFORMS) \
		--build-arg BASE_IMAGE=$(BASE_IMAGE) \
		--build-arg BUILDER_IMAGE=$(BUILDER_IMAGE) \
		--build-arg CGO_ENABLED=$(CGO_ENABLED) \
		$(PUSH) \
		$(IMAGE_BUILD_EXTRA_OPTS) \
		-f $(TOOLS_DIR)/importer/Dockerfile $(PROJECT_DIR)

.PHONY: importer-image-push
importer-image-push: PUSH=--push
importer-image-push: importer-image-build ## Build and push the importer image to the registry.

# Build a local $(IMAGE_REGISTRY)/importer image for the host platform.
.PHONY: importer-image
importer-image: PLATFORMS=$(HOST_IMAGE_PLATFORM)
importer-image: PUSH=--load
importer-image: importer-image-build ## Build the importer image and load it into the local docker.

##@ kueue-populator

.PHONY: kueue-populator-manifests
kueue-populator-manifests: controller-gen ## Generate the kueue-populator RBAC from its kubebuilder markers.
	$(CONTROLLER_GEN) rbac:roleName=kueue-populator-role output:rbac:artifacts:config=$(EXTENSIONS_DIR)/kueue-populator/config/rbac \
		paths="./extensions/kueue-populator/pkg/controller/..."

.PHONY: kueue-populator-build
kueue-populator-build: ## Build the kueue-populator binary.
	$(GO_BUILD_ENV) $(GO_CMD) build -ldflags="$(LD_FLAGS)" -o $(BIN_DIR)/kueue-populator ./extensions/kueue-populator

.PHONY: kueue-populator-image-build
kueue-populator-image-build: ## Build the kueue-populator image.
	$(IMAGE_BUILD_CMD) \
		-t $(IMAGE_REGISTRY)/kueue-populator:$(GIT_TAG) \
		-t $(IMAGE_REGISTRY)/kueue-populator:$(RELEASE_BRANCH) \
		--platform=$(PLATFORMS) \
		--build-arg BASE_IMAGE=$(BASE_IMAGE) \
		--build-arg BUILDER_IMAGE=$(BUILDER_IMAGE) \
		--build-arg CGO_ENABLED=$(CGO_ENABLED) \
		$(PUSH) \
		$(IMAGE_BUILD_EXTRA_OPTS) \
		-f $(EXTENSIONS_DIR)/kueue-populator/Dockerfile $(PROJECT_DIR)

.PHONY: kueue-populator-image-push
kueue-populator-image-push: PUSH=--push
kueue-populator-image-push: kueue-populator-image-build ## Build and push the kueue-populator image to the registry.

# Build a local $(IMAGE_REGISTRY)/kueue-populator image for the host platform.
.PHONY: kueue-populator-image
kueue-populator-image: PLATFORMS=$(HOST_IMAGE_PLATFORM)
kueue-populator-image: PUSH=--load
kueue-populator-image: kueue-populator-image-build ## Build the kueue-populator image and load it into the local docker.

.PHONY: kueue-populator-test-e2e
kueue-populator-test-e2e: kueue-populator-image ginkgo kind kubectl kustomize helm ## Run the kueue-populator Helm lifecycle check and e2e tests on kind.
	$(E2E_ENV) KUEUE_POPULATOR_IMAGE=$(IMAGE_REGISTRY)/kueue-populator:$(GIT_TAG) \
		$(HACK_DIR)/testing/verify-helm-lifecycle-kueue-populator.sh
	$(E2E_ENV) KIND_CLUSTER_NAME=kueue-populator-e2e E2E_TARGET_FOLDER=kueue-populator \
		E2E_DEPLOY_DIR=$(EXTENSIONS_DIR)/kueue-populator/config E2E_IMAGE=$(IMAGE_REGISTRY)/kueue-populator:$(GIT_TAG) \
		$(HACK_DIR)/testing/e2e-test.sh

##@ kueue-priority-booster

.PHONY: kueue-priority-booster-manifests
kueue-priority-booster-manifests: controller-gen ## Generate the kueue-priority-booster RBAC from its kubebuilder markers.
	$(CONTROLLER_GEN) rbac:roleName=kueue-priority-booster-role output:rbac:artifacts:config=$(EXTENSIONS_DIR)/kueue-priority-booster/config/rbac \
		paths="./extensions/kueue-priority-booster/pkg/controller/..."

.PHONY: kueue-priority-booster-update-helm
kueue-priority-booster-update-helm: kueue-priority-booster-manifests yaml-processor ## Generate the kueue-priority-booster chart RBAC templates from its manifests.
	$(YAML_PROCESSOR) -zap-log-level=$(YAML_PROCESSOR_LOG_LEVEL) $(EXTENSIONS_DIR)/kueue-priority-booster/processing-plan.yaml

.PHONY: kueue-priority-booster-build
kueue-priority-booster-build: ## Build the kueue-priority-booster binary.
	$(GO_BUILD_ENV) $(GO_CMD) build -ldflags="$(LD_FLAGS)" -o $(BIN_DIR)/kueue-priority-booster ./extensions/kueue-priority-booster

.PHONY: kueue-priority-booster-image-build
kueue-priority-booster-image-build: ## Build the kueue-priority-booster image.
	$(IMAGE_BUILD_CMD) \
		-t $(IMAGE_REGISTRY)/kueue-priority-booster:$(GIT_TAG) \
		-t $(IMAGE_REGISTRY)/kueue-priority-booster:$(RELEASE_BRANCH) \
		--platform=$(PLATFORMS) \
		--build-arg BASE_IMAGE=$(BASE_IMAGE) \
		--build-arg BUILDER_IMAGE=$(BUILDER_IMAGE) \
		--build-arg CGO_ENABLED=$(CGO_ENABLED) \
		$(PUSH) \
		$(IMAGE_BUILD_EXTRA_OPTS) \
		-f $(EXTENSIONS_DIR)/kueue-priority-booster/Dockerfile $(PROJECT_DIR)

.PHONY: kueue-priority-booster-image-push
kueue-priority-booster-image-push: PUSH=--push
kueue-priority-booster-image-push: kueue-priority-booster-image-build ## Build and push the kueue-priority-booster image to the registry.

# Build a local $(IMAGE_REGISTRY)/kueue-priority-booster image for the host platform.
.PHONY: kueue-priority-booster-image
kueue-priority-booster-image: PLATFORMS=$(HOST_IMAGE_PLATFORM)
kueue-priority-booster-image: PUSH=--load
kueue-priority-booster-image: kueue-priority-booster-image-build ## Build the kueue-priority-booster image and load it into the local docker.

##@ kueue-flink

FLINK_OPERATOR_VERSION ?= 1.16.1
FLINK_CRD_SHA256 = e3f4c40707fd3e0db9676eddcbb2b80de79c5f743ec5fcff4a6c3d27bca05f0d
FLINK_CRD_DIR = $(PROJECT_DIR)/dep-crds/flink
FLINK_CRD_FILE = $(FLINK_CRD_DIR)/flinkdeployments.flink.apache.org-v1.yml

.PHONY: flink-crd
flink-crd: ## Download the pinned Apache Flink Kubernetes Operator FlinkDeployment CRD for integration tests.
	@mkdir -p "$(FLINK_CRD_DIR)"
	@if [ -f "$(FLINK_CRD_FILE)" ]; then \
		if command -v sha256sum >/dev/null; then \
			echo "$(FLINK_CRD_SHA256)  $(FLINK_CRD_FILE)" | sha256sum --check --status - && exit 0; \
		else \
			echo "$(FLINK_CRD_SHA256)  $(FLINK_CRD_FILE)" | shasum -a 256 --check --status - && exit 0; \
		fi; \
	fi; \
	echo "Downloading FlinkDeployment CRD (release-$(FLINK_OPERATOR_VERSION))..."; \
	tmp_dir=$$(mktemp -d); \
	trap 'rm -r "$$tmp_dir"' EXIT; \
	url="https://raw.githubusercontent.com/apache/flink-kubernetes-operator/release-$(FLINK_OPERATOR_VERSION)/helm/flink-kubernetes-operator/crds/flinkdeployments.flink.apache.org-v1.yml"; \
	$(HACK_DIR)/testing/retry.sh -- curl -fsSL -o "$$tmp_dir/flinkdeployments.flink.apache.org-v1.yml" "$$url"; \
	if command -v sha256sum >/dev/null; then \
		(cd "$$tmp_dir" && echo "$(FLINK_CRD_SHA256)  flinkdeployments.flink.apache.org-v1.yml" | sha256sum --check -); \
	else \
		(cd "$$tmp_dir" && echo "$(FLINK_CRD_SHA256)  flinkdeployments.flink.apache.org-v1.yml" | shasum -a 256 --check -); \
	fi; \
	install -m 0644 "$$tmp_dir/flinkdeployments.flink.apache.org-v1.yml" "$(FLINK_CRD_FILE)"

.PHONY: kueue-flink-manifests
kueue-flink-manifests: controller-gen ## Generate the kueue-flink RBAC, webhook, and deepcopy artifacts.
	$(CONTROLLER_GEN) rbac:roleName=kueue-flink-role webhook \
		paths="./integrations/flink/..." \
		output:rbac:artifacts:config=$(INTEGRATIONS_DIR)/flink/config/rbac \
		output:webhook:artifacts:config=$(INTEGRATIONS_DIR)/flink/config/webhook
	$(CONTROLLER_GEN) object:headerFile="$(HACK_DIR)/boilerplate.go.txt" \
		paths="./integrations/flink/apis/..."

.PHONY: kueue-flink-build
kueue-flink-build: ## Build the kueue-flink binary.
	$(GO_BUILD_ENV) $(GO_CMD) build -ldflags="$(LD_FLAGS)" -o $(BIN_DIR)/kueue-flink ./integrations/flink

.PHONY: kueue-flink-image-build
kueue-flink-image-build: ## Build the kueue-flink image.
	$(IMAGE_BUILD_CMD) \
		-t $(IMAGE_REGISTRY)/kueue-flink:$(GIT_TAG) \
		-t $(IMAGE_REGISTRY)/kueue-flink:$(RELEASE_BRANCH) \
		--platform=$(PLATFORMS) \
		--build-arg BASE_IMAGE=$(BASE_IMAGE) \
		--build-arg BUILDER_IMAGE=$(BUILDER_IMAGE) \
		--build-arg CGO_ENABLED=$(CGO_ENABLED) \
		$(PUSH) \
		$(IMAGE_BUILD_EXTRA_OPTS) \
		-f $(INTEGRATIONS_DIR)/flink/Dockerfile $(PROJECT_DIR)

.PHONY: kueue-flink-image-push
kueue-flink-image-push: PUSH=--push
kueue-flink-image-push: kueue-flink-image-build ## Build and push the kueue-flink image to the registry.

# Build a local $(IMAGE_REGISTRY)/kueue-flink image for the host platform.
.PHONY: kueue-flink-image
kueue-flink-image: PLATFORMS=$(HOST_IMAGE_PLATFORM)
kueue-flink-image: PUSH=--load
kueue-flink-image: kueue-flink-image-build ## Build the kueue-flink image and load it into the local docker.

