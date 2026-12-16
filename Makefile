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
RELEASE_BRANCH ?= main

PLATFORMS ?= linux/amd64,linux/arm64,linux/s390x,linux/ppc64le
HOST_IMAGE_PLATFORM ?= linux/$(shell $(GO_CMD) env GOARCH)
DOCKER_BUILDX_CMD ?= docker buildx
IMAGE_BUILD_CMD ?= $(DOCKER_BUILDX_CMD) build
IMAGE_BUILD_EXTRA_OPTS ?=

# Images keep the registry path they had in kueue, so existing consumers
# (e.g. hack/dump_cache.sh in kueue) continue to work.
STAGING_IMAGE_REGISTRY := us-central1-docker.pkg.dev/k8s-staging-images/kueue
IMAGE_REGISTRY ?= $(STAGING_IMAGE_REGISTRY)

PROJECT_DIR := $(shell dirname $(abspath $(lastword $(MAKEFILE_LIST))))
BIN_DIR ?= $(PROJECT_DIR)/bin
ARTIFACTS ?= $(PROJECT_DIR)/artifacts
TOOLS_DIR := $(PROJECT_DIR)/tools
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
ENVTEST = $(BIN_DIR)/setup-envtest
KUSTOMIZE = $(BIN_DIR)/kustomize
GOLANGCI_LINT = $(BIN_DIR)/golangci-lint

GO_FMT ?= gofmt

# ENVTEST_K8S_VERSION refers to the version of kubebuilder assets to be downloaded by envtest binary.
ENVTEST_K8S_VERSION ?= 1.37
TEST_LOG_LEVEL ?= -3
INTEGRATION_NPROCS ?= 4
INTEGRATION_TARGET ?= ./test/integration/...
# Verbosity level for apiserver logging. The logging is disabled if 0.
INTEGRATION_API_LOG_LEVEL ?= 0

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
test: ## Run unit tests.
	mkdir -p $(ARTIFACTS)
	$(GO_CMD) test $(shell $(GO_CMD) list ./... | grep -v /test/integration/) -coverprofile $(ARTIFACTS)/cover.out

.PHONY: test-integration
test-integration: kueue-crds envtest ginkgo ## Run integration tests.
	mkdir -p $(ARTIFACTS)
	KUBEBUILDER_ASSETS="$$($(ENVTEST) use $(ENVTEST_K8S_VERSION) -p path)" \
	PROJECT_DIR=$(PROJECT_DIR)/ \
	TEST_LOG_LEVEL=$(TEST_LOG_LEVEL) API_LOG_LEVEL=$(INTEGRATION_API_LOG_LEVEL) \
	$(GINKGO) $(GINKGO_ARGS) -procs=$(INTEGRATION_NPROCS) --race --junit-report=junit.xml --output-dir=$(ARTIFACTS) -v $(INTEGRATION_TARGET)

.PHONY: kueue-crds
kueue-crds: kustomize ## Render the kueue CRDs used by the integration tests.
	@mkdir -p $(CRD_OUTPUT_DIR)
	$(KUSTOMIZE) build $(KUEUE_MODULE_DIR)/config/components/crd > $(CRD_OUTPUT_DIR)/crds-with-webhooks.yaml
	$(KUSTOMIZE) build $(KUEUE_MODULE_DIR)/config/components/crd/alpha > $(CRD_OUTPUT_DIR)/crds-alpha.yaml

##@ Verify

.PHONY: verify
verify: gomod-verify fmt-verify ci-lint shell-lint retry-test release-utils-test ## Run all verification checks.

.PHONY: gomod-verify
gomod-verify: ## Verify go.mod / go.sum are tidy and unchanged.
	$(GO_CMD) mod tidy
	$(GO_CMD) -C $(HACK_TOOLS_DIR) mod tidy
	git --no-pager diff --exit-code go.mod go.sum $(HACK_TOOLS_DIR)/go.mod $(HACK_TOOLS_DIR)/go.sum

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

.PHONY: lint-fix
lint-fix: GOLANGCI_LINT_FIX=--fix
lint-fix: ci-lint ## Fix issues found by golangci-lint where possible.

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

.PHONY: golangci-lint
golangci-lint: $(BIN_DIR) ## Build the pinned golangci-lint tool.
	$(GO_CMD) -C $(HACK_TOOLS_DIR) build -o $(GOLANGCI_LINT) github.com/golangci/golangci-lint/v2/cmd/golangci-lint

.PHONY: envtest
envtest: $(BIN_DIR) ## Build the pinned setup-envtest tool.
	$(GO_CMD) -C $(HACK_TOOLS_DIR) build -o $(ENVTEST) sigs.k8s.io/controller-runtime/tools/setup-envtest

.PHONY: kustomize
kustomize: $(BIN_DIR) ## Build the pinned kustomize tool.
	$(GO_CMD) -C $(HACK_TOOLS_DIR) build -o $(KUSTOMIZE) sigs.k8s.io/kustomize/kustomize/v5

##@ Debug

# Build an image that can be used with kubectl debug.
# Developers don't need to build this image, as it is available as
# us-central1-docker.pkg.dev/k8s-staging-images/kueue/debug:main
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
