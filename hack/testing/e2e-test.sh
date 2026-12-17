#!/usr/bin/env bash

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

# Runs one e2e suite on a kind cluster: installs a Kueue release, deploys the
# component under test from its kustomize directory with the image under test,
# then runs test/e2e/${E2E_TARGET_FOLDER}.
#
# Inputs, set by the make target of the suite:
#   E2E_KUEUE_VERSION  Kueue release to install; make takes it from go.mod
#   KIND_CLUSTER_NAME  name of the kind cluster
#   E2E_TARGET_FOLDER  folder of the suite under test/e2e
#   E2E_DEPLOY_DIR     kustomize directory of the component
#   E2E_IMAGE          image of the component; replaces the "controller" image

set -o errexit
set -o nounset
set -o pipefail

SOURCE_DIR="$(cd "$(dirname -- "${BASH_SOURCE[0]}")" && pwd -P)"
ROOT_DIR="${SOURCE_DIR}/../.."

: "${E2E_KUEUE_VERSION:?E2E_KUEUE_VERSION must be set}"
: "${KIND_CLUSTER_NAME:?KIND_CLUSTER_NAME must be set}"
: "${E2E_TARGET_FOLDER:?E2E_TARGET_FOLDER must be set}"
: "${E2E_DEPLOY_DIR:?E2E_DEPLOY_DIR must be set}"
: "${E2E_IMAGE:?E2E_IMAGE must be set}"

# shellcheck source=hack/testing/e2e-common.sh
source "${SOURCE_DIR}/e2e-common.sh"

DEPLOY_DIR=$(mktemp -d)

function cleanup {
    cluster_collect_artifacts "${KIND_CLUSTER_NAME}"
    cluster_cleanup "${KIND_CLUSTER_NAME}"
    rm -r "${DEPLOY_DIR}"
}
trap cleanup EXIT

ensure_kind_cluster "${KIND_CLUSTER_NAME}"

echo "Installing Kueue ${E2E_KUEUE_VERSION}..."
e2e_kubectl_apply_url "https://github.com/kubernetes-sigs/kueue/releases/download/${E2E_KUEUE_VERSION}/manifests.yaml"
kubectl wait deployment/kueue-controller-manager -n kueue-system --for=condition=available --timeout=5m

echo "Deploying ${E2E_DEPLOY_DIR} with ${E2E_IMAGE}..."
kind_load_image "${KIND_CLUSTER_NAME}" "${E2E_IMAGE}"
# Set the image on a copy, so that the tracked kustomization stays unchanged.
cp -R "${E2E_DEPLOY_DIR}/." "${DEPLOY_DIR}"
(cd "${DEPLOY_DIR}" && "${KUSTOMIZE}" edit set image "controller=${E2E_IMAGE}")
kubectl apply --server-side -k "${DEPLOY_DIR}"
kubectl wait deployment --all -n kueue-system --for=condition=available --timeout=2m

echo "Running test/e2e/${E2E_TARGET_FOLDER}..."
cd "${ROOT_DIR}"
"${GINKGO}" -v --junit-report="junit-e2e-${E2E_TARGET_FOLDER}.xml" --output-dir="${ARTIFACTS}" "./test/e2e/${E2E_TARGET_FOLDER}/..."
