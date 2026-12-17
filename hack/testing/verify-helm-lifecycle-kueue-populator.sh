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

# Verifies that the kueue-populator Helm chart installs, passes `helm test`,
# creates the configured Kueue resources and deletes them on uninstall.
# Run it with `make kueue-populator-test-e2e`, which builds the tools and the image.

set -o errexit
set -o nounset
set -o pipefail

SOURCE_DIR="$(cd "$(dirname -- "${BASH_SOURCE[0]}")" && pwd -P)"
ROOT_DIR="${SOURCE_DIR}/../.."

: "${KUEUE_POPULATOR_IMAGE:?KUEUE_POPULATOR_IMAGE must be set}"

# shellcheck source=hack/testing/e2e-common.sh
source "${SOURCE_DIR}/e2e-common.sh"

KIND_CLUSTER_NAME="kueue-populator-verify-helm"
CHART_DIR="${ROOT_DIR}/charts/kueue-populator"

function cleanup {
    cluster_collect_artifacts "${KIND_CLUSTER_NAME}"
    cluster_cleanup "${KIND_CLUSTER_NAME}"
}
trap cleanup EXIT

ensure_kind_cluster "${KIND_CLUSTER_NAME}"
kind_load_image "${KIND_CLUSTER_NAME}" "${KUEUE_POPULATOR_IMAGE}"

echo "Building Helm dependencies..."
"${HELM}" dependency build "${CHART_DIR}"

# The kueue subchart comes from registry.k8s.io and runs its released Kueue image.
echo "Installing kueue-populator with Topology, ResourceFlavor and ClusterQueue..."
"${HELM}" upgrade --install kueue-populator "${CHART_DIR}" \
  --namespace kueue-system \
  --create-namespace \
  --set kueue.enabled=true \
  --set kueuePopulator.image.repository="${KUEUE_POPULATOR_IMAGE%:*}" \
  --set kueuePopulator.image.tag="${KUEUE_POPULATOR_IMAGE##*:}" \
  --set kueuePopulator.image.pullPolicy=IfNotPresent \
  --set kueuePopulator.config.topology.levels[0].nodeLabel="cloud.google.com/gke-nodepool" \
  --set kueuePopulator.config.resourceFlavor.nodeLabels."cloud\.google\.com/gke-nodepool"="default-pool" \
  --set kueuePopulator.config.clusterQueue.name="cluster-queue" \
  --set kueuePopulator.config.clusterQueue.resources[0].name="cpu" \
  --set kueuePopulator.config.clusterQueue.resources[0].nominalQuota=10 \
  --wait

echo "Running Helm tests..."
"${HELM}" test kueue-populator --namespace kueue-system

# The post-install Job creates the cluster-scoped Kueue resources from the chart's
# ConfigMap (see templates/setup-hook.yaml).
echo "Verifying the Kueue resources were created..."
kubectl get topology default
kubectl get resourceflavor tas-gpu-default
kubectl get clusterqueue cluster-queue

echo "Uninstalling kueue-populator (triggers the pre-delete cleanup hook)..."
"${HELM}" uninstall kueue-populator --namespace kueue-system

# helm waits for the pre-delete hook Job, so the resources should be gone now.
echo "Verifying the Kueue resources were cleaned up by the pre-delete hook..."
for resource in topology/default resourceflavor/tas-gpu-default clusterqueue/cluster-queue; do
  if kubectl get "${resource}" >/dev/null 2>&1; then
    echo "ERROR: ${resource} still exists after helm uninstall" >&2
    exit 1
  fi
done

echo "Verification passed!"
