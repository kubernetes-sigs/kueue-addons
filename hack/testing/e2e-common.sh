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

# Helpers for the e2e tests, trimmed from hack/testing/e2e-common.sh in
# kubernetes-sigs/kueue to what the kueue-addons e2e tests use.

: "${ROOT_DIR:?ROOT_DIR must be set}"

export E2E_BIN_DIR="${E2E_BIN_DIR:-${ROOT_DIR}/bin}"
export GINKGO="${E2E_BIN_DIR}/ginkgo"
export KIND="${E2E_BIN_DIR}/kind"
export KUSTOMIZE="${E2E_BIN_DIR}/kustomize"
export HELM="${E2E_BIN_DIR}/helm"
export PATH="${E2E_BIN_DIR}:${PATH}"

export ARTIFACTS="${ARTIFACTS:-${ROOT_DIR}/artifacts}"
export E2E_KIND_VERSION="${E2E_KIND_VERSION:-kindest/node:v1.37.0}"
export KIND_CONFIG="${KIND_CONFIG:-${ROOT_DIR}/hack/testing/kind-cluster.yaml}"

# ci: always start from a new cluster and delete it at the end.
# dev: reuse an existing cluster and keep it at the end.
export E2E_MODE="${E2E_MODE:-ci}"
if [[ "${E2E_MODE}" != "ci" && "${E2E_MODE}" != "dev" ]]; then
    echo "Invalid E2E_MODE='${E2E_MODE}'. Supported values: ci|dev" >&2
    exit 2
fi

mkdir -p "${ARTIFACTS}"

function kind_cluster_exists {
    "${KIND}" get clusters 2>/dev/null | grep -Fxq "$1"
}

function run_with_timeout_and_log {
    local timeout_duration="$1"
    local log_file="$2"
    shift 2

    local res=0
    timeout "${timeout_duration}" "$@" > "${log_file}" 2>&1 || res=$?
    if [[ "${res}" -eq 124 ]]; then
        echo "command timed out after ${timeout_duration}" >> "${log_file}"
    fi
    return "${res}"
}

function cluster_create {
    local cluster="$1"
    local log_file="${ARTIFACTS}/${cluster}-create.log"
    # Retry the failures of kind cluster bring-up seen in kueue CI.
    local retriable_errors="port is already allocated|error execution phase wait-control-plane|could not find a log line that matches|timed out waiting for the condition on nodes/|command timed out after"

    echo "Creating kind cluster '${cluster}'..."
    export -f run_with_timeout_and_log
    if ! "${ROOT_DIR}/hack/testing/retry.sh" \
        --attempts 3 \
        --delay 3 \
        --continue-if "grep -qE '${retriable_errors}' '${log_file}'" \
        --cleanup "'${KIND}' delete cluster --name '${cluster}' >/dev/null 2>&1 || true" \
        -- bash -c "run_with_timeout_and_log 10m '${log_file}' '${KIND}' create cluster --name '${cluster}' --image '${E2E_KIND_VERSION}' --config '${KIND_CONFIG}' --wait 5m && kubectl wait --for=condition=Ready node --all --timeout=5m >> '${log_file}' 2>&1"; then
        echo "ERROR: Unable to start the ${cluster} cluster after retries." >&2
        cat "${log_file}" >&2
        return 1
    fi

    kubectl config use-context "kind-${cluster}"
    kubectl get nodes > "${ARTIFACTS}/${cluster}-nodes.log" || true
}

function ensure_kind_cluster {
    local cluster="$1"

    if kind_cluster_exists "${cluster}"; then
        if [[ "${E2E_MODE}" == "dev" ]]; then
            echo "Reusing kind cluster: ${cluster} (E2E_MODE=dev)"
            kubectl config use-context "kind-${cluster}"
            return 0
        fi
        echo "Deleting existing kind cluster for a clean CI run: ${cluster}"
        cluster_cleanup "${cluster}"
    fi
    cluster_create "${cluster}"
}

function cluster_collect_artifacts {
    local cluster="$1"

    if ! kind_cluster_exists "${cluster}"; then
        return 0
    fi
    "${KIND}" export logs "${ARTIFACTS}" --name "${cluster}" || true
    kubectl describe pods -n kueue-system > "${ARTIFACTS}/${cluster}-kueue-system-pods.log" || true
}

function cluster_cleanup {
    local cluster="$1"

    if [[ "${E2E_MODE}" == "dev" ]]; then
        echo "Keeping kind cluster: ${cluster} (E2E_MODE=dev)"
        return 0
    fi
    # kind delete can fail on a Docker race; retry it.
    "${ROOT_DIR}/hack/testing/retry.sh" --attempts 5 --delay 1 -- "${KIND}" delete cluster --name "${cluster}"
}

function e2e_kubectl_apply_url {
    local url="$1"
    local manifest

    manifest=$("${ROOT_DIR}/hack/testing/retry.sh" -- curl -fsSL "${url}") || return 1
    printf '%s\n' "${manifest}" | kubectl apply --server-side -f -
}

function kind_load_image {
    local cluster="$1"
    local image="$2"

    "${KIND}" load docker-image "${image}" --name "${cluster}"
}
