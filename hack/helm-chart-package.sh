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

# Packages every chart in charts/ as a versioned archive, and pushes the
# archives to the staging registry when HELM_CHART_PUSH=true. Adapted from
# hack/helm-chart-package.sh in kubernetes-sigs/kueue.
#
# The chart version and appVersion come from GIT_TAG. The charts in the
# repository use the staging `main` images; the packaged charts use the image
# of their appVersion instead, from registry.k8s.io for released versions.

set -o errexit
set -o nounset
set -o pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
readonly ROOT_DIR

DEST_CHART_DIR=${DEST_CHART_DIR:-${ROOT_DIR}/bin/charts}
GIT_TAG=${GIT_TAG:-$(git -C "${ROOT_DIR}" describe --tags --dirty --always)}
STAGING_IMAGE_REGISTRY=${STAGING_IMAGE_REGISTRY:-us-central1-docker.pkg.dev/k8s-staging-images/kueue-addons}
IMAGE_REGISTRY=${IMAGE_REGISTRY:-${STAGING_IMAGE_REGISTRY}}
HELM_CHART_REPO=${HELM_CHART_REPO:-${STAGING_IMAGE_REGISTRY}/charts}
HELM_CHART_PUSH=${HELM_CHART_PUSH:-false}
HELM=${HELM:-${ROOT_DIR}/bin/helm}
YQ=${YQ:-${ROOT_DIR}/bin/yq}

# Helm charts need a semantic version. git describe gives one once the
# repository has a release tag, such as v0.0.1 or v0.0.1-3-g1234abc.
if [[ ! ${GIT_TAG} =~ ^v[0-9]+\.[0-9]+\.[0-9]+ ]]; then
  echo "Skipping the Helm charts: GIT_TAG \"${GIT_TAG}\" is not a semantic version."
  exit 0
fi

readonly k8s_registry="registry.k8s.io/kueue-addons"
# This regex matches only kueue-addons versions for which the images are
# going to be promoted to registry.k8s.io.
readonly promoted_version_regex='^v([0-9]+)(\.[0-9]+){1,2}$'

if [[ ${GIT_TAG} =~ ${promoted_version_regex} ]]; then
  IMAGE_REGISTRY=${k8s_registry}
fi
# Strip leading v from version
chart_version="${GIT_TAG/#v/}"

# image_values_key prints the values key of the image of the chart in $1: the
# top-level key with an `image` field, as in `make prepare-release`.
function image_values_key {
  local key
  key=$("${YQ}" 'to_entries | map(select(.value.image)) | .[0].key' "$1/values.yaml")
  if [[ -z "${key}" || "${key}" == "null" ]]; then
    echo "No top-level key with an image in $1/values.yaml." >&2
    return 1
  fi
  echo ".${key}.image"
}

WORK_DIR=$(mktemp -d)
readonly WORK_DIR
trap 'rm -rf "${WORK_DIR}"' EXIT

mkdir -p "${DEST_CHART_DIR}"
charts=()
for chart_dir in "${ROOT_DIR}"/charts/*/; do
  chart=$(basename "${chart_dir}")
  charts+=("${chart}")
  key=$(image_values_key "${chart_dir%/}")

  # Package a copy, so that the charts in the repository stay unchanged.
  cp -R "${chart_dir}" "${WORK_DIR}/${chart}"
  rm -rf "${WORK_DIR}/${chart}/charts" "${WORK_DIR}/${chart}/Chart.lock"

  # An empty tag makes the chart use the image of its appVersion.
  "${YQ}" e "${key}.repository = \"${IMAGE_REGISTRY}/${chart}\" | ${key}.tag = \"\" | ${key}.pullPolicy = \"IfNotPresent\"" \
    -i "${WORK_DIR}/${chart}/values.yaml"

  "${HELM}" dependency build "${WORK_DIR}/${chart}"
  "${HELM}" package --version "${chart_version}" --app-version "${GIT_TAG}" "${WORK_DIR}/${chart}" -d "${DEST_CHART_DIR}"
done

if [[ "${HELM_CHART_PUSH}" == "true" ]]; then
  : "${REGISTRY_RETRIABLE_ERRORS:?must be set and nonempty when pushing}"
  for chart in "${charts[@]}"; do
    "${ROOT_DIR}/hack/testing/retry.sh" \
      --stream \
      --continue-if "grep -qiE '(${REGISTRY_RETRIABLE_ERRORS})' {output}" \
      -- "${HELM}" push "${DEST_CHART_DIR}/${chart}-${chart_version}.tgz" "oci://${HELM_CHART_REPO}"
  done
fi
