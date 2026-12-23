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

# Waits until the images and Helm charts of a release are in the staging
# registry, or with --prod, in registry.k8s.io. Adapted from
# hack/releasing/wait_for_images.sh in kubernetes-sigs/kueue.

set -o errexit
set -o nounset
set -o pipefail

# shellcheck source=hack/releasing/common.sh
source "$(dirname "${BASH_SOURCE[0]}")/common.sh"

REGISTRY=${STAGING_IMAGE_REGISTRY}
TIMEOUT=3600
INTERVAL=30

function usage {
  echo "${0} [--prod] [--timeout SECONDS] <version>"
  echo
  echo "  Wait until the images and Helm charts of the release are available."
  echo "  --prod     check ${PROD_IMAGE_REGISTRY} instead of ${STAGING_IMAGE_REGISTRY}"
  echo "  --timeout  how long to wait (default: ${TIMEOUT})"
  exit 2
}

while [[ "$#" -gt 0 ]]; do
  case "$1" in
    --prod) REGISTRY=${PROD_IMAGE_REGISTRY}; shift ;;
    --timeout) [[ "$#" -ge 2 ]] || usage; TIMEOUT="$2"; shift 2 ;;
    -*) usage ;;
    *) break ;;
  esac
done
[[ "$#" -eq 1 ]] || usage

require_tools crane

declare -r RELEASE_VERSION="$1"
check_version "${RELEASE_VERSION}"

refs=()
for image in "${RELEASE_IMAGES[@]}"; do
  refs+=("${REGISTRY}/${image}:${RELEASE_VERSION}")
done
for chart in "${RELEASE_CHARTS[@]}"; do
  refs+=("${REGISTRY}/charts/${chart}:${RELEASE_VERSION#v}")
done

deadline=$((SECONDS + TIMEOUT))
while true; do
  missing=()
  for ref in "${refs[@]}"; do
    if digest=$(crane digest "${ref}" 2>/dev/null); then
      echo "  ✅ ${ref}@${digest}"
    else
      echo "  🚫 ${ref}"
      missing+=("${ref}")
    fi
  done
  if [[ "${#missing[@]}" -eq 0 ]]; then
    echo "+++ All images and charts of ${RELEASE_VERSION} are available in ${REGISTRY}."
    exit 0
  fi
  if [[ "${SECONDS}" -ge "${deadline}" ]]; then
    echo "!!! Timed out after ${TIMEOUT}s waiting for: ${missing[*]}"
    exit 1
  fi
  echo "+++ Waiting ${INTERVAL}s..."
  sleep "${INTERVAL}"
done
