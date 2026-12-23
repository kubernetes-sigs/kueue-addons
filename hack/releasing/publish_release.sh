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

# Publishes the draft release and links it from the "Release <version>"
# issue. Does what the /publish-release command of the kubernetes-sigs/kueue
# release workflow does.

set -o errexit
set -o nounset
set -o pipefail

# shellcheck source=hack/releasing/common.sh
source "$(dirname "${BASH_SOURCE[0]}")/common.sh"

if [[ "$#" -ne 1 ]]; then
  echo "${0} <version>"
  echo
  echo "  Publish the draft release. Needs write access to ${MAIN_REPO}."
  exit 2
fi

require_tools gh
gh auth status

declare -r RELEASE_VERSION="$1"
check_version "${RELEASE_VERSION}"

case "$(gh release view "${RELEASE_VERSION}" --repo "${MAIN_REPO}" --json isDraft --jq .isDraft 2>/dev/null || true)" in
  true) ;;
  false) echo "!!! Release ${RELEASE_VERSION} is already published."; exit 1 ;;
  *) echo "!!! Release ${RELEASE_VERSION} not found. Run create_draft_release.sh first."; exit 1 ;;
esac

# Only the highest published version is the latest release.
PUBLISHED_VERSIONS=$(gh release list --repo "${MAIN_REPO}" --limit 20 \
  --json tagName,isDraft,isPrerelease \
  --jq '.[] | select(.isDraft == false and .isPrerelease == false) | .tagName')
HIGHEST_VERSION=$(printf '%s\n%s\n' "${PUBLISHED_VERSIONS}" "${RELEASE_VERSION}" \
  | grep -E '^v[0-9]+\.[0-9]+\.[0-9]+$' | sort -V | tail -1)
LATEST="false"
if [[ "${RELEASE_VERSION}" == "${HIGHEST_VERSION}" ]]; then
  LATEST="true"
fi

gh release edit "${RELEASE_VERSION}" --repo "${MAIN_REPO}" --draft=false --latest="${LATEST}"

RELEASE_URL="https://github.com/${MAIN_REPO}/releases/tag/${RELEASE_VERSION}"
ISSUE_NUMBER=$(release_issue_number "${RELEASE_VERSION}")
ISSUE_BODY=$(gh issue view "${ISSUE_NUMBER}" --repo "${MAIN_REPO}" --json body --jq .body)
if [[ "${ISSUE_BODY}" == *"<!-- RELEASE_LINK -->"* ]]; then
  printf '%s' "${ISSUE_BODY//<!-- RELEASE_LINK -->/${RELEASE_URL}}" \
    | gh issue edit "${ISSUE_NUMBER}" --repo "${MAIN_REPO}" --body-file -
fi

echo "+++ Published ${RELEASE_URL}"
