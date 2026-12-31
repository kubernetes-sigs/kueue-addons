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

# Builds the release artifacts from the release tag and creates the draft
# GitHub release with the changelog from the "Release <version>" issue. Then
# starts the workflows that add the SBOM and OpenVEX documents to the release.
# Does what the /create-draft-release command of the kubernetes-sigs/kueue
# release workflow does.

set -o errexit
set -o nounset
set -o pipefail

# shellcheck source=hack/releasing/common.sh
source "$(dirname "${BASH_SOURCE[0]}")/common.sh"

if [[ "$#" -ne 1 ]]; then
  echo "${0} <version>"
  echo
  echo "  Build the release artifacts from the release tag and create the draft release."
  echo "  Needs write access to ${MAIN_REPO}."
  exit 2
fi

require_tools gh make
gh auth status

declare -r RELEASE_VERSION="$1"
check_version "${RELEASE_VERSION}"

RELEASE_STATE=$(gh release view "${RELEASE_VERSION}" --repo "${MAIN_REPO}" --json isDraft \
  --jq 'if .isDraft then "draft" else "published" end' 2>/dev/null || true)
if [[ "${RELEASE_STATE}" == "published" ]]; then
  echo "!!! Release ${RELEASE_VERSION} is already published."
  exit 1
fi

ISSUE_NUMBER=$(release_issue_number "${RELEASE_VERSION}")
CHANGELOG=$(release_changelog "${ISSUE_NUMBER}")

# Build the artifacts from the tag in a separate worktree, so that the
# current checkout stays as it is.
git fetch "${UPSTREAM_REMOTE}" "refs/tags/${RELEASE_VERSION}:refs/tags/${RELEASE_VERSION}" --force
WORK_DIR=$(mktemp -d)
function cleanup {
  git -C "${REPO_ROOT}" worktree remove --force "${WORK_DIR}/src" >/dev/null 2>&1 || true
  rm -rf "${WORK_DIR}"
}
trap cleanup EXIT
git worktree add --detach "${WORK_DIR}/src" "${RELEASE_VERSION}"
make -C "${WORK_DIR}/src" release-artifacts GIT_TAG="${RELEASE_VERSION}" IMAGE_REGISTRY="${PROD_IMAGE_REGISTRY}" \
  RELEASE_ARTIFACTS="${WORK_DIR}/release-artifacts" BIN_DIR="${REPO_ROOT}/bin"

if [[ "${RELEASE_STATE}" == "draft" ]]; then
  echo "+++ Deleting the existing draft release ${RELEASE_VERSION}"
  gh release delete "${RELEASE_VERSION}" --repo "${MAIN_REPO}" --yes
fi

printf '%s\n' "${CHANGELOG}" | gh release create "${RELEASE_VERSION}" \
  --verify-tag \
  --repo "${MAIN_REPO}" \
  --title "${RELEASE_VERSION}" \
  --notes-file - \
  --draft \
  "${WORK_DIR}"/release-artifacts/*

for workflow in sbom.yaml openvex.yaml; do
  gh workflow run "${workflow}" --repo "${MAIN_REPO}" -f tag="${RELEASE_VERSION}"
done
echo "+++ Started the SBOM and OpenVEX workflows; check them at https://github.com/${MAIN_REPO}/actions"

echo "+++ Created the draft release; check it at https://github.com/${MAIN_REPO}/releases"
