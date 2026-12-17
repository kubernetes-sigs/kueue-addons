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

# Creates the release tag at the tip of the release branch, with the changelog from the
# "Release <version>" issue, and pushes it upstream, which makes Prow push the
# staging images and Helm charts. Does what the /tag-release command of the
# kubernetes-sigs/kueue release workflow does.

set -o errexit
set -o nounset
set -o pipefail

# shellcheck source=hack/releasing/common.sh
source "$(dirname "${BASH_SOURCE[0]}")/common.sh"

if [[ "$#" -ne 1 ]]; then
  echo "${0} <version>"
  echo
  echo "  Tag the tip of the release branch as the release and push the tag upstream."
  echo "  Needs write access to ${MAIN_REPO}."
  exit 2
fi

require_tools gh
gh auth status

declare -r RELEASE_VERSION="$1"
check_version "${RELEASE_VERSION}"

if [[ "$(gh release view "${RELEASE_VERSION}" --repo "${MAIN_REPO}" --json isDraft --jq .isDraft 2>/dev/null)" == "false" ]]; then
  echo "!!! Release ${RELEASE_VERSION} is already published; not moving its tag."
  exit 1
fi

ISSUE_NUMBER=$(release_issue_number "${RELEASE_VERSION}")
CHANGELOG=$(release_changelog "${ISSUE_NUMBER}")

IFS='.' read -r MAJOR MINOR _ <<< "${RELEASE_VERSION#v}"
RELEASE_BRANCH="release-${MAJOR}.${MINOR}"
if ! git fetch "${UPSTREAM_REMOTE}" "${RELEASE_BRANCH}" --tags; then
  echo "!!! '${UPSTREAM_REMOTE}/${RELEASE_BRANCH}' not found. Please create the branch first."
  exit 1
fi
COMMIT=$(git rev-parse "${UPSTREAM_REMOTE}/${RELEASE_BRANCH}")
BRANCH_VERSION=$(release_version_on "${COMMIT}")
if [[ "${BRANCH_VERSION}" != "${RELEASE_VERSION}" ]]; then
  echo "!!! RELEASE_VERSION in the Makefile on ${UPSTREAM_REMOTE}/${RELEASE_BRANCH} is ${BRANCH_VERSION}, not ${RELEASE_VERSION}."
  echo "!!! Merge the pull request from prepare_pull.sh --target release first."
  exit 1
fi

TAG_REF="refs/tags/${RELEASE_VERSION}"
REMOTE_TAG=$(git ls-remote --refs "${UPSTREAM_REMOTE}" "${TAG_REF}")
REMOTE_OID="${REMOTE_TAG%%[[:space:]]*}"

NOTES_FILE=$(mktemp)
trap 'rm -f "${NOTES_FILE}"' EXIT
printf "%s\n\n%s\n" "${RELEASE_VERSION}" "${CHANGELOG}" > "${NOTES_FILE}"

echo "+++ Tagging ${COMMIT} as ${RELEASE_VERSION}"
git tag -a -f "${RELEASE_VERSION}" -F "${NOTES_FILE}" "${COMMIT}"
git push --force-with-lease="${TAG_REF}:${REMOTE_OID}" "${UPSTREAM_REMOTE}" "${TAG_REF}:${TAG_REF}"

if [[ -n "${REMOTE_OID}" ]]; then
  echo "+++ Updated the release tag ${RELEASE_VERSION}."
else
  echo "+++ Created the release tag ${RELEASE_VERSION}."
fi
echo "+++ Prow builds it in https://prow.k8s.io/?job=post-kueue-addons-push-images"
