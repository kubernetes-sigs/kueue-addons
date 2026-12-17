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

# Writes the release notes of the pull requests merged since the last release
# into the changelog of the "Release <version>" issue. Adapted from
# hack/releasing/sync-notes.sh in kubernetes-sigs/kueue.

set -o errexit
set -o nounset
set -o pipefail

# shellcheck source=hack/releasing/common.sh
source "$(dirname "${BASH_SOURCE[0]}")/common.sh"

if [[ "$#" -ne 1 ]]; then
  echo "${0} <version>"
  echo
  echo "  Write the release notes since the last release into the changelog of the"
  echo "  \"Release <version>\" issue. Needs the release-notes tool from"
  echo "  https://github.com/kubernetes/release/tree/master/cmd/release-notes."
  exit 2
fi

require_tools gh python3 release-notes
gh auth status

declare -r RELEASE_VERSION="$1"
check_version "${RELEASE_VERSION}"

git fetch "${UPSTREAM_REMOTE}" --tags
IFS='.' read -r MAJOR MINOR PATCH <<< "${RELEASE_VERSION#v}"

# A minor or major release (X.Y.0) comes from main, a patch release from its
# release branch, as in kueue.
HEAD_BRANCH=main
if [[ "${PATCH}" -ne 0 ]] && git ls-remote --exit-code --heads "${UPSTREAM_REMOTE}" "release-${MAJOR}.${MINOR}" >/dev/null; then
  HEAD_BRANCH="release-${MAJOR}.${MINOR}"
fi
git fetch "${UPSTREAM_REMOTE}" "${HEAD_BRANCH}"
END_SHA=$(git rev-parse "${UPSTREAM_REMOTE}/${HEAD_BRANCH}")

# The previous release: the previous X.Y.0 for a minor release, otherwise the
# newest older tag. Release tags are on release branches, so they are not
# reachable from main.
PREVIOUS_VERSION=""
if [[ "${PATCH}" -eq 0 && "${MINOR}" -gt 0 ]]; then
  PREVIOUS_VERSION="v${MAJOR}.$((MINOR - 1)).0"
elif [[ "${PATCH}" -eq 0 && "${MAJOR}" -gt 0 ]]; then
  PREVIOUS_VERSION="v$((MAJOR - 1)).0.0"
else
  PREVIOUS_VERSION=$(git tag -l 'v[0-9]*.[0-9]*.[0-9]*' | grep -E '^v[0-9]+\.[0-9]+\.[0-9]+$' \
    | { cat; echo "${RELEASE_VERSION}"; } | sort -V | grep -B1 -x "${RELEASE_VERSION}" | head -1)
  [[ "${PREVIOUS_VERSION}" != "${RELEASE_VERSION}" ]] || PREVIOUS_VERSION=""
fi
if [[ -n "${PREVIOUS_VERSION}" ]] && START_SHA=$(git rev-parse --verify --quiet "${PREVIOUS_VERSION}^{commit}"); then
  :
else
  # The first release has no previous tag.
  PREVIOUS_VERSION="the first commit"
  START_SHA=$(git rev-list --max-parents=0 "${END_SHA}" | tail -1)
fi
echo "+++ Release notes from ${PREVIOUS_VERSION} (${START_SHA}) to ${UPSTREAM_REMOTE}/${HEAD_BRANCH} (${END_SHA})"

CHANGELOG_FILE=$(mktemp)
trap 'rm -f "${CHANGELOG_FILE}"' EXIT
GITHUB_TOKEN=${GITHUB_TOKEN:-$(gh auth token)} release-notes \
  --org "${MAIN_REPO%/*}" \
  --repo "${MAIN_REPO#*/}" \
  --branch "${HEAD_BRANCH}" \
  --start-sha "${START_SHA}" \
  --end-sha "${END_SHA}" \
  --dependencies=false \
  --repo-path="${REPO_ROOT}" \
  --output="${CHANGELOG_FILE}"

ISSUE_NUMBER=$(release_issue_number "${RELEASE_VERSION}")
# The Python program is in single quotes on purpose.
# shellcheck disable=SC2016
gh issue view "${ISSUE_NUMBER}" --repo "${MAIN_REPO}" --json body --jq .body \
  | python3 -c '
import re, sys
body = sys.stdin.read()
notes = open(sys.argv[1]).read().strip()
block = "<!-- release-changelog-start -->\n```markdown\n" + notes + "\n```\n<!-- release-changelog-end -->"
new, count = re.subn(r"<!-- release-changelog-start -->.*?<!-- release-changelog-end -->",
                     lambda _: block, body, flags=re.S)
if count != 1:
    sys.exit("!!! The issue has no changelog markers; use the New Release template.")
sys.stdout.write(new)
' "${CHANGELOG_FILE}" \
  | gh issue edit "${ISSUE_NUMBER}" --repo "${MAIN_REPO}" --body-file -

echo "+++ Updated the changelog of https://github.com/${MAIN_REPO}/issues/${ISSUE_NUMBER}"
