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

# Opens the pull requests that prepare a release: one for the release branch,
# which sets the versions and the release branch image tags, and one for main,
# which adds the changelog and, for the newest release, sets the versions.
# Adapted from hack/releasing/prepare_pull.sh in kubernetes-sigs/kueue.

set -o errexit
set -o nounset
set -o pipefail

# shellcheck source=hack/releasing/common.sh
source "$(dirname "${BASH_SOURCE[0]}")/common.sh"
cd "${REPO_ROOT}"

DRY_RUN=${DRY_RUN:-""}
TARGET=all

function usage {
  echo "${0} [--target <all|release|main>] <version>"
  echo
  echo "  Open the pull requests that prepare the release branch and/or main."
  echo "  --target  release: only the release branch; main: only main; all: both (default)"
  echo "  Set GITHUB_USER to the owner of your fork."
  echo "  Set DRY_RUN to only create the local branches, without pushing them or opening pull requests."
  exit 2
}

while [[ "$#" -gt 0 ]]; do
  case "$1" in
    --target) [[ "$#" -ge 2 ]] || usage; TARGET="$2"; shift 2 ;;
    --target=*) TARGET="${1#*=}"; shift ;;
    -*) usage ;;
    *) break ;;
  esac
done
[[ "$#" -eq 1 ]] || usage
if [[ ! "${TARGET}" =~ ^(all|release|main)$ ]]; then
  echo "!!! Invalid --target value: ${TARGET}. Must be 'all', 'release', or 'main'." >&2
  exit 2
fi

if [[ -z ${GITHUB_USER:-} ]]; then
  echo "Please export GITHUB_USER=<your-user> (or GH organization, if that's where your fork lives)"
  exit 1
fi
require_tools gh make
gh auth status

if [[ -n "$(git status --porcelain --untracked-files=no)" ]]; then
  echo "!!! Dirty tree. Clean up and try again."
  exit 1
fi

declare -r RELEASE_VERSION="$1"
check_version "${RELEASE_VERSION}"
IFS='.' read -r MAJOR MINOR _ <<< "${RELEASE_VERSION#v}"
RELEASE_BRANCH="release-${MAJOR}.${MINOR}"
CHANGELOG_FILE="CHANGELOG/CHANGELOG-${MAJOR}.${MINOR}.md"

ISSUE_NUMBER=$(release_issue_number "${RELEASE_VERSION}")
CHANGELOG=$(release_changelog "${ISSUE_NUMBER}")

git fetch "${UPSTREAM_REMOTE}" main
if [[ "${TARGET}" != "main" ]]; then
  if ! git fetch "${UPSTREAM_REMOTE}" "${RELEASE_BRANCH}"; then
    echo "!!! '${UPSTREAM_REMOTE}/${RELEASE_BRANCH}' not found. Please create the branch first."
    exit 1
  fi
fi

STARTING_BRANCH=$(git symbolic-ref --short HEAD)
local_branches=()
function cleanup {
  git checkout -f "${STARTING_BRANCH}" >/dev/null 2>&1 || true
  local branch
  for branch in "${local_branches[@]}"; do
    if [[ -z "${DRY_RUN}" ]]; then
      git branch -D "${branch}" >/dev/null 2>&1 || true
    else
      echo "+++ DRY_RUN is set; the changes are in the local branch ${branch}."
    fi
  done
}
trap cleanup EXIT

# prepare_branch opens the pull request against $1 that adds the changelog and,
# unless $2 is empty, runs make prepare-release with RELEASE_BRANCH=$2.
function prepare_branch {
  local base="$1" make_branch="$2" title="$3" local_branch="prepare-${RELEASE_VERSION}-for-$1"
  echo "+++ Preparing ${base}: ${title}"
  git checkout -B "${local_branch}" "${UPSTREAM_REMOTE}/${base}"
  local_branches+=("${local_branch}")

  mkdir -p CHANGELOG
  {
    echo "## ${RELEASE_VERSION}"
    echo
    echo "${CHANGELOG}"
    echo
    if [[ -f "${CHANGELOG_FILE}" ]]; then
      cat "${CHANGELOG_FILE}"
    fi
  } > "${CHANGELOG_FILE}.new"
  mv "${CHANGELOG_FILE}.new" "${CHANGELOG_FILE}"

  if [[ -n "${make_branch}" ]]; then
    make prepare-release RELEASE_VERSION="${RELEASE_VERSION}" RELEASE_BRANCH="${make_branch}"
    if [[ "${base}" == "main" ]]; then
      # With --target all, the pull request for main is opened before the tag exists.
      if git fetch "${UPSTREAM_REMOTE}" "refs/tags/${RELEASE_VERSION}:refs/tags/${RELEASE_VERSION}" --force; then
        make update-security-insights RELEASE_VERSION="${RELEASE_VERSION}"
      else
        echo "!!! No tag ${RELEASE_VERSION} yet; SECURITY-INSIGHTS.yaml is not updated."
      fi
    fi
  fi

  git add -A
  git commit -m "${title}"

  if [[ -n "${DRY_RUN}" ]]; then
    return
  fi
  git push -f "${FORK_REMOTE}" "${local_branch}"
  gh pr create \
    --repo "${MAIN_REPO}" \
    --base "${base}" \
    --head "${GITHUB_USER}:${local_branch}" \
    --title "${title}" \
    --body "$(cat <<EOF
#### What type of PR is this?

/kind documentation

#### What this PR does / why we need it?

${title}.

Part of #${ISSUE_NUMBER}

#### Release note

\`\`\`release-note
NONE
\`\`\`
EOF
)"
}

if [[ "${TARGET}" != "main" ]]; then
  prepare_branch "${RELEASE_BRANCH}" "${RELEASE_BRANCH}" "Prepare release ${RELEASE_VERSION}"
fi

if [[ "${TARGET}" != "release" ]]; then
  # Only the newest release sets the versions on main; a patch of an older
  # minor only adds its changelog.
  MAIN_VERSION=$(release_version_on "${UPSTREAM_REMOTE}/main")
  NEWEST=$(printf '%s\n%s\n' "${MAIN_VERSION}" "${RELEASE_VERSION}" | sort -V | tail -1)
  if [[ "${NEWEST}" == "${RELEASE_VERSION}" ]]; then
    prepare_branch main main "Update main with the latest ${RELEASE_VERSION}"
  else
    echo "+++ main has the newer version ${MAIN_VERSION}; only adding the changelog."
    prepare_branch main "" "Update main with the latest ${RELEASE_VERSION}"
  fi
fi
