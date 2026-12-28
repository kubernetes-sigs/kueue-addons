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

# Creates the milestone of the next minor release, and opens the pull request
# in kubernetes/test-infra that makes Prow set it on the pull requests merged
# to main. Adapted from hack/releasing/milestone_pull.sh in
# kubernetes-sigs/kueue.

set -o errexit
set -o nounset
set -o pipefail

# shellcheck source=hack/releasing/common.sh
source "$(dirname "${BASH_SOURCE[0]}")/common.sh"

DRY_RUN=${DRY_RUN:-""}
KUBERNETES_TEST_INFRA_PATH=${KUBERNETES_TEST_INFRA_PATH:-${REPO_ROOT}/../../kubernetes/test-infra}
KUBERNETES_TEST_INFRA_UPSTREAM_REMOTE=${KUBERNETES_TEST_INFRA_UPSTREAM_REMOTE:-upstream}
KUBERNETES_TEST_INFRA_FORK_REMOTE=${KUBERNETES_TEST_INFRA_FORK_REMOTE:-origin}
YQ=${YQ:-${REPO_ROOT}/bin/yq}

if [[ "$#" -ne 1 ]]; then
  echo "${0} <version>"
  echo
  echo "  After a minor release (vX.Y.0), create the milestone of the next one and open the"
  echo "  kubernetes/test-infra pull request that updates milestone_applier."
  echo "  Set GITHUB_USER to the owner of your test-infra fork, and KUBERNETES_TEST_INFRA_PATH"
  echo "  to your test-infra checkout (default: ${KUBERNETES_TEST_INFRA_PATH})."
  echo "  Set DRY_RUN to only create the local branch."
  exit 2
fi

if [[ -z ${GITHUB_USER:-} ]]; then
  echo "Please export GITHUB_USER=<your-user> (or GH organization, if that's where your fork lives)"
  exit 1
fi
require_tools gh make
gh auth status
make -C "${REPO_ROOT}" yq >/dev/null

declare -r RELEASE_VERSION="$1"
check_version "${RELEASE_VERSION}"
IFS='.' read -r MAJOR MINOR PATCH <<< "${RELEASE_VERSION#v}"
if [[ "${PATCH}" -ne 0 ]]; then
  echo "!!! ${RELEASE_VERSION} is a patch release, which has no milestone step. Nothing to do."
  exit 1
fi
RELEASE_BRANCH="release-${MAJOR}.${MINOR}"
RELEASED_MINOR="v${MAJOR}.${MINOR}"
NEXT_MINOR="v${MAJOR}.$((MINOR + 1))"
ISSUE_NUMBER=$(release_issue_number "${RELEASE_VERSION}")

PLUGIN_CONFIG="config/prow/plugins/kubernetes-sigs/kueue-addons/kueue-addons_pluginconfig.yaml"
cd "${KUBERNETES_TEST_INFRA_PATH}"
if [[ -n "$(git status --porcelain --untracked-files=no)" ]]; then
  echo "!!! Dirty tree in ${KUBERNETES_TEST_INFRA_PATH}. Clean up and try again."
  exit 1
fi

STARTING_BRANCH=$(git symbolic-ref --short HEAD)
LOCAL_BRANCH="kueue-addons-milestone-${NEXT_MINOR}"
function cleanup {
  git checkout -f "${STARTING_BRANCH}" >/dev/null 2>&1 || true
  if [[ -z "${DRY_RUN}" ]]; then
    git branch -D "${LOCAL_BRANCH}" >/dev/null 2>&1 || true
  else
    echo "+++ DRY_RUN is set; the changes are in the local branch ${LOCAL_BRANCH} of ${KUBERNETES_TEST_INFRA_PATH}."
  fi
}

git fetch "${KUBERNETES_TEST_INFRA_UPSTREAM_REMOTE}" master
git checkout -b "${LOCAL_BRANCH}" "${KUBERNETES_TEST_INFRA_UPSTREAM_REMOTE}/master"
# Register the cleanup only after creating the branch, so that a failed
# checkout doesn't delete an existing branch, such as one from a DRY_RUN.
trap cleanup EXIT

export RELEASE_BRANCH RELEASED_MINOR NEXT_MINOR
MAIN_MILESTONE=$("${YQ}" '.milestone_applier."kubernetes-sigs/kueue-addons".main' "${PLUGIN_CONFIG}")
if [[ "${MAIN_MILESTONE}" != "${RELEASED_MINOR}" ]]; then
  echo "!!! ${PLUGIN_CONFIG} sets the milestone ${MAIN_MILESTONE} on main, expected ${RELEASED_MINOR}."
  exit 1
fi
"${YQ}" -i '
  with(.milestone_applier."kubernetes-sigs/kueue-addons";
    del(.main) | . = {"main": strenv(NEXT_MINOR), strenv(RELEASE_BRANCH): strenv(RELEASED_MINOR)} + .)
' "${PLUGIN_CONFIG}"

TITLE="Kueue Add-ons: add milestone for ${MAJOR}.${MINOR}"
git add "${PLUGIN_CONFIG}"
git commit -m "${TITLE}"

if [[ -n "${DRY_RUN}" ]]; then
  exit 0
fi

# Prow can only set a milestone that exists.
if [[ -z "$(gh api "repos/${MAIN_REPO}/milestones?state=all" --paginate --jq ".[] | select(.title == \"${NEXT_MINOR}\") | .number")" ]]; then
  echo "+++ Creating the milestone ${NEXT_MINOR} in ${MAIN_REPO}"
  gh api --method POST "repos/${MAIN_REPO}/milestones" -f title="${NEXT_MINOR}" >/dev/null
fi

git push -f "${KUBERNETES_TEST_INFRA_FORK_REMOTE}" "${LOCAL_BRANCH}"
gh pr create \
  --repo kubernetes/test-infra \
  --base master \
  --head "${GITHUB_USER}:${LOCAL_BRANCH}" \
  --title "${TITLE}" \
  --body "Set the milestone ${NEXT_MINOR} on the kubernetes-sigs/kueue-addons pull requests merged to main, and ${RELEASED_MINOR} on the ones for ${RELEASE_BRANCH}.

Part of ${MAIN_REPO}#${ISSUE_NUMBER}"
