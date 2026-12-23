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

# Opens the pull request in kubernetes/test-infra that adds the presubmit and
# periodic jobs for the release branch of a minor release, and removes the jobs
# of older release branches, which are no longer supported. Adapted from
# hack/releasing/ci_pull.sh in kubernetes-sigs/kueue, which keeps the jobs of
# the previous minor release too.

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
  echo "  Open the kubernetes/test-infra pull request that adds the CI jobs of the"
  echo "  release branch of a minor release (vX.Y.0) and removes the jobs of older branches."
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
  echo "!!! ${RELEASE_VERSION} is a patch release, which reuses the CI jobs of its release branch. Nothing to do."
  exit 1
fi
RELEASE_BRANCH="release-${MAJOR}.${MINOR}"
RELEASE_SUFFIX="release-${MAJOR}-${MINOR}"
ISSUE_NUMBER=$(release_issue_number "${RELEASE_VERSION}")

JOBS_DIR="config/jobs/kubernetes-sigs/kueue-addons"
cd "${KUBERNETES_TEST_INFRA_PATH}"
if [[ ! -d "${JOBS_DIR}" ]]; then
  echo "!!! ${KUBERNETES_TEST_INFRA_PATH}/${JOBS_DIR} does not exist."
  exit 1
fi
if [[ -n "$(git status --porcelain --untracked-files=no)" ]]; then
  echo "!!! Dirty tree in ${KUBERNETES_TEST_INFRA_PATH}. Clean up and try again."
  exit 1
fi

STARTING_BRANCH=$(git symbolic-ref --short HEAD)
LOCAL_BRANCH="kueue-addons-ci-${RELEASE_BRANCH}"
function cleanup {
  git checkout -f "${STARTING_BRANCH}" >/dev/null 2>&1 || true
  if [[ -z "${DRY_RUN}" ]]; then
    git branch -D "${LOCAL_BRANCH}" >/dev/null 2>&1 || true
  else
    echo "+++ DRY_RUN is set; the changes are in the local branch ${LOCAL_BRANCH} of ${KUBERNETES_TEST_INFRA_PATH}."
  fi
}
trap cleanup EXIT

git fetch "${KUBERNETES_TEST_INFRA_UPSTREAM_REMOTE}" master
git checkout -B "${LOCAL_BRANCH}" "${KUBERNETES_TEST_INFRA_UPSTREAM_REMOTE}/master"

# Only the latest minor version is supported, so remove the jobs of older
# release branches.
release_file_regex='^kueue-addons-(periodics|presubmits)-release-([0-9]+)-([0-9]+)\.yaml$'
for file in "${JOBS_DIR}"/kueue-addons-*-release-*.yaml; do
  [[ -e "${file}" ]] || continue
  base="${file##*/}"
  [[ "${base}" =~ ${release_file_regex} ]] || continue
  file_major="${BASH_REMATCH[2]}"
  file_minor="${BASH_REMATCH[3]}"
  if [[ "${file_major}" -lt "${MAJOR}" ]] || { [[ "${file_major}" -eq "${MAJOR}" ]] && [[ "${file_minor}" -lt "${MINOR}" ]]; }; then
    echo "+++ Removing ${file}, release ${file_major}.${file_minor} is no longer supported"
    git rm -q "${file}"
  fi
done

PERIODICS_FILE="${JOBS_DIR}/kueue-addons-periodics-${RELEASE_SUFFIX}.yaml"
PRESUBMITS_FILE="${JOBS_DIR}/kueue-addons-presubmits-${RELEASE_SUFFIX}.yaml"
cp "${JOBS_DIR}/kueue-addons-periodics-main.yaml" "${PERIODICS_FILE}"
cp "${JOBS_DIR}/kueue-addons-presubmits-main.yaml" "${PRESUBMITS_FILE}"

export RELEASE_BRANCH RELEASE_SUFFIX
"${YQ}" -i '
  (.periodics[].extra_refs[].base_ref) = strenv(RELEASE_BRANCH) |
  (.periodics[].name) |= sub("-main$", "-" + strenv(RELEASE_SUFFIX)) |
  (.periodics[].annotations | select(has("testgrid-tab-name")) | .["testgrid-tab-name"]) |= sub("-main$", "-" + strenv(RELEASE_SUFFIX))
' "${PERIODICS_FILE}"
"${YQ}" -i '
  (.presubmits."kubernetes-sigs/kueue-addons"[].branches[]) |= sub("\^main$", "^" + strenv(RELEASE_BRANCH)) |
  (.presubmits."kubernetes-sigs/kueue-addons"[].name) |= sub("-main$", "-" + strenv(RELEASE_SUFFIX)) |
  (.presubmits."kubernetes-sigs/kueue-addons"[].annotations | select(has("testgrid-tab-name")) | .["testgrid-tab-name"]) |= sub("-main$", "-" + strenv(RELEASE_SUFFIX))
' "${PRESUBMITS_FILE}"

TITLE="kueue-addons: add the CI jobs for ${RELEASE_BRANCH}"
git add "${JOBS_DIR}"
git commit -m "${TITLE}"

if [[ -n "${DRY_RUN}" ]]; then
  exit 0
fi

git push -f "${KUBERNETES_TEST_INFRA_FORK_REMOTE}" "${LOCAL_BRANCH}"
gh pr create \
  --repo kubernetes/test-infra \
  --base master \
  --head "${GITHUB_USER}:${LOCAL_BRANCH}" \
  --title "${TITLE}" \
  --body "Add the presubmit and periodic jobs for the ${RELEASE_BRANCH} branch of kubernetes-sigs/kueue-addons, and remove the jobs of older release branches, which are no longer supported.

Part of ${MAIN_REPO}#${ISSUE_NUMBER}"
