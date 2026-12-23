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

# Opens the pull request in kubernetes/k8s.io that promotes the images and
# Helm charts of a release to registry.k8s.io. Adapted from
# hack/releasing/promote_pull.sh in kubernetes-sigs/kueue.

set -o errexit
set -o nounset
set -o pipefail

# shellcheck source=hack/releasing/common.sh
source "$(dirname "${BASH_SOURCE[0]}")/common.sh"

DRY_RUN=${DRY_RUN:-""}
KUBERNETES_K8S_IO_PATH=${KUBERNETES_K8S_IO_PATH:-${REPO_ROOT}/../../kubernetes/k8s.io}
KUBERNETES_K8S_IO_UPSTREAM_REMOTE=${KUBERNETES_K8S_IO_UPSTREAM_REMOTE:-upstream}
KUBERNETES_K8S_IO_FORK_REMOTE=${KUBERNETES_K8S_IO_FORK_REMOTE:-origin}
YQ=${YQ:-${REPO_ROOT}/bin/yq}

if [[ "$#" -ne 1 ]]; then
  echo "${0} <version>"
  echo
  echo "  Open the kubernetes/k8s.io pull request that promotes the release."
  echo "  Set GITHUB_USER to the owner of your k8s.io fork, and KUBERNETES_K8S_IO_PATH"
  echo "  to your k8s.io checkout (default: ${KUBERNETES_K8S_IO_PATH})."
  echo "  Set DRY_RUN to only create the local branch."
  exit 2
fi

if [[ -z ${GITHUB_USER:-} ]]; then
  echo "Please export GITHUB_USER=<your-user> (or GH organization, if that's where your fork lives)"
  exit 1
fi
require_tools gh crane
gh auth status
make -C "${REPO_ROOT}" yq >/dev/null

declare -r RELEASE_VERSION="$1"
check_version "${RELEASE_VERSION}"
ISSUE_NUMBER=$(release_issue_number "${RELEASE_VERSION}")

IMAGES_FILE="registry.k8s.io/images/k8s-staging-kueue-addons/images.yaml"
cd "${KUBERNETES_K8S_IO_PATH}"
if [[ -n "$(git status --porcelain --untracked-files=no)" ]]; then
  echo "!!! Dirty tree in ${KUBERNETES_K8S_IO_PATH}. Clean up and try again."
  exit 1
fi

STARTING_BRANCH=$(git symbolic-ref --short HEAD)
LOCAL_BRANCH="kueue-addons-${RELEASE_VERSION}"
function cleanup {
  git checkout -f "${STARTING_BRANCH}" >/dev/null 2>&1 || true
  if [[ -z "${DRY_RUN}" ]]; then
    git branch -D "${LOCAL_BRANCH}" >/dev/null 2>&1 || true
  else
    echo "+++ DRY_RUN is set; the changes are in the local branch ${LOCAL_BRANCH} of ${KUBERNETES_K8S_IO_PATH}."
  fi
}

git fetch "${KUBERNETES_K8S_IO_UPSTREAM_REMOTE}" main
git checkout -b "${LOCAL_BRANCH}" "${KUBERNETES_K8S_IO_UPSTREAM_REMOTE}/main"
# Register the cleanup only after creating the branch, so that a failed
# checkout doesn't delete an existing branch, such as one from a DRY_RUN.
trap cleanup EXIT
if [[ ! -f "${IMAGES_FILE}" ]]; then
  echo "!!! ${KUBERNETES_K8S_IO_PATH}/${IMAGES_FILE} does not exist."
  exit 1
fi

# add_image adds the staging digest of $1:$2 to images.yaml with the tag $2,
# first in the dmap of the image, in the format of the other images.yaml files.
function add_image {
  local digest
  export NAME="$1" TAG="$2"
  digest=$(crane digest "${STAGING_IMAGE_REGISTRY}/${NAME}:${TAG}")
  export DIGEST="${digest}"
  echo "+++ ${NAME}:${TAG} is ${DIGEST}"
  # Turn the initial "# No images yet" file into a list.
  "${YQ}" -i '. = (. // []) | . head_comment=""' "${IMAGES_FILE}"
  if [[ "$("${YQ}" 'any_c(.name == strenv(NAME))' "${IMAGES_FILE}")" != "true" ]]; then
    "${YQ}" -i '. += [{"name": strenv(NAME), "dmap": {}}] | sort_by(.name)' "${IMAGES_FILE}"
  fi
  "${YQ}" -i '
    (.[] | select(.name == strenv(NAME)) | .dmap) |= ({strenv(DIGEST): [strenv(TAG)]} + .) |
    .[].dmap |= with_entries(.key style="double" | .value style="flow" | .value[] style="double")
  ' "${IMAGES_FILE}"
}

for image in "${RELEASE_IMAGES[@]}"; do
  add_image "${image}" "${RELEASE_VERSION}"
done
for chart in "${RELEASE_CHARTS[@]}"; do
  add_image "charts/${chart}" "${RELEASE_VERSION#v}"
done

TITLE="Promote kueue-addons ${RELEASE_VERSION} images"
git add "${IMAGES_FILE}"
git commit -m "${TITLE}"

if [[ -n "${DRY_RUN}" ]]; then
  exit 0
fi

git push -f "${KUBERNETES_K8S_IO_FORK_REMOTE}" "${LOCAL_BRANCH}"
gh pr create \
  --repo kubernetes/k8s.io \
  --base main \
  --head "${GITHUB_USER}:${LOCAL_BRANCH}" \
  --title "${TITLE}" \
  --body "Promote the images and Helm charts of kueue-addons ${RELEASE_VERSION}.

Part of ${MAIN_REPO}#${ISSUE_NUMBER}"
