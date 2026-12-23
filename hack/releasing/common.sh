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

# Helpers for the release scripts in this directory. The scripts follow the
# interface of the release scripts in kubernetes-sigs/kueue: they take the
# release version, find the "Release <version>" issue, and use the
# `upstream` and `origin` remotes, which UPSTREAM_REMOTE and FORK_REMOTE
# override.

# The scripts that source this file use its variables.
# shellcheck disable=SC2034

REPO_ROOT="$(git rev-parse --show-toplevel)"
declare -r REPO_ROOT

UPSTREAM_REMOTE=${UPSTREAM_REMOTE:-upstream}
FORK_REMOTE=${FORK_REMOTE:-origin}

# Helm charts that a release publishes: every chart in charts/, each with the
# image of the same name.
RELEASE_CHARTS=()
for chart_dir in "${REPO_ROOT}"/charts/*/; do
  RELEASE_CHARTS+=("$(basename "${chart_dir}")")
done
unset chart_dir
RELEASE_IMAGES=("${RELEASE_CHARTS[@]}")
STAGING_IMAGE_REGISTRY=${STAGING_IMAGE_REGISTRY:-us-central1-docker.pkg.dev/k8s-staging-images/kueue-addons}
PROD_IMAGE_REGISTRY=${PROD_IMAGE_REGISTRY:-registry.k8s.io/kueue-addons}

# repo_slug prints the org/name of a GitHub remote URL.
function repo_slug {
  local url="$1"
  url="${url%.git}"
  url="${url#git@github.com:}"
  url="${url#https://github.com/}"
  echo "${url}"
}

MAIN_REPO=${MAIN_REPO:-$(repo_slug "$(git remote get-url "${UPSTREAM_REMOTE}")")}

function require_tools {
  local tool hint
  for tool in "$@"; do
    if ! command -v "${tool}" >/dev/null; then
      case "${tool}" in
        gh) hint="install it from https://github.com/cli/cli" ;;
        crane) hint="install it from https://github.com/google/go-containerregistry/tree/main/cmd/crane" ;;
        release-notes) hint="install it from https://github.com/kubernetes/release/tree/master/cmd/release-notes" ;;
        *) hint="please install it" ;;
      esac
      echo "!!! Can't find '${tool}' in PATH, ${hint}." >&2
      exit 1
    fi
  done
}

# check_version exits unless $1 is a release version like v0.1.0.
function check_version {
  if [[ ! "$1" =~ ^v[0-9]+\.[0-9]+\.[0-9]+$ ]]; then
    echo "!!! Invalid release version \"$1\". It should be a semantic version like v0.1.0." >&2
    exit 1
  fi
}

# release_issue_number prints the number of the open "Release <version>" issue.
function release_issue_number {
  local number
  number=$(gh issue list --repo "${MAIN_REPO}" --state open --search "in:title \"Release $1\"" \
    --json number,title --jq ".[] | select(.title | endswith(\"Release $1\")) | .number" | head -1)
  if [[ -z "${number}" ]]; then
    echo "!!! No open \"Release $1\" issue in ${MAIN_REPO}. Open one with the New Release template first." >&2
    exit 1
  fi
  echo "${number}"
}

# release_changelog prints the changelog block of the release issue $1.
function release_changelog {
  local changelog
  # shellcheck disable=SC2016
  changelog=$(gh issue view "$1" --repo "${MAIN_REPO}" --json body --jq .body \
    | sed -n '/<!-- release-changelog-start -->/,/<!-- release-changelog-end -->/p' \
    | sed -n '/^```markdown/,/^```$/p' | sed '1d;$d')
  if [[ -z "${changelog}" ]]; then
    echo "!!! No changelog in issue #$1. Add it under \"## Changelog\" first." >&2
    exit 1
  fi
  echo "${changelog}"
}

# release_version_on prints RELEASE_VERSION from the Makefile at the git ref $1.
function release_version_on {
  git show "$1:Makefile" | sed -n 's/^RELEASE_VERSION ?= *//p'
}
