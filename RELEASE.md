# Release process

## Versions

Kueue Add-ons has its own version, starting at `v0.0.1`. It is not the Kueue
version. Each release says which Kueue version it is tested with: the version
of `sigs.k8s.io/kueue` in [`go.mod`](go.mod), which the e2e tests install and
the Helm charts depend on.

As in Kueue, each minor version has a release branch `release-X.Y`, created
from `main` for `vX.Y.0`. Releases are tagged on their release branch, and patch
releases get fixes cherry-picked from `main`. Only the latest minor version is
supported.

As in Kueue, `RELEASE_VERSION` and `RELEASE_BRANCH` in the [`Makefile`](Makefile)
hold the latest release of a branch and the branch name, which tags its staging
images. `make prepare-release` updates them, and from them the charts, the
manifests and the READMEs.

## What a release publishes

A release tag `vX.Y.Z` triggers the `post-kueue-addons-push-images` job, which
pushes to the staging registry
`us-central1-docker.pkg.dev/k8s-staging-images/kueue-addons`:

- the images, tagged `vX.Y.Z`;
- the Helm charts, version `X.Y.Z`, to `charts/`. The packaged charts use the
  images from `registry.k8s.io/kueue-addons`.

The release then promotes them to `registry.k8s.io/kueue-addons` and attaches
these files to the GitHub release:

- the packaged Helm charts;
- a manifest for each extension, such as `kueue-populator.yaml`.

The `debug` and `importer` images are not released; use their `main` tag.

## Releasing

Open an issue with the
[New Release](.github/ISSUE_TEMPLATE/NEW_RELEASE.md) template and follow its
checklist. The scripts in [`hack/releasing`](hack/releasing) do the steps that
ChatOps commands do in the Kueue release; run them from your checkout.

Releasing needs:

- write access to the repository, to push the tag and create the release;
- a fork of kubernetes/k8s.io and a checkout of it in `../../kubernetes/k8s.io`
  (or `KUBERNETES_K8S_IO_PATH`), for the promotion pull request;
- for minor releases, a fork of kubernetes/test-infra and a checkout of it in
  `../../kubernetes/test-infra` (or `KUBERNETES_TEST_INFRA_PATH`), for the
  pull request with the CI jobs of the release branch;
- approval in [`registry.k8s.io/images/k8s-staging-kueue-addons/OWNERS`](https://github.com/kubernetes/k8s.io/blob/main/registry.k8s.io/images/k8s-staging-kueue-addons/OWNERS)
  in kubernetes/k8s.io, to promote the images;
- `git`, `gh`, `make`, Go, `python3`,
  [`crane`](https://github.com/google/go-containerregistry/tree/main/cmd/crane) and
  [`release-notes`](https://github.com/kubernetes/release/tree/master/cmd/release-notes).

The `release-team` alias in [`OWNERS_ALIASES`](OWNERS_ALIASES) can approve the
files that a release changes.
