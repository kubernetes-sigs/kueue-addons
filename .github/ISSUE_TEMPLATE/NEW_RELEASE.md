---
name: 📦 New Release
about: Propose a new release
title: 📦 Release v0.x.y
labels: area/release

---

## Release Checklist
<!--
Please do not remove items from the checklist
-->
- [ ] Verify that the changelog in this issue is up-to-date by running `./hack/releasing/sync-notes.sh $VERSION`.
- [ ] [OWNERS](https://github.com/kubernetes-sigs/kueue-addons/blob/main/OWNERS) must LGTM the release proposal.
  At least two for minor or major releases. At least one for a patch release.
- [ ] For major or minor releases (`v$MAJ.$MIN.0`), create a new release branch from `main`:
  ```shell
  git fetch upstream main
  git push upstream upstream/main:refs/heads/release-$MAJ.$MIN
  ```
- [ ] For major or minor releases, create the presubmits and periodic jobs for the new release branch, and remove the CI jobs for testing the unsupported branches:
  - [ ] Run `GITHUB_USER=<your-user> ./hack/releasing/ci_pull.sh $VERSION` locally.
  - [ ] Wait for this PR to merge <!-- CI_PULL --> <!-- example https://github.com/kubernetes/test-infra/pull/37948 -->
- [ ] Update the release branch:
  - [ ] Run `GITHUB_USER=<your-user> ./hack/releasing/prepare_pull.sh --target release $VERSION` locally.
  - [ ] Wait for this PR to merge <!-- PREPARE_PULL_RELEASE --> <!-- example #1 -->
- [ ] Run `./hack/releasing/create_release_tag.sh $VERSION`. This will:
  - Extract the changelog from the issue description.
  - Create the release tag at the tip of the release branch.
  - Push the tag upstream (triggers Prow to build and publish the staging images and Helm Charts:
    `us-central1-docker.pkg.dev/k8s-staging-images/kueue-addons/kueue-populator:$VERSION`).
- [ ] Run `./hack/releasing/wait_for_images.sh $VERSION` to await the staging images and Helm Charts.
- [ ] Create the draft release and promote images and Helm Charts to production (the draft release and the promotion are independent and can run in parallel):
  - [ ] Run `./hack/releasing/create_draft_release.sh $VERSION`. This will:
    - Extract the changelog from the issue description.
    - Generate the artifacts in the `release-artifacts` folder from the release tag.
    - Create the draft release pointing to the tag, with the changelog and the artifacts.
    - Start the [SBOM](https://github.com/kubernetes-sigs/kueue-addons/actions/workflows/sbom.yaml) and [OpenVEX](https://github.com/kubernetes-sigs/kueue-addons/actions/workflows/openvex.yaml) workflows.
  - [ ] Wait for the workflows to add `kueue-addons-$VERSION.spdx.json` and `kueue-addons.vex.json` to the draft release.
  - [ ] Promote images and Helm Charts to production:
    - [ ] Run `GITHUB_USER=<your-user> ./hack/releasing/promote_pull.sh $VERSION` to submit the promotion PR.
    - [ ] Wait for the PR to be merged <!-- K8S_IO_PULL --> <!-- example kubernetes/k8s.io#7899 -->
    - [ ] Run `./hack/releasing/wait_for_images.sh --prod $VERSION` to verify that the promoted images are available.
- [ ] Run `./hack/releasing/publish_release.sh $VERSION` to publish the release prepared at the [GitHub releases page](https://github.com/kubernetes-sigs/kueue-addons/releases).
      Link: <!-- RELEASE_LINK --> <!-- example https://github.com/kubernetes-sigs/kueue-addons/releases/tag/v0.1.0 -->
- [ ] Update the `main` branch:
  - [ ] Run `GITHUB_USER=<your-user> ./hack/releasing/prepare_pull.sh --target main $VERSION` locally.
  - [ ] Wait for this PR to merge <!-- PREPARE_PULL_MAIN --> <!-- example #2 -->
- [ ] Send an announcement email to `sig-scheduling@kubernetes.io` and `wg-batch@kubernetes.io` with the subject `[ANNOUNCE] Kueue Add-ons $VERSION is released`.
- [ ] For major or minor releases, create the milestone for the next minor release and update prow to set it automatically for new PRs:
  - [ ] Run `GITHUB_USER=<your-user> ./hack/releasing/milestone_pull.sh $VERSION` locally.
  - [ ] Wait for this PR to merge <!-- MILESTONE_PULL --> <!-- example https://github.com/kubernetes/test-infra/pull/30222 -->
- [ ] Close this issue.


## Changelog

<!-- release-changelog-start -->
```markdown
Describe changes since the last release here.
```
<!-- release-changelog-end -->
