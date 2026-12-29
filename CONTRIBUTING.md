# Contributing Guidelines

Welcome to Kubernetes. We are excited about the prospect of you joining our [community](https://git.k8s.io/community)! The Kubernetes community abides by the CNCF [code of conduct](code-of-conduct.md). Here is an excerpt:

_As contributors and maintainers of this project, and in the interest of fostering an open and welcoming community, we pledge to respect all people who contribute through reporting issues, posting feature requests, updating documentation, submitting pull requests or patches, and other activities._

## Getting Started

We have full documentation on how to get started contributing here:

<!---
If your repo has certain guidelines for contribution, put them here ahead of the general k8s resources
-->

- [Contributor License Agreement](https://git.k8s.io/community/CLA.md) - Kubernetes projects require that you sign a Contributor License Agreement (CLA) before we can accept your pull requests
- [Kubernetes Contributor Guide](https://k8s.dev/guide) - Main contributor documentation, or you can just jump directly to the [contributing page](https://k8s.dev/docs/guide/contributing/)
- [Contributor Cheat Sheet](https://k8s.dev/cheatsheet) - Common resources for existing developers
- [AI Tool Usage Policy](https://www.kubernetes.dev/docs/guide/pull-requests/#ai-guidance) - Kubernetes guidance on using AI tools in pull requests
- [SIG Scheduling Contributor's Guide](https://git.k8s.io/community/sig-scheduling/CONTRIBUTING.md) - Contributing to SIG Scheduling projects
- Kueue's [Coding Guidelines](https://kueue.sigs.k8s.io/community/contribution_guidelines/coding_guidelines/), [Logging Policy](https://kueue.sigs.k8s.io/community/contribution_guidelines/logging_policy/) and [Writing tests](https://kueue.sigs.k8s.io/community/contribution_guidelines/writing_tests/) - Kueue's contribution guidelines, which also apply here

## Local verification (`make verify`)

Run `make verify` before you open a pull request. It checks that:

- `go.mod` and `go.sum` are tidy in the root module, `hack/tools` and `test/helm`
- the Go code is formatted with `gofmt`
- golangci-lint passes
- the shell scripts pass ShellCheck
- the `retry.sh` and release utility tests pass
- the generated RBAC manifests, the Helm chart templates and the Kueue version in the charts and the README are up to date
- the Helm charts lint, render and pass their unit and upgrade tests
- the release files build

It needs Go, Docker (for ShellCheck), Python 3 (for the release utility tests) and network access to download tools. The other tools are pinned in `hack/tools` and built or downloaded into `bin/`.

Some checks regenerate files and then compare them with git, so commit your changes first. If `gomod-verify`, `manifests-verify` or `kueue-version-verify` fails, review and commit the files it updated.

To run a single check:

- `make ci-lint` - golangci-lint; `make lint-fix` fixes what it can
- `make fmt-verify` - Go formatting
- `make gomod-verify` - tidy `go.mod` and `go.sum`
- `make shell-lint` - ShellCheck, needs Docker
- `make manifests-verify` - generated manifests and Helm chart templates
- `make helm-verify` - lints the Helm charts and checks that they render
- `make helm-unit-test` - Helm chart unit tests and the upgrade tests in `test/helm`

`make help` lists all targets.

## Mentorship

- [Mentoring Initiatives](https://k8s.dev/community/mentoring) - We have a diverse set of mentorship programs available that are always looking for volunteers!

## Contact Information

- [Slack channel](https://kubernetes.slack.com/messages/sig-scheduling)
- [Mailing List](https://groups.google.com/a/kubernetes.io/g/sig-scheduling)
