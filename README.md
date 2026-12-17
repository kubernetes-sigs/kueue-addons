<h1 align="center">
  <img src="https://raw.githubusercontent.com/kubernetes-sigs/kueue/main/site/static/images/logo.svg" alt="Kueue logo" width="40" height="40"> Kueue Add-ons
</h1>

<p align="center">
  <strong><a href="#whats-inside">What's&nbsp;inside</a></strong> ·
  <a href="#get-started">Get&nbsp;started</a> ·
  <a href="https://kueue.sigs.k8s.io/docs/">Kueue&nbsp;docs</a> ·
  <a href="#community">Community</a>
</p>

Kueue Add-ons hosts opt-in integrations, extensions and tools for [Kueue](https://github.com/kubernetes-sigs/kueue), the Kubernetes-native queueing and scheduling system.

They live outside the Kueue core repository so that they can evolve on their own, without adding to the maintenance and CI cost of Kueue itself.
Learn more about the plan in [kubernetes-sigs/kueue#20918](https://github.com/kubernetes-sigs/kueue/issues/20918).

## What's inside

| Component | Description |
| :--- | :--- |
| [importer](tools/importer) | Imports existing Pods into Kueue, so that running workloads are accounted for when you start using Kueue. |
| [debug](tools/debug) | A minimal image to attach to a running Kueue Pod with `kubectl debug`. |
| [kueue-populator](extensions/kueue-populator) | Creates a LocalQueue in every namespace that matches the `namespaceSelector` of a ClusterQueue. Deploy it with its [Helm chart](charts/kueue-populator). |
| [flink](integrations/flink) | External Kueue integration for Apache Flink Kubernetes Operator `FlinkDeployment` workloads, with `PodsReady` tracking and optional elastic scaling via `WorkloadSlices`. |

<details>
<summary><strong>Coming next:</strong> extensions and integrations moving from Kueue</summary>

- **Extensions:** `kueue-priority-booster`, now in [`cmd/experimental`](https://github.com/kubernetes-sigs/kueue/tree/main/cmd/experimental) of the Kueue repository.
- **Integrations:** new integrations with Kueue, such as SparkConnect ([kubernetes-sigs/kueue#20440](https://github.com/kubernetes-sigs/kueue/issues/20440)), and later some of the built-in ones.

</details>

## Get started

Each component has its own guide; start with its README from the table above.

Kueue Add-ons is tested with **Kueue v0.21.1**, the version in [`go.mod`](go.mod).

The images are built from `main` and pushed to the Kueue staging registry, under the same names as when they were built in the Kueue repository:

```shell
us-central1-docker.pkg.dev/k8s-staging-images/kueue/importer:main
us-central1-docker.pkg.dev/k8s-staging-images/kueue/debug:main
us-central1-docker.pkg.dev/k8s-staging-images/kueue/kueue-populator:main
us-central1-docker.pkg.dev/k8s-staging-images/kueue/flink-integration:main
```

<details>
<summary><strong>Build and test locally</strong></summary>

- **Build:** `make importer-build`, `make kueue-populator-build` and `make flink-build` build the binaries; `make importer-image`, `make kueue-populator-image` and `make flink-image` load their images into the local Docker.
- **Test:** `make test` runs the unit tests, `make test-integration` the integration tests and `make test-e2e` the e2e tests on kind (needs Docker).
- **Verify:** `make verify` runs the same checks as the `pull-kueue-addons-verify-main` presubmit.

Run `make help` to list all targets.

</details>

## Testing

Presubmits run unit, integration and e2e tests, verification and an image build on every pull request.
The periodic jobs below run the tests on `main` every 12 hours.

| Test suite | Dashboards |
| :--- | :--- |
| Unit | [periodic](https://testgrid.k8s.io/sig-scheduling-kueue-periodics#periodic-kueue-addons-test-unit-main) |
| Integration | [periodic](https://testgrid.k8s.io/sig-scheduling-kueue-periodics#periodic-kueue-addons-test-integration-main) |
| E2E | [periodic](https://testgrid.k8s.io/sig-scheduling-kueue-periodics#periodic-kueue-addons-test-e2e-main) |
| Image push | [job history](https://prow.k8s.io/job-history/gs/kubernetes-ci-logs/logs/post-kueue-addons-push-images) |

## Community

**Connect:** [WG Batch](https://github.com/kubernetes/community/tree/main/wg-batch) · [Slack](https://kubernetes.slack.com/messages/wg-batch) · [mailing list](https://groups.google.com/a/kubernetes.io/g/wg-batch)<br>
**Contribute:** [contributing guide](CONTRIBUTING.md) · [Kubernetes community](https://kubernetes.io/community/) · [code of conduct](code-of-conduct.md)

---

[Kueue](https://github.com/kubernetes-sigs/kueue) · [Kueue docs](https://kueue.sigs.k8s.io/docs/) · [Kueue releases](https://github.com/kubernetes-sigs/kueue/releases)
