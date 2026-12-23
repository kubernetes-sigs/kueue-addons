# Kueue Populator

The `kueue-populator` is an experimental controller that automatically creates a `LocalQueue` in namespaces that match a `ClusterQueue`'s `namespaceSelector`. This simplifies the setup for users who want to automatically provision `LocalQueue`s without manual intervention.

## Purpose

This component demonstrates how to extend Kueue's functionality with custom controllers that operate on Kueue resources. It is not part of the main Kueue binary and is intended to be built and deployed independently.

## Build

From the repository root, build the `kueue-populator` binary:

```bash
make kueue-populator-build
```

This creates the executable `bin/kueue-populator`.

To build the container image for all platforms:

```bash
make kueue-populator-image-build
```

The image will be tagged as `us-central1-docker.pkg.dev/k8s-staging-images/kueue-addons/kueue-populator:$(GIT_TAG)`.

## Deploy

The `kueue-populator` can be deployed to a Kubernetes cluster using the Kustomize manifests located in the `config/` directory.

1.  **Ensure Kueue is installed:** The `kueue-populator` relies on Kueue CRDs and assumes a Kueue installation is present in the cluster.
2.  **Apply manifests (to an existing cluster):**

    ```bash
    kubectl apply -k config
    ```

### Installation via Helm

You can also install the `kueue-populator` using the provided Helm chart.

```bash
helm install kueue-populator oci://registry.k8s.io/kueue-addons/charts/kueue-populator \
  --version 0.21.1 \
  --namespace kueue-system \
  --create-namespace \
  --wait
```

For more details on configuration and advanced usage, see the [Helm Chart README](../../charts/kueue-populator/README.md).

### Deploying to Kind with a Local Image

To deploy the `kueue-populator` using a locally built image into a Kind cluster:

1.  **Build and Load Image:** Ensure you have built the image for your local environment:

    ```bash
    make kueue-populator-image
    ```

    This builds the image for the host platform and loads it into your local Docker daemon. Load it into Kind with `kind load docker-image`.

2.  **Apply manifests:** Apply the manifests from the `config` directory.

    ```bash
        kubectl apply -k config
    ```
    
## Configuration
The `kueue-populator` reads its configuration from the file passed to `--config`.
If `--config` is omitted, default values are used.
Logging is configured with standard Zap flags, such as `--zap-log-level`.

The configuration supports the following fields:

*   `localQueueName`: The name of the `LocalQueue` to create by default in selected namespaces. Defaults to `"default"`.
*   `localQueueNameMode`: How to derive LocalQueue names. Use `Static` for `localQueueName` or `AsClusterQueue` to use each `ClusterQueue` name.
*   `managedJobsNamespaceSelector`: Namespace selector used by the populator. The Helm chart populates it from Kueue's manager configuration unless an explicit populator selector is configured.

Example:

```yaml
localQueueName: my-custom-queue
managedJobsNamespaceSelector:
  matchLabels:
    team: ml
```

## Testing

The `kueue-populator` project includes unit, integration, and end-to-end (e2e) tests to ensure its functionality and reliability.

### Unit Tests

From the repository root, run the unit tests:

```bash
make test
```

### Integration Tests

Run the integration tests:

```bash
make test-integration INTEGRATION_TARGET=./test/integration/kueue-populator/...
```

### End-to-End Tests

The end-to-end tests need Docker. From the repository root, run:

```bash
make kueue-populator-test-e2e
```

This builds the image, checks the Helm chart lifecycle on a kind cluster (install, `helm test`, uninstall),
then installs the Kueue release that `go.mod` depends on (override with `E2E_KUEUE_VERSION`) and kueue-populator on another kind cluster and runs `test/e2e/kueue-populator`.
Set `E2E_MODE=dev` to keep and reuse the kind clusters.
