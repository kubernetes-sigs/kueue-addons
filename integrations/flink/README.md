# Apache Flink Integration for Kueue (`kueue-flink`)

External Kueue integration for Apache Flink Kubernetes Operator `FlinkDeployment` (`flink.apache.org/v1beta1`) resources.

## Overview

`kueue-flink` runs alongside an unmodified Kueue controller manager and enables quota management, queueing, priority-based preemption (preserving Flink savepoints / `upgradeMode`), Topology-Aware Scheduling (TAS), and `PodsReady` tracking for native application-mode `FlinkDeployment` workloads.

Passive/advisory autoscaling (`job.autoscaler.enabled: "true"` with `job.autoscaler.scaling.enabled: "false"`) is allowed. Active autoscaling and reactive mode are rejected; elastic horizontal scaling via `WorkloadSlices` will be added in a follow-up PR.

## Prerequisites

1. **Kueue** installed with `FlinkDeployment.v1beta1.flink.apache.org` listed under `.integrations.externalFrameworks` in Kueue's `Configuration`:

```yaml
integrations:
  externalFrameworks:
    - "FlinkDeployment.v1beta1.flink.apache.org"
```

2. **Apache Flink Kubernetes Operator** installed with the `FlinkDeployment` (`flink.apache.org/v1beta1`) CRD.

## Build

From the repository root:

```bash
make kueue-flink-build
make kueue-flink-image
```

Regenerate RBAC, webhook, and deepcopy artifacts after changing kubebuilder markers or API types:

```bash
make kueue-flink-manifests
```

## Deploy

The Kustomize manifests under `config/` mount Kueue's `kueue-manager-config` ConfigMap (`--config=/etc/kueue/controller_manager_config.yaml`) so `waitForPodsReady`, `manageJobsWithoutQueueName`, `managedJobsNamespaceSelector`, `featureGates`, and `internalCertManagement` stay in sync with Kueue core. Webhook TLS certificates and webhook `caBundle` injection are managed automatically via `cert-controller` when `internalCertManagement.enable` is true (the default).

```bash
kubectl apply -k integrations/flink/config
```

## Configuration

`kueue-flink` accepts:

- `--config`: path to a Kueue `Configuration` YAML file (omit to use Kueue's defaults).
- `--webhook-service-name`: Service name used for webhook TLS DNS SAN and webhook configuration names (default `kueue-flink-webhook-service`).
- `--webhook-secret-name`: Secret name holding the webhook TLS cert and key (default `kueue-flink-webhook-server-cert`).
- `--enable-http2`: enable HTTP/2 on the metrics and webhook servers (default `false`).
- Standard Zap flags (`--zap-log-level`, etc.).

## Testing

From the repository root:

```bash
make test
make test-integration INTEGRATION_TARGET=./test/integration/flink/...
```
