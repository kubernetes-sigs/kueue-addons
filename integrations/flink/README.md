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
3. **Kueue core RBAC:** When Kueue core runs with `externalFrameworks` and built-in `deployment`/`pod` integrations enabled, `kueue-controller-manager` needs `get`, `list`, and `watch` permissions on `flinkdeployments.flink.apache.org` to resolve external framework ancestors:

```yaml
- apiGroups: ["flink.apache.org"]
  resources: ["flinkdeployments"]
  verbs: ["get", "list", "watch"]
```

### Known Limitation with `deployment` and `pod` Integrations

Apache Flink Kubernetes Operator currently sets `controller: false` on the JobManager `Deployment`'s `ownerReference` (`AbstractFlinkResourceReconciler.setOwnerReference`). Because Kueue core's ancestor traversal only walks `controller: true` owners, clusters running Kueue's `deployment`/`pod` integrations together with a `default` `LocalQueue` (e.g., via `kueue-populator`) or `manageJobsWithoutQueueName: true` will treat the JobManager `Deployment` as standalone and create a conflicting second `Workload`. Until Flink Operator sets `controller: true`, either disable Kueue's `deployment`/`pod` integrations, or keep `manageJobsWithoutQueueName: false` and avoid creating a `default` `LocalQueue` in Flink namespaces.

### Operator Default Configuration

The Apache Flink Kubernetes Operator merges global, per-namespace, and per-Flink-version default configurations into each `FlinkDeployment`, which `kueue-flink` cannot observe. To avoid pod-count mismatches (`PodsReady` timeouts) or operator-default autoscaling bypassing validation, the mutating webhook explicitly sets the following keys in `spec.flinkConfiguration` when omitted on a managed `FlinkDeployment`:

- `kubernetes.operator.jm-deployment.shutdown-ttl: "0s"`
- `taskmanager.numberOfTaskSlots: "1"` (when `spec.taskManager.replicas` is not set)
- `job.autoscaler.enabled: "false"` (when neither `job.autoscaler.enabled` nor `kubernetes.operator.job.autoscaler.enabled` is set)

If you want a different slot count or rely on other operator-level `flinkConfiguration` defaults that affect scheduling or HA (such as `high-availability.type` or `scheduler-mode`), set them explicitly on the `FlinkDeployment`.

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

The Kustomize manifests under `config/` mount Kueue's `kueue-manager-config` ConfigMap (`--config=/etc/kueue/controller_manager_config.yaml`) so `waitForPodsReady`, `manageJobsWithoutQueueName`, `managedJobsNamespaceSelector`, `integrations.labelKeysToCopy`, `integrations.annotationKeysToCopy`, `objectRetentionPolicies`, `tls`, `featureGates`, and `internalCertManagement` stay in sync with Kueue core. Webhook TLS certificates and webhook `caBundle` injection are managed automatically via `cert-controller` when `internalCertManagement.enable` is true (the default).

```bash
kubectl apply -k integrations/flink/config
```

## Configuration

`kueue-flink` accepts:

- `--config`: path to a Kueue `Configuration` YAML file (omit to use Kueue's defaults).
- `--feature-gates`: comma-separated `key=value` pairs for feature gates (matches Kueue's `--feature-gates` flag).
- `--webhook-service-name`: Service name used for webhook TLS DNS SAN and webhook configuration names (default `kueue-flink-webhook-service`).
- `--webhook-secret-name`: Secret name holding the webhook TLS cert and key (default `kueue-flink-webhook-server-cert`).
- Standard Zap flags (`--zap-log-level`, etc.).

## Testing

From the repository root:

```bash
make test
make test-integration INTEGRATION_TARGET=./test/integration/flink/...
```
