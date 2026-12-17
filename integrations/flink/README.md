# Apache Flink Integration for Kueue

External Kueue integration for Apache Flink Kubernetes Operator `FlinkDeployment` (`flink.apache.org/v1beta1`) resources.

## Overview

This addon runs alongside an unmodified Kueue controller manager and enables quota management, queueing, priority-based preemption (preserving Flink savepoints / `upgradeMode`), Topology-Aware Scheduling (TAS), `PodsReady` tracking, and optional elastic horizontal autoscaling via `WorkloadSlices` for native application-mode `FlinkDeployment` workloads.

## Prerequisites

1. **Kueue** installed with `FlinkDeployment.v1beta1.flink.apache.org` listed under `.integrations.externalFrameworks` in Kueue's `Configuration`:

```yaml
integrations:
  externalFrameworks:
    - "FlinkDeployment.v1beta1.flink.apache.org"
```

2. **Apache Flink Kubernetes Operator** installed with the `FlinkDeployment` (`flink.apache.org/v1beta1`) CRD.
3. TLS certificate secret (`kueue-flink-webhook-server-cert`) for the mutating and validating webhooks (e.g. via cert-manager).

## Building & Deploying

Build the binary or container image from the repository root:

```bash
make flink-build
make flink-image
```

Deploy the RBAC, controller manager, and webhooks:

```bash
kubectl apply -k integrations/flink/config
```

## Elastic Flink Autoscaler (`WorkloadSlices`)

To support active Flink Autoscaler (`job.autoscaler.scaling.enabled: "true"`) or reactive mode with zero JobManager restarts:

1. Enable `ElasticJobsViaWorkloadSlices=true` on both Kueue core and this addon (`--feature-gates=ElasticJobsViaWorkloadSlices=true`).
2. Annotate the `FlinkDeployment` with `kueue.x-k8s.io/elastic-job: "true"`.

Passive/advisory autoscaling (`job.autoscaler.enabled: "true"` with `job.autoscaler.scaling.enabled: "false"`) is allowed on standard static jobs without the elastic annotation. Vertical memory tuning (`job.autoscaler.memory.tuning.enabled: "true"`) is rejected by the webhook.

## Note on `jobframework` External Elastic GVK Validation

Kueue core's `jobframework.ValidateJobOnCreate` currently validates `kueue.x-k8s.io/elastic-job` against a package-private built-in GVK allow-list (`supportedElasticJobGVKs`). This webhook filters out that built-in-only error and validates `ElasticJobsViaWorkloadSlices` directly until upstream `jobframework` exposes an extension hook for external elastic frameworks.
