# SparkConnect integration for Kueue

The addon queues a Kubeflow Spark Operator `SparkConnect` server and its fixed-size executor group as one Kueue Workload. The server starts after Kueue admits the Workload. On preemption, the addon stops the server, waits for its executor Pods to disappear and releases quota. SparkConnect restarts after readmission, so interrupted queries can be resubmitted to the new session.

## Prerequisites

Install Kueue and a Spark Operator version that serves `SparkConnect` as `sparkoperator.k8s.io/v1alpha1` and supports its server pod template. Install the addon first, then add `SparkConnect.v1alpha1.sparkoperator.k8s.io` to the existing external frameworks in the Kueue configuration and restart the Kueue manager to load it.

```yaml
integrations:
  externalFrameworks:
    - SparkConnect.v1alpha1.sparkoperator.k8s.io
```

Use a ClusterQueue that can admit the Workload without a topology assignment. SparkConnect creates its server Pod before admission. Kubernetes does not allow the addon to add a topology scheduling gate to that existing Pod. If either PodSet receives a topology assignment, the Workload finishes with `FailedToStart` and the server stays gated.

## Install

The Deployment mounts `controller_manager_config.yaml` from the `kueue-manager-config` ConfigMap in `kueue-system`. Adjust the ConfigMap name for your installation. Restart the addon after changing the namespace selector, feature gates or `waitForPodsReady`.

The manifests grant the Kueue manager read access to SparkConnect owners. If your manager uses a different service account from `kueue-system/kueue-controller-manager`, adjust the `kueue-sparkconnect-owner-reader` binding in `config/rbac/role_binding.yaml`.

From the repository root, install the addon and wait for it to become ready.

```bash
kubectl apply -k integrations/sparkconnect/config
kubectl -n kueue-system rollout status deployment/kueue-sparkconnect
```

The elected replica uses cert-controller to generate and rotate the webhook certificate and populate the CA bundle. All replicas serve admission requests. The addon uses its own `kueue-sparkconnect.kueue.x-k8s.io` Lease.

Existing services without the addon's scheduling gate remain unmanaged. Recreate them with a queue label to opt in.

The default image tracks the staging registry's `main` tag. To test a local build on kind, run the following before installing. Set the image name and tag in `config/kustomization.yaml` to match your local image.

```bash
make kueue-sparkconnect-image IMAGE_REGISTRY=localhost GIT_TAG=dev
kind load docker-image localhost/kueue-sparkconnect:dev
```

## Submit a SparkConnect workload

In a namespace with a configured `LocalQueue`, submit a new SparkConnect with the `kueue.x-k8s.io/queue-name` label. Set a fixed `spec.executor.instances`, `spec.executor.coreRequest`, `spec.executor.memory`, and `spark.executor.memoryOverhead` so Kueue can reserve executor quota before starting the server. Use the service account and image configured for Spark Connect in that namespace.

```bash
kubectl -n my-namespace apply -f integrations/sparkconnect/examples/sparkconnect.yaml
kubectl -n my-namespace get workload,pods
```

The example uses a LocalQueue named `shared` and a service account named `spark`. Recreate the SparkConnect to change its queue, pod sizing or Spark settings that affect quota.

You can change `kueue.x-k8s.io/max-exec-time-seconds` while the Workload is waiting for quota. Once quota is reserved, the addon rejects changes to this limit and adding a previously unset priority class. This protects the running service and its executors during preemption.

The addon uses Kueue's job framework to resolve the `kueue.x-k8s.io/priority-class` label and track admission. When `waitForPodsReady` is enabled, the server and the requested number of executors must report Ready. Admission checks can set placement independently for the `server` and `executor` PodSets.

Deleting a Workload stops its server. The addon waits for that server's executor Pods to disappear before allowing the Workload to be removed. Delete the SparkConnect itself to stop the service permanently.

## Executor configuration

Use fields that the addon can include in the Workload. For GPUs, set `spec.executor.gpu` and configure discovery with `spark.executor.resource.gpu.discoveryScript` or `spark.resources.discoveryPlugin`. The discovery script identifies devices without changing the requested quantity.

| Unsupported `spec.sparkConf` key | Use instead |
| --- | --- |
| `spark.executor.resource.*` except the GPU discovery script above | `spec.executor.gpu` for GPU requests. Other custom resources are unsupported. |
| `spark.kubernetes.node.selector.*` | `nodeSelector` under both `spec.server.template.spec` and `spec.executor.template.spec` |
| `spark.kubernetes.executor.node.selector.*` | `spec.executor.template.spec.nodeSelector` |
| `spark.kubernetes.executor.podTemplateFile` | `spec.executor.template` |
