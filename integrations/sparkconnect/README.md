# SparkConnect integration for Kueue

The addon queues a Kubeflow Spark Operator `SparkConnect` server and its fixed-size executor group as one Kueue Workload. The server starts after Kueue admits the Workload. On preemption, the addon stops the server, waits for its executor Pods to disappear and releases quota. SparkConnect restarts after readmission, so interrupted queries can be resubmitted to the new session.

## Prerequisites

Install Kueue and a Spark Operator version that serves `SparkConnect` as `sparkoperator.k8s.io/v1alpha1` and supports its server pod template. Install the addon first, then add `SparkConnect.v1alpha1.sparkoperator.k8s.io` to the existing external frameworks in the Kueue configuration and restart the Kueue manager to load it.

```yaml
integrations:
  externalFrameworks:
    - SparkConnect.v1alpha1.sparkoperator.k8s.io
```

## Install

Build the image from the repository root. Make the image available to your cluster, for example with `kind load docker-image` for a local kind cluster. For a registry deployment, set the `manager` image in `config/manager.yaml` to your registry tag.

```bash
docker build -f integrations/sparkconnect/Dockerfile -t sparkconnect-integration:dev .
```

Obtain a serving certificate for `kueue-sparkconnect-webhook.kueue-system.svc` from your cluster's certificate issuer. Save the serving certificate and private key as `tls.crt` and `tls.key` and the issuing CA's certificate as `ca.crt`. The manifests assume the Kueue manager runs as `kueue-system/kueue-controller-manager`. If your installation uses a different account, update the `kueue-sparkconnect-owner-reader` binding so that manager can read SparkConnect owners.

```bash
kubectl -n kueue-system create secret tls kueue-sparkconnect-webhook-cert \
  --cert=tls.crt --key=tls.key
kubectl apply -k integrations/sparkconnect/config
kubectl -n kueue-system rollout status deployment/kueue-sparkconnect

ca_bundle=$(base64 <ca.crt | tr -d '\n')
kubectl patch --local -f integrations/sparkconnect/config/webhook.yaml --type=json \
  --patch="[{\"op\":\"add\",\"path\":\"/webhooks/0/clientConfig/caBundle\",\"value\":\"${ca_bundle}\"},{\"op\":\"add\",\"path\":\"/webhooks/1/clientConfig/caBundle\",\"value\":\"${ca_bundle}\"}]" \
  -o yaml | kubectl apply -f -
```

## Submit a SparkConnect workload

In a namespace with a configured `LocalQueue`, submit a new SparkConnect with the `kueue.x-k8s.io/queue-name` label. Set a fixed `spec.executor.instances`, `spec.executor.coreRequest`, `spec.executor.memory`, and `spark.executor.memoryOverhead` so Kueue can reserve executor quota before starting the server. Use the service account and image configured for Spark Connect in that namespace.

```bash
kubectl -n my-namespace apply -f integrations/sparkconnect/examples/sparkconnect.yaml
kubectl -n my-namespace get workload,pods
```

The example uses a LocalQueue named `shared` and a service account named `spark`. Recreate the SparkConnect to change its queue, pod sizing or Spark settings that affect quota.
