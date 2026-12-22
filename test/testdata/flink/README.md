`flinkdeployments.flink.apache.org-v1.yml` is the unmodified upstream CRD from Apache Flink Kubernetes Operator release `1.16.1`:
https://github.com/apache/flink-kubernetes-operator/blob/release-1.16.1/helm/flink-kubernetes-operator/crds/flinkdeployments.flink.apache.org-v1.yml.

The envtest suites under `test/integration/flink` and `test/integration/flink/webhook` load this directory via `DepCRDPaths`. The CRD has a full structural schema: envtest prunes unknown fields and rejects invalid values, as the operator's cluster does. Never loosen it. The e2e suites install the same CRD with the operator's Helm chart.
