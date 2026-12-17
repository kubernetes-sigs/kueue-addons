# Helm upgrade tests

These tests run Helm's install and upgrade actions on the charts in
[`charts/`](../../charts), using in-memory release storage and a fake
Kubernetes client. They check the rendered manager configurations and container
images across upgrades with `--reuse-values` and `--reset-then-reuse-values`.
Single renders stay in the charts' `helm unittest` suites.

- `harness_test.go`: the Helm setup, chart builders and helpers.
- `populator_test.go`: the Populator chart, its Kueue dependency and wrapper
  chart defaults.
- `image_test.go`: default and explicit image tags across upgrades.

The tests load the Kueue chart that `helm dependency build` downloads into
`charts/kueue-populator/charts`, so they test the Kueue version that the chart
depends on.

The tests are a separate Go module, so the Helm SDK's dependencies stay apart
from the root module. Keep `helm.sh/helm/v4` at the version in
`hack/tools/go.mod`.

Run them with the chart unit tests:

```sh
make helm-unit-test
```

Or on their own, after `helm dependency build charts/kueue-populator`:

```sh
cd test/helm && go test -count=1 ./...
```

Disable test result caching with `-count=1` because the chart files are outside
this Go module and changes to them do not invalidate Go's test cache.
