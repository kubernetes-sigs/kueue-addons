# debug

A minimal image (Debian, non-root user) meant to be attached to a running Kueue
pod with `kubectl debug` as an ephemeral container.

It is published to `us-central1-docker.pkg.dev/k8s-staging-images/kueue-addons/debug`
by a postsubmit job on every merge to `main`, tagged with `main` and the git tag
of the build.

## Usage

Trigger a dump of the Kueue internal cache into the manager logs by sending
`SIGUSR2` to the manager process of the leader replica:

```sh
NAMESPACE=kueue-system
LEASE_NAME=c1f6bfd2.kueue.x-k8s.io
leader=$(kubectl get lease -n "${NAMESPACE}" "${LEASE_NAME}" -o jsonpath='{.spec.holderIdentity}' | cut -d '_' -f 1)

kubectl debug -n "${NAMESPACE}" "${leader}" \
  --image=us-central1-docker.pkg.dev/k8s-staging-images/kueue-addons/debug:main \
  --target=manager --profile=restricted --image-pull-policy=IfNotPresent \
  -- sh -c 'kill -USR2 1'
```

The same is wrapped by
[`hack/dump_cache.sh`](https://github.com/kubernetes-sigs/kueue/blob/main/hack/dump_cache.sh)
in the Kueue repository.

## Building

```sh
make debug-image-build                       # build only
make debug-image-push IMAGE_REGISTRY=<repo>  # build and push
```
