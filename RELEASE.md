# Release process

The release publication process is tracked by opening an
[issue](https://github.com/kubernetes-sigs/kueue-addons/issues/new/choose)
using the **New Release** template.

## Patch releases

Only the latest minor release is maintained. Its release branch `release-X.Y`
is tested by CI. Patch releases are published as needed, with fixes
cherry-picked from `main`.

We follow the Kubernetes cherry-pick [principles](https://github.com/kubernetes/community/blob/master/contributors/devel/sig-release/cherry-picks.md#what-kind-of-prs-are-good-for-cherry-picks).
