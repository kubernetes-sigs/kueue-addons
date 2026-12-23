# Release process

The release publication process is tracked by opening an
[issue](https://github.com/kubernetes-sigs/kueue-addons/issues/new/choose)
using the **New Release** template.

## Patch releases

Only the latest minor release is maintained. Its release branch `release-X.Y`
is tested by CI, and patch releases get fixes cherry-picked from `main`.
