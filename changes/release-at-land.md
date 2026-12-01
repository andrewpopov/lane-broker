---
bump: patch
---
Releases are cut by the merge train: a PR adds a `changes/` fragment instead of bumping the version, and the train writes the version, the CHANGELOG section and the `v<version>` tag when it lands (PKG-502).
