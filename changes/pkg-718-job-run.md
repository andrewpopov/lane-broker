---
bump: minor
---
`lane job run --job <name>` submits every package of a test job that has no live and no green ticket on this commit, follows the tickets by id and says which packages are red; the same command again runs only what did not pass. `lane job status` now reads a withdrawn ticket as no attempt, and a killed setup or dependency step as `lost`, not `cut` (the package's own deadline stays `cut`). A keyed `lane run` that the queue refuses now names the queue's reason, such as a key held by another owner.
