---
bump: minor
---
`lane job status --job <name>` says, for each package of a test job, whether it passed on exactly this commit, using the broker's own result classifier; it reads the queue and submits nothing. A job can now name `"parts": N` in place of `packages`, running its command as merge-train runs gate parts (`TRAIN_SHARD=i/N`).
