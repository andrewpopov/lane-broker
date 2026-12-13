---
bump: patch
---
`lane status` now reports and exits 0 when the state root is read-only (a sandboxed collector): it skips the stale-lease reap instead of timing out on the lock, sets `readOnly: true` in `--json`, and notes it on stderr.
