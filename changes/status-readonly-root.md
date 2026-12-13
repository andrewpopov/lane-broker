---
bump: patch
---
`lane status` now reports and exits 0 when the state root is a read-only mount, EROFS (a sandboxed collector): it skips the stale-lease reap instead of timing out on the lock, sets `readOnly: true` in `--json`, and notes it on stderr.
Other write refusals such as EACCES stay loud (`lockError.code`, exit 1), and `lane remote-probe` marks a read-only snapshot stale.
