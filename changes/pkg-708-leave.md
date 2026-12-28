---
bump: minor
---
`lane run --detach --leave --dispatch-key <key>` submits a test and leaves: it returns when the queue has the test, as `--detach --dispatch-key` does, and its supervisor then ends, so no process waits on the submitting machine. `lane reconcile`, `lane wait` and `lane cancel` settle the ticket later; `lane status` shows it as `[left]`, `--force-settle` and the sweep's age-out never end it, a queue outage leaves a submitted ticket unresolved instead of lost, and a late result never replaces a file changed since the submit. Advertised as `leave/1`.
