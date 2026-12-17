---
bump: patch
---
A pull agent whose local admission keeps refusing a claimed ticket for memory (60 consecutive polls, about 5 minutes) now returns it to the shared queue as `admission-memory-stalled` instead of holding it until cancelled by hand. The queue requeues it without counting a failure and holds it 60 seconds; the lease is checked under the broker lock that writes the cancel marker. `functions.sql` changes: apply the queue before moving agent pins.
