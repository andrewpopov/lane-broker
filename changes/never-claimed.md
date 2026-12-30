---
bump: minor
---
A pull job cancelled while it waited in the shared queue, and that no machine ever took, now says so in `lane result`: `neverClaimed: true` and `waitedMs`, the time it waited in the queue. A stop that reaches the supervisor during a queue read is sent at once instead of a poll later.
