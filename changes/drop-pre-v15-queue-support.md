---
bump: patch
---
Removed client support for queue schemas older than 15. A placed or keyed run against such a queue no longer gets the "queue too old" refusal, and the queue client always sends the full enqueue call.
