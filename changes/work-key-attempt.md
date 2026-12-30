---
bump: patch
---
A test sent from a fleet build's branch `fleet/task/<taskId>-<12 hex attempt>`, or from the bare `fleet/task/<taskId>`, now carries `<taskId>` as its work key, so it ranks and counts by its task instead of by its repo alone.
