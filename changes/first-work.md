---
bump: minor
---
The lane agent's config takes a `firstWork` list: from a lead time before a window of the machine's own work until the window ends, the agent claims no queue job and returns a claimed job that has not started. A started job is not stopped. An older agent refuses the key, so update the agent before adding it and remove it before a rollback.
