---
bump: patch
---
A lane agent whose queue connection is refused (Postgres 53300, a role over its connection limit) no longer holds a bosun drain open forever: a claim that was never sent is dropped as soon as a drain marker blocks claiming, even before a connection exists, and the status the agent writes after a failed listen keeps the last tick's drain acknowledgement instead of erasing it (PKG-588).
