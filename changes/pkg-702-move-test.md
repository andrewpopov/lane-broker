---
bump: minor
---
`lane priority <id> urgent|high|medium|low --reason "<why>"` moves one test that waits in the pull queue to another priority; it keeps its age and the move is logged. Without `--reason` the local command is unchanged. Needs queue migration 022.
