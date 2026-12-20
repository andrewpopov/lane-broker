---
bump: minor
---
Migration 019 adds `runners.drain_until` and the admin function `ld_set_drain`, plus the read `ld_runner_drains`; `ld_claim` hands a draining runner no new ticket (leases it already holds keep running). The CLI and client methods follow in later changes.
