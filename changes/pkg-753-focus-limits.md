---
bump: minor
---
Pull queue: a focus list can now have up to 40 groups, and each group can have a target and a maximum of running tests. `ld_set_focus_groups` takes a third argument, `limits`. A group at its max gets no new claim and holds no cores back. A group below its target goes first, after `urgent` tests. Urgent tests pass a max. A test of no known project is never held. `ld_focus()` now returns `limits` and `running`. This needs migration `025-focus-limits.sql` and the function files applied to the queue database. `ld_claim` moved into `sql/lane/functions-focus.sql`. Rollback steps are in the queue database runbook.
