---
bump: minor
---
`lane.pull_tickets`, the queue view monitoring reads as `lane_reader`, now ends with the ticket's `dispatch_key`, so a package's run can be followed by its key. Run `applyMigrations` as shown in `docs/guides/lane-dispatch-db-runbook.md` to apply `functions.sql` and `functions-focus.sql` in one transaction. After upgrading, keep the new view definition because PostgreSQL cannot remove a column with `CREATE OR REPLACE VIEW`.
