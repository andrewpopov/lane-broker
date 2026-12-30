---
bump: minor
---
`lane.pull_tickets`, the queue view monitoring reads as `lane_reader`, now ends with the ticket's `dispatch_key`, so a package's run can be followed by its key. Apply `functions.sql` to the queue to get it; never revert it afterwards, because a view cannot drop a column.
