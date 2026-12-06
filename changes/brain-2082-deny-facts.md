---
bump: minor
---
Migration 016: a runner reports its satisfied and unmet requirements and a `deny` list (`ld_report_facts`, `runners.facts/unmet/deny`); `ld_claim`, its head reservation and `ld_needed_tools` skip tickets the runner denies (`repo:<name>`, `lane:<repo>/<lane>` or a requirement); the lane module and `lane node-setup` take a `deny` param; `ld_enqueue` bounds `requires` to 16 entries of 120 characters in the grammar's shape.
