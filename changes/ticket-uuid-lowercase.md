---
bump: patch
---
A ticket uuid now has one stored form, lowercase. `lane run --id <uuid>` stores and prints the lowercase id even when you pass uppercase (macOS `uuidgen`), and `lane cancel`, `wait`, `result`, `lease-check` and `priority` accept either case. A pull record already on disk under an uppercase id no longer fails every `lane reconcile` pass with "pull ticket id must be a ticket uuid": the sweep settles it under its on-disk name like any other orphan.
