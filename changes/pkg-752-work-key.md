---
bump: minor
---
Pull queue: a test now carries the work it is for (`header.work`: the ticket key of its branch, or a fleet task id), and a focus list may name work keys as well as repos, up to 4000 entries. A test whose key is listed ranks by it, also for the head reservation; any other test ranks by its repo as before. The focus functions moved to `sql/lane/functions-focus.sql`, applied with `functions.sql` in one transaction. Takes effect when the function files are applied to the queue database; no migration. The key is read from the branch at submission, not at dispatch. `ld_set_focus_groups` refuses a list with a work key while the installed `ld_claim` ranks by repo alone.
