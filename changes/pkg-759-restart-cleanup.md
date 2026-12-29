---
bump: patch
---
A runner test killed by a machine restart now gives back its `work/` copy and tmp dir at the next cleanup, when it has no lease and no queue entry, instead of after the 7-day retention: `publisher.json` records the kernel boot id, and a ticket whose publisher ran in an earlier boot counts as finished for that cleanup. Tickets written by an older version have no boot id and still wait for the retention. The lease tmp-dir sweep now skips an `lb-*` folder it may not read instead of stopping there. The pull agent's recovery after a restart no longer writes a cancel marker that would hold such a ticket, and a tmp dir the cleanup cannot verify keeps its record for a later sweep.
