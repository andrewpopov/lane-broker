---
bump: patch
---
`localLanes`: a test whose lane is added to the list while it waits in the pull queue now runs here when its wait ends; a local run's pipeline asks for its lease's exception before every phase, so a supervisor that dies during setup leaves the command unstarted; and a list naming an owner or repository that cannot exist (upper case, `*`, `..`) is set aside with the existing warning.
