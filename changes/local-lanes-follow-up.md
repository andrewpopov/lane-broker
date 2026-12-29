---
bump: patch
---
`localLanes` (PKG-775): a pull-queue ticket whose lane was added to the list while it waited now runs here when its queued timeout ends, instead of ending 76. A listed lane's deps, setup and command start only while its lease's supervisor is alive, asked again before each one. A list whose owner or repository is a name no checkout can have (upper case, `*`, `..`) is set aside with the existing warning. An empty list, and a host that does not refuse local runs, behave as before.
