---
bump: minor
---
`lane hold set|clear|list` keeps memory or processors free on a machine in `holds.json`, with an owner, a reason and an end for every hold. A hold only adds protection, lifts at its end unless `--keep`, and is applied after the overlays (PKG-746).
