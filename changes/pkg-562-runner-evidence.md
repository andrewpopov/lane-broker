---
bump: patch
---
A runner now reports `groupReaped` and `infraError` (a spawn error, or a refusal before the command started) with a result. A row from a protocol 1 pull run that did run its command records `remotePhase: command`, so known-red refusal now works for optionless pull lanes. A remote row records `treeClean` only when its runner said `infraError: false`, so upgrade runners to get it.
