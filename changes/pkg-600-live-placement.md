---
bump: patch
---
`ld_placeable` counts only runners that polled within the 120 s online window, so pull work is never placed on a runner that stopped polling; when runners are registered but quiet the run waits up to 30 s for one to return, then is refused. A requeued ticket no longer shows its previous runner in `lane status`.
