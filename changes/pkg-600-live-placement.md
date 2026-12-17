---
bump: patch
---
`ld_placeable` counts only runners that polled within the 120 s online window, so pull work is never placed on a runner that stopped polling; the run is refused when none is live.
