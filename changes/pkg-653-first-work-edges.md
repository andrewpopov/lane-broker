---
bump: patch
---
A `firstWork` hold now replays a claim request left pending by a crash, so the claimed ticket is released instead of waiting out its lease. On clock-change days a hold covers a repeated window start from its first reading and a repeated end to its second, and a window inside the skipped hour holds nothing.
