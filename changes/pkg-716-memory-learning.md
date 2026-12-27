---
bump: minor
---
`lane run` reserves memory from what a lane's passing runs peaked at (1.5 x p90 or 1.15 x the highest peak, at least 512 MiB, from 5 runs), up as well as down. A raise is capped at what a runner was proven to hold and what this machine can admit. A run pinned to certain machines and a sim lane are never raised, and a nested run reserves at most its parent's memory. stderr names each change. `rightSize: false` or `rightSizeFromHistory: false` turns it off, along with CPU right-sizing.
