---
bump: minor
---
The machine that runs a test now reserves its memory from that lane's own measured cgroup peaks there (1.15 x the highest of its last 50 passing runs in 14 days, at least 512 MiB, from 5 runs), lower or, where nobody else here has asked for the room, higher than declared. Placement and admission still use the declared memory. The event `memory-learned` shows declared, learned and granted; `rightSizeFromHistory: false` turns it off.
