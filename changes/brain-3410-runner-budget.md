---
bump: patch
---
The queue stores each runner's cpu and memory budget when it claims (migration 017), and `ld_claimable_count` reports how many queued tickets fit that budget, so placement and idle-stop can see it.
