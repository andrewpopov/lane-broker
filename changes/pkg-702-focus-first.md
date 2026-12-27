---
bump: minor
---
A pull runner now claims a waiting test of a focus repo before other repos' tests, and holds its cores free for one that does not fit yet; priority 9 still goes first and reserves at once too. New `--priority urgent` (queue priority 9). The list is empty until an admin sets it with `ld_set_focus`. Needs queue migration 021.
