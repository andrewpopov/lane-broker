---
bump: patch
---
The queue keeps room for a big waiting test only while that room can come free soon, so one long small test no longer keeps a runner idle; after 6 hours of waiting the room is kept whatever runs, and `reserve_run_s = 0` (migration 024) gives the old rule back.
