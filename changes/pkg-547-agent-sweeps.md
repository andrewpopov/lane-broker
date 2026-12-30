---
bump: patch
---
The pull agent runs `lane gc` for its own root in a child process 60 s after it starts and then hourly, so a quiet runner clears finished runs by itself. `lane gc` without `--max` now sweeps one list of ticket folders in short batches and waits for each removal, so read-only trees go too. A marker stops holding a past-retention ticket killed by a restart, and a tmp dir that cannot be moved, or whose owner cannot be checked, keeps its ticket whole until a later sweep.
