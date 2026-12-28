---
bump: minor
---
A run that fails after the kernel killed one of its processes for memory now records `reason: "memory-killed"` and `memoryPeakBytes`, locally and through every remote hop, and keeps its exit code. The proof is the scope's `memory.events` `oom_kill` count; macOS has no detection.
