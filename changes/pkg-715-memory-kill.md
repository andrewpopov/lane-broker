---
bump: minor
---
A run that fails after the kernel killed one of its processes for memory now records `reason: "memory-killed"` and `memoryPeakBytes`, locally and through every remote hop, and keeps its exit code. The proof is the scope's `memory.events` `oom_kill` count; macOS has no detection.
A measured scope now sets `OOMPolicy=continue`, so systemd no longer ends the whole run when one helper is killed: the run's own command decides. A pass stays a pass, and a command that waits forever for the dead helper now ends at its enforced deadline or a watchdog instead of at once; with neither, it keeps waiting.
