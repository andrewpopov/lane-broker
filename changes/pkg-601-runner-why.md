---
bump: minor
---
`lane runner why [--json]` says why a pull runner takes no more: its CPU and memory limit, what set it (a config file and key, the machine's own CPU cap, or the grant), when it ends, and what blocks the next claim (no free CPU, memory or weight, load pacing, a queue reservation, a drain, a block in the queue). The agent publishes the limit in `status.json` and as `lane_agent_cpu_limit_cores{reason}`.
