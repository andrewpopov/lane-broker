---
bump: minor
---
Queued tickets report `unplaceable: cpu` when their minimum CPU need exceeds every eligible runner's stored budget. CPU-aware placement detail includes each eligible runner's budget.
The submit-time refusal (`src/queue-client.js`, `src/run-tags.js`) still calls the 5-argument detail function; wiring CPU into it is a later step.
