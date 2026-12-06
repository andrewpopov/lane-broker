---
bump: minor
---
The lane agent evaluates requirement strings at claim time (BRAIN-2073 slice 1, BRAIN-2074): `tool:<exe>[>=version]`, `os:`, `arch:`, `browser:`, `repo-read:[<owner>/]<repo>` beside bare executable names (unchanged). Probes are async with fixed argv, timeouts that kill the probe's process group, output caps, a TTL and negative cache keyed by resolved executable, and a per-cycle probe budget with rotation; the satisfied list goes to the queue as before (`p_has_tools`). The local fallback checks the same grammar.
