---
kind: reference
summary: The test and sim lane classes and the per-machine reservation caps on sim
---
# Work classes and per-machine caps

## Work classes and per-machine caps (BRAIN-321)

A lane's `class` (`test`, the default, or `sim`) already keeps a sim from passing a waiting test. The optional global
`classes` block adds per-machine RESERVATION caps on the sim class, so a fleet of long sim shards can never take the
cores a test needs:

```json
"classes": {
  "mode": "active",
  "test": { "reserveCores": 4 },
  "sim":  { "capCores": 8, "maxTickets": 8, "capMemoryBytes": 10737418240 }
}
```

- `mode` is `off`, `shadow` or `active`. An absent block is today's behaviour, byte for byte. `shadow` and `active` need
  every number spelled out; unknown keys are refused.
- Caps are counted against BOOKED grants: the claims of the live `class:sim` leases (an elastic lease at its grant) plus the
  candidate's own final grant, never demand estimates or observed CPU. In `active` mode a sim is denied `class-cap` when
  booked sim cores + grant exceed `capCores`, the sim count is at `maxTickets`, booked sim memory + grant exceed
  `capMemoryBytes`, or booked sim cores + grant exceed `cpuBudget - test.reserveCores` (sims never book into the test
  reserve). An elastic sim is lowered to what the caps leave but never below its `minCpuCores`; an immutable claim is
  never shrunk, only denied.
- A `class-cap` denial is skip-free: the sim leaves every selection, so it is never the head, never blocks a test or any
  other ticket, and cannot hold a reservation-owner promotion. At an equal effective score a test is ordered before a sim.
- `shadow` computes the same verdict and writes `classCap=class-cap(shadow):<reason>` on the admission-log line, without
  denying anything.
- **Grant fence.** Only `active` mode with a valid block stamps `classEnforcement: {mode, generation, stateRoot, configHash}`
  on a sim lease, and exports it to the leased child as JSON in `LANE_BROKER_CLASS_ENFORCEMENT`. `generation` is
  `sched-v2@<migratedAt>` of the scheduler fence when the root has one, else `pkg-<version>`. A pool gate that must only
  claim work under live caps checks that (and `lane capabilities --json`'s `classes`) before claiming.
- **`classEnforcement: "required"` (lane key in `.lane-broker.json`).** A ticket from such a lane (the rouge `fleet` lane) is
  granted ONLY when `classes.mode` is `active` and the global config loaded cleanly; otherwise it is denied
  `class-enforcement-unavailable`, skip-free (never the head, never blocks anything), and switching to `off` or `shadow`
  stops new grants for it at the next pass. A sim lane WITHOUT the key keeps today's behaviour in `off`, `shadow` or absent
  mode, so `shadow` stays useful for measuring. The granted lease carries `classEnforcement` for any required ticket.
- **Fail closed.** A `classes` block that fails validation is set aside (the rest of the config still loads) and every sim is
  denied `class-config-invalid` until it is fixed; it never reads as "no caps". Any unreadable or invalid global config (a reload that fails,
  or a fresh supervisor starting on a malformed file) marks the class policy unknown the same way, rather than reading as `off` or
  keeping stale caps, but only on a host where classes were ever configured (a durable `classes-configured` marker in the state
  dir, or a block in the previous config); elsewhere an unreadable config behaves as before. A config file that VANISHES after
  a `classes` block was in force keeps the fence until a valid file returns. An inaccessible config (EACCES, an unsearchable
  parent directory) is no longer read as "no file, use defaults": a running supervisor keeps its PREVIOUS settings (an
  intentional difference from 0.28.x, which silently reset them), `lane status` reports `config: global config unreadable`, an
  orphaned-remote `lane cancel` keeps the attempt and exits 1 (it cannot reach the runner), and a runner's `remote-probe` answers
  with `configError` and `paused` so submitters skip it ("runner config unreadable"). `lane status` and
  `lane capabilities --json` show `valid: false`.
- `lane status` prints `classes (<mode>): sim booked/cap cores, tickets, memory; test booked/budget` in `shadow` and `active`.
