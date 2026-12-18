---
kind: reference
summary: "Running a command with the whole host to itself: the exclusive flag and what it guarantees"
---
# Exclusive lanes

### Exclusive lanes (BRAIN-403 v1)

`lane run --exclusive`, or `"exclusive": true` on a lane in `.lane-broker.json`, runs the command with the
whole host to itself. v1 is deliberately stateless and hookless: there is no hold file and nothing to wedge, and
the only durable facts are the ticket's `exclusive` flag and the full-budget lease it is admitted with.

**Exclusive is a maintenance class (BRAIN-695), not a way to run tests or release candidates.** Nothing should hold the machine
indefinitely, so an exclusive run names why (`--exclusive-purpose upgrade|calibration`, or `exclusivePurpose` on the lane) and carries a hard
deadline (`--exclusive-deadline <dur>`, or `exclusiveDeadlineMs` on the lane: an integer from 60000 to 7200000 ms; the CLI also takes `30s`, `20m`,
`2h`). Setting either without `exclusive` exits `64`. The deadline starts when the command is spawned, is carried on the ticket (it survives
`--detach`), and a nested same-lane run lives inside the parent's lease, so it is covered by the parent's deadline and never starts a second timer.
On expiry the supervisor ends the whole workload through the same process-group, descendant and CPU-scope cleanup as `lane cancel`, releases the
lease, and publishes exit `124` with `exclusive deadline <d> expired` (the history row carries `exclusiveDeadlineExpired: true`), even if the command
trapped TERM and exited `0`. A `lane cancel` that lands before expiry keeps exit `130`. An exclusive run without BOTH a purpose and a deadline
(config or CLI) is refused with exit `64`, naming the missing key(s) (0.65.0).

A non-exclusive lane whose `weight` exceeds the global `maxLaneWeight` (integer, default 4, the same on every host) is refused
with exit 64 at every submission, a runner's intake included (BRAIN-452: book the real size with `cpuCores`/`memoryBytes`),
so a submission valid on one host is valid on all of them. A ticket queued earlier by an older config is admitted clamped to
`min(maxLaneWeight, floor(capacity / 2))` (logged as `event=weight-clamped`), and `lane status`'s `queue stalled` line names the
oversized weight when it is why the head does not fit.

Semantics:

- **While it is the head of the queue, nothing else is admitted.** The queue's effective head (after priority
  ordering and reservation promotion) being exclusive denies every other ticket with `exclusive-head` before any
  selector runs, so no backfill of any kind (conflict skip, capacity skip, resource backfill, conflict-safe or
  sim-safe backfill) gets past it. The running lanes finish and are never killed; the exclusive head reports
  `exclusive-draining` until the last one leaves. A non-holder still gets its own queue-timeout and withdrawal
  result: those checks run before the gate.
- **It starts only as the effective head**, never as a skip or backfill candidate.
- **It claims the whole admission budget.** Once admitted, its lease carries `exclusive: true`,
  `weight` = the effective weight capacity and `resources` = the whole CPU budget and memory budget (the
  declared claim is kept as `declaredResources`). Every ordinary candidate is then denied `exclusive-held` by an
  explicit check, independent of the capacity arithmetic (a `1e-20` weight cannot slip in beside it), and
  `couldAdmitNow` refuses too. It skips the load gate, the CPU projection, `externalBusy`, the idle-overshoot
  rule and class caps. A critical memory reading still denies it: there is no acquire hook to clear one.
- **Priority is `high` by default.** `--priority` > `LANE_BROKER_PRIORITY` > the lane's `priority` > `high` (instead of
  `medium`). The per-repo high cap can still demote it. An exclusive earns **no age credit**, so aging never promotes
  one past a higher-priority arrival.
- **Local only.** An exclusive is never dispatched or rebound to a runner. A runner (`lane remote-exec`) ignores a
  lane-config `exclusive` in an incoming snapshot, with a note on stderr, so a snapshot can never hold a runner.
- **No nesting.** An `--exclusive` run under an inherited lease of any other lane exits `64` before enqueue (it
  would wait on its own parent forever). A same-key nested run is reentrant as it is today.
- **`exclusive` is a boolean on the lane** and is not inherited through an `undeclaredLanes.as` template.
- `lane status` shows `HOLD (exclusive) <id> (<key>) waiting for N running lane(s)` while it drains, `[exclusive]` on
  its QUEUE line and `[exclusive <purpose>, deadline in <t>]` on its RUNNING entry once admitted; `--json` adds `exclusiveHold`, `exclusive: true`,
  `exclusivePurpose` and `exclusiveDeadlineRemainingMs`. The
  history row carries `exclusive: true`. `exclusive/1` is in the capability list.

Hooks are **not supported yet**. `exclusiveHooks` (or `acquire` / `release`) in the host config is refused at `lane run`
submission (exit `64`: "not supported yet (BRAIN-403 follow-up)"), and the same keys in a repo config are refused
through the ordinary config exit-`64` path. Acquire/release hooks and their crash-safe lifecycle are a follow-up.

Documented limits, not bugs:

- **Not a durable latch.** The head is recomputed each decision. A NEWER ticket cannot displace a queued high
  exclusive (equal score, and the older sequence wins), but an OLDER queued medium or low that has waited past the starvation horizon (3 x `priorityAgeMaxMs`), or a
  BRAIN-346 reservation owner, can still go first.
- **Starvation.** An explicitly `low` exclusive, or one demoted by the high cap, can starve behind sustained
  higher-priority arrivals.
- **Mixed versions.** During an upgrade, supervisors still running older code do not see the gate; it holds only for
  tickets admitted by code at or after this release.
- **A capacity raise mid-run** leaves room beside the full-budget lease for the capacity arithmetic, but the explicit
  held-exclusive check still refuses everything else; raising the capacity is an operator action either way.
- `drainMs` (time from becoming head to admission) is not recorded in v1.
