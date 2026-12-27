---
kind: reference
summary: No-progress, silence, spawn and run deadlines, the pull-lane guard, and group and descendant reaping
---
# Watchdogs and reaping

### No-progress watchdog

A run that hangs holds its slot indefinitely (a vitest pool that stopped mid-run once sat silent for 100 minutes and
blocked a push). Every supervisor heartbeat observes the lease's tree, and an interval is **idle** when the command wrote
no output (stdout + stderr), no process joined or left the tree, and the tree's CPU delta stayed under 0.05 CPU-seconds
per minute (scaled to the interval). CPU is the per-process cumulative-time delta by identity (on Linux including reaped
children's `cutime`/`cstime`), not `ps` pcpu, a lifetime average that stays high long after a process goes idle. Anything
else is progress and restarts the streak, and so is anything the supervisor could not observe (a failed descendant scan,
an unreadable process table, a member with no row); the first observation only sets the baseline. Timing is monotonic.

**The stall is always recorded; the kill is opt-in.** The idle streak is stamped on the lease as `noProgressSinceMs`
(`lane status` shows `no-progress=<t>` from a minute on, `--json` carries the field), and the history row records the
longest streak as `maxNoProgressMs`, for every lane, so monitoring can alert on a stall without anything being killed.
The kill is off by default (global `noProgressTimeoutMs: 0`) because legitimate work can look idle to a process-tree
observer: slow network I/O, a daemon-backed `docker` build whose CPU lives outside the tree, output buffered until the end,
work written only to other files. Opt a lane in by setting `noProgressTimeoutMs` in `.lane-broker.json`; the right lanes
are test or verify lanes whose output streams (a vitest/jest run, a `verify` script), with a timeout well above their
longest legitimate quiet stretch. Do not opt in a lane that builds images, downloads, or buffers its output.

| Setting | Where | Default | Meaning |
|---|---|---|---|
| `noProgressTimeoutMs` | global `config.json` | `0` | Consecutive idle time that triggers the kill; `0` never kills (the stall is still recorded). |
| `noProgressTimeoutMs` | a lane in `.lane-broker.json` | the global value | Per-lane value (an undeclared lane inherits its `as` template's); `0` disables for the lane. |

On trigger the tree is reaped as for a cancel (TERM, grace, KILL, descendants) through the one reap a cancel or leader
exit also uses (a cancel arriving mid-reap starts no second one and its `exit: 130` result wins). The result and history
row carry `exit: 124`, `reason: "no-progress"` and `noProgressTimeoutMs`, and the admission log gets
`lane-broker-reap id=<id> descendants-reaped=<n> reason=no-progress`. The submitter sees `lane run: no progress for 15m
(no output, no CPU) — killed` (also appended to the lease log). A remote run uses the **submitter's** resolved timeout
(its lane, else its global value), sent to the runner in the dispatch header, so a runner's own config never changes it;
the runner relays the reason and window back, and the submitter's history row is `executor: "remote"`, exit 124,
`reason: "no-progress"`.

#### Silence watchdog

The no-progress watchdog needs output, tree membership **and** CPU all idle, so a wedged process that still spins CPU
(a rouge e2e run sat silent for 3.5 h while Chrome burned 24221 CPU-seconds) never trips it. The silence watchdog is the
opt-in complement: a run that has written **no output** (stdout + stderr) for `silenceTimeoutMs` is killed whatever its
CPU does. It reuses the same machinery: the output stamp behind `lastOutputAt` (measured on the monotonic clock; a run
that never writes counts from its start), the single reap, and the same `exit: 124`. If both fire, the first one wins and
nothing reaps twice; a cancel arriving mid-reap still wins with `130`.

| Setting | Where | Default | Meaning |
|---|---|---|---|
| `silenceTimeoutMs` | global `config.json` | `0` | Time without any output that triggers the kill; `0` never kills. |
| `silenceTimeoutMs` | a lane in `.lane-broker.json` | the global value | Per-lane value (an undeclared lane inherits its `as` template's); `0` disables for the lane. |

The result and history row carry `exit: 124`, `reason: "silence"` and `silenceTimeoutMs`; the admission log gets
`lane-broker-reap id=<id> descendants-reaped=<n> reason=silence`; the submitter sees `lane run: no output for 20m —
killed (silence watchdog)` (also appended to the lease log). A remote run uses the submitter's resolved value, sent in
the dispatch header (`silenceTimeoutMs`), and the runner relays the reason and window back.

Do not opt in a lane that builds images, downloads, or buffers its output until the end: silence is legitimate there and
the watchdog cannot tell. Pick `noProgressTimeoutMs` for a hang that goes idle (no output, no CPU); pick
`silenceTimeoutMs` for a streaming lane (e2e, verify) that can hang while still burning CPU, with a window well above its
longest legitimate quiet stretch. A lane may set both.

#### Spawn deadline

A pull-lane lease is admitted before its command is spawned. A supervisor that hangs or is stopped in between (the CPU-scope spawn, a dispatch-only config reload, a blocked or `SIGSTOP`ped supervisor process) holds its lease with no `childPgid` and a live PID, so neither the silence window (which starts at spawn) nor the supervisor's own watchdog reaps it, and its capacity stays held until the 6 h run limit. The agent's guard kills such a run once its lease's `admittedAt` is older than `spawnDeadlineMs` and `childPgid` is still unset; once the command is spawned the deadline never fires. Dependency install and `remoteSetup` run inside the spawned pipeline, after `childPgid`, so a slow setup is never cut by it.

| Setting | Where | Default | Meaning |
|---|---|---|---|
| `spawnDeadlineMs` | global `config.json` (the runner's broker config) | `300000` (5 min) | Time from admission to spawn that triggers the kill; `0` disables. A non-negative integer. |

No command process group was recorded within the window, so this is an infra outcome, not a command failure: the agent finishes the ticket as `unfinished` with `reason: "spawn-deadline"` and `spawnDeadlineMs`, and the submitter's `lane run` settles it as lost, exit `75` with `reason: "spawn-deadline"` (never exit `124`, which train would read as a red test). The runner's lane log, which the submitter receives with the lost result, ends with `lane run: command not spawned 5m after admission — killed (spawn deadline)`. The stop is the guard's usual one: graceful cancel, then SIGKILL of the supervisor and a reap of the lease, which releases the lease and its capacity. A cancel the queue recorded first still wins.

#### Run deadline

Every run has a wall-clock limit: 1 hour, and at most 2 hours for a lane named as intentionally slow. The supervisor that executes the command (this host for a local run, the runner's for push and pull) starts the clock when it spawns the command, so time queued does not count; a submitter waiting on a remote run starts none. An exclusive run is ended by its own `exclusiveDeadlineMs` instead.

| Setting | Where | Default | Meaning |
|---|---|---|---|
| `deadlineMs` | global `config.json` | `3600000` (1 h) | The deadline of a run that nothing else names one for. An integer from `60000` to `7200000` (2 h); anything else, `0` and `null` included, fails the config load. |
| `laneDeadlines` | global `config.json` | `{}` | The host's named list of slow lanes: `{ "<owner>/<repo>/<lane>": <ms> }`, same range. The repo name is the one derived from `remote.origin.url`, lowercase (`adhoc` without one). Read on the submitting host. |
| `deadlineMs` | a lane in `.lane-broker.json` | absent: the global value | Per-lane value in the same range (an undeclared lane inherits its `as` template's). An explicit `null` or `0` is refused: a lane cannot turn the deadline off, it can only omit the key. |
| `deadlineEnforcement` | global `config.json` | `enforce` | `enforce` kills; `audit` never does. Read only on the host that executes the run and never sent to a runner. |
| `--deadline <dur>` | `lane run` | none | See the flags table; refused (exit `64`) inside an inherited lease. |

The effective deadline is the first of `laneDeadlines`, the lane's `deadlineMs`, the global `deadlineMs`. `--deadline` may only shorten it; a longer value changes nothing. The ticket records it as `deadlineMs` with `deadlineSource` (`cli`, `host-lane`, `lane` or `global`), and both travel in the dispatch header. A runner uses the header's values; a header without them (an older submitter) takes the runner's global `deadlineMs`, never its lane or `laneDeadlines` values. An older runner ignores the fields and enforces nothing.

At the limit the process tree is stopped the way the silence watchdog stops it. The run settles `exit: 124`, `reason: "deadline_exceeded"` with `deadlineMs`, `deadlineSource`, `stopProven` (as for a watchdog kill) and `lastOutput`: the last non-empty output line, ANSI stripped, at most 300 characters, absent if there was none. The log gets `lane run: still running after 1h — killed (run deadline); last output: <line>`. A cancel recorded first still wins. The result, the queue's result record and the run-history row carry these fields; count deadline kills by the history row's `reason`, split by `deadlineSource`.

The agent's wall-clock kill (`maxRunMs`, below) settles as `exit: 124`, `reason: "run-limit"` with `runLimitMs`, and that reason now survives every hop, push and pull: the runner's result, the submitter's result, adoption by `lane reconcile` and the history row all carry it, so `lane result --json` shows `reason: "run-limit"` instead of a bare exit 124. The shared relay is `relayedSettlement` in `src/reasons.js`, which forwards `reason` with its window (`noProgressTimeoutMs`, `silenceTimeoutMs`, `runLimitMs` or `deadlineMs`) plus `deadlineSource`, `lastOutput`, `deadline`, `guard` and `stopProven`.

#### Pull-lane guard in the agent

A pull lane runs under a runner-side supervisor whose watchdog uses the submitter's header values, `0` by default, and a hung
supervisor never runs it. So `lane agent` carries its own guard (`src/agent/run-guard.js`), on a timer of its own (every 15 s,
`guardMs`) that does not wait on the heartbeat, so a lost queue connection never stops local enforcement. It reuses
`NoProgressWatchdog`: the output is growth of the lane's log, and the process tree is the one the supervisor's watchdog samples,
the command leader plus every descendant or `LANE_BROKER_LEASE`-marked process recorded by identity (a worker that daemonised
and reparented to PID 1 stays in; the supervisor and broker housekeeping are not). CPU comes from one `readProcCpuRows` scan
per tick (`ps` on macOS) shared by all running lanes, and is not taken at all when no lane has a no-progress window.
The silence window counts from the first tick that sees the command spawned (the runner's lease names its process group), not
from the agent recording the run: a runner slow to start the supervisor, or holding the lane in its own queue, never spends the window.

| Setting | Where | Default | Meaning |
|---|---|---|---|
| `noProgressTimeoutMs`, `silenceTimeoutMs` | the runner's global broker `config.json` | `0` | Used only when the dispatch header carries no value. An explicit `0` in the header is the lane's own "off" and is kept. `0` never kills. |
| `deadlineMs`, `deadlineEnforcement` | the header's `deadlineMs`, else the runner's global one | `3600000`, `enforce` | The backstop for a hung supervisor: under `enforce`, a command still running its deadline plus 10 minutes after admission is killed with reason `run-limit`. The effective wall clock is the earlier of this and `maxRunMs`. |
| `maxRunMs` | agent `config.json` | `21600000` (6 h) | Wall-clock backstop on a run, whatever its CPU and output do. It is not the stuck-run kill: silence is (a lane's `silenceTimeoutMs` resets on any log growth), so a run that stops writing dies at its silence window, and this limit only catches a run that keeps producing output forever. A long but live run (a full test suite printing results) is not cut off at a fixed 2 h. Anchored on `runningSince`, which is persisted when the run starts, on spawn recovery, and at the first guard observation of an older record, so an agent restart never resets it. |

A kill appends the usual message to the lane log (`lane run: no progress for ...`, `... no output for ...`, or `lane run: still
running after 6h — killed (run limit)`) and records `guardKill` (with `guardKillAt`, stamped at first sight on an older record). The
agent then cancels through the same path as `ld_cancel`, retrying. If the run is still alive `guardEscalateMs` (60 s) later (a
stopped or wedged supervisor, which `lane cancel` will not take over), it escalates under one rule: **no destructive signal and no
stop proof without positive evidence; unknown means unproven.**

- The supervisor is SIGKILLed only when the lease and its `remote-id` are readable and the supervisor's recorded start time equals
  the one `ps` reads now (`isVerifiedProcess`). A missing start time, a failed probe or a mismatch (a reused pid) sends nothing.
  A missing or unreadable lease or `remote-id` is never proof: read errors surface, and killing the publisher alone never proves a stop.
- `lane cancel`'s orphaned-lease takeover then reaps the rest, and it signals the numeric process group only while a live member
  proves the group is still this lease's: one carrying the lease marker, a recorded descendant identity, or the lease's `leader`
  identity (the command leader's pid and start token, which the supervisor writes into the lease; it counts as positive evidence only
  while a live row matches both and sits in the lease's group). Ownership is re-verified immediately before every group signal, SIGTERM
  and the post-grace SIGKILL alike, so a group whose pgid was reused meanwhile is never signalled. The `leader` identity is checked first by one cheap single-pid read (same pid, same start token, same group), so ownership does not depend on a whole-host process-table read that can time out on a loaded machine; only without it does the check fall back to the table (marker or recorded identity). This applies to every orphaned
  `lane cancel`, not only the agent's. A live group nobody can vouch for is left alone and counts as unproven. On macOS the environment
  of SIP-protected binaries (e.g. `/bin/sleep`) is hidden, so such a member is vouched for only by a recorded identity, in particular
  the lease's `leader` when it has no descendants. The supervisor writes `leader` in the very same lease write that first names the command's group
  (`childPgid`), read from the spawned pid with a single-pid read, so a supervisor killed the instant the lease appears still leaves an
  orphan whose leader is provably the lease's; the descendant snapshot follows after the first full scan.
- The whole escalation is bounded by `guardStopMs` (30 s; the takeover gets it as its deadline). A deadline, an error or a member that
  never dies (uninterruptible I/O) persists `guardStop.unproven`; the escalation retries every `guardEscalateMs`.
- An unproven stop stops heartbeating on both paths: RUNNING checks it (and an escalation in flight) before it heartbeats, and the
  upload's background heartbeat skips it too. A heartbeat already submitted or retrying is dropped as well: its `live()` also checks the
  unproven flag and an escalation in flight, and because the heartbeat declares `dropWhenNotLive` the client asks it before every retry. So the queue's lease expiry settles the ticket (`ld_reap`: 120 s lease TTL, lost 30 min after the last heartbeat as the reap timer calls it).
- The stop is proven only when the supervisor, the command group and every recorded or marked member are positively gone. A proven
  stop finishes the ticket `completed` with `exit: 124`, `stopProven`, `guard: "<reason>"` and `reason` `no-progress`, `silence` or
  `run-limit` (with the window), so the merge train sees a red verdict.
  A run the supervisor's own silence or no-progress watchdog killed carries the same `stopProven` when the leader was alive at the kill
  and the reap confirmed everything gone, so the pull agent's record settles `DONE` instead of waiting in `KILLING` (a drain waits on it).

`ld_finish` settles the race with a user cancel: a guard result finished for a ticket whose `cancel_requested` is set is recorded
`cancelled`. `run-limit` is not yet relayed into the history row's `reason`.

Scans are shared: each tick takes one host process table (with every sampled lane's markers, `readProcessTable(leaseIds)`) and one CPU
read, however many lanes run. On macOS that is two whole-host `ps` calls plus `ps -E` for the markers per tick, constant in the lane count.

**Hung and silent runs (BRAIN-532, warning only; nothing is ever cancelled).** The supervisor stamps `lastOutputAt` from the
bytes the command writes (immune to the log writer's discard mode) and keeps CPU-idle anchors from per-interval cores
(cumulative CPU deltas; a gap of more than 2x `sampleMs`, an unreadable tree or a process joining or leaving the tree
resets them). `lane status` shows `[HUNG? silent <t>, cpu <x> — lane cancel <id>]` when a run has been silent and under
`hungCpuCores` for `hungAfterMs`, `[SILENT <t>, cpu <x>]` when only silent (a hang that still spins CPU), and `idle <t>`
once CPU-idle (under `idleCreditBelowFraction` x its grant) for `idleCreditAfterMs`. `--json` carries `silentMs`, `silent`, `hung`,
`idleMs`, `idle` and `cpu` per running lease.

| Setting | Default | Meaning |
|---|---|---|
| `hungAfterMs` | `1800000` | Silence (and, for `HUNG?`, CPU-idle) this long raises the flag. |
| `hungCpuCores` | `0.05` | CPU line under which a silent run counts as hung. |
| `idleCreditBelowFraction` | `0.1` | Fraction of the grant under which an interval is CPU-idle. |
| `idleCreditAfterMs` | `600000` | How long a lease must stay CPU-idle before it is noted `idle` and counts toward the credit. |
| `idleCreditMode` | `shadow` | `off` computes and shows nothing; `shadow` reports and logs the credit without changing any decision. `active` is rejected ("not implemented until BRAIN-532 step 3"). |

**Idle credit, shadow (BRAIN-532 step 2).** A held lease that stays CPU-idle keeps its reserved cores, so the queue head waits
behind cores nobody uses. In `shadow` mode the broker computes the credit admission *would* grant and records it; it never
changes an admission decision (step 3 will apply it). A lease is credited once its interval CPU has stayed under
`idleCreditBelowFraction` x its grant for `idleCreditAfterMs`; its credit is what admission charges it (never above its grant)
minus the larger of what it uses and its elastic floor (`minCpuCores`). One busy interval revokes it at the next sample (no
hysteresis). The total is capped at host cores minus the CPU budget, so a credited booking can never exceed the machine.
CPU only: memory is never credited.

`lane status` prints `idle credit (shadow): 6.80 cores from 1 lease(s); head would admit: yes|no`, where `yes` means the
queue head is denied by the CPU projection (as of the last valid host sample) and would fit with the credit. `--json` carries
`idleCredit: { mode, total, perLease: [{ ticketId, credit }], headWouldAdmit }`. The admission log
(`admission-decisions.log`) gets one `lane-broker-head-block event=idle-credit-shadow ticket=<id> shadowWouldAdmit=true|false
creditTotal=<cores> waitedMs=<ms>` line per transition for the head, and `event=idle-credit-shadow-admit ... earlierMs=<ms>`
when that ticket really starts after a would-admit: the time the credit would have saved. Count the latter to measure the payoff.

A held lease with no fresh CPU reading is charged its cold estimate capped at its own grant; the history raise applies only to a new claim.

### Group reap on leader exit (ROG-2181 T1b)

When a lease's leader process (the command `lane run` spawned) exits on its own, the supervisor checks whether
anything is still alive in its process group. If so it TERMs the group, waits the cancel grace period, KILLs and
verifies the group is gone, and only then writes the result and releases the lease, so a surviving descendant never
runs unleased. The result and the history row carry `reason: "leader-exited-group-reaped"`. A run whose group is
already empty at exit is unchanged. Advertised as `group-reap/1`.

### Descendant reap

A command can start processes in their own session or process group (Playwright's `webServer` through turbo/pnpm
does), which a group kill never reaches. While a lease runs, each heartbeat reads the process table once and records
every member of the lease's tree, with a start token, on the lease (`descendants`). A process is a member when it
descends from the leader or from a recorded member (ppid walk), or when its environment carries
`LANE_BROKER_LEASE=<lease id>` or `LANE_BROKER_REAP_TAG=<lease id>`, which the leader's descendants inherit even after
being reparented to init. The reap tag only marks membership, so it survives a suite that deletes `LANE_BROKER_LEASE`
to stay out of the reentrancy path (BRAIN-1197: lane-broker's own tests do, and `pg_ctl` detaches the test Postgres;
both were needed to strand it) (read from
`/proc/<pid>/environ` on Linux; on macOS a second `ps -E` listing with each pid's plain command stripped as a
prefix, so an argument that merely spells the marker never matches). macOS hides the environment of SIP-protected
binaries, so one of those, detached by a short-lived leader and reparented before any scan saw it, cannot be found;
the ppid walk covers it only if a scan observed it first. `lane cancel` and a leader exit TERM the group plus every live member, rescanning each
iteration so a replacement spawned in a TERM handler is caught, wait the cancel grace period, KILL what remains for
up to 3 s more, and log `descendants-reaped=<n>` to the admission log. A member whose pid now has a different start
token is never signalled, and neither are the supervisor, its parent or processes outside the lease. If the table
cannot be read, or members survive the KILL, the log also carries `descendants-reap-incomplete survivors=<pids>` and
the lease is still released. A lease whose supervisor and group are gone but whose members are alive stays ORPHANED and heals itself on
the admission polls: TERM on the first pass, KILL after the grace period, release once none are alive (or 30 s after
the KILL, or 60 s after the TERM if the table is unreadable, with the incomplete-reap line); `lane cancel` does the same synchronously. The residual window between validating a pid and signalling it is accepted: Node has
no pidfd signalling, and macOS pids climb to 99999 before wrapping. Likewise, on macOS a process whose argv changes between the
two `ps` reads, keeping its old command as a prefix and appending this lease's exact random id, would be misread as a member.
