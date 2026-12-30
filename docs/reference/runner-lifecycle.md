---
kind: reference
summary: Runners scheduled off, and taking a runner out of rotation
---
# Runner lifecycle

### Runners that are scheduled to be off

A runner that is powered down on a timetable (a workstation shut down every night) takes an optional `schedule` in the client's
`runners[]`:

```json
{ "name": "skybox", "ssh": "skybox-runner",
  "schedule": { "timezone": "America/Los_Angeles",
                "available": [ { "days": ["mon", "tue", "wed", "thu", "fri", "sat", "sun"], "from": "06:00", "to": "22:30" } ] } }
```

- `timezone` is an IANA name (DST is followed by the wall clock, via `Intl`). `available` is a non-empty list of windows; `days`
  are `mon`..`sun`, `from`/`to` are 24-hour `HH:MM`. A window whose `to` is not after its `from` crosses midnight and belongs to
  the day it starts on (`fri` `20:00`-`04:00` runs until Saturday 04:00). `from` equal to `to` is refused.
- No `schedule` means always available, exactly as before. A bad timezone, time, day, or an empty list refuses the config by name.
- Outside every window the runner is skipped **before it is probed**: no ssh, no 3 s timeout, and the reason `outside schedule`
  shows in the skipped list (the fallback line, `lane status`). This applies to every placement: first dispatch, rebind of a
  locally queued ticket, and rebalance.
- Cutoff-aware placement: when the lane has history, its p90 wall time (the figure `lane estimates` prints for `repo:lane`) is
  the expected run time, and a runner whose window closes before `now + expected` is skipped with a reason naming the closing
  time. A lane with no usable history is placed normally.

- A ticket still **queued** on a runner when its window closes, or when the runner is marked `"offline": true`, is moved like a
  drained runner's (BRAIN-1058): the next rebalance tick withdraws it and sends it to an available runner, under the drain move
  policy below (no minimum-queued wait, cooldown or max-moves count, never back to a runner it left). The schedule is re-read
  from the config on every tick. The move carries `reason: 'runner-unavailable'` and `drainReason` `outside its schedule` or
  `marked offline`; the result says `rebalanceReason: "<A> unavailable (<reason>)"`. The ticket's accrued priority wait goes with
  it. With no available destination it stays queued where it is; `remoteRefusedMaxQueuedMs: 0` still means it is never refused.
  An unreachable source cannot prove the ticket never started, so it is not moved this way.

Not covered: work already running when a window closes is left to the existing orphan handling (BRAIN-515); nothing requeues it.

### Taking a runner out of rotation

```
lane drain "reason" --expires 4h          # on the runner: stop sending it remote work until then
lane drain "reason" --expires 4h --keep   # the same, but it stays in force after its end until lane undrain
lane undrain                              # put it back
```

Run these on the runner itself (the machine whose `lane remote-exec` receives the work). A drain needs a reason with some text
in it and an end (`--expires`, an ISO time or a duration such as `30m`, `4h`); without either it exits `2` and writes nothing
(PKG-747). The end may be at most the `longest` length of kind `machine` in the hold settings (`$HOLD_SETTINGS`, default
agent_brain `global/fleet/holds.json`; `7d` in BRAIN-5865), for every owner; with no settings file the drain is set and says that no
longest length was checked. A drain with an end lifts by itself then. One with `--keep` does not: it keeps its end in its own
marker and `lane hold list` shows it `overdue` once the end has passed, so somebody lifts or renews it. `lane drain --shutdown`
needs neither (below). `lane drain` writes
`remote-drain.json` under the runner's state root, so it survives restarts and reboots; `lane status` shows `drain: draining
(<reason>) since <time>` with how much is still running and queued there, and `lane undrain` removes it. Re-draining keeps the
original `since` and replaces the reason. A marker that cannot be read counts as draining (`drain marker unreadable`), and
`lane undrain` still removes it. Pause and drain are independent: `lane resume` does not undrain, `lane undrain` does not
resume, and each prints a hint when the other is still set.

Owned and expiring drains (`--owner`, `--reason`, `--expires`) are in [Config overlays and bosun](config-overlays-and-bosun.md#config-overlays-and-bosun); this section describes the ownerless drain, which is owner `human`.

**What drain does.** The runner's probe reports `remoteDrain` (and sets `draining` and `paused`, so a submitter older than 0.33
skips it too), so no submitter sends it new remote work. Submitters that hold a ticket queued on it move that ticket away
(below).

**What drain does not do.** It does not refuse anything already on the runner or arriving locally: leases keep running, queued
local and remote tickets are still admitted there, `lane run` on the runner itself works, and a `remote-exec` that was already
on its way when the drain started is accepted, then moved on the next tick. A queued remote ticket moves away only when an
eligible destination exists; otherwise it stays queued on the drained runner and runs there. Drain never itself triggers a
local fallback or a failure: the existing remote queue timeout, cancellation, transport and admission rules still apply to
the ticket exactly as without a drain.

**Move policy for a drain move.**
- It skips `remoteRebalanceMinQueuedMs`: the next watcher tick (`remoteRebalanceIntervalMs`) moves a ticket queued on a drained
  runner, however briefly it has waited. `remoteRebalanceMinQueuedMs: 0` still disables **every** move, drain moves included.
- It skips `remoteRebalanceCooldownMs` and `remoteRebalanceMaxMoves`, and does not count toward the cap: only
  `queued-too-long` moves do. Every move still sets the time the cooldown is measured from.
- It never returns to a runner the ticket already left, so a ticket moves at most once per other runner.
- The destination must be idle with a measured free-CPU figure, must not set `"rebalanceTarget": false`, and (unlike a
  queued-too-long move) must itself advertise `remote-withdraw/1`.
- The attempt's `moves` record carries `reason: 'runner-draining'` and `drainReason`; the result carries
  `rebalanceReason: "<A> draining (<reason>)"`, and stderr says `lane: remote-rebalance: <id>: A -> B (A draining: <reason>; B X cores free)`.

**Limitation.** Moves are made only while the submitter still holds the exec ssh session open. A ticket whose session has
already dropped (the submitter is polling `remote-result`) waits on the drained runner and runs there. A submitter older than
0.33 does not move queued tickets early: it skips the drained runner for new work but waits the usual minimum before moving
anything queued.

**Before a host shutdown: `lane drain --shutdown` (BRAIN-350).**

```
lane drain --shutdown ["reason"] [--wait-ms N]   # default reason "host shutting down", default wait 60000
```

Run it just before the machine goes down; run it as the account the runner runs as, since it reaches only that
account's state. On a Windows host running the runner in WSL, `ops/windows-shutdown-drain/` does this from the user's session. It writes a drain marker that records the boot it was written in, so it ends with that boot: the runner
takes work again after it comes back, with no `lane undrain`. A drain somebody had already set is kept inside the marker and is in force again after that boot. Then, under the broker lock, every remote ticket that has not
published gets a `shutdown` marker, and its local lane is stopped: a queued or not-yet-enqueued one is dequeued or fenced so it can
never start, a running one is cancelled. A `remote-exec` that arrives later sees the drain and never starts its command. It waits
(up to `--wait-ms`) for each ticket to publish, prints `stopped N, published M, still pending K` and exits 0 (1 only if the
marker could not be written for another reason; 75 if the broker lock could not be taken in time, for the marker or the sweep). `--wait-ms` is one absolute deadline for the whole
command: the lock waits, the cancels (the supervisor grace loop and the SIGKILL wait), the final wait and the stdout flush all stop
at it, and the process then exits at once. Work still unfinished keeps its `shutdown` marker and ends `runner-shutdown-unproven`.
`--root <dir>` overrides the remote root (tests).

Each stopped ticket ends with `kind: "unfinished"` and a reason. `runner-shutdown` proves the job is dead, so the submitter runs
it elsewhere; only a stop the runner can prove gets it, and the record's `shutdownProof` names the evidence: `refused-at-start`,
`dequeued` (the sweep itself dequeued it), `never-started` (the local result carries an explicit `neverStarted` flag, set only by
the writers that finalize a ticket that was queued and never leased), or `stop-proven` (a cancel that ended the command with every
process confirmed gone: the local result's `stopProven`, which a no-progress or silence watchdog kill also sets while the leader was still running). A ticket with no lease proves nothing by itself. Anything weaker (a supervisor that died
with no result, an incomplete reap, a command that had already exited and was draining output) is `runner-shutdown-unproven`:
possibly still running, never re-run. Such a record carries `shutdownBootId`; once the runner has rebooted, `remote-result`
serves it as `runner-shutdown` with `provenBy: "reboot"` and `shutdownProof: "reboot"` (both boot ids must be non-empty and differ), since nothing from that boot survived. A job that completed on its
own keeps its `completed` record, and a user cancel still reads `cancelled`.
