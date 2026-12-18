---
kind: reference
summary: "How a lane runs on a remote runner: transport, setup, queue dispatch and what a runner needs"
---
# Remote runners

## Remote runners (BRAIN-319)

A lane can run on another machine instead of this one, and fall back to this
machine's broker when none is usable. It is opt-in twice: the machine lists
runners, and the repo marks a lane `remote`. With no `runners`, or a lane
without `remote: true`, nothing changes.

```json
// ~/.config/lane-broker/config.json (the client machine)
"runners": [
  { "name": "skybox", "ssh": "skybox-runner" },
  { "name": "grandy", "ssh": "mac-grandy", "shell": "zsh -lc", "speedFactor": 0.5 }
]
```

```json
// .lane-broker.json (the repo)
{
  "undeclaredLanes": "allow",
  "lanes": { "prepush": { "weight": 2, "remote": true } }
}
```

`undeclaredLanes: "allow"` opts one lane (`prepush` here) into remote
runners while leaving every other, ad-hoc lane name usable without being
refused as undeclared.

A `localRefused: true` lane (BRAIN-320) marked `remote` tries runners first;
only a *fallback to local execution* is refused, unless `--allow-local-sim`
is also passed. Such a lane never runs here by default, so it never takes the
"run locally because this machine could admit it" path (BRAIN-338): when every
runner is queued it queues on the least-loaded one regardless of local
capacity and of `maxRemoteQueue` (BRAIN-976: the cap is a placement preference
that a ticket with a local alternative honours; with none it only turned waiting into a refusal;
`maxRemoteQueue: 0` still means never queue). When no runner can take it at all (every probe failed, or every
runner is paused/draining/missing a required tag) it exits `76` — retry later —
rather than the policy refusal `69`. A lane that is not remote-eligible, or
whose tree is ineligible for a snapshot, still exits `69`.

`ssh` is an ssh destination (an alias from `~/.ssh/config`, or
`ssh://user@host:port`); it may not start with `-`. `shell` (default
`bash -lc`) wraps every remote command so a non-interactive ssh finds
`node` and `lane`. `speedFactor` (BRAIN-405, positive number, default `1`, higher is
faster) scales this runner's estimated finish when several runners have room. `root` (default `~/.cache/lane-broker/remote` on the
runner) holds per-ticket work dirs. A runner has no `runners` of its own.

What a remote run does:

1. **Decide eligibility locally**, before touching the network. The file
   set is the worktree's tracked + untracked-not-ignored files that exist on
   disk (so staged, unstaged and deleted changes are all reflected). A tree
   with a submodule, special file, escaping symlink, or a secret-shaped path
   (`.env`, `.env.*` other than `*.example/.sample/.template/.dist`,
   `*.pem`, SSH key names `id_{rsa,dsa,ecdsa,ed25519}[_sk][.pub]`) stays local. Gitignored files are never sent. The
   serialized file list (the snapshot's header line) is capped at ~16 MB —
   roughly 90k files — checked locally before dialing ssh; a larger tree
   stays local with that reason.
2. **Pick a runner**: probe every runner (`lane remote-probe`, `remoteProbeDeadlineMs`
   hard deadline each, default 10 s) and keep those that are reachable, speak the protocol the
   lane needs (below), are not paused, have no queue, could ever fit the
   lane's reservation (weight, CPU budget, memory plus its reserve, from the
   runner's static capacity, and BRAIN-653: `memoryBytes` no greater than the probe's
   `capacity.memoryAdmissibleBytes`, see [Config](config.md)), **have every executable the lane `requires`**
   ([Tools a lane needs on the runner](runner-placement.md#tools-a-lane-needs-on-the-runner-requires-brain-623)) **and have real room right now**: the probe's
   `headroom` (BRAIN-506: the room this runner's own admission would see for
   a ticket at the default `laneNice`, `budget − projectBusy` over its held
   leases with the same `leaseDemand` charges and preemptible discount, via
   admission's `cpuHeadroomCores`; from the supervisor's stored sample when it
   is fresh, else from a read-only host measurement taken by the probe; the
   larger of reserved and the 1-minute load average only when no sample can be
   taken; available memory minus the memory reserve; the probe also reports
   `headroom.laneNice`, the nice that discount assumed, and
   `headroom.cpuCoresUndiscounted`, and a submitter whose lane sets its own
   `nice` above that uses the undiscounted figure, since the runner runs it at
   the lane's nice rather than its own `laneNice`; BRAIN-743: a runner whose probe reports `enforcement.cpu: 'unenforced'` (nice-only, e.g. darwin) is always judged on its undiscounted headroom, since nice alone does not let a lane outrank the load the discount assumes it can preempt) covers the ticket's CPU (its
   elastic floor on a runner that admits below the declared claim) and memory.
   A figure the probe does not report never counts against a runner. A runner
   with an empty queue and no headroom is not chosen. Among the rest the
   earliest estimated finish wins: `(queued + 1) × the ticket's cpuCores ÷
   the runner's speedFactor` (a `runners[]` field, positive number, default
   `1`, higher is faster); a tie goes to the runner with more free CPU, then
   config order. None → local.
   If no runner is idle, the usable runner with the fewest queued tickets
   (ties: estimated finish, then config order) is taken **only if** it has at most `maxRemoteQueue`
   queued (global config, integer >= 0, default `2`; `0` = never queue on a
   runner) **and** this machine could not start the ticket right now either
   (its queue is non-empty, or a conflict, capacity, pause, load-gate,
   cooldown or memory check refuses it); otherwise the run stays local.
   A ticket this machine can never run (dispatch-only host, `localRefused` lane, budget refusal) has no local
   alternative, so for it `maxRemoteQueue` does not apply (BRAIN-976) and it queues on the best queued runner.
   A runner with room always beats any runner queue.
   BRAIN-746: a ticket back in the local queue whose rebind finds this machine CPU-blocked (fresh host load outside
   any lease leaves no admissible slot) may also queue on a runner that statically fits it but has no headroom and an
   EMPTY queue (depth 0; the fewest queued still wins), when `maxRemoteQueue` > 0. Any other placement leaves such a
   runner as `busy`, as before.
   A queued ticket whose supervisor is provably dead (pid gone, start time changed, or a different boot; an
   indeterminate probe counts as alive) is an orphan, e.g. after a runner reboot. It is reaped under the broker
   lock by every admission poll, `lane status` and `remote-probe`, so it never holds a `maxRemoteQueue` slot: it
   is dequeued, its result is published as exit 75 (`supervisor-died-while-queued`, `reconciled: true`, so `lane wait` names it as lost) and a
   history row is written. Leases are not touched here; the lease reaper owns them.
   A run queued this way records `queuedAt: "<runner>(<queued at pick time>)"`
   in its result and attempt record and logs `lane: queuing on ...`. The
   local check reaps stale records like every admission poll but never
   samples CPU or advances the load gate, so it skips the CPU projection (it
   can say "would admit" where the real admission later would not — that only
   means running locally, as before). With `admissionLoadGate` on it reads
   the persisted gate without sampling, so a gate one low-load sample from
   reopening reads closed and the ticket may queue remotely instead of
   starting locally.

   **Late rebinding (BRAIN-405).** A ticket that falls back to this
   machine's queue only because no runner had room keeps its eligibility
   (`remote.fallback: {reason, at}` on its queue record). While it is still
   queued, its own supervisor re-probes the runners every
   `remoteRebindIntervalMs` (global config, integer >= 0, default `30000`; `0`
   disables). When one has room it withdraws the ticket from the local queue
   in one locked step shared with the scheduler's own admission, so exactly
   one of the two takes it (a started, cancelled or already-gone ticket is
   never withdrawn), then dispatches as above, logging
   `lane: remote-rebind: <id>: seq <n> -> <runner>` to the admission log.
   **Blocked rebinding (BRAIN-727).** A runner's record proving it never
   started the ticket (a rejected transfer such as a truncated upload
   included) does not make the fallback rebindable, since another runner
   might reject it on the same merits. But while load outside every lease
   leaves this machine no CPU slot for the ticket (the BRAIN-596 verdict:
   a closed CPU gate, or budget minus external busy cores below its claim),
   it is re-probed on the same `remoteRebindIntervalMs` schedule, skips any
   `localFirstWaitMs` wait, counts as stuck locally, and is moved to a runner
   it has not been to, logging `lane: remote-rebind: <id>: local blocked: no
   CPU slot beside external load`. Client-side ineligibility (manifest,
   `remoteDeps`) never rebinds.
   The withdrawal is two-phase: the queue file is renamed to
   `<seq>-<id>.json.rebinding` (no listing reads it, and the scheduler keeps
   the ticket's fairness records for it) and the attempt records
   `rebinding`. If the supervisor dies before the dispatch is recorded in the
   attempt, the next stale-record reap puts the ticket back at its original
   seq; if it dies after, the attempt is the remote attempt to reconcile
   (ORPHANED-REMOTE) and the parked record is dropped.
   Only a proof that the runner never started the job puts the ticket back
   in the local queue **at its original sequence number** (`remote-rebind: …
   stays in the local queue at seq <n>`): a snapshot never completely sent,
   or the runner's confirmed preflight refusal (exit 64). Any other outcome
   that may have started it (ssh dropped and the result cannot be fetched)
   is **not** re-run locally, unlike a first dispatch: the supervisor logs
   `outcome unknown`, exits 1, and leaves the attempt with its runner so
   `lane status` shows it, `lane wait` names it and `lane cancel` cancels it
   on the runner. A running ticket never moves. Never rebound:
   `--local`, `LANE_BROKER_LOCAL=1`, an inherited lease, a lane that is not
   `remote`, and a ticket that fell back for any reason other than "no runner
   had room" or a provable never-started dispatch failure (below): an
   ineligible tree, a `remoteDeps` failure, a runner's rejection, or a
   dispatch that may have run.

   **Queued-runner rebind and dispatch history.** A dispatch that failed with
   proof the runner never started the job and that says nothing about other
   runners (the runner's queue timeout expired, the runner gave the ticket
   up, or the snapshot was never completely sent) also leaves the local
   fallback rebindable. By default only an idle runner takes a stranded
   ticket. Once the ticket has sat in this machine's queue for
   `remoteRebindMinLocalWaitMs` (global config, integer >= 0, default
   `120000`; `0` disables this path) it may also move to a runner that is
   itself queued, `1 <= queued <= maxRemoteQueue` deep (the same boundary a
   fresh dispatch uses; an idle runner is still preferred). The clock is the
   queue record's `localSince`, set when the ticket enters this machine's
   queue and reset when a failed rebind puts it back; its `seq`, priority age
   and fairness are untouched, and `createdAt` (which also counts time spent
   queued on runners) is not the clock. A queued-runner rebind withdraws the ticket exactly as an idle-runner rebind does (no extra local-admission check), so a ticket whose lane frees during the probe still moves. This is a bounded policy for long-stranded
   tickets, not a finish-time prediction. Every runner a ticket is ever
   dispatched to is recorded on its attempt (`dispatchedRunners`, kept across
   fallback, restore and rebalance) and is never dispatched to again, so a
   ticket whose runners have all expired it stays in the local queue. The rebalance of a ticket queued on a runner (`remoteRebalanceMinQueuedMs`) excludes the same history.

   **Local-first lanes (BRAIN-442).** A lane with `"remotePolicy": "local-first"`
   (see below for the default) skips the initial dispatch and
   enqueues locally, keeping its remote eligibility (`remote.fallback.reason`
   is `local-first`). If this machine admits it, it simply runs here. Only once
   it has waited `localFirstWaitMs` in the local queue (lane key, else the global
   `localFirstWaitMs`, default `90000`) does late rebinding above apply to it,
   so it moves to a runner only when it would otherwise keep waiting. It needs
   `remoteRebindIntervalMs` > 0 to ever move. History rows and queue records carry
   `localFirst: true`, and the rebind log line ends `, local-first`.

   ```json
   "lanes": { "prepush": { "remote": true, "remotePolicy": "local-first", "localFirstWaitMs": 60000 } }
   ```

   **Speed-aware placement (BRAIN-548, the default).** A remote-eligible lane
   without `remotePolicy` (or with `"speed-aware"`) goes wherever the ticket is
   expected to finish soonest, not to any runner that admits it. `"remote-first"`
   forces the older behaviour (a runner that admits it wins). With no local
   history for the lane's repo and lane, nothing changes. Otherwise, with E the
   p50 run time of that lane on this machine:
   - if this machine can admit it now, it runs here and no runner is probed;
   - else it compares the local finish, `(sum of E of the tickets queued ahead
     + E) / slots + E` (`slots` = capacity / the ticket's weight; the extra E is
     the run in flight, unknown in length, assumed to need a full run), with the
     selected runner's finish, `E x speedRatio + 60 s` dispatch overhead (plus
     `queued x E x speedRatio` when that runner is itself queued). The earlier
     wins; a tie stays local.
   - BRAIN-839: a ticket whose local admission is blocked by a holder of its own
     key (the lane's `maxConcurrent` reached, the default 1 being exclusive) goes
     to the runner whenever one can take it, even on a tie or a short modelled
     local wait, because that wait lasts as long as the holder runs. It applies
     at first placement and at every rebind (head or not); the log names it
     (`local held by same-key holder <lease id>`). A holder of another key, a
     key below its `maxConcurrent`, or a ticket this machine admits now does not
     trigger it, and a runner over `maxRemoteQueue` still is not chosen.
   - BRAIN-663: a lane that declares `remoteDeps` is placed locally only when
     this tree has them: each `remoteDeps` dir with a lockfile needs a
     `node_modules` directory. Otherwise the lane stays remote and the
     admission log says `speed-aware: local skipped (no node_modules for
     remoteDeps .)`. With no runner able to take it, the ticket still falls
     back to local as before.

   A runner's `speedRatio` is remote run / local run, taken from the most
   specific evidence that holds up (BRAIN-596). Commands are paired by
   `cmdFingerprint`'s source text with per-run env assignments removed (a
   `NAME=value` whose value is a sha of 7+ hex or an id of 6+ digits, such as
   the train's `TRAIN_BASE_SHA`), so every release candidate pairs with the
   history of the others; the stored fingerprint is unchanged. In order:
   1. `exact`: this command, with at least 2 successful runs on each side;
   2. `repo-lane`: median over the commands of the same repo and lane, with at
      least 5 such commands;
   3. `size-band`: median over commands whose local median is within 0.5x-2x of
      this job's E, at least 5 (short jobs run 4-7x slower on a runner, long ones
      2-3x, so a pair only speaks for a job of similar size; a factor of 2 keeps
      the same order of magnitude yet is wide enough to find 5 pairs);
   4. `global`: median over every command, at least 5;
   5. `configured`: the runner's `speedRatio` (a number >= 1), else 1.

   When this machine's admission is denied by host load outside any lease (the
   persisted CPU gate is closed, or the last fresh CPU sample leaves no room for
   the ticket's claim beside that load) there is no local slot to wait for: the
   local finish is unbounded and a runner that is not itself queued wins. A
   queued runner keeps the queue arithmetic above. Without a fresh CPU sample
   the rule does not apply. Every decision writes a
   `lane: speed-placement: ts=... <id>: local|remote: ...` line, with both
   estimates and the ratio's tier and pair count, to `admission-decisions.log`. A ticket that stays local is
   re-evaluated at every late rebind probe and moves to a runner once waiting
   here is expected to take longer; only the selected runner is compared, and the
   rebalance of a ticket already on a runner is unchanged.

   ```json
   "runners": [{ "name": "skybox", "ssh": "skybox", "speedRatio": 2.9 }]
   ```

   **Runner vs runner (BRAIN-899).** The runners themselves are compared the
   same way: each candidate scores `wait + run + 60 s` overhead, where `run` is
   this repo+lane+command's median on that runner (else that repo+lane's job
   class — BRAIN-916: the sorted env assignments that are neither per-run values
   nor names taking more than 8 distinct values in that repo+lane's history, so a
   train shard or tier keeps its own median while a changed-file list or a sha
   cannot split it; else that repo+lane; else another runner's evidence scaled by
   their `speedFactor`s) and `wait` is what the queue ahead of it implies — 0 on
   an idle runner with room, else `(queued + 0.5) x run / slots`, where `slots`
   is how many tickets of this size the runner's own CPU budget admits at once
   (`floor(capacity.cpuCores / reservation.cpuCores)`, and 1 when either figure
   is missing or unusable, so an unenforced runner is ranked serially rather
   than optimistically). The `0.5` is the expected remainder of the work
   blocking admission; a backtest over 102 pitelite placements put its median
   predicted/actual wait ratio at 0.92 against 2.79 for a whole run per ticket
   ahead. So a fast runner with a queue can beat a slow idle one, and on this
   path a busy runner (empty queue, no headroom) is queueable too.
   Those medians read a **14-day window** of this repo's history — taken from the
   tail of `history.jsonl`, so the window and not a byte cap decides coverage,
   and filtered to this repo's raw lines before any of them is parsed — and each
   covers the **newest 20** matching runs, so a month-old run cannot outvote
   recent ones and the job classes above are the window's, not all time's. Rows
   are appended when they end, so the backward read skips a row older than the
   window and stops only at one that ended more than 24 h before it. The same
   windowed rows give the schedule pre-check its expected run time (the lane's
   p90); a window that yields no p90 (no run, or only failed or cancelled ones)
   falls back to the full history there, so the lane keeps the exclusions it has
   always had.
   A ranked selection estimates the whole field at **one tier** — the most
   specific at which every candidate has evidence, own or donor-scaled — because
   comparing runners like for like beats mixing one runner's exact evidence with
   another's repo-lane one; settling on a donor-scaled tier is intended. Since any
   runner's evidence reaches the others through the donor rule, the common tier
   is the most specific one ANY runner has: two exact runs on one runner put the
   whole field on its speedFactor-scaled number. Place and rebind rank this way;
   both rebalance passes keep per-runner estimates, because their gain gate costs
   the source per runner.
   All or nothing: one candidate without an estimate leaves the whole selection
   on the old ranking (idle first, then fewest queued). Moving a ticket already
   queued on a runner also needs `destFinish < 0.75 x position x E_source`; a
   drain and the refusal deadline are ungated. Both of those keep the older,
   serial wait — the slot-aware one ranks placements only. Every decision,
   scored or not, writes a `lane: finish-placement:` line naming each
   candidate's finish, queue depth and slots, each runner really excluded and
   why, and the winner (or `none`); a rebalance or re-dispatch decision carries
   a `rebalance:`/`redispatch:` prefix. The winning score is recorded as
   `placement` on the attempt and on the history row, which is what
   `lane report placement` measures the model against.

3. **Send a snapshot**, not history: a framed stream of exactly the listed
   files. Each file is re-read without following symlinks and its sha256
   checked before its bytes are sent. The runner validates every frame
   against the file list before writing it, into a fresh per-ticket dir,
   then re-hashes the whole tree and gives it a throwaway one-commit git
   repo (hooks off) so gates that call git still work.
4. **Run under the runner's own broker** as a fresh ticket — the caller's
   lease is never inherited, and `LANE_BROKER_LOCAL=1` stops re-dispatch.
   The runner's admission protects whatever else that machine is doing.
5. **Stream output live** (foreground stdout/stderr and `--log`), then fetch
   the result over a second ssh call. **ssh's own exit code is never
   used.** A result counts only if its protocol, ticket id, attempt
   generation and file-list hash all match what was sent.

Anything uncertain — unreachable runner, transport death mid-run, a result
that is missing or does not match, a rejected snapshot — **re-runs the
command locally**, printing `lane: remote-skip: <runner>: <reason> —
running locally`. Re-running costs CPU; reporting an unverified green would
cost the gate. A cancelled run is the one exception: it is never re-run,
and always reports `130`, whatever the command exited with.

The same rule decides a local run, including one that fell back from a runner:
a cancel the supervisor acted on (it saw the marker or a signal while the child
ran) reports `130`; a `lane cancel` that lands after the child has ended does
not change its result. A cancel that lands between admission and the child's start counts as acted on: the child is
reaped at once and the run reports `130`.

A remote run takes no local capacity or resource reservation. `lane status`
lists it under REMOTE, as `queued@<runner> waited=<d>` while the runner has not admitted it and
`running@<runner> run=<d> waited=<d>` after (the split is read from the runner's own phase, as the queued-ticket rebalance watcher samples it every
`remoteRebalanceIntervalMs`, so it is that coarse and shown only where rebalance runs; with `remoteRebalanceMinQueuedMs: 0` nothing
polls the runner and the line stays as below; `run` includes the runner's deps/setup). `--json` adds `key` (the dispatch `repo:lane`, also printed after the id), `unresolved` (the reason string or null), `runnerPhase`,
`commandStartedAt`, `waitedMs` and `runMs`; a runner that reports no phase keeps the plain `runner=… phase=running elapsed=…`
line. If its supervisor dies it shows as ORPHANED-REMOTE
(it survives a reboot) until the runner settles it (see [Reconciling an ORPHANED-REMOTE attempt](runner-rebalance.md)), and `lane cancel` cancels it on the runner
(then a `130` result) once the runner confirms.

Runner setup: install this package (same release as the client), make
`lane` resolvable through the runner's `shell`, and install whatever the
repo's own gate needs there (for example the Playwright browsers its tests
launch). A snapshot carries no `node_modules` and no build output, so a
lane whose command needs them either installs them itself (as a pre-push
gate usually does) or declares them ([Dependencies and setup on the runner](runner-dependencies.md#dependencies-and-setup-on-the-runner-brain-320)).
