---
kind: reference
summary: How queued work moves between runners, and what decides a move
---
# Cross-runner rebalance

### Cross-runner rebalance (BRAIN-436)

A ticket that has sat **queued** on its runner past `remoteRebalanceMinQueuedMs` is taken back and sent to a runner that has
room now. Only a ticket the runner has not admitted moves: nothing has run, so no deps, setup or command ran on the first
runner, and an admitted ticket never moves. It needs the runner's `remote-withdraw/1` capability (a runner without it is
never asked, and `remote-cancel` is never used in its place).

Global config (the submitter's), all integers in milliseconds except the cap:

| Key | Default | Meaning |
|---|---|---|
| `remoteRebalanceMinQueuedMs` | `300000` | queued this long on the runner before a move is considered; `0` disables rebalancing |
| `remoteRebalanceIntervalMs` | `60000` | how often the submitter looks at the runner while it waits (> 0) |
| `remoteRebalanceCooldownMs` | `600000` | the minimum gap between two queued-too-long moves of one ticket (a drain move ignores it) |
| `remoteRebalanceMaxMoves` | `1` | how many times one ticket may move for queueing too long (drain moves are not counted) |
| `remoteRebalanceQueuedMax` | `1` | a ticket queued behind **another ticket's reservation** (the runner reports it, BRAIN-888) may also move to a runner that is not idle: no reservation owner of its own, `remote-withdraw/1`, a measured free-CPU figure, at most this many queued tickets, and an estimated finish under 0.75 of staying; `0` leaves only moves to an idle runner. Never used once the `remoteRefusedMaxQueuedMs` cap has elapsed |
| `remoteRefusedMaxQueuedMs` | `1800000` | a ticket with no local fallback (BRAIN-770, below) that sat queued this long with no runner to move to is withdrawn and exits `76`; `0` disables |

**How a move goes.** The submitter picks the destination with the same probe dispatch uses, excluding the current runner and
every runner the ticket already left, and requires an empty queue and a *measured* free-CPU figure for the ticket (an unknown
measurement is no room). It then checks the worktree is still what was snapshotted (a changed tree is never moved),
records `moving: {from, to, phase: 'withdrawing'}` on the attempt, and runs `lane remote-withdraw` on the runner. That is one
irreversible decision taken under the runner's admission lock, so the ticket is withdrawn **or** admitted, never both. Only a
`withdrawn` answer, or the runner's own bound `unfinished/withdrawn` record fetched after a lost reply, counts as proof; every
other answer (started, cancelled, unknown) leaves the ticket where it is. On proof the attempt becomes
`moving.phase: 'dispatching'`, the dispatch is repeated to the new runner with the same ticket id and generation, and
`lane: remote-rebalance: <id>: A -> B (queued Ns on A; B X cores free)` goes to stderr and the admission log (a move off a drained runner says
`A draining: <reason>` instead of `queued Ns on A`, see [Runner lifecycle](runner-lifecycle.md)). `waitedMs` includes
the wait on the first runner, and the result and history row carry `rebalancedFrom`, `rebalancedAt`, `rebalanceReason` and
`moves` (the count).

**Guarantees.** The job never runs twice. If the submitter dies mid-move the attempt keeps its `moving` record: `lane wait` and
`lane status` report `MOVE-INTERRUPTED <id> withdrawn from <A>` instead of a generic orphan, and `lane cancel` cancels on every
runner the move names and clears it. Nothing resumes a stranded move, but one stranded in phase `withdrawing` (still on the runner it
was withdrawing from) is settled by `lane reconcile`/`lane status`/`lane wait` (exit 75, `runner-never-started`) once the source's own bound record proves
the job never started and the destination has no record and no queued or running job, then confirms a tombstone for it with a `remote-withdraw`; a source record of a
completed run is adopted instead. Anything unclear on either host, any `dispatching` move, and any move whose supervisor did not die in this kernel boot (a different kernel boot UUID, or an attempt without one), stays `MOVE-INTERRUPTED` until `lane cancel`.

**Which runners are destinations.** A runner entry may set `"rebalanceTarget": false` (boolean, default `true`) to opt out of
receiving moved tickets. Free cores are a poor measure of lane capacity on a runner whose other workloads outweigh lanes (a
runner that runs simulations at a higher `CPUWeight` than lanes, deliberately), so such a runner should not look like the idle
one. It still runs tickets dispatched to it normally.

**A dispatch that may be live is never forgotten, and never re-run.** If the connection drops after a runner may have accepted
the job and nothing proves it never started (no `withdrawn` answer, no bound `unfinished`/`rejected` record), the ticket is not
run locally either. Its attempt is kept (`unresolved`) and reported by `lane status`/`lane wait` as `ORPHANED-REMOTE`, or
`MOVE-INTERRUPTED` while a move is recorded. `lane cancel` removes it only once every runner it names has confirmed the cancel
(or proven the ticket absent: a `remote-cancel`/`remote-withdraw` for a ticket the runner has not seen leaves a tombstone, and a
later `remote-exec` for that id is refused), whether or not the attempt recorded why it was kept: a supervisor killed outright
records nothing, yet its job may still be running (BRAIN-515). The one exception is the result-wait expiry (BRAIN-363,
`remoteResultWaitMs`): it cancels the remote command and confirms that before any local retry, so the retry is sequential, not a
concurrent second run.

**A published result ends the dispatch (BRAIN-850).** While the client waits on the exec channel it polls the runner's result;
once a terminal record bound to this ticket (id, generation, manifest hash, protocol phase) has stood for `remoteChannelGraceMs`
(default 60000, 0 disables) the client kills its ssh, settles from that record and prints `remote channel from <runner> did not
close ...; settled from the published result (output may be truncated)`. A record that does not bind is never terminal. The
runner ends the channel too: `remote-exec` flushes its output (bounded at 60 s; a timeout is written to the runner's broker
log) and exits once it has published its result.

**Execution ids (BRAIN-1035).** A pull agent runs one epoch of a ticket as `lane remote-exec --epoch N`: the ticket dir, tombstone and
tmp owner are then named `<uuid>.e<N>` and the result carries `epoch`; without the flag nothing changes. `remote-result`,
`remote-cancel`, `remote-artifacts` and `remote-artifacts-release` accept either form (`remote-withdraw` stays uuid-only), and
`remote-artifacts` encodes with the logical uuid so the receiver's binding check passes. `--runner-name` and `--runner-speed-factor`
override the header's `runnerName` / `runnerSpeedFactor` under the same validation. A result also carries `neverStarted: true` when
the command provably never ran (a pre-spawn exit, a refusal at start, a preflight refusal with no `remote-id`, or a queued ticket the
local supervisor finalized with no lease) and `stopProven: true` when the supervisor confirmed the stop (a cancel, or a no-progress/silence
watchdog kill that found the leader still running, with the reap confirming every tracked process gone); both only when true.

**A remote supervisor stops within `lane cancel`'s wait (BRAIN-850).** The deadlines nest, all derived in `src/attempts.js`:
remote cancel 15 s (cancel grace + 5 s), then the post-abort joins (1.5 s) and the terminal lock write (3 s), so a supervisor
SIGTERMed during any remote dispatch (initial or rebind) exits by 20.5 s. If its cancel has not finished by then it exits **74**
and leaves the attempt, binding and cancel marker exactly as a `kill -KILL` would. `lane cancel` waits 22.5 s; once the
supervisor it signalled is dead and the attempt is still held, it runs the orphaned-remote path in the same invocation, which
removes the attempt only after every named runner confirms the cancel.

**Dead supervisor before admission (BRAIN-605, BRAIN-494).** An attempt with `executor: local` (a remote attempt that fell back, or
a rebind that stayed in the local queue) whose supervisor is dead, with no lease, queue entry or parked ticket, can never
produce a result. `lane reconcile` (and `lane wait`) settle it: exit 75, `reason: supervisor-died-while-queued`, the
attempt record removed (`src/local-reconcile.js`). `lane run --detach` writes `pending/<id>.json` (fsynced, with the
supervisor's identity) before printing the id; `lane wait` counts a pending id with a live supervisor as found, and
settles one whose supervisor died before registering anything as exit 75, `reason: supervisor-died-before-register`
(`src/pending.js`). Any other record wins over the pending file; `lane gc` prunes it with logs and results.

**Reconciling an ORPHANED-REMOTE attempt (BRAIN-515).** A runner that went away (a reboot, a nightly power-off, a dropped
network) usually comes back knowing what happened to the job, so an orphan is settled from the runner's own answer and never run
again:

- a result the runner holds is adopted (its exit kept, `reconciled: true`), but only when `classifyRemoteResult` confirms it
  against the dispatch binding (`protocol`, `generation`, `manifestHash`) the supervisor stored on the attempt before spawning
  ssh. An `unfinished`, mismatched or unbound record (an attempt from a client older than 0.34.0) is left alone;
- a job the runner reports `gone` with no result is settled as lost (exit `75`, `reason: runner-lost`) only after the runner
  confirms a `remote-cancel`, so it can no longer be running or start there;
- a runner record that binds to the dispatch and itself proves the job never started (`rejected`, `unfinished: queue-timeout`,
  `unfinished: withdrawn`, `unfinished: supervisor-died-while-queued`, and, from runners before 0.89, a `completed` exit `75` with no
  signal and no phase: the runner's pipeline never wrote one; BRAIN-797 -- the same proof the live supervisor trusts to retry
  elsewhere) is settled as lost (exit `75`,
  `reason: runner-never-started`, `lostDetail` naming the record). A record that fails the binding match stays ambiguous;
- a probe-phase orphan with no `runner`, no `dispatchedRunners` and no `binding` (the supervisor died while probing) is settled as
  lost (exit `75`, `reason: never-dispatched`) without any ssh call. This is safe because the supervisor writes the runner,
  `dispatchedRunners` and the binding to the attempt before it spawns the submit ssh, on first dispatch and on every
  runner-to-runner move;
- a job the runner still runs is left alone; so is anything when the runner cannot be reached, until one of the two bounds below.

**A runner that stays down (BRAIN-594).** Without a bound, a runner that is off for days would hold its orphans (and the trains
waiting on them) forever. Two ways to settle them as lost (exit `75`; a job's outcome is unknown, and it is never re-run by the broker):

- `runners[].offline: true` in the global config (boolean): the operator says the runner is down. Placement never chooses it
  (`marked offline` in the skipped list), and reconcile and `lane cancel` settle its unresolved attempts at once without contacting
  it: `reason: runner-offline`, plus a history row, through the same publish path as every other reconcile. Remove the flag when
  the runner is back. A result the runner produces later for a settled attempt is ignored. `lane runner offline <name>` (BRAIN-1057)
  sets the same state without editing the config (which may be generated and overwritten): it records the mark in
  `runner-offline.json` in the state root, and the global config load overlays it, so offline means config flag OR mark for every
  reader. `lane runner online <name>` removes the mark. Both are idempotent, print one line (new state, changed or not), and
  refuse a name not in `runners[]` with exit `2` listing the valid ones. `online` exits `1` when the config file itself says
  `offline: true`, because only editing the config clears that. `lane runner status` shows the source (`config`, or `lane runner
  offline, since HH:MM`).
- `runnerLostAfterMs` (global config, integer >= 0, default 7,200,000 = 2 h; 0 disables): a runner continuously unreachable longer
  than this has its unresolved attempts settled with `reason: runner-lost`. The clock starts at the first failed fetch and is kept
  in `runner-unreachable.json` in the state root (each reconcile is its own process); any answer from the runner, `running`
  included, clears it, and a runner that answers `running` keeps its attempt (the no-rerun guarantee holds until the bound).

`lane wait` on a settled-lost attempt exits `75` and prints the reason on stderr.

**Losses are now re-dispatched (BRAIN-350).** A `runner-shutdown` record re-dispatches the work at once. A dropped runner keeps its
supervisor waiting for proof (the `offline` flag, a runner-confirmed gone, or the runner's own record), then re-dispatches to another
runner before falling back to local. `runnerLostAfterMs` is not proof (a partitioned runner may still run the job): it settles the
ticket lost (exit `75`, `runner-lost`) and never re-dispatches it. The runner asked is the one dispatched to, even if the config changes meanwhile. `remoteLostPollMs` (default 60000; `0` = exit at once, as before) sets that poll.

**The runner heartbeat (BRAIN-597).** Reconcile only runs when someone asks, so a runner that died with nothing on it was never
noticed, and placement re-probed it (about 6 s each) on every submission. `lane runner watch` is one tick, run every 60 s by a
launchd job; it adds no second ledger and builds on the BRAIN-594 clock:

- It takes `runner-watch.lock` (a held lock exits `0` doing nothing), pings every configured runner that is not `offline`, whatever
  its schedule (`ssh -o BatchMode=yes -o ConnectTimeout=5 <ssh> true`, 10 s deadline), and records each result in
  `runner-unreachable.json` through the same helper (and `runner-unreachable.lock`) reconcile uses: a failed ping starts the
  clock if it is not running, an ok ping clears it. The file also carries `__heartbeat`: when the last tick ran and each runner's
  `lastOkAt`/`lastPingAt`. The per-runner entries keep their BRAIN-594 shape.
- Backoff (BRAIN-1057): a runner whose unreachable clock is running is pinged only once `now - lastPingAt` reaches
  `clamp(lastPingAt - since, 1 min, 1 h)`, so the gap roughly doubles (pings at 0, 1, 2, 4, 8, 16, 32, 64 min, then hourly) with no
  new state; an ok ping clears the clock and resets it. A runner with no clock or no earlier ping is pinged every tick. A skipped
  runner keeps its `__heartbeat` entry, the tick time still advances (so `down` and placement skipping hold), the clock start never
  moves (`runnerLostAfterMs` is unchanged), and the sweep still runs every tick. `lane runner status` prints `next check HH:MM`.
- It then runs the reconcile sweep once (rate-limited by the sweep's own 5-minute marker, so `runnerLostAfterMs` settles within
  about 5 minutes of its deadline even when nobody runs `lane status`).
- `runnerDownAfterMs` (global config, integer >= 0, default 300,000 = 5 min; 0 disables): placement, rebind and rebalance skip a
  runner whose clock is at least that old without probing it (`skipped: unreachable since HH:MM`). The clock is trusted only
  while the last watcher tick is under 5 minutes old, so a dead watcher never keeps a runner out on an old reading. The runner
  is placed again on the first ok ping. This only stops placement; nothing is settled before `runnerLostAfterMs`.
- `remoteProbeDeadlineMs` (global config, positive integer, default 10,000): the hard deadline on each runner's `lane remote-probe` ssh
  call during placement, rebind and rebalance. A `localRefused` lane (it has no local fallback) probes a runner that timed out once
  more, but only a runner the heartbeat vouches for (watcher tick under 5 minutes old and the runner's `lastOkAt` under 5 minutes old);
  a runner the heartbeat has not seen answer is skipped as `probe timed out` straight away.
- Snapshot transfer encoding (BRAIN-642, `snapshot-gzip/1`): a runner whose probe lists `snapshot-gzip/1` is sent the snapshot as one gzip
  member (`lane remote-exec --transfer gzip`, deflate level `remoteSnapshotGzipLevel`, global config, integer 1-9, default 3); any other
  runner gets the legacy plain stream, byte for byte, with no new flag or key. The capability is re-read per dispatch, so a rebalance to a
  runner without it sends the plain stream. The runner decodes with a strict single-member decoder: decompressed bytes are capped at the
  header limit plus the 2 GiB tree limit plus 64 MiB of frame lines, compressed input at the same figure, and any compressed byte after the
  member's trailer is refused. The member's CRC-32 and size must match the decoded bytes, and the decoded stream ends only once the whole
  8-byte trailer has arrived and verified, so no work starts on a truncated member. A stream refused before a usable header leaves no
  ticket and exits `66` with a one-line reason on stderr: that exit code, and nothing else (not a withdraw reply, not an absent
  ticket), is what lets the client treat the dispatch as never started and retry elsewhere. One that fails after the header is a
  `rejected` result with the reason.
- Runner blob cache (BRAIN-642, `blob-cache/1`): a runner whose probe lists `blob-cache/1` keeps file bodies of 64 KiB and up
  under `<root>/blobs`, keyed by sha256 and namespaced by a hash of the repo's git-common-dir path (that only prevents accidental
  cross-repo reuse; it is not a security boundary). When the tree's cacheable files total at least 4 MiB the client runs `lane
  remote-have` (one ssh round trip; its deadline is twice the runner probe's measured round trip, between 3 s and 15 s, so a runner with a slow ssh handshake still gets the cache) and sends no body for a file the runner already holds; the client still reads and
  hashes every file, so a file changed after the manifest still fails. A failed have-query sends every body, so the cache and gzip
  capabilities are independent. Global config on the client: `remoteBlobCache` (boolean, default `true`). On the runner:
  `remoteBlobCacheMaxBytes` (default 10 GiB, a soft target: nothing is published without free-space headroom) and
  `remoteBlobCacheMaxAgeMs` (default 14 days). The runner verifies a blob's size and hash on every use and removes a bad one.
  If the runner reports a cache miss or corrupt blob, the client retries exactly once on the same runner with a fresh ticket and full
  bodies, never falling back to local for that reason.
- Observability (BRAIN-642): each dispatch prints and logs one line, e.g. `lane: snapshot -> skybox: tree 238.1 MB, sent 41.0 MB
  (gzip), cache 8730/8788 files (99.3%), excluded 0`. `(gzip)`, `cache` and `excluded` appear only when they apply. History rows
  carry `snapshotRawBytes` (the tree size), `snapshotSentBytes` (bytes on the wire) and, from the runner, `blobHits`, `blobMisses`
  and `blobCorrupt`; all are optional.
- Rollout order: upgrade the runners first, check each with `ssh <alias> bash -lc 'lane remote-probe'` (version plus `snapshot-gzip/1`
  and `blob-cache/1`), then upgrade the client machine. Capability gating makes any order safe; runners first starts the savings
  at once. A runner without a capability gets the legacy stream, byte for byte.
- The probe contract: `lane remote-probe` must answer promptly on a busy runner. It waits at most 500 ms for the broker lock (the lock
  only reaps stale leases). If the lock is held it answers from a lock-free read of the lease, queue and gate files and adds
  `"stale": true, "snapshot": "lockless"`. Each file is written by atomic rename, so each is consistent on its own, but the set can be a
  moment apart and a dead lease not yet reaped still counts as running. Headroom uses the supervisor's CPU sample when under 30 s old,
  else one ~250 ms window. A submitter may treat a `stale` answer as slightly out of date, not as absent.
- Lock order: the broker lock and the heartbeat locks (`runner-watch.lock`, `runner-unreachable.lock`) are never nested in either
  direction (a violation throws). Lock order is enforced within a process; a child process spawned while holding a lock must not take the other group.
- `lane status` has a RUNNERS section (and `runners[]` in `--json`), also printed by `lane runner [status] [--json]`: per runner the
  state (`up`, `unreachable since HH:MM`, `down (placement skips)`, `offline`, `off-schedule`), the last-ok age, and the time its
  orphans settle as lost (`unreachable since + runnerLostAfterMs`). A stale heartbeat prints `watcher not running (state Nm old)`.
  Advertised as capability `runner-heartbeat/1`.

`lane wait` asks the runner inline: it returns the settled exit, keeps waiting while the runner reports the job running (asking
again every 30 s), and exits `75` ("waited, not failed": it is reconciled automatically once the runner answers) naming the reason otherwise. `--timeout` is an absolute deadline for the reconcile too: its ssh
calls never run past it, and out of time `lane wait` exits `75`, not `1`. A signal during the wait asks the runner to cancel; one it
cannot confirm makes `lane wait` exit `1` (`cancel of <id> not confirmed (attempt kept)`) rather than poll on. By default, `lane status` starts `lane reconcile` detached whenever it lists an orphan and never waits on ssh itself. Pass `--no-reconcile` to skip the sweep.
`lane reconcile [--now] [--json]` runs the sweep by hand: one sweep per 5 minutes per broker (claimed under the broker lock;
`--now` skips the interval), oldest attempt first, and a runner whose first answer is a transport failure (or whose cancel it cannot confirm) is skipped for the rest
of that sweep, unless the heartbeat (`lane runner watch`) vouches for the runner (pinged OK within 5 minutes): then one attempt it cannot
answer is that ticket's problem, and the newer attempts behind it are still asked (TPWR-674; a stuck oldest orphan used to hide every finished one on a runner that was up). Every publish goes through `publishTerminal`, which settles an attempt exactly once: a second publisher (a racing
`lane cancel`, another sweep, the supervisor) finds no record and writes nothing. A confirmed `remote-cancel` trusts the runner's
own cancel, whose descendant reap reports survivors without failing.

Each completed sweep atomically writes `<state>/sweep-last.json` with its ISO run time, success flag and every unsettled attempt. The sweep tracks `firstSeenAt` for consecutive outcomes of the same error classification. `lane status --json` exposes `reconcile.lastRun`, `reconcile.lastSuccess` and `reconcile.errors`. `reconcile-last-run` means the sweep was claimed, while `reconcile-last-success` advances only after a sweep with no unsettled attempts. `lane runner watch` appends each unresolved attempt's id, age and reason to `<state>/sweep-errors.log`, trimming the log to its newest half before appending when it exceeds 1 MiB. Persistence failures do not change the sweep result.

The sweep settles pre-dispatch pull orphans older than 30 minutes as lost (exit 75, `prepare-interrupted`), using the attempt's own timestamp. Consecutive non-transient failures or ambiguous outcomes settle lost (exit 75, `reconcile-gave-up`) after more than 24 hours. An outage resets that clock and uses `runnerLostAfterMs`. The text view of `lane status` shows orphan age and the latest recorded sweep error when available.

**Herd avoidance is best-effort.** Several tickets can still choose the same idle runner in the same interval: the destination is
not reserved, only the runner's probe (which counts reserved cores at once) limits the pile-up. The cap, the cooldown and
the no-revisit rule keep a ticket from bouncing.

Lineage: this is requeueing of *pending* work as in Slurm (a requeue only for a job that has not started) and Kueue, and
work-stealing restricted to tasks that have not started; a started task is never stolen.
