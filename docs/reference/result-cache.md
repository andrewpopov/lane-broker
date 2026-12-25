---
kind: reference
summary: The estimates engine, the result cache and the known-red refusal
---
# Estimates, result cache and known-red refusal

### Estimates engine and `lane estimates`

`src/estimates.js` is the pure estimates engine of the unified queue (spec 5.7): per-key EWMA
(alpha 0.1, ratio winsorised to [0.2, 5]) over `ln(ref-s)`, censored runs (signal kills,
timeouts) that can only raise an estimate, the cold-start chain (exact, no-code-family,
no-arm-set, no-through-act, runner-wide, class-default; sigma x1.5 per step), speed factors
per host, work class and bucket (mac-grandy pinned at 1.00; `rebaseAnchor` moves the anchor
after 30 days uncalibrated), overrun residuals and per-bucket remaining-work conversion.
The first observation's sigma is 0.6 (p90 about 2.2x p50). It does no I/O and nothing reads
it yet.

`lane estimates [--json] [--root <stateHome>]` folds `history.jsonl` through it, read-only,
keyed by (repo, lane): n, censored count, p50/p90 (seconds), `est_source` and the p90 of
`observedRssPeakBytes`. A row that never started, was cancelled or failed on its own is
skipped (counted); a run killed by an unrequested signal is censored. History rows carry no
class, so a lane named like a sim (`sim`, `sims`, `sim-*`) is a sim, else a test. The host
factor is 1.0 (no calibration) and is printed.

### Result cache

`lane run` answers from history when the same command already **passed** on byte-identical worktree content: it prints
`lane: cached pass from <id> at <time> (pass --no-cache to re-run)` to stderr, exits `0` without running anything, and
appends a history row with `cachedFrom: <id>` and `runMs: 0` (so `lane report cost` counts no work for it).
With `--log <path>` (BRAIN-1204) the cached-pass line and then the source run's recorded output (its `--log` file, else its
state-dir log) are written to that path, so a gate that looks for a completion line there finds it. A pass whose log no longer
exists is not served to a `--log` caller: the command runs. The lookup
happens before admission: no ticket, no queue, no lease.

The content key is a sha256 over: the lane key (repo + lane), the command fingerprint (argv and cwd), HEAD's tree, the
binary-safe `git diff HEAD` (every tracked edit, staged or not, deletions and mode changes) and the sorted path, mode
and content hash of every untracked, non-ignored file. Only an exit-`0` run with the same key inside `resultCacheTtlSec`
is served, and only while it is the **newest** real outcome for that key: a later failure (or signalled, cancelled or refused run)
invalidates an older pass (BRAIN-700; before, the older pass was still served). A failed, signalled, cancelled or refused run is never
served, and a cached row never renews the pass it points to.
Every keyed run stores `contentKey` on its history row; a result (pass or failure) keeps it only if the worktree still hashes to the same
key when the run ends (a run that edits the tree, or an edit made while it queued or ran, leaves nothing to serve), and then also
carries `contentKeyVerified: true`.

It gives no key, so the run simply executes, when: the command has no fingerprint or the directory is not a git checkout
with a HEAD; the checkout has a `.gitmodules`; a tracked file is flagged assume-unchanged or skip-worktree (git diff
cannot see edits to it); there are more than 2000 untracked files or more than 64 MiB of them, or one is not a regular
file or symlink; or any git call fails.

**What is not in the key.** Ignored files (`node_modules`, build output, `.env`) and the environment are not. The key says
"same source", not "same machine": a command whose result depends on an env var, the clock, the network or an ignored
file should opt out (below), or its pass can be served when it would now fail.

Opt-outs: `--no-cache`, env `LANE_BROKER_NO_CACHE=1`, `"cache": false` on a lane in `.lane-broker.json` (inherited by
an `undeclaredLanes.as` template's lanes), and global `resultCacheTtlSec` (default `86400`; `0` turns it off; with `knownRedTtlSec` also `0` no keys are
recorded either). Never cached: exclusive lanes, `--detach` runs (they return an id to wait on; they still record a key),
nested runs under an inherited lease, and a runner's `remote-exec` intake.

### Known-red refusal

`lane run` refuses to re-run byte-identical content whose newest real outcome was a genuine test failure. It prints
`lane: identical content failed in <id> at <time> (exit <n>, log <path or "unavailable">); fix the cause, or pass --retry "<hypothesis>" to re-run`
to stderr (nothing on stdout, `--detach` included), exits `79`, and appends a history row with `exit: 79`, `refusedFrom: <id>`,
`runMs: 0` and no `contentKey`. It happens before admission: no ticket, queue entry or lease. Rerunning a failure that cannot
change wastes a lane; the refusal makes the caller state a hypothesis first.

- **Same key, newest outcome decides.** The content key is the Result cache's. Among the history rows with that key (ignoring
  `cachedFrom`/`refusedFrom` rows, rows without finite `startedAt`/`endedAt`, and rows that ended in the future), the greatest `endedAt` wins; on a tie the
  later row in the file does. A pass within `resultCacheTtlSec` is served, a qualifying red within `knownRedTtlSec` is refused, and
  anything else (a newer infra, signal or cancel row, a red that does not qualify, an expired row) runs.
- **A qualifying red** has an integer exit that is not `0`, not in `{64, 69, 75, 76, 79, 124, 126, 127, 130}` and below `128` (126/127: the command could not be executed or found, which a remote spawn error is reported as); no signal, `cancelled`,
  `error` or `reason`; and `contentKeyVerified: true` (the tree still hashed to the key when the run ended). A remote result also needs
  `remoteKind: "completed"` and `remotePhase: "command"`, so a failed dependency install or setup is never a test failure. Rows
  written before this release carry no `contentKeyVerified`, so they never cause a refusal (they can still be served as passes). A runner row with `groupReaped: true` (leftover processes had to be killed) is neither served nor refused. A runner's red that ran inside a `systemd-run` CPU scope carries no `infraError`, because the scope can fail before the command starts, and neither does exit 126 or 127, which `nice` returns for a command it could not start: a protocol 1 pull run then records no `remotePhase: command` and is not refused, while a protocol 2 `command` phase is written inside the scope and still can be.
- **Bypasses.** `--retry "<why>"` (or env `LANE_BROKER_RETRY_REASON`) runs, bypassing both serving and refusal, and records
  `retryReason` (trimmed, at most 200 characters) on the ticket and history row. `--no-reuse` bypasses both and records nothing extra.
  `--no-cache` and `LANE_BROKER_NO_CACHE=1` skip only pass serving: they do **not** bypass the refusal, and `--detach` runs are refused too.
  A `--detach --id <id>` submission is never answered from history (served or refused): it may be an idempotent resubmission, whose answer is that ticket.
- **Config.** Global `knownRedTtlSec` (default `21600`, 6 h; `0` turns the refusal off). It is independent of `resultCacheTtlSec`: each TTL
  applies to its own answer, and a run gets a key while either is above `0` (both `0`: no keys, as before).
- **Log path.** New history rows record `logPath` (the `--log` override, else the default `<state>/logs/<id>.log`), so the message can name it.
- **What the key does not see.** Ignored files (`node_modules`, build output) and the environment are not in the key. After fixing
  dependencies or the environment with the source untouched, re-run with `--retry "deps reinstalled"`.
- **merge-train** sends `--no-reuse` on every train lane when `lane capabilities --json` lists `reuse-green/1`, so a train run is never
  answered from history.
