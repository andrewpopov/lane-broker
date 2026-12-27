---
kind: reference
summary: The history.jsonl record schema, observed CPU, the OVERRUN flag and lane suggest
---
# History and suggest

### `history.jsonl` record schema

One JSON object per line, appended when a run reaches a terminal outcome. Every field except the identity and timing ones is
additive: readers must ignore unknown keys and tolerate absent ones.

| Field | Meaning |
|---|---|
| `id`, `key`, `repo`, `lane`, `configLane`, `weight`, `resources`, `command`, `headTree` | identity and the declaration (`configLane` only for an ad-hoc lane inheriting a template) |
| `headSha`, `treeClean` | PKG-562: the commit at `lane run` time, and whether the tree (no tracked edit, no untracked non-ignored file) was clean then and when the run ended, on the same HEAD tree. A cache hit is clean only if the run it was served from was. `false` when it cannot be told; absent on a runner, on rows of runs that never ran, and where the run had no content key (cache off, exclusive, both TTLs 0). A refusal or cache-hit row also carries `headSha`. Also absent when the command did not run to its own end (refused, cancelled, lost, supervisor error) and on a row rebuilt from the pull ledger. On a cache hit, `treeClean` describes the submitted tree and the original run, not files the broker writes afterwards. Evidence, not a security boundary |
| `argv`, `receiptRepo`, `snapshotTree` | PKG-562 receipt evidence, nothing publishes it yet. `argv`: the exact command, only when it equals `receiptCommand` (a string array) in the `.train.json` committed as a regular file in HEAD, the run was submitted from the checkout root on a host with a pull queue, the row has `treeClean: true`, and the command started (not stopped in deps or setup). The working `.train.json` must be a regular file of at most 64 KiB. A cached pass records them only when the original row holds the same `argv` and `receiptRepo`. `receiptRepo`: the origin's lowercase `owner/name`, absent when it has none. `snapshotTree`: on a remote run, the git tree id of the files as they were dispatched; it differs from `headTree` when they were not HEAD's (an edit undone later, `remoteExclude`, an omitted symlink, filtered files). A run with no content key, and a SHA-256 repository, record none. Evidence, not a security boundary |
| `configLocal`, `configLocalReason`, `configLocalAccepted` | BRAIN-752: a local run of a non-push-gate lane that is not `remote: true`; the lane's declared `localReason` (when any) and whether it names an accepted need for this machine (same categories as `--local-reason`). Unaccepted prints a warning at run start (never a refusal): set `remote: true` with `remoteSetup`/`remoteDeps`, or declare a `localReason` in the lane config. Distinct from `localReason` below, which is a forced `--local` |
| `executor`, `runner`, `localReason`, `remoteKind`, `remotePhase` | where it ran (`local`/`remote`), which runner, why local, and the runner's result kind/last phase |
| `exit`, `signal` | present on **every** finished row: `exit` is the code (130 for a cancel, `null` when killed by a signal or never run), `signal` the terminating signal or `null` |
| `cancelled`, `reason`, `error` | cancel flag; refusal/reap reason; supervisor-level error text |
| `startedAt`, `endedAt`, `waitedMs`, `queuedAt` | epoch ms; `waitedMs` is queue wait (`null` when unknown) |
| `grantedCpuCores`, `grantedMemoryBytes` | what the lane was charged: the elastic grant, else the declared reservation |
| `requestedCpuCores`, `declaredCpuCores` | BRAIN-550: the CPU admission was asked for (right-sized from history; the declaration otherwise), and the declaration it replaced, present only when right-sizing lowered it |
| `observedCpu` `{peak, mean, samples}`, `observedRssPeakBytes` | heartbeat observations (see above) |
| `cpuSeconds` | CPU seconds of the lease's process tree, an **estimate**: the heartbeat core samples integrated over time, the first reading held back to the start and the last forward to the end. Not rusage: `ps` pcpu is a decayed average and a supervisor cannot read reaped grandchildren's rusage |
| `depsCache`, `depsMs` | remote deps phase outcome (`hit`/`miss`/`skip`) and wall time |
| `remotePhasesMs` | remote runs: `uploadMs` (submitter writing the snapshot), `snapshotMs` (runner receive + verify), `depsMs` (install or deps-cache restore), `setupMs` (`remoteSetup` only; before 0.37.0 it also held deps), `commandMs`, `artifactsMs` (runner collection), `artifactReturnMs` (submitter fetching them back), `queuedMs` (the runner's own admission wait). Each present only when measured; a stage that did not run, or an older runner, leaves its key out |
| `remoteArtifacts`, `remoteArtifactsWarning` | returned artifact names / why they were not |
| `remoteOmittedSymlinks`, `remoteOmittedSymlinkNames` | remote runs with `remoteOmitEscapingSymlinks`: how many escaping symlinks the snapshot left out, and the first 10 paths |
| `priorityRequested`, `priorityAdmitted`, `priorityDemoted`, `effectiveRankAtStart`, `scoreAtStart` | priority audit (admitted tickets only) |
| `contentKey`, `cachedFrom` | BRAIN-549: the run's result-cache key (on every keyed run; a pass keeps it only if the worktree still matched at the end), and on a cache answer the id of the run it was served from (`runMs: 0`, no `contentKey`) |
| `event`, `errorClass`, `errorMessage`, `phase`, `at` | BRAIN-730: a diagnostic row (`event: "supervisor-error"`, `reason: "supervisor-error"`) appended when a supervisor crashes: the error class, its first message line, and the phase it died in (`startup`, `remote`, `queued`, `running`, `finalize`). It has no `exit` and writes no `result.json`; settlement stays with reconcile and the scheduler's dead-supervisor reaping. Every history reader skips rows with `event` set (`readHistoryRows` in `suggest.js`). Count crashes with `event == "supervisor-error"` by `errorClass` |
| `dequeuedDeadSupervisor` | marks a row for a queued ticket whose supervisor died (`exit: null`, `signal: null`) |

A runner's `result.json` carries the same `cpuSeconds` and a `phasesMs` object; the submitter folds them into its own row.

### Observed CPU, the OVERRUN flag and `lane suggest`

Every heartbeat already observes a lease's whole process tree (CPU and RSS). Two
things are now kept from it, report-only: **nothing here is read by admission**.

- **`observedCpu` in `history.jsonl`.** A finished run's row carries
  `observedCpu: { peak, mean, samples }` (cores, 3 decimals) and
  `observedRssPeakBytes`. `peak` is the highest heartbeat reading; `mean` is
  **time-weighted** (each reading is held until the next, so a long quiet stretch
  outweighs a short spike); `samples` is the reading count. Additive: old readers
  ignore the fields. Since BRAIN-425 the supervisor also samples once ~1s after spawn and once when the leader exits, so a run shorter than one heartbeat still has a reading (only a run that ends before that first sample has none). A remote run
  carries them back on the remote result (like `grantedCpuCores`), so the
  submitter's history has them too.
- **`OVERRUN` in `lane status`.** A RUNNING lease whose observed cores stay above
  1.25 x its charged cores (its elastic grant, else its declared `cpuCores`)
  continuously for 2 minutes is marked `[OVERRUN peak <n> for <duration>]`; one
  reading back under the threshold resets the clock, so a single spike never
  flags. Each RUNNING line also shows `cpu <observed>/<booked>`. `--json` adds
  `bookedCpuCores` and `overrun: { sinceMs, observedPeak } | null` per lease.
- **`lane suggest [--repo <name>] [--days N=7] [--json]`.** Groups history by
  repo + lane; for groups with at least 5 finished runs that have `observedCpu`,
  prints the declared `cpuCores` against the p50 and p90 (nearest-rank) of the
  runs' per-run time-weighted MEAN cores (`mean p50/p90`), with the same of the
  PEAK cores (`peak p50/p90`) shown as information only. `suggested = ceil(p90 mean)`,
  never below 1 core. The basis is the mean because admission charges the booked
  cores for a lease's whole life and OVERRUN means sustained >1.25x for 2 minutes;
  a peak is a brief spike (a parallel tsc or lint step), so sizing from it books
  capacity no run holds for more than seconds. `--json` carries `meanP50`/`meanP90`
  alongside `p50Peak`/`p90Peak`. (The floor: config
  accepts any positive `cpuCores`, so 0.5 is legal; the UNDER/over label is judged on
  the unclamped ceil(p90 mean), so an idle lane booked at 0.5 is not flagged under-booked).
  The declared figure is the newest row's. `UNDER-BOOKED` means
  the unclamped p90 exceeds 1.25 x declared (`OVERRUN_FACTOR`, the tolerance OVERRUN
  uses, so both reports agree on "over its booking"; ceil rounding alone, like a p90
  of 4.15 on a booking of 4, is `ok` though `suggested` still shows 5);
  `over-booked` means suggested <= 0.5 x declared. Rows without `observedCpu`
  (older history, sub-heartbeat runs) are skipped and counted in the last line.
  **Memory drift (BRAIN-3504).** Each group also reports the declared `memoryBytes`
  (newest row's) against the cgroup peaks (`observedCgroupMemoryPeakBytes`) of its
  succeeded (`exit` 0) runs: `memoryRuns`, `memoryP90Bytes`, `memoryMaxBytes`,
  `suggestedMemoryBytes`, `memoryOutlier` and `memoryVerdict`. `suggestedMemoryBytes` =
  max(p90 x 1.5, 256 MiB), raised to max + 15% when max <= 2 x p90, rounded up to
  0.25 GiB; when max > 2 x p90 the outlier is not floored and `memoryOutlier` is true
  (text marks it `!`). `under-booked`/`over-booked` need the suggestion to differ from
  declared by >= 25% and >= 0.5 GiB; fewer than 5 such runs is `insufficient-data`
  with no suggestion. Memory peaks are grouped by the same lane key but independently
  of `observedCpu` (a run that ends before its first heartbeat still counts); a lane
  with memory peaks and no CPU group is listed in `memoryGroups` in `--json`. The text
  output prints each group's memory as its own `mem declared→suggested (p90/max, n)
  verdict` line after the unchanged CPU line (`!` marks an outlier), and memory-only
  lanes after the groups. Since PKG-716 `lane run` reserves memory from the same peaks
  ([cpu-claims.md](cpu-claims.md#learned-memory-reservations-pkg-716)), and the
  declared figure here is the newest row's `resources.memoryBytes`, so once a lane has
  learned its memory `declared` shows the learned reservation, not the config value.
  An ad-hoc lane name that inherits a declared lane (`undeclaredLanes: {"as": ...}`)
  records `configLane` on its history row (only when it differs from `lane`), and
  `lane suggest` groups by `configLane ?? lane`, reporting how many ad-hoc names were
  folded in. Older rows without it that are too few to report on their own pool by
  identical `cpuCores`+`memoryBytes`+`minCpuCores` within a repo, labelled `(by resources)`.
  Two rules keep the mean honest (BRAIN-371). **Short runs:** a run under 2 minutes
  (`OVERRUN_MIN_MS`, the same bar OVERRUN uses) is excluded and counted as
  `shortRunsExcluded`, because its mean is mostly process startup, not sustained load
  (jun `focused` runs have a ~5 s median). A group left with fewer than 5 sustained
  runs prints `insufficient sustained runs (N short excluded)`, and in `--json` has
  `suggestedCpuCores: null` and `verdict: 'insufficient'`. **Elastic grants:** a row
  with `grantedCpuCores` was granted that many cores (possibly below declared) and its
  workers sized from the grant, so its raw mean understates need (rouge sim: declared
  4, granted 2, mean ~2). Its need is `mean / granted x declared` (declared being that
  row's own `cpuCores`), used in place of the mean for the percentile; peak stays
  unscaled. `elasticRuns` counts such rows and `grantedBelowDeclaredPct` is the share of
  sustained runs granted below declared; text output appends
  `elastic: X% of runs granted below declared` when it is above 0. Rows that can't be
  measured are excluded and counted, never guessed: `unfinishedRuns` (no finite start or
  end time) and `malformedRuns` (an elastic row whose declared cores aren't a positive
  number). So no NaN reaches the output.
  It never edits config.

Resource backfill events are explicit `lane-broker-head-block` lines in
`admission-decisions.log`, written after the lease is published:
`resource-backfill-start skipPast=<head> count=<n>`, `resource-reserved`, and
`resource-idle-exempt`. `current=start:ok` is not an admission signal for them.
`lane status` shows a `resource-blocked:` line (count/limit, reserved,
projected vs budget) while the head has a record. A futile head's parenthetical
names the real cause (BRAIN-1510): `external load alone exceeds budget` only
when external CPU is over the budget; otherwise the head-of-line ticket is
larger than the capacity external load leaves (`head-of-line ticket (N cores)
larger than remaining capacity (M cores)`), and a memory-futile head names
memory. Backfill stays open either way — a ticket that fits the remaining
capacity is admitted past the futile head.

Assumptions and limits. Backfill selection looks at CPU claims only; it does not
pre-check memory, so a small-CPU, large-memory ticket can be selected and then
denied by normal memory admission, holding back larger-CPU tickets meanwhile.
Nothing guarantees the head ever starts if external CPU never drops or a lease
never ends; the reservation only stops it being overtaken. A back-to-back CPU
sample whose counters did not advance reuses the last valid measurement while
it is younger than `sampleMs/2`, but only when the read itself is valid and its
counters are exactly unchanged on the same raw core count (a malformed or
regressing read, or a topology change, stays unavailable) (and does not advance the CPU gate's
hysteresis) rather than reading as "unavailable, admit". Supervisors only
enforce the reservation once running the new version: during a mixed-version
rollout an older supervisor can still backfill past a reserved head.

**Load gate**: closes immediately when the 1-minute loadavg exceeds
`loadClose`; reopens only after `loadOpenSamples` consecutive samples (spaced
`sampleMs` apart) below `loadOpen`. This hysteresis means a single low sample
right after a spike does not reopen it. The gate is always sampled and always
logged, but with `admissionLoadGate: false` (the default) it is
**informational only** — it never denies a start, `lane status` marks its
line `[informational]`, and the admission log carries `loadGateIgnored=true`
whenever a closed gate would otherwise have mattered. Set
`admissionLoadGate: true` to make it a hard gate again.

**Memory brake**: an always-on, unconditional check — not gated by
`admissionLoadGate` — that denies a start (`memory-critical`) when macOS
reports `kern.memorystatus_vm_pressure_level` as critical. A missing or
non-critical reading (including on non-macOS platforms, where this is always
a no-op) never denies.

**Reentrancy**: the supervisor exports `LANE_BROKER_LEASE=<id>` and
`LANE_BROKER_KEY=<key>` to the child. A nested `lane run` reuses the inherited
lease (no new acquisition, no deadlock) when either:
- it requests the *exact same* key, or
- it requests lane `prepush` under an inherited lease of the *same repo*
  (any lane) — so a pre-push hook wrapped in `lane run --lane prepush` works
  regardless of which lane it nests inside.

A reentrant run may not *widen* the inherited lease's weight, CPU reservation,
or memory reservation. Any other nested key — a
different repo, or a different lane that isn't `prepush` — is refused with
exit `64`; v1 has no general lane hierarchy.

**Reading a finished job's result (`lane result <id> [--json]`, BRAIN-1198).** Prints the stored result record
(`<state>/results/<id>.json`: `{ exit }` or `{ signal }`, plus whatever the settling path added, such as `reused`,
`reconciled`, `reason`, and `ranOn` once the command started, see [Where a lane ran](../../README.md)) verbatim as one JSON object line on stdout with `--json`, or one summary line without. It only
reads state and takes no lock, and creates nothing (the pull-ledger lookup does not fsync or create directories). Because the supervisor writes the result before it removes the lease, and admission moves a ticket between queue, pending and lease, a single pass can see neither: the lookup re-reads result then live state up to 3 passes, 5 ms apart, before answering `83`. Callers detect support through the `result/1` capability (`lane capabilities --json`). Exit `0` found (the job's own exit is in the record, not the exit code), `82` known but not
finished (same notion of "known" as `lane wait`), `83` unknown id (confirmed absent from the result, lease, attempt, pending, queue and pull ledger), `84` state unreadable (a result file or live record that is malformed or cannot be read, named on stderr; never reported as 83), `2` a malformed id or arguments (rejected before any
file is read). Use it instead of reading `results/` directly.

**Checking an inherited lease (`lane lease-check <id>`, BRAIN-553).** A non-empty
`LANE_BROKER_LEASE` proves nothing: anyone can set it, and a hook that runs its suite
directly whenever it is set lets a made-up value skip the queue. `lane lease-check
"$LANE_BROKER_LEASE"` exits `0`, printing nothing, only when the id names a live lease
on this host: a lease record exists, it was written this boot, it is `RUNNING`, and its
supervisor is the process that took it (start time compared, so a reused pid does not
count). Admission records the kernel boot ID alongside the timestamp. Lease checks and
reaping use the kernel ID when both sides have one, so a clock correction cannot
invalidate a running lease. Records without a kernel ID use the boot timestamp. If a recorded
kernel ID cannot be checked, process identity decides. Anything else (no record, `ORPHANED`, a dead supervisor, an earlier boot, an
empty or non-ticket-id argument, a missing or extra argument) exits `1` with one line
on stderr: `lane lease-check: <id> is not a live lease on this host (<reason>)`. A job
on a remote runner needs no special case: `remote-exec` scrubs the submitter's lease
and admits the job through the runner's own broker, so the job's `LANE_BROKER_LEASE`
is the runner-local ticket (`remoteLaneId`), leased in the runner's state dir. A nested
reentrant `lane run` passes the outer lease id through, which checks as live. A hook
feature-detects the command with `lease-check/1` in `lane capabilities --json`.
