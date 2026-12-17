# @andrewpopov/lane-broker

A machine-wide **test-lane coordinator**. Agents on a shared laptop run heavy
test suites with no awareness of each other; `lane run` serializes conflicting
lanes, caps how many heavy lanes run at once, and refuses to start new work
while the machine is already overloaded — instead of every agent guessing.

The scheduler uses Node primitives (Node ≥ 20); the optional Postgres store uses the `pg` dependency listed in `package.json`.

## Install

**Do not `npm install -g github:owner/repo#tag` directly.** On npm 11.9.0 /
node 24 that form can exit 0 while leaving a dangling symlink into npm's own
git-clone cache — an empty package directory with no `bin/lane.js`, even
though `npm ls -g` still reports the right version. npm later prunes that
cache and `lane` breaks machine-wide. Pack first, then install the tarball:

```sh
tmp=$(mktemp -d)
(cd "$tmp" && npm pack "github:andrewpopov/lane-broker#v0.58.0")
npm install -g "$tmp"/*.tgz
rm -rf "$tmp"
```

This installs the `lane` command. Verify it by running it, not by reading a
version — `lane --help` must actually work, and after any upgrade check that
the installed source really changed (the version string can be correct while
the code behind it is stale, which is exactly how a merged fix goes
unnoticed).

Do not reinstall while lanes are running: `npm install -g` replaces the
package directory, and a supervisor that lazily imports a module afterwards
exits with `supervisor exited unexpectedly with no result`. Wait until
`lane status` shows nothing RUNNING or queued.

## Use

```
lane run --repo rouge --lane default -- npm test
lane run --repo rouge --lane lint    -- npm run lint
lane run --exclusive --exclusive-purpose upgrade --exclusive-deadline 20m --lane upgrade -- ./upgrade.sh   # whole-host maintenance (BRAIN-695)
lane --version | lane version           # prints `lane <version>` from the package's own package.json (BRAIN-1948)
lane status [--json] [--no-reconcile]
lane status --dispatch-key <key> [--json]   # the ticket a dispatch key names: id, state, host (PKG-438)
lane run --repo rouge --lane e2e --class darwin+browser --avoid-host evo-x2 -- npm run e2e   # hard placement constraints, pull queue only (PKG-439)
lane capabilities --json
lane suggest [--repo <name>] [--days 7] [--json]
lane report cost --repo zirkbot,jun --since 2026-10-01 --until 2026-10-08 --prs zirkbot=z.json,jun=j.json [--json]   # gate-cost scorecard (BRAIN-529)
lane report losses --since 2026-10-01 --until 2026-10-08 [--repo zirkbot] [--json]   # runner losses and re-dispatches (BRAIN-350)
lane report placement --since 2026-10-01 [--until 2026-10-08] [--json]   # how accurate the finish model's own predictions were (BRAIN-899)
lane cancel [--force-settle] <id>
lane lease-check <id>                    # exit 0 only if <id> is a live lease on this host (BRAIN-553)
lane priority <id> high|medium|low       # re-tier a queued ticket in place (BRAIN-518)
lane wait <id> [--timeout 5m]
lane result <id> --json                  # read a finished job's stored result; exit 0 found, 82 not finished, 83 unknown, 84 state unreadable (BRAIN-1198)
lane pause "reason" | lane resume
lane drain ["reason"] | lane undrain       # take a runner out of remote rotation (BRAIN-520)
lane migrate-scheduler [--dry-run | --when-idle [--timeout <duration>]]
lane gc [--dry-run] [--max <n>]
lane reconcile [--now] [--json]          # settle ORPHANED-REMOTE attempts from their runners (BRAIN-515)
lane pull check [--json]                 # may pull dispatch be enabled against this storage (BRAIN-1036)
lane doctor --dispatch-only [--node <runner>] [--repo <owner/name>]   # is this home a node's dispatch-only submitter (BRAIN-1853)
lane runner [status] [--json]            # each runner's state, last-ok age and lost-settle time (BRAIN-597)
lane runner watch                        # one heartbeat tick (ping every runner, then one reconcile sweep); schedule it every 60 s
lane runner offline <name>               # mark a configured runner offline (state file, config untouched); `online <name>` clears it (BRAIN-1057)
lane runner prewarm [--lane <n>] [--runner <n>] [--dry-run]   # warm a runner's per-machine caches with a lane's remoteSetup (BRAIN-649)
```

Monitoring collectors can use `lane status --json --no-reconcile` to report
orphaned remote attempts without starting a detached reconcile sweep.

When the state root is a read-only mount (EROFS, e.g. a sandbox), `lane status` skips the
stale-lease reap and the reconcile sweep rather than waiting out the 5 s lock timeout,
reads a missing subdir as empty, reports from the persisted files, sets `readOnly: true`
in `--json`, notes it on stderr and exits 0. Any other refusal to write (EACCES from a
wrong owner) and a lock timeout behind a live holder set `lockError` (with `code` for the
former) and exit 1. `lane remote-probe` marks a read-only snapshot `stale`.

`lane status` adds `  log file unchanged for <duration>` to a RUNNING line once the
lane's log file mtime is 5+ minutes old (`logAgeMs` in `--json`). Report-only: it
describes the file, not the child (a capped log stops changing while the child
keeps writing; a quiet build looks identical to a wedged one), and never
triggers a cancel.

`lane status` says what each queued ticket is waiting on, taken from the scheduler's
own `tryStart` outcome rather than re-derived: a line `head <id8>: waiting on <label>
for <duration> (checked <duration> ago)` (or `no recorded wait yet`), and a
`  waiting: <label>` suffix on each QUEUE line (`wait: { reason, label, since, at }`
per queued entry in `--json`). The record is one file per ticket,
`<state root>/waits/<id>.json`, written by the supervisor polling that ticket after it
releases the lock, only when the reason changes or the record is a minute old. It is
removed when the ticket starts or ends, and files of tickets no longer queued are
pruned by the next admission pass; status ignores them. Telemetry only: admission
never reads it.

**Where a lane ran (PKG-402).** Whichever supervisor spawns the command writes one line to the lane's log, and to
`lane run`'s stderr when it waits, just before the command's first output:
`lane: executing on <host> via <local|push|pull> (ticket <id>, cpu <n>, mem <m>[, runner <name>])`. `<host>` is that
machine's hostname; `<id>` is the ticket `lane run` printed, also for a remote run, where the runner's own lane id
never appears; `cpu` is the grant the command was spawned with (the same number as `LANE_BROKER_CPU_CORES`), `mem` the
lane's memory claim (its `memoryBytes`, else `defaultMemoryBytesPerWeight` times its weight), and `runner` the runner name a push or pull dispatch used. On a
runner the line comes from the runner's supervisor, so it travels back with the command's output; a runner older than
this records nothing. The result record (`lane result <id> --json`) carries the same fields as `ranOn`:
`{ host, transport, ticket, cpuCores, memoryBytes, runner }` (null where unknown), relayed by push, pull and
`lane reconcile` from the runner's own record. A pull run cancelled after it started keeps `ranOn`, relayed from the runner's
cancelled result. A cancelled push run has none: push brings back no structured runner record for a cancel, and the log line is
output the command could forge, so it is never parsed back. A cached pass, a refusal and a run cancelled before it started have no
`ranOn`, since nothing executed.

Everything after `--` is the command, passed as `argv` (not through a shell —
`spawn(cmd[0], cmd.slice(1))`). Use `sh -c '...'` explicitly if you need shell
features like pipes or globbing.

### `lane run` flags

| Flag | Purpose |
|---|---|
| `--repo <name>` | Repo label, used only as a fallback for the lease key. When `cwd` is inside a git repo, the git identity (`git rev-parse --git-common-dir`) always wins, so the same repo resolves to the same key whether or not `--repo` is passed; `--repo` only determines the key outside a git repo. |
| `--lane <name>` | Lane name (`default` if omitted); looked up in `.lane-broker.json`. If the repo config declares `lanes`, an undeclared name is refused (exit `64`) rather than silently keying on a private, unconflicting lane — unless the repo config sets `"undeclaredLanes": "allow"`, in which case an undeclared name resolves like the no-config-file case (default weight, never remote-eligible) instead of being refused. |
| `--weight <n>` | Override the configured weight for this run; must be a positive number (validated before enqueueing, exit `2` otherwise). |
| `--cpu <cores>` | Override the lane's CPU reservation; fractional cores are supported. |
| `--memory <size>` | Override the lane's memory reservation, e.g. `768MiB` or `4GiB`. |
| `--id <ticket-id>` | With `--detach` only: a client-supplied ticket id (`[A-Za-z0-9._-]`, up to 128 chars) that makes the submission idempotent. An id the broker already knows (queued, leased, finished or mid remote attempt) is returned as the same ticket: no new queue sequence and, for a remote-eligible lane, no second dispatch (the check runs before any probe). A remote-eligible lane needs a UUID id. A UUID is stored and printed in lowercase whatever case you pass, and `lane cancel`, `wait`, `result`, `lease-check` and `priority` accept either case. |
| `--dispatch-key <key>` | PKG-438: a caller-supplied idempotency key (1-200 chars of `[A-Za-z0-9:._/-]`, global: namespace it, e.g. `train:<repo>:<attempt>:<shard>`; invalid exits `64`). The pull queue keeps one live ticket per key: a resubmit returns it instead of queueing another, also after the first `lane run` was killed, and a finished ticket keeps the key, so its result is reported and it never runs again. Needs the pull queue: a run that would go local, to a push runner or the legacy flow, or a queue below migration 012, is refused (exit `76`), never run unkeyed. Idempotency lasts as long as the queue keeps the ticket row (`lanePull.rowRetentionMs`, 7 days by default): use attempt-scoped keys and never resubmit one after that. Exclusive with `--id`. Look the ticket up with `lane status --dispatch-key <key>`; see docs/guides/lane-dispatch-db-runbook.md. |
| `--class <platform[+tag...]>` | PKG-439: a capability class, a hard claim filter: `darwin`, `linux` or `win32`, optionally followed by `+tag` runner capability tags (`linux+browser`; tags `[a-z0-9][a-z0-9-]{0,62}`). Only a runner whose recorded platform is the class's, and whose tags include the class's tags, may claim the ticket; a runner with no platform recorded never claims one. The class is stored lower-case with its tags sorted and de-duplicated. See "Placement constraints" below. |
| `--avoid-host <host>` | PKG-439: repeatable. A runner id (`lane_dispatch.principals.host`, e.g. `evo-x2`) that must never claim this ticket. Hard, unlike the soft `avoidTags`: it holds however long the ticket waits. Spellings are lower-cased and mapped through the config's `hostAliases`; the queue refuses (exit `76`) an id it has never known. |
| `--target-host <host>` | PKG-439: an alias of `--runner`, a `host:<host>` pin (a quarantine canary or a confirmation on a named host). Mapped through the config's `hostAliases` like `--avoid-host`, and may not also be `--avoid-host` (exit `64`). A runner the queue has no principal for exits `76`, as for `--runner`. |
| `--priority high\|medium\|low` | BRAIN-380 priority tier (default `medium`). Beats env `LANE_BROKER_PRIORITY`, which beats the lane's `priority` in `.lane-broker.json` (an `undeclaredLanes.as` template passes its tier on), which beats `medium`. Any invalid value from any of the three exits `64`. See "Priority (foundations)" below. |
| `--group <id>` | BRAIN-894: shards of one job share one slot of the per-repo high cap (see "The high cap"). Invalid id exits `64`. |
| `--exclusive` | BRAIN-403 v1: claim the whole host for this run. A maintenance class (host upgrade, calibration), not a way to run tests: it requires both `--exclusive-purpose` and `--exclusive-deadline` (exit `64` without). See "Exclusive lanes (BRAIN-403 v1)" below. The lane config key `lanes.<name>.exclusive: true` does the same. |
| `--exclusive-purpose upgrade\|calibration` | BRAIN-695: why the run needs the whole host. Config key `exclusivePurpose`. Without `--exclusive` it exits `64`. |
| `--exclusive-deadline <dur>` | BRAIN-695: the hard limit on an exclusive run, from 60000 ms to 2 h: an integer in ms, or `30s`, `20m`, `2h`. Config key `exclusiveDeadlineMs` (integer ms). Without `--exclusive` it exits `64`. Not `--timeout`, which only stops *waiting* (exit `75`). |
| `--tag <tag>` (repeatable), `--runner <name>` (alias `--target-host`) | PKG-468: tags this one ticket requires of a runner, added to the lane's `requiresTags`; `--runner x` is `--tag host:x`. See "Pinning a run to a runner" below. Needs a remote-eligible lane (exit `64` otherwise); no online runner can claim it: exit `76` with `waiting: no online runner has [host:x]`. |
| `--deadline <dur>` | BRAIN-940: this run's wall-clock deadline, from 60000 ms to 24 h: `90s`, `20m`, `6h`; a bare number means seconds, as for `--timeout`. Beats the lane's `deadlineMs` and the global one (see "Run deadline" below). Out of range or not a duration exits `64`; so does a run inside an inherited lease (a reentrant or nested run), where the enclosing run owns the deadline. |
| `--no-cache` | BRAIN-549: run even if the same command already passed on identical content (env `LANE_BROKER_NO_CACHE=1` does the same). See "Result cache" below. |
| `--no-reuse` | BRAIN-700: answer nothing from history: neither a cached pass nor a known-red refusal. Advertised as capability `reuse-green/1`. See "Known-red refusal" below. |
| `--retry "<why>"` | BRAIN-700: re-run content that already failed (env `LANE_BROKER_RETRY_REASON`; the flag wins; blank is usage exit `2`). Also bypasses serving a pass. The reason is recorded on the history row as `retryReason`. |
| `--detach` | Print the run id and return immediately instead of waiting. |
| `--timeout <duration>` | e.g. `30s`, `5m`, `500ms`. Exit `75` if not finished in time — see below. |
| `--allow-local-sim` | Override a lane's `localRefused: true`. |
| `--log <path>` | Override the default log path. |
| `--local` | Never dispatch to a remote runner (same as `LANE_BROKER_LOCAL=1`). On a remote-eligible lane it is **ignored with a stderr warning unless a reason is given** (BRAIN-547, below). |
| `--local-reason "<why>"` | BRAIN-547: why this command needs this machine. Implies `--local`; same as env `LANE_BROKER_LOCAL_REASON`. BRAIN-724: refused (exit `64`) on a remote-eligible lane unless it names an accepted need (below). |

**`--local` needs a reason on a remote-eligible lane (BRAIN-547).** Pinning test work to the local machine
defeats remote placement, so `--local` / `LANE_BROKER_LOCAL=1` alone on a lane that would otherwise run on a
runner prints `lane: --local ignored for remote-eligible lane <lane>: ...` and the ticket is placed normally.
Pass `--local-reason "<why>"` (or set `LANE_BROKER_LOCAL_REASON`) for a command that genuinely needs this
machine (ssh, `gh`, `lane`, paths outside the worktree); it stays local and the history row records
`localReason: "forced-flag"` (`"forced-env"` when only env vars were used) plus `localReasonText`. Lanes that
are not remote-eligible are unchanged: `--local` is accepted silently. The runner side of `remote-exec` sets
its own reason internally.

**The reason must name a real need for this machine (BRAIN-724).** A runner gets a snapshot of the worktree,
installs and builds its own deps, and returns the lane's declared `remoteArtifacts`, so "the worktree lives
here", "uses the dist built here" and "screenshots must land here" are not reasons. On a remote-eligible lane
`lane run` refuses (exit `64`, nothing queued) a `--local-reason` / `LANE_BROKER_LOCAL_REASON` that matches none
of the accepted categories (case-insensitive): `ssh`/`scp`; `gh`; the `lane` CLI; a browser rendering on this
machine; an input not in the snapshot (gitignored, local-only, unpublished); a path outside the worktree; git
history; `docker`; Mac hardware or toolchain (Xcode, iOS simulator, macOS, iPhone, USB); Andrew's approval. Drop
`--local` and put a missing build step in `remoteSetup`, or the output that must come back in `remoteArtifacts`.

**A remote-eligible command may not name a path that exists only on this machine (BRAIN-721).** A runner gets a
snapshot of the worktree, so an argv (or `sh -c` script) naming an existing absolute path under `/private`,
`/var/folders`, `/tmp`, `/Volumes`, `/Users`, `/opt/homebrew`, `/Library` or your home dies there with exit 2/127.
`lane run` refuses it before admission with exit `64` and no ticket. A path into the worktree itself is refused with
the cwd-relative path to use instead; anything else must be copied into the worktree or the run pinned with
`--local --local-reason`. `remote:false` lanes and forced-local runs are not checked; a dispatch-only host checks
every run and offers no `--local`. `$HOME` and `~` are not checked (the runner's shell expands them).

**Every run gets a detached supervisor**, always. `lane run` spawns it, then
only *waits* on the supervisor's result file. If the calling agent (or its
10-minute tool ceiling) kills the `lane run` process, the supervisor and the
running suite are unaffected — `lane status` still shows it RUNNING, and a
later `lane run` on the same key waits behind it. `lane wait <id>` reattaches;
this is the sanctioned way to outlive a short tool ceiling on a long lane.
`lane wait` on an id that is neither queued, leased, nor resulted fails fast
(after a short grace period, to avoid racing a `lane run --detach` that
hasn't finished enqueueing yet) rather than blocking forever on a typo.

**Foreground `lane run` streams the child's output live**, stream-separated:
the child's stdout goes to `lane run`'s own stdout, its stderr to `lane
run`'s own stderr, exactly as if the command had been run directly — and
`--log` keeps writing the same bytes to a file regardless. If the caller
disappears (killed, or the tool ceiling above), the lane keeps running and
logging normally; nothing is lost except the live view. `lane wait` and a
`--detach` run do *not* stream — a `--detach` caller returns before the
child even starts, and `lane wait` reattaches to a run whose supervisor was
never told to forward to it — both still get the `--log` file.

## Config

**Global** — `$LANE_BROKER_HOME/config.json` (default
`~/.config/lane-broker/config.json`):

```json
{
  "version": 1,
  "capacity": "auto",
  "schedulerMode": "active",
  "cpuAdmissionPercent": 75,
  "cpuReserveCores": 1,
  "preemptibleNiceMin": 1,
  "preemptibleShare": 0.8,
  "memoryReserveBytes": 2147483648,
  "defaultMemoryBytesPerWeight": 1073741824,
  "loadClose": 15,
  "loadOpen": 11,
  "loadOpenSamples": 3,
  "sampleMs": 5000,
  "resourceSkipLimit": 3,
  "resourceIdleOvershootCores": 1,
  "floorOvershootCores": 6,
  "admissionLoadGate": false,
  "laneNice": 10,
  "localExecution": "allowed",
  "priorityNice": { "high": 5 },
  "noProgressTimeoutMs": 0
}
```

`hostAliases` (default `{}`, PKG-439): `{"WinTop-WSL": "wintop"}` maps the spellings `--avoid-host`, `--runner` and `--target-host` accept to one runner id each (keys lower-case; values runner ids; no key may also be a value); see "Placement constraints".

By default lane-broker detects the resources visible to its process and
actively reserves CPU and memory before starting a worker. On Linux this
includes cgroup v2 quota, CPU-set, and memory limits; WSL is treated as Linux.
On a cgroup host, available memory is `memory.max` minus `memory.current` less the
reclaimable `inactive_file` page cache from `memory.stat` (BRAIN-385), so cache is
available, not used; a capped unit no longer needs a raised `MemoryMax`/`MemoryHigh`
drop-in (the wintop workaround) to avoid stalling its own queue.
On macOS it uses the logical CPUs visible to Node; available memory is sampled
via `vm_stat` (free + inactive + speculative pages), because
`os.freemem()` counts only free pages and undercounts available memory by an
order of magnitude on macOS. `capacity: "auto"` derives the legacy weight cap
from the detected CPU budget. A numeric capacity remains supported as an
additional compatibility cap.

`lane remote-probe` reports `capacity.memoryAdmissibleBytes` (BRAIN-653): the most
memory a new ticket could ever be admitted with once the runner's own leases drain,
that is available memory plus the memory its leases observably hold, minus
`memoryReserveBytes`. The gap to the static budget is memory held by processes outside
the broker (for example a fleet worker). It is null when budgets are not enforced
(shadow mode); a runner that predates it omits it and the client falls back to the
static check. Placement treats a lane whose `memoryBytes` exceeds it as never-fits:
that runner is skipped, and when every runner is never-fits the existing
`neverPlaceable` refusal applies instead of a wait that cannot end. The figure is a
point-in-time reading, so a transient outside-memory spike can read as never-fits.

`cpuAdmissionPercent` and `cpuReserveCores` retain CPU headroom for interactive
work. `memoryReserveBytes` is held back from worker reservations and current
available memory. Legacy lanes without explicit resource values reserve one
CPU core per weight unit and `defaultMemoryBytesPerWeight` bytes per weight
unit. Set `schedulerMode` to `"shadow"` to log resource decisions without
enforcing them.

`preemptibleNiceMin` (default `1`; `0` disables) and `preemptibleShare`
(default `0.8`, `0`-`1`): CPU spent by *lower-priority* processes does not stop
a lane from starting, because the kernel runs the lane ahead of them. A
process is preemptible only when its nice is STRICTLY GREATER than the nice the
candidate lane will run at (its ticket's `nice`, else this host's `laneNice`)
and at least `preemptibleNiceMin`; equal-nice load is a peer and counts in
full. Each is measured by identity over the same window as the host busy
sample: the sampler diffs every process's cumulative CPU time (Linux
`/proc/<pid>/stat` utime+stime, macOS `ps time=`) against the previous reading
keyed by pid plus start time, kept in the `cpu-sample.json` sidecar. A process
with no previous reading, or a reused pid, contributes 0. Processes in a held
lease's tree (process group, descendants, the BRAIN-419 recorded set) are never
preemptible whatever their nice; if a held lease's tree is not known yet or the
process table is unreadable, nothing is preemptible (fail closed). Admission
(the CPU gate's busy percent, `externalBusy`, and the projected-over-budget
check) uses `hostBusy - preemptibleShare * preemptibleBusy`, clamped to the
busy figure; the share is a safety floor, so at 0.8 a fifth of lower-priority
load still counts and a truly saturated host is never read as empty.
`lane status` shows `host CPU: <busy> busy cores, <n> preemptible` from the
last sample, and the admission log line carries `preemptibleBusy=` beside
`hostBusyCores=` and `externalBusy=` whenever it is non-zero. `LANE_BROKER_CPU_BUSY_FILE` accepts an
optional third field, `hostBusy,cores,preemptibleBusy`.

**Reading status: external CPU (BRAIN-463).** When `host CPU` is high but few slots
are used, `lane status` names the culprit instead of leaving you to trace `ps`:

```
external CPU: 12.00 busy cores outside any lease, top process trees:
  4.10 cores  pid 4821  xargs -P4 -n1 node --test  (cwd /work/tree)
admission starved by external CPU for 3h12m
```

The list is the top 5 process trees outside every held lease, ranked by cores over
the last sample window. A tree is reported against its topmost ancestor that is
not init/launchd, a shell or a terminal (so `zsh -> xargs -> timeout -> node
--test` with four workers is one entry with the summed cores). Lease trees, lease
supervisors, the status process and kernel threads are excluded; if a held lease's
tree is not known yet the list is empty rather than guessed. It reads the
per-process window the CPU sampler already stores (`cpu-sample.json`), so status
runs no extra scan, plus one command lookup for the few pids shown. `cwd` appears on
Linux only (`/proc/<pid>/cwd`); on macOS `lsof` costs seconds, so it is omitted. The
window is as old as the last admission poll, so an idle broker shows an old picture.

`admission starved by external CPU for <duration>` appears while admission denials
are `projected-over-budget` and external busy is at least 25% of the CPU budget. The
start is kept in `external-starved.json`, refreshed by each such denial, cleared by
any admission or by a denial the lanes themselves explain, and ignored once it has
gone unrefreshed for `max(30s, 6 * sampleMs)`.

`lane status --json` gives every queued and running entry `remoteOwner`: the submitter's ticket id when this broker is a
runner holding a remote-exec ticket for someone else, otherwise `null`.

`lane status --json` carries `externalCpu: { busyCores, top: [{ pid, cores, cmd,
cwd? }], starvedSinceMs | null }` (`starvedSinceMs` is a duration in ms, like
`noProgressSinceMs`). Exporting it as a metric and alerting on it is a zirkbot
(ops/worker-stats) follow-up and not done here.

`settledDemandEnabled` (default `true`): once a lease is settled (admitted at
least `settledDemandSettleMs`, default 120000, ago, with a fresh observation
and at least two observations in the last `settledDemandWindowMs`, default
180000), admission charges `max(observedNow, clamp(recentPeak *
settledDemandHeadroom, booking * settledDemandFloorFraction, booking))`
(defaults 1.25 and 0.5) instead of its full booking, so a lane that books 4
cores but uses 1 stops starving the queue. Unsettled leases are charged as
before; `false` restores that for every lease. The admission log's
`leaseDemand=<id8>:<cores>(settled|cold)` field shows the basis per held lease.

`historyDemandRaise` (default `true`, BRAIN-454): history may also RAISE a charge. A workload whose p90 peak
exceeds its declared cores is charged `min(host CPU budget, p90)` (source `history:raised`), so an under-declared
lane stops looking cheap; the budget is the one the admission predicate compares against, so a raised charge is
never unadmittable. `false` restores lowering-only.

`historyDemandEnabled` (default `true`) and `historyDemandMinRuns` (default 5): a workload with at
least that many compatible runs in `history.jsonl` (the last 50, no older than 14 days) is charged its
history estimate instead of its declared cores, as an admission candidate and as the cold demand of a
just-admitted lease. A workload is (repo, lane, `cmdFingerprint`, granted cores). `cmdFingerprint` is
recorded on the ticket, lease and history row when the run starts: the sha256 of the JSON of the full
argv, each element with the run's OWN checkout root (git toplevel) rewritten to `<repo>` and its own
`TMPDIR` to `<tmp>`, and nothing else, so the same command from another worktree of the repo is one
workload while another repo's path, a test-file argument, a flag or a number never merges. History rows
written before 0.23.1 have no fingerprint and are ignored, so relief starts from new history. An ad-hoc lane
name may also match the runs of its declared `configLane`, with the same fingerprint. A run counts only if it
succeeded, ran on the local executor, and was granted exactly the candidate's declared cores (a 1-core run
says nothing about an 8-worker candidate). The estimate is the p90 of the per-run PEAK observed cores,
floored at 0.5 and capped at the declaration, so a bursty lane is charged its burst. There is no repo-wide
pool, and no compatible history means the declaration. The settled-demand allowance above is unchanged and
never capped by the estimate. The snapshot is built before the admission lock is taken (never under it),
carries the config it was built under, and is used only while it matches the locked config and is under 5
minutes old. The admission log shows `candidateEstimate=<n>(history:exact|history:configLane|declared)`, and
`lane status --json` gives each queued ticket `cpuEstimate: { cores, source }`. `false` charges
declarations only.

`admissionLoadGate` (default `false`): whether the load gate is allowed to
deny a start at all. With the default, the gate is still sampled and reported
every poll (`lane status` shows it, `[informational]` suffixed), but it never
blocks a start — not for an idle broker, not for one already holding
non-conflicting leases. Set `true` to make a closed gate hard-deny again
(pre-BRAIN-207 behaviour, including the BRAIN-197 idle exemption).

`deviceGates` (BRAIN-1088, optional; absent means only the default `memory` and `load` gates): worker-side limits on device state. While a gate is closed the pull
agent (`lane agent`) takes no new claim; running work continues, and `status.json` shows `claims: paused:thermal`, `paused:on-battery`
or `paused:battery-low`. Every gate and every threshold is optional, a gate needs at least one, and unknown keys are refused.
`thermal` takes `maxPressureLevel` (0-4; macOS `notifyutil -g com.apple.system.thermalpressurelevel`), `minCpuSpeedLimit` (1-100;
`pmset -g therm` `CPU_Speed_Limit`, Intel Macs only) and `maxTempC` (1-150; hottest `/sys/class/thermal/thermal_zone*/temp`, Linux
only); `power` takes `requireAc` (boolean) and `minBatteryPercent` (0-100, applied only while on battery, so a desktop-like Mac with
a dead battery on AC stays open). `openSamples` (positive integer; default 3 for `thermal`, 1 for `power`) is how many consecutive
clean samples reopen a closed gate; a violating sample closes it at once. The agent samples once per `pollMs` and re-reads
`deviceGates` from the broker config on each sample, so an edit reaches a running agent: it restarts the countdown without reopening
the gate, and an unreadable config keeps the last good thresholds (logged once per distinct error). **An unknown reading is never a
violation**: a sensor the platform lacks (Apple Silicon has no `CPU_Speed_Limit`, WSL has no thermal zones), a missing command, a
parse failure or a failed sample leaves an open gate open and shows as `unknown`. A closed gate holds on a sample with nothing to
judge by (no configured reading known; for `power`, AC state unknown): it neither reopens nor loses its countdown, so editing a
closed gate down to thresholds this platform cannot read holds it closed until a restart or until `deviceGates` is removed. Linux battery
and thermal reads skip unreadable entries and `scope: Device` batteries (a wireless mouse), so a missing file is never read as 0. `lane status` samples live and prints one `device gates:` line; the agent's `status.json` carries each gate's
`{closed, consecutiveOk, reading}` and its textfile metrics `lane_agent_device_gate_closed{gate="thermal|power|memory|load"}` (0/1, active
gates only; the raw gate state, so a closed `load` gate reads 1 even while an idle runner still claims).

**The `memory` gate (PKG-404) is on by default**; `"memory": false` turns it off (and clears local admission's stored state), and
`"memory": {}` or any subset of its keys keeps the defaults for the rest. It closes only on signs the host is paging now, never on how
much sits in swap or the compressor (BRAIN-273: occupancy outlives the pressure, so a recovered host would stay excluded):
`maxVmPressureLevel` (1-4, default 2, so only level 4 closes it; macOS `kern.memorystatus_vm_pressure_level`, 1 normal, 2 warn, 4 critical), `maxPsiSomeAvg10`
(0-100, default 10; Linux `/proc/pressure/memory` `some avg10`, the share of the last 10 s some task stalled on memory) and
`maxSwapMiBPerSec` (0.1-10000, default 10; swap traffic between two samples: macOS `vm_stat` Swapins plus Swapouts at the page size
its header states, Linux `/proc/vmstat` pswpin plus pswpout at the host's page size from `getconf PAGESIZE`, read once, and read only
where PSI is missing). A rate needs two samples that each carry a counter and a time, no more than 60 s apart: a failed read, a switch
from PSI to the fallback, a counter that went backwards (a reboot) or a longer gap gives that sample no rate and starts a new baseline,
so a fresh process judges its first sample by the other signals and a recovered counter is never read as one huge burst. An unknown
page size means no counter, never a guess. **Why 10 MiB/s** (VictoriaMetrics, the 7 days to 2026-11-23, 5-minute rate of
`macos_swap_in/out_bytes_total` on workbook-pro): p50 0.01, p95 4.85 and max 299 MiB/s; above 10 MiB/s 2.5% of the week and above
5 MiB/s 4.5%. That day's thrash (swap 22016/23552 MB, compressor 20757 MB, a train shard about 3x slow until it failed) averaged
14.5 MiB/s with a 54.5 MiB/s peak. The kernel level never left normal (max 1) on any host all week, even at 98% swap, so on macOS the
rate is the signal that actually fires; the kernel level stays as a backstop for critical (4) only. **Why the level default is 2, not 1** (BRAIN-1369, workbook-pro 2026-11-26): the kernel level sat at 2 (warn) for about 3 hours and, against the old default of 1, refused every new local lane while paging was nil (swap traffic about 0.05 MiB/s against the 10 MiB/s bound, 40-48% of system memory free, swap 6.8 of 8 GB occupied). On macOS the level behaves like occupancy, which this gate excludes; real paging is caught by the swap rate (and PSI on Linux). Set `maxVmPressureLevel: 1` on a host that wants warn to close it. `openSamples` defaults to 3. **Unknown never holds the gate closed for good:** after 3 consecutive samples with no
readable signal a closed memory gate reopens and reports `sensor-unavailable` (agent log line, `status.json` `sensor`, and
`lane_agent_device_gate_sensor_unavailable{gate="memory"}`); the other gates keep holding on unknown as described above. The pull agent
stops claiming while the gate is closed (`claims: paused:memory-pressure`) and publishes the readings as
`lane_agent_memory_pressure{signal="vm_pressure_level|psi_some_avg10|swap_mib_per_second"}`. Local admission keeps its own copy of the
same gate in `<state>/memory-gate.json`, sampled under the broker lock and reused for 5 s (which is also its rate window): in
`schedulerMode: "active"` a closed gate denies a start (`memory-pressure`, waiting label "the memory gate") while another lane holds a
lease, like the load gate, so a paging host runs one lane at a time rather than none, and a local-first lane goes to a runner instead.
`lane status` adds a `memory gate: CLOSED` line while it is closed, and its `device gates:` line shows the live rate against the stored
sample. macOS `critical` still denies every start, idle or not (`memory-critical`, BRAIN-207).

**The `load` gate (PKG-440) is on by default**; `"load": false` turns it off and `"load": {}` or any subset of its keys keeps the defaults
for the rest. Pull runners stop claiming while the host is genuinely overloaded (zirkbot reached load 29.6 on 12 logical cores with 4 lanes;
workbook-pro ran an 8-slot runner at load 23 on 12 cores and merge-train's suite took 2 h against a 36-minute median). **Load average alone
misleads** (Linux counts uninterruptible I/O waiters: zirkbot showed load 16 at 56% idle, workbook-pro load 35 at 0.5% idle), so the gate
closes only when BOTH signals hold: the 5-minute load average per logical core (`os.loadavg()[1] / os.cpus().length`) exceeds
`maxLoadPerCore` (0.1-100, default 1.2) AND the host's busy fraction is at least `minBusyFraction` (0.01-1, default 0.85), measured as busy delta over total delta across every logical CPU between two whole-host snapshots about 250 ms apart, uncapped by any cgroup limit. On Linux the snapshots are the aggregate `cpu` line of `/proc/stat` with iowait and steal counted as not busy (so an I/O-bound window reads low), elsewhere `os.cpus()`. A reading that is
unavailable never violates, and like `memory` a closed load gate reopens and reports `sensor-unavailable` after 3 samples missing a signal.
`openSamples` defaults to 3. **Idle exemption:** a runner with no non-terminal execution is never blocked by the load gate, so a runner
always keeps at least one lane ("nothing should ever hold the machine"; a held agent reserves nothing in the queue, and a ticket only this
runner may take would otherwise wait forever); `memory` still blocks when idle. **One claim per tick:** while the load per core is above
80% of `maxLoadPerCore` (the load average lags by about 3.5 minutes and cannot see this tick's own claims) a claim round takes at most one
ticket. The pull agent shows `claims: paused:load`, and `lane status` shows the gate with its readings even while open
(`load ok (load5/core 0.90/≤1.2, busy 50%/≥85%)`). **WSL caveat:** on WSL (wintop, skybox) the loadavg and CPU counters describe only the VM,
not the Windows host it shares, so the gate sees VM-local overload only. It is separate from `admissionLoadGate`, the local scheduler's
absolute 1-minute load gate, which never reaches the pull agent.

```json
"deviceGates": {
  "thermal": { "maxPressureLevel": 1, "minCpuSpeedLimit": 100, "maxTempC": 90, "openSamples": 3 },
  "power":   { "requireAc": true, "minBatteryPercent": 20, "openSamples": 1 },
  "memory":  { "maxVmPressureLevel": 2, "maxPsiSomeAvg10": 10, "maxSwapMiBPerSec": 10, "openSamples": 3 },
  "load":    { "maxLoadPerCore": 1.2, "minBusyFraction": 0.85, "openSamples": 3 }
}
```

`allocationShadow` (default `false`) and `simArmWindowMs` (default `300000`,
positive integer) — BRAIN-379 shadow mode. A lane may declare `"class": "test"`
(default) or `"sim"` in `.lane-broker.json`; an undeclared lane resolved via
`undeclaredLanes.as` inherits its template's class. With `allocationShadow` on,
every locked admission evaluation appends one `lane-broker-allocation-shadow`
line to `admission-decisions.log` (B, per-class used CPU, the 0.15·B test and
0.30·B sim soft locks, arm state, what class-aware allocation WOULD select, the
actual live outcome, per-candidate verdicts), and `lane status` gains an
`allocation` line/object. It never changes a live decision, skip counter or
reservation. The record is written after the broker lock is released, and only
for the head's poll or a poll that actually starts a ticket (to keep the log
small); every queued candidate's verdict (claim, effective and clamped claim,
reservation, and the existing guards that deny it) is in the head record's
`candidates=` list. A `sim` lane's CPU claim is bounded by the host's `classes.sim.capCores`, not
by a per-lane limit (only the general 1024-core bound applies). A sim whose
smallest possible grant (its `minCpuCores` floor, else its claim) exceeds a
host's `capCores` is reported `classCap=class-cap(shadow):cap-cores` and still
starts in `shadow`; in `active` it is denied `class-cap` and, because that never
changes, stays listed as such in `lane status` rather than waiting silently.
Live enforcement (ROG-2181): the guarantee is that a `sim`-class ticket never delays
a waiting test ticket, not a literal start order. Behind a head that is not class
`sim`, a sim starts only through BRAIN-355's safe backfill, which is available on
every path (not just after a conflict-blocked head's skips are exhausted, and it
counts no skip): it must not conflict with the head or anything held, and held
weight + the head's weight + its own must fit capacity. Admission reserves the
head's CPU and memory claim while it is evaluated. A sim is never admitted by the
conflict, capacity or resource skip walks (they step over it, so a later test
ticket still backfills), and `conflictSafeBackfill: false` therefore turns every
sim pass off. A sim reservation owner never overrides a test ticket ranked ahead
of it: its reservation stays dormant until no test ranks above it. Test tickets,
and a sim behind a sim head, behave as before. The shadow snapshot above is
unchanged. `maxConcurrent` stays a ceiling only: a pool lane with a high ceiling
(e.g. 20 `fleet` tickets) is bounded by CPU and memory admission.

The sim arm stamp (`lastSimDemandAt`) lives in `sim-arm.json` in the
state root; a missing or unreadable file means unarmed.

`laneNice` (default `10`, range `0`-`19`): every lane is spawned under `nice
-n <laneNice>` so a heavy test run doesn't starve interactive work on a
shared machine. `0` disables niceing (the bare command is spawned with no
wrapper). A lane's own `nice` in `.lane-broker.json` overrides this. Niceing
changes the launch-failure contract for a missing/non-executable command:
with `nice > 0`, `nice` itself execs and reports the failure, so the lane's
recorded exit is `127` (command not found) or `126` (found but not
executable) instead of the structured spawn-error result a bare (`nice: 0`)
spawn would have produced.

**Per repo** — `.lane-broker.json`, discovered by walking up from `cwd` to the
git worktree root (repo identity is the realpath of `git rev-parse
--git-common-dir`, so every worktree of a repo shares one identity and one
set of leases):

```json
{
  "version": 1,
  "lanes": {
    "default": { "weight": 2, "cpuCores": 2, "memoryBytes": 2147483648 },
    "sim":     { "weight": 2, "localRefused": true },
    "lint":    { "weight": 1, "nice": 15 },
    "e2e":     { "weight": 2 },
    "prepush": { "weight": 2 }
  },
  "conflicts": [["sim", "*"]]
}
```

`conflicts` is a list of `[laneA, laneB]` pairs; `*` means "every other lane
in this repo". Two lanes with the *same key* (same repo + lane name) always
conflict, regardless of `conflicts` — unless that lane declares
`maxConcurrent`. With no config file, there is a single `default` lane of
weight 2.

**Which copy of `.lane-broker.json` (BRAIN-713).** `lane run` reads the config from the repo's **default branch**, through the shared
git dir, not from the submitting worktree's checkout, so a merged lane change reaches every existing worktree at once. The first of
`refs/remotes/origin/HEAD`, `origin/main`, `origin/master`, `refs/heads/main`, `refs/heads/master` that exists wins (even if it lacks
the file); within it the nearest `.lane-broker.json` from `cwd` up to the worktree root is used. When the worktree's own copy is
absent or differs, `lane run` prints one stderr line, `lane run: using .lane-broker.json from <ref> (<blob 7>), not this worktree's
copy; set LANE_BROKER_CONFIG_FROM=worktree to test an uncommitted config`. `LANE_BROKER_CONFIG_FROM=worktree` (the only accepted
value besides unset; anything else exits `64`) reads the worktree's file instead. The history row records `configFrom`
(`default-branch` with `configBlob`, or `worktree-override`); a run on the worktree's own file (no git repo, or no default-branch
config) records neither. A runner (`lane remote-exec`) is unchanged: it reads its snapshot's own file, so a class tightened on main
reaches an old worktree's remote run only once that worktree rebases. The BRAIN-552 approval below follows the same source: a config
read from the default branch is approved against that text, otherwise against `git show HEAD:.lane-broker.json`. The result cache keys a run on that config too
(`configBlob`, or the override), so a merged lane change never reuses a verdict reached under the old one. A `.lane-broker.json`
committed as a symlink is not followed on the default branch (its blob is the link target): commit the file itself.

A top-level `"undeclaredLanes": "allow"` (default `"refuse"`, today's
behaviour) lets an undeclared `--lane` name through instead of refusing it:
it resolves exactly like the no-config-file case (default weight, never
remote-eligible, no `conflicts` entry of its own), except that a declared
lane's `["*", "other"]` conflict still reaches it. This exists so a repo can
declare and remote-enable one specific lane (e.g. `prepush`) while its
sessions keep using ad-hoc lane names for everything else.

`"undeclaredLanes": {"as": "<declared lane>"}` (BRAIN-325) is a second allow
form: an undeclared `--lane` name still keeps its own key and name (the
same-key exclusivity rule above is unaffected — two sessions using the same
ad-hoc name still conflict with each other), but instead of the no-config-file
default it inherits `weight`, `cpuCores`, `minCpuCores`, `memoryBytes`, `nice`, `remote`,
`requires`, `remoteDeps`, `remoteSetup`, `remoteOmitEscapingSymlinks`, `remoteExclude`, `remoteArtifacts` and `remoteArtifactsOn` from the named declared lane. It does NOT
inherit that lane's own named `conflicts` entries or its `maxConcurrent`
(stays `1`) — only the `*` wildcard universe still reaches it, same as plain
`"allow"`. The named lane must be declared and must not be `localRefused`.
This is for a repo where every ad-hoc per-ticket lane (e.g. `zirk812`) should
run at the same size and remote eligibility as one canonical template lane,
without an operator hand-declaring each one. That includes `default` (a bare
`lane run`) when the file does not declare `default` itself (BRAIN-448):
before 0.25.1 the built-in `default` always counted as declared, so it ran
local at weight 2 and ignored the template.

A lane's own `maxConcurrent` (integer >= 1, e.g. `"fleet": { "weight": 1,
"maxConcurrent": 4 }`) relaxes ONLY the same-key rule above: up to that many
same-key tickets may hold a lease at once, each counted individually against
`capacity` and CPU/memory admission (a ceiling is the most that MAY run, not
a reservation — resource admission can still allow fewer). It never relaxes
a declared `conflicts` entry, which stays absolute regardless of either
lane's `maxConcurrent`. Omit it (the default, `1`) for today's exact
behaviour — a lane never declaring it is unconditionally exclusive against
itself, exactly as before this field existed. This is the shape a worker
pool needs (N sim runs at once), not a test lane (which wants exactly one).

A lane's `aging` (boolean, default `true`, ROG-2181) set to `false` stops its
tickets accruing priority age: score and effective rank use the tier alone, so an
old low ticket on that lane can never tie a fresh medium or high one (without it,
aging lets a low ticket tie a fresh high after 3 x `priorityAgeMaxMs`, and the older
ticket wins the tie). An undeclared lane resolved via `undeclaredLanes.as`
inherits its template's `aging`. Use it for a long-running `class: "sim"` lane
that must always queue behind test lanes. Lanes that omit it age exactly as before.

A lane with `localRefused: true` (the `sim` lane by default, matching the
rouge fleet split) is refused on `lane run` unless `--allow-local-sim` is
passed — print a refusal message and exit `69` instead. The message points at
`ROUGE_FLEET_SUBMIT_DSN` (never its value) only for a `class: "sim"` lane.

`localWindow` (global config, default `null`; BRAIN-629) lets named `localRefused`
lanes run on this machine during a window, e.g. the Mac taking nightly
release-candidate e2e. A dispatch-only host (`localExecution: "refused"`, BRAIN-634)
ignores it: nothing runs locally there, window or not.

```json
"localWindow": {
  "schedule": { "timezone": "America/Los_Angeles", "available": [{ "days": ["mon", "tue", "wed", "thu", "fri", "sat", "sun"], "from": "01:00", "to": "06:00" }] },
  "lanes": ["train", "e2e"]
}
```

`schedule` has the same shape as a runner's `schedule`; `lanes` is a non-empty
list of lane names. While the window is open, a listed lane is no longer refused
locally and is placed like any remote-eligible lane that is not `localRefused`
(runner or this machine, whichever placement picks; the window does not force
local). It is evaluated at every placement attempt, so a ticket queued before the
window opens can run here once it opens, and none starts here after it closes. An
unlisted lane (rouge's `sim`) stays refused, and so does a listed lane outside the
window. The placement log line reads `running locally (localWindow 01:00-06:00)`.
`--allow-local-sim` still overrides per run.

A lane's own `nice` (integer `0`-`19`) overrides the global `laneNice` for
that lane only; omit it to use the global default.

`priorityNice` (default `{ "high": 5 }`; keys `high`/`medium`/`low`, values
`0`-`19`, anything else refused by name; `{}` gives every tier `laneNice`):
the nice a lane runs at, by the tier it was ADMITTED at (after the per-repo
high cap). Precedence: the lane's own `nice` > `priorityNice[tier]` >
`laneNice`. The nice a lease actually ran at is recorded as `nice` on the
lease and its history row. A remote-exec ticket resolves it on the runner,
from the runner's own `priorityNice` and the tier in the submitter's header.

A supervisor that is still waiting to start (queued behind capacity or a
closed load gate) re-reads the global config on every poll, so an edit to
`config.json` — e.g. raising `loadOpen` to reopen a stuck gate — takes effect
within one `sampleMs`, not only for supervisors started afterward. A missing
or invalid config file during a reload is ignored and the last known-good
config keeps being used; it never crashes or wedges a running supervisor.

## Config overlays and bosun

bosun, the per-machine supervisor, tunes this broker's worker config within per-host bounds and journals every change. It never
edits `config.json`. It writes an overlay file next to it.

**Files.** `<home>/config.json` (`~/.config/lane-broker/config.json`, or `$LANE_BROKER_HOME/config.json`) loads first. Then every
`<home>/config.d/*.json` loads in lexical filename order. A missing `config.d` is fine; files that do not end in `.json` are ignored.

| File | Owner |
|---|---|
| `config.json` | humans |
| `config.d/50-bosun.json` | bosun |
| `config.d/90-*.json` | humans, for overrides that must beat bosun |

**What an overlay may set.** Only the live-reload keys listed below. An overlay with any other top-level key (`runners`,
`lanePull`, `laneQueueUrl`, `classes`, `localWindow`, credential paths, ...) is set aside whole, so those stay in the
human-owned `config.json`.

**Precedence.** A later file wins, per top-level key. Nested objects (`deviceGates`, `priorityNice`) are replaced whole, never
deep-merged: an overlay that sets `deviceGates` must carry every gate it wants. Validation runs on the merged result.

**A bad overlay is contained.** An overlay that is unparseable, not an object, sets a key outside the list, or makes the merged
config invalid is dropped, and the config loads without it. The cost is that overlay's tuning, never the rest of the config and never a fall back to
defaults. The failure is recorded as `config: WARNING` in `lane status` (written by the supervisors) and logged once by the
agent, and `lane config effective` prints it as `WARNING:` (`warnings` in `--json`). The warning starts with the overlay's path. A fault in
`config.json` itself is not contained: supervisors and the agent keep their last good config, as they always have, and a fresh
process with no earlier config falls back to defaults.

**`_` keys.** A top-level key that starts with `_` is ignored in every config file. Use it for notes and for provenance such as
`"_writtenBy": "bosun"`. Nested keys are data, so a lane named `_lint` keeps its entry in `lanePull.queuedTimeoutMsByLane`.

**`lane config effective [--json]`** prints the merged config and, for each top-level key, the file that set it: `config.json`,
`config.d/<name>` or `default`. `--json` prints `{home, files, config, sources, liveReload}`. It reads the files and changes none
of them.

**Live reload.** Overlays are re-read wherever `config.json` is, so every live-reload key below takes effect without restarting
the agent or any supervisor: the supervisor's poll loop re-reads the config every `sampleMs`, and the agent re-reads it on every
claim and device-gate sample, keeping its last good config if the file cannot be read. The list is the exported `LIVE_RELOAD_KEYS` and appears as `liveReload` in `lane config effective --json`:

`capacity`, `cpuAdmissionPercent`, `cpuReserveCores`, `memoryReserveBytes`, `schedulerMode`, `sampleMs`, `laneNice`,
`priorityNice`, `localExecution`, `deviceGates`.

A lane that is already running keeps the nice, the CPU quota and the heartbeat (from `sampleMs`) it got at spawn; the new values
apply to the next lane that starts. Every other key is read when a process starts or needs it, so a change reaches new processes but is not a promise for
a long-running one: treat it as needing a restart. The pull agent's own `~/.config/lane-agent/config.json` (`pollMs`,
`speedFactor`, `schedule`, ...) is never live.

**Drain owners.**

```
lane drain --owner bosun --reason "tuning" [--expires 30m|2026-11-16T09:00:00Z]
lane undrain --owner bosun
```

Several owners can hold a drain at once, each with its own marker, and the host is draining while any marker is unexpired. A marker
with `--expires` (an ISO time, or a duration such as `30m`, `2h`) is ignored from that moment and removed by the next `lane
drain`, `lane undrain` or `lane status`. `lane undrain --owner x` removes only `x`'s marker; when others remain it prints who.
Re-draining under the same owner keeps `since` and replaces the reason and expiry. An owner is lowercase letters, digits, `.`, `_`
or `-`. `lane drain ["reason"]` and `lane undrain` with no `--owner` are owner `human`, with the same file (`remote-drain.json`) and
output as before, so an ownerless `lane undrain` no longer clears another owner's drain. Other owners' markers are
`drain-owners/<owner>.json` in the state root. `lane status` lists each active marker with owner, reason and expiry (`drainMarkers` in `--json`), and the
agent's status shows `claims: paused:draining (bosun)`, naming every owner.

**Drain hook (bosun `drain: kind: exec`).** `lane drain-hook --apply|--lift|--status [--config <dir>] [--root <remoteRoot>]` is a top-level verb (an older lane-broker exits 2 on it) that bosun runs against a runner's agent config (`stateDir` and the agent root come from it). The drain arrives as `BOSUN_DRAIN_ID`, `BOSUN_DRAIN_MODE` (`wait` or `interrupt`), `BOSUN_DRAIN_REASON` and `BOSUN_DRAIN_EXPIRES_AT` (ISO, optional); `BOSUN_DRAIN_OWNER` is not read, the marker is always owner `bosun`. All verbs are idempotent and the agent keeps running: it stops claiming, and running lanes keep heartbeating and finish.

- `--apply` writes the `bosun` marker with the drain id, mode, expiry and a fresh `applied` nonce on every call (extra keys, so an older lane-broker still loads it). Exit 0, or 2 for a missing or invalid variable.
- `--lift` removes the `bosun` marker. Exit 0, also when there was none.
- `--status` exits 1 when there is no unexpired `bosun` marker, or it carries another id or mode. It is 75 until the agent's last tick lists this id with this marker's `applied` under `drains` in its status (a host with no live agent counts as observed), so a reapplied id is never acknowledged by an earlier application. Then `interrupt` is 0. `wait` is 0 only when, in addition, every execution record on disk is DONE and no remote (submitter-owned) ticket is leased or queued here. Stale leases and orphaned queue entries are reaped first, and leases and queue are read under the broker lock. Only an entry positively identified as local (a cwd outside `<remote root>/tickets/`, and no `remote-id` naming it) is ignored; one that is malformed, lacks a cwd, or whose ownership cannot be read counts as remote. The marker is read again before a 0 is returned, and a change gives 1 or 75. Any other failure, such as an unreadable agent config, exits 1.

**bosun module.** `bosun/lane.yaml` is the module manifest bosun loads from this package's store path for the `lane agent` runner (kind `service`, darwin and linux). `run` is `${node} ${self}/bin/lane.js agent`; `drain` is `kind: exec` calling `${node} ${self}/bin/lane.js drain-hook` (bosun appends `--apply`, `--lift` or `--status`) with modes `wait` and `interrupt`; `compat.capabilities` names `exec-drain`. `setup` runs `${node} ${self}/bin/lane.js node-setup`, which runs `${self}/bosun/runner-prereqs.sh` with `--path ${param:runnerPath} --browsers ${param:browsers}` (so it never resolves through PATH) and then writes the agent config and repo read-key ssh blocks (next paragraph). The script branches on `uname -s`: Darwin installs the system tools with Homebrew; Linux (WSL, the node-bootstrap nodes) checks the same capabilities, installs only what needs no root (the PyPI wheels with `pip --user` and, when asked, the Playwright browsers), and reports a missing bash, timeout, flock, python3 or node as `missing: ...` with its apt fix and exit 1; any other platform exits 2. `--wheels-only` (PKG-464) narrows it to python3 >= 3.12 and the PyPI wheels: no Homebrew, system tools or Playwright browsers. It is for a dispatch host that is no runner but runs `default`/`focused` lanes locally on fallback, which bosun gets as a disabled child (`enabled: false`) whose `setup` is this script with `--wheels-only --path <service path>`, applied by `bosun setup --config <yaml> --module <name> --apply`. `mac-runner-prereqs.sh` stays as a wrapper that execs it, because installed configs name it. `survivesStop` is an overridable instance param (default `"false"`); bosun's manifest schema has no `drain` field to carry it yet, so it is declared and not yet read. The lane-runner assets ship in the same directory (`runner-prereqs.sh`, `Brewfile.lane-runner`, `requirements.lane-runner.txt`, `playwright.lane-runner.txt`; the script reads its siblings next to itself). agent-fleet still ships copies until every host's config names this package's script. `tests/bosun-manifest.test.js` checks the manifest against the documented schema (bosun's own parser is not a dependency).

**Node setup: agent config and repo read keys (BRAIN-1853 L-1, L-4).** `setup` is `${node} ${self}/bin/lane.js node-setup (--check | --dry-run | --apply) ...`: it runs `runner-prereqs.sh` first with the same mode, `--path` and `--browsers`, then provisions the account's home, so after `lane-runner-admin add --out` the only hand step left is putting the credentials into bosun's slots (`agent-password`, `ca`, `rustfs-env`, and `lane-ssh-ro --name <repo>` per repo). It refuses to run as root. Every step runs even after one fails, and the exit is 0 only when nothing is left to do. Params (all strings, overridable, `"-"` means not given):

| Param | Written to | Notes |
|---|---|---|
| `laneQueueUrl` | `laneQueueUrl` in `~/.config/lane-agent/config.json` | the agent's single-endpoint rules apply (no password, no query) |
| `runnerName` | `runnerName` | the host name the queue registers this login as |
| `rustfsEndpoint` | `rustfs.endpoint` | an http(s) origin such as `http://pitelite:9000` |
| `repos` | one `Host github-<repo with _ as ->` block each (agent-fleet's catalog alias: `agent_brain` is `github-agent-brain`; the key stays `~/.ssh/agent_brain_ro`) | comma-separated repo names, each optionally `name=<ssh host alias>`, each name a bosun credential name (`[a-z0-9][a-z0-9_-]*`): the repos this node is tagged `<repo>-read` for. The queue holds the tags, not the node, so the module takes the list as a param (as agent-fleet's dispatch module does) |
| `memoryReserveBytes` | `memoryReserveBytes` in the broker config (`brokerHome` of the agent config, else `~/.config/lane-broker/config.json`), other keys kept | a non-negative integer of bytes, `"-"` leaves the config alone (default 2 GiB). Under bosun, set it lower when bosun's budget already holds the system reserve: the agent offers available memory minus this reserve, so the default double-counts on a small node and a heavier ticket is never claimed. `--check` reports `drift:`; a non-integer is `refused:` |
| `deny` | `deny` in the agent config (BRAIN-2082), an array | comma-separated entries (`repo:<name>`, `lane:<repo>/<lane>`, or a requirement string of the grammar), `"-"` removes the key (default). `--check` reports `drift:`; an entry that is none of those is `refused:` and the config is not written |

- **Agent config (L-1).** With none of the three config params given, the step is skipped and a hand-written config stays. With some given, each missing one is named (`missing: param runnerName ...`). The file is `config.json` with the params plus `passwordFile`, `caFile` and `rustfsEnvFile` as absolute paths of the slot files (`password`, `ca.pem`, `rustfs.env`), mode 0600. An existing `config.json` that is a symlink or not a JSON object is refused. A slot file that is absent is refused by slot name (`missing: ca at <path>; bosun credentials put ca < <file>`) and nothing is written. The candidate is loaded by `loadAgentConfig` from a private temp directory before it is written, so a config the agent would refuse (a bad runner name, a loose-mode slot file) is `refused: agent config ...` and the existing file is left alone. Keys the module does not manage (`schedule`, `speedFactor`, `pollMs`, ...) are kept, and a managed key that drifted is corrected. An identical file (compared as JSON, mode 0600) is not rewritten; `--check`/`--dry-run` reports `drift: ...` and exits 1.
- **Broker config (L-1).** The agent needs the broker's `remoteBlobCache` on, which is the default, so setup writes no broker config. It reads the one the agent config points at (`brokerHome`, else `~/.config/lane-broker/config.json`) and is `refused:` when that does not load or turns the blob cache off.
- **Repo read keys (L-4).** For each `repos` entry the `lane-ssh-ro --name <repo>` key (`~/.ssh/<repo>_ro`) must exist (`missing: lane-ssh-ro --name <repo> at <path>`; a symlink or a mode other than 0600 is `refused:`), and `~/.ssh/config` gets a managed `Host` block for the alias (`# lane-broker repos: begin|end <repo>` markers; `HostName ssh.github.com`, `Port 443`, `HostKeyAlias github.com`, `User git`, the key, `IdentitiesOnly yes`, `BatchMode yes`, `StrictHostKeyChecking yes`), and `~/.ssh/known_hosts` gets GitHub's ed25519 host key (`GITHUB_KNOWN_HOST` in `src/ssh-hosts.js`; the same line as agent-fleet's `infra/node/node-bootstrap.sh`) when it is not already pinned. The planner follows agent-fleet's: a block for the alias that uses the slot key and is not ours, hand-written or agent-fleet-managed, is kept, one that uses another key is `refused:` and left as it is, unbalanced markers, a dangling config link, and another ed25519 key or a certificate authority for github.com are refused too. Nothing hand-written is changed. A repo's refusal does not stop the other repos.

**Pinned wheels (BRAIN-1853).** `requirements.lane-runner.txt` pins numpy and Pillow with `==` and one `--hash=sha256:` per wheel, and the script installs them with `pip --require-hashes --only-binary=:all:`, so pip takes only those exact files. The hashes cover CPython 3.12 to 3.15 on macOS arm64, macOS x86_64 (zirkbot) and manylinux x86_64 (the WSL nodes): Homebrew's `python` on the Macs, Ubuntu 24.04's 3.12 and Ubuntu 26.04's on WSL. numpy 2.5 needs 3.12, so the script requires python3 >= 3.12. A host outside the matrix (another architecture, a new Homebrew python minor) finds no wheel and fails setup until the pins are bumped: take the new wheel names and digests from `https://pypi.org/pypi/<name>/<version>/json`, keep one comment line per wheel above its hashes (the test checks the matrix from them). `--check` (and `--dry-run`) compares each installed version with its pin, so a bump reports `missing: python3 numpy==<pin> (<old> installed)` and the next `--apply` reinstalls it.

**Playwright browsers (BRAIN-1853).** The manifest's `browsers` param (default `"false"`) is passed as `--browsers`: a node that takes browser lanes (mac-grandy) sets `params: { browsers: "true" }`, every other node installs no browsers and needs no npx. Run with no `--browsers` (configs written before the flag, such as agent-fleet's `infra/node/bundle.mjs`), the script still installs the browsers and never prunes; only an explicit `--browsers true` prunes. With browsers on, the script installs the single version `playwright.lane-runner.txt` pins (BRAIN-1346) with the browsers its line names after the version (chromium, chromium-headless-shell, firefox for the Desktop Firefox projects of bewks, sano and admin-kit, and webkit; the script has no list of its own) and then, with `--browsers true`, prunes the account's Playwright cache: a directory of a Playwright build family (`chromium`, `chromium_headless_shell`, `chromium_tip_of_tree`, `firefox`, `firefox_beta`, `webkit`, `ffmpeg`, `winldd`, `android`) followed by `-<revision>`, holding Playwright's `INSTALLATION_COMPLETE` marker, that the pinned version's `install --dry-run` does not name is removed by `--apply` and reported as `would prune: <dir>` by `--check`. `.links`, files, links, incomplete installs and any other name are never touched. Nothing is pruned when no version is pinned (the check then reports `missing: a pinned Playwright version`), when the dry run fails, when it lists no build for a pinned browser (or no `ffmpeg` build for chromium or webkit), or when it names a build outside the cache. The cache is resolved the way Playwright resolves it: `PLAYWRIGHT_BROWSERS_PATH` when it is an absolute path (`0` or a relative path: nothing is pruned), else `~/Library/Caches/ms-playwright` on macOS and `${XDG_CACHE_HOME:-~/.cache}/ms-playwright` on Linux. The agent sets none of these and lanes inherit its environment, so setup and lanes agree as long as the host sets `PLAYWRIGHT_BROWSERS_PATH` for both or for neither (leave it unset). **Not hash-pinned:** `npx -y playwright@<version> install` resolves the exact version from the registry without an integrity check, and the browser downloads are Playwright's own; installing `playwright@<version>` from a committed lockfile into a private prefix first, then running its CLI, would pin the package by integrity.

**Running the module from a pinned package (macOS root daemon).** On a node where a root bosun runs each module as its role account (`_lanerunner` for `lane`, bosun `docs/daemon.md`, "System store"), the lane child is the pinned form: the package at an exact version from the account's package store, never a floating Homebrew global (`npm install -g`, `/opt/homebrew/lib/node_modules`). The host config names no path into the package; every hook in `bosun/lane.yaml` is under `${self}` (the store package root) or `${node}` (the daemon's node):

```yaml
modules:
  children:
    lane:
      manifest: { package: "@andrewpopov/lane-broker", version: 0.129.1, path: bosun/lane.yaml }
      params: { runnerPath: "/opt/homebrew/bin:/usr/local/bin:/usr/bin:/bin", browsers: "true", laneQueueUrl: "postgres://lane_agent_<host>@<queue host>:5432/lane_queue_db", runnerName: "<host>", rustfsEndpoint: "http://<rustfs host>:9000", repos: "<repo>,<repo>" }
```

Beside `manifest` bosun accepts only `params` (strings, each an overridable param of the manifest), `envFile`, `limits` and `enabled`. The package goes into the account's store with `bosun install-package --tarball <file> --sha256 <registry digest> --commit <sha> --state-dir <the account's state dir>`; bosun resolves it when the daemon starts and verifies it before every start, so an upgrade is: install the new version, move `version`, restart bosun. **Mixed versions:** a pinned agent and the queue schema overlap across one release. A queue migration keeps the previous release's agent calls resolving through defaults, and an agent sends a new argument only to a queue that says it supports it ([`docs/guides/lane-dispatch-db-runbook.md`](docs/guides/lane-dispatch-db-runbook.md), "Apply order"). So migrate the queue first, then move the pins, and never leave a node's pin more than one release from the queue. `tests/bosun-manifest.test.js` parses the block above and checks it against the pinned form.

**What bosun reads.** The agent's textfile metrics are the `lane_agent_*` families documented under "Textfile metrics" in
[Pull agent client core](#pull-agent-client-core-brain-1035) (`lane_agent_last_tick_timestamp_seconds`,
`lane_agent_executions{subphase}`, `lane_agent_claims_total{answer}`, `lane_agent_listen_up`, `lane_agent_registered`,
`lane_agent_scope_available`, `lane_agent_device_gate_closed{gate}`, `lane_agent_memory_pressure{signal}`, `lane_agent_info{version}`).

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
   `capacity.memoryAdmissibleBytes`, below), **have every executable the lane `requires`**
   (below) **and have real room right now**: the probe's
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
(it survives a reboot) until the runner settles it (see "Reconciling an
ORPHANED-REMOTE attempt" below), and `lane cancel` cancels it on the runner
(then a `130` result) once the runner confirms.

Runner setup: install this package (same release as the client), make
`lane` resolvable through the runner's `shell`, and install whatever the
repo's own gate needs there (for example the Playwright browsers its tests
launch). A snapshot carries no `node_modules` and no build output, so a
lane whose command needs them either installs them itself (as a pre-push
gate usually does) or declares them (below).

### Tools a lane needs on the runner (`requires`, BRAIN-623)

A lane (and, as a default for every lane, the repo) may name executables a runner must have on its `PATH`:

```json
{ "version": 1, "requires": ["rg"], "lanes": { "shard": { "weight": 2, "remote": true, "requires": ["poetry"] } } }
```

`requires` is an array of executable names (letters, digits, `.` `_` `+` `-`; no paths); the lane's set is the repo's plus its own,
and an `undeclaredLanes: {"as": ...}` lane inherits the template's. Anything else (a string, a non-string entry, a path) is a config error
naming the field.

**Requirement grammar (BRAIN-2074).** An entry of `requires` is a bare executable name (above) or one of these, answered by the runner as a live fact:

| Entry | Holds when |
|---|---|
| `tool:<exe>` / `tool:<exe>>=<version>` | `<exe>` is on PATH / and its version is at least `<version>` (`16` is `16.0.0`). The version is the first number `<exe> --version` prints (`go version`, `java -version`, `ssh -V`, `tmux -V` where that is how the tool says it) |
| `os:darwin\|linux\|win32`, `arch:arm64\|x64` | the runner's `process.platform` / `process.arch` |
| `browser:chromium\|webkit\|firefox` | that browser is in the runner user's Playwright cache (`PLAYWRIGHT_BROWSERS_PATH`, else `~/Library/Caches/ms-playwright`, `~/.cache/ms-playwright` or `%LOCALAPPDATA%\ms-playwright`) |
| `repo-read:<repo>` / `repo-read:<owner>/<repo>` | `git ls-remote` of `git@github-<repo, _ as ->:<owner>/<repo>.git` succeeds as the runner user (the `lane node-setup --repos` alias, BatchMode, 15 s); a bare repo is owned by `andrewpopov` |

Anything else is not a requirement and no runner satisfies it. The agent evaluates the strings `ld_needed_tools()` returns (`src/agent/facts.js`) and sends the satisfied ones as `p_has_tools`; `ld_claim` is unchanged. Probes are fixed argv (no shell) with a timeout and an output cap, and run without blocking the agent's event loop (the synchronous twin serves `remote-probe` and the local-fallback check). Versioned-tool and `repo-read` answers are cached in `<stateDir>/facts.json` (tool 10 minutes, `repo-read` 30 minutes when ok and 5 when failed) and at most 4 uncached probes run per claim cycle, longest-unprobed first, so a long list is covered over a few cycles (an unprobed one reads unmet, an expired one keeps its last answer meanwhile). One bad entry is that entry's negative, never the cycle's. A versioned-tool answer is keyed by the executable PATH resolves it to. Concurrent agents and probes merge cache writes per key without a lock, so a racing write can briefly restore a stale positive until its TTL ends. Nothing yet invalidates a fact from a failed `remoteSetup` (a result carries no clone/alias failure class), so a broken alias reads satisfied until its TTL ends. The pre-start PATH re-check considers bare names only; the local-fallback check evaluates every entry. `lane remote-probe --requires` answers the same strings for push placement.

**Facts and deny (BRAIN-2082, migration 016).** Before its first claim, and again only when they change, the agent calls `ld_report_facts(satisfied, unmet, deny)` (resolved from the calling login, as `ld_register` is): the requirements it satisfied, `{requirement: reason}` for those it did not (from `facts.js`), and its configured `deny`, stored in `runners.facts` / `unmet` / `deny` / `facts_at`. Bounds, refused with `22023`: 64 satisfied, 32 unmet keys, 32 deny entries, every string at most 120 characters (the agent trims its report to them; its claim still sends every satisfied requirement). A queue without `ld_report_facts` (before 016) is logged once and claimed from as before, with `deny` not enforced.

`deny` (agent config key, `lane node-setup --deny`, the lane module's `deny` param) is a per-runner preference list: `repo:<name>` (any ticket of that repo), `lane:<repo>/<lane>`, or any requirement string a ticket carries. It is read from `runners.deny` by `ld_claim` (signature unchanged, so an agent before this release claims as before, with an empty deny), and one predicate, `lane_dispatch.denied`, is applied to `ld_needed_tools` (a requirement only denied tickets carry is not returned, so it is not probed), to `ld_claim`'s candidate selection and to its head reservation (a denied aged head neither reserves nor holds this runner back: permitted work behind it claims). It is a preference the runner enforces on itself, not a security fence: it keeps work off a host that could run it, it does not stop a credential from being used, and another runner or an operator can still run the ticket there. Use admin-owned principal fences and credential isolation for that. `scarcity` does not yet count deny.

`ld_enqueue` and `ld_enqueue_fenced` refuse (`22023`) a `requires` of more than 16 entries, and an entry over 120 characters or not of the grammar's shape (a bare executable name, or `kind:value` with an optional `>=version`). The shape only is checked: a kind no runner knows still enqueues and reads unmet.

The submitter sends the names in the runner probe it already makes (`lane remote-probe --requires rg,poetry`); the runner answers
`tools: {"rg": true, "poetry": false}`, resolving each against the `PATH` of the login shell the probe ran in. A runner lacking one is
skipped for that lane only (`remote-skip` / the selection reason reads `missing tool poetry (required by the lane)`), and `lane status`
shows `not ready: missing poetry (<age> ago)` on that runner until a placement passes it again (any placement whose probe the runner passes clears it, chosen or not) or an hour passes. A runner older than 0.47.0 ignores the
flag and answers no `tools`, so it counts as **not ready** for a lane with `requires` (it cannot vouch for the tool); a lane without
`requires` sends the probe command it always did and is unaffected.

**Pull dispatch** (`lanePull.enabled`, BRAIN-1135) checks the same names on the agent, in the queue. The ticket is enqueued with the lane's
`requires` (`tickets.requires`, migration 008). Before each `ld_claim`, the agent asks `ld_needed_tools()` for the tools the queued tickets it may
claim require. It answers them with the same `tools` check (`READINESS_CHECKS`) against the `PATH` its lanes are spawned with, which is the
agent's own environment (a macOS LaunchDaemon's plist `PATH`, a bosun service's), not a login shell's. It then passes the tools it found as
`ld_claim`'s `p_has_tools`. `ld_claim` offers a ticket only when every tool it requires is among them, so a runner without the tool never takes
the lane, and another runner claims it at once with no requeue. An agent older than this release sends no `p_has_tools` and so never claims a
ticket that requires a tool. Just before `ld_start`, the agent checks the claimed ticket's tools again: a tool gone since the claim releases
the ticket `never-started` (logged `missing tool <name> on this runner's PATH`), which counts toward the queue's requeue cap. `ld_placeable`
cannot see tools, so a lane whose tool no agent has waits queued until `queuedTimeoutMs`. Apply migration 008 before agents of this
release start: an agent on an older queue sends the old 4-argument claim and checks nothing, and a submitter sends the 18-argument enqueue
only for a lane that sets `requires`.

With no eligible runner a remote-eligible lane runs locally (the local machine is not checked for the tool), and a remote-only
(`localRefused`) lane exits `76` ("no runner can take it now", retryable) with the message naming each runner and its reason.
A remote-eligible lane that no runner can take right now AND this machine cannot run either (a `maxExecutionCpuCores` ceiling the host cannot
enforce, a claim over the local budget; e.g. a `localRefused` lane inside its `localWindow`) also exits `76`, naming both reasons, never `69`
`CPU_LIMIT_UNAVAILABLE` (TPWR-674). `69` stays for a lane no runner could ever take.
The check list lives in `src/runner-readiness.js` (`READINESS_CHECKS`); further readiness checks are added there.

Two more checks need nothing from the lane (BRAIN-623):

- **Version floor.** Set `runnerVersionFloor` (`"X.Y.Z"`, default `null` = none; anything else is a config error) in the global config and a
  runner whose probe reports a lower `lane-broker` version, or none, is skipped (`lane-broker 0.47.0 is below the floor 0.49.0`).
  Compared as numbers, major then minor then patch.
- **Install integrity.** Every runner of this release reports `integrity.zeroLength`: the zero-length files under its own package's `bin/` and
  `src/` plus `package.json` (what an unclean shutdown leaves behind). A runner reporting any is skipped (`truncated install: 2 zero-length
  file(s) (src/a.js, src/b.js)`). A runner that reports no `integrity` (older) is not skipped for it; use the version floor to exclude those.

### `remoteExclusive` (BRAIN-649) - removed in 0.65.0

`remoteExclusive` is refused at config load, by name, with exit `64` (on `lane run` and on a runner's intake of a snapshot that still carries it, `true` or `false`):
`lane "<name>": "remoteExclusive" is no longer supported: it holds a whole runner. Remove it and book cpuCores/memoryBytes honestly; leases are CPU-enforced (BRAIN-695).`
A lane that holds a whole runner is the opposite of an enforced lease: book `cpuCores` and `memoryBytes` and let the scheduler share the runner.
The `remote-exclusive/1` capability is no longer advertised.

### Runner capability tags (`requiresTags` / `runnerTags`, BRAIN-649)

A runner declares what it supports in its **own** global config, `"runnerTags": ["browser"]` (names as for `requires`; default none). A lane (or
the repo) lists `"requiresTags": ["browser"]`; the sets merge like `requires`. It is one more readiness check (`tags`, `src/runner-readiness.js`):
the submitter sends `--tags browser` in the probe it already makes, the runner answers `tags: { browser: true|false }`, and a runner that
lacks a tag, or an older one that answers nothing, is **not ready** and shows `missing tag browser` in `lane status`. Use it to keep a lane off
a runner whose OS or tooling the repo does not support (Playwright on an unsupported distro) by leaving the tag off that runner.

### Pinning a run to a runner (`--tag` / `--runner`, PKG-468)

`lane run --runner evo-x2` runs the ticket only on the pull runner named `evo-x2` (`--target-host evo-x2` is the same flag by another name, PKG-439); `--tag t` (repeatable) adds any tag. It stays a **claim filter**, not a push: the ticket is enqueued with
`requires_tags = <lane requiresTags> + <per-run tags>` and the queue's `eligible()` lets a runner claim it only when its principal's tags cover all of them.

- **Identity tag.** Every agent principal carries `host:<its host>` in `lane_dispatch.principals.tags` (migration 012: a trigger adds it on insert and update, and drops any other `host:` tag an admin sets), so no runner needs config. `runnerTags` in a runner's own config stays plain names and cannot start with `host:`. Pinning is pull dispatch only: a push runner is not matched.
- **Live runners only (PKG-600).** `ld_placeable`, the count `lane run` asks before it routes a pull run, counts only the placeable runners whose `last_seen` is within the same 120 s online window, for tagged, pinned and unpinned runs alike (`live_placeable_count`; claim ordering still counts every principal). When none polled in that window but runners are registered (a queue outage, a reconnect backoff), `placeForPull` asks again every 5 s for up to 30 s before refusing ("no queue principal is eligible for this ticket"); with none registered it refuses at once. Either way a run is never queued behind a runner that stopped polling. A ticket a runner claimed and then requeued drops its recorded host, so `lane status` no longer shows `pull@<host>` beside `stage=QUEUED`. A ticket already queued still waits as long as it takes unless `lanePull.queuedTimeoutMs` is set (it is absent by default, BRAIN-509).
- **Fail fast.** Before enqueuing, `lane run` asks `ld_placeable_detail(repo, tags)` (with the class platform and avoided hosts when the run names them, and the refusal then names them too): the agent principals that could claim it, the same set `ld_placeable` counts, and when each last polled the queue. None registered: `waiting: no runner has [host:x]`; all of them silent for more than 120 s: `waiting: no online runner has [host:x]; offline: x (last seen 3h ago)`; both exit **76**, and nothing is enqueued. A host without pull dispatch refuses a `host:` pin outright (exit 76). A queue without migration 012 is asked `ld_placeable` instead, which still catches "no runner has it"; an unreachable queue skips the check. A pinned ticket is never locally eligible (`localIneligibilityOf`): no local-first, speed-aware choice, queue timeout or fallback runs it here, so a runner that goes offline after enqueue leaves the ticket queued; `lane status` shows `tags=[...]` on it.
- A tagged or pinned run also exits **76** before enqueue if every matching runner reports a CPU budget and the run’s CPU need exceeds them all. The need is the CPU claim, or the rounded-up CPU floor capped at the claim for an elastic lane. For example, `lane run: needs 2 cores; largest eligible budget is 1 (aws)`. If an older queue returns error `42883` for the six-argument `ld_placeable_detail`, the client falls back to the older signature and applies the same CPU refusal rule using any `budgetCpu` values it returns. The five-argument SQL function returns host and last-seen information, so its response skips the CPU refusal.
- **Result cache.** The effective tags join the content key of a run that has per-run tags, so the same content pinned to another machine is neither served another machine's pass nor refused (exit `79`) for another machine's failure; the ticket carries them as `contentKeyTags` so the finished run's history row is keyed the same way. A run without per-run tags keeps its old key.
- **Old runners.** The filter is in the queue, so a runner of any version sees only tickets whose tags its principal covers; none needs an upgrade for pinning. The lane-broker release must be installed on the Mac that submits.
- **Use.** `--runner` is a debugging and canary tool: it takes the ticket off every other runner, so a pin to a busy or drained runner waits for it.

### Keeping a lane off a scarce runner (`avoidTags`, BRAIN-1072)

`requiresTags` is a hard filter. `"avoidTags": ["gpu-d3d12-iris-xe"]` on a lane is a soft one: a runner that declares one of those tags in
its `runnerTags` is **avoided**. It is placed on only when no runner without the tag is up for the ticket. "Up" means probed and ready,
not paused or draining, able to fit the ticket, and not dropped by its schedule window (judged by the predicted finish, for a busy
runner or one queued past `maxRemoteQueue` too). Queue depth does not count, so a busy runner without
the tag still keeps the lane off the avoided one. While such a runner is up, placement chooses among the others alone and logs each
avoided runner as `avoided tag <t> (avoidTags; a runner without it is up)`. When none is up (switched off by its `schedule`, unreachable,
drained), the avoided runners rank with the rest as before. Use it for a runner that another lane needs (the only runner carrying a
`requiresTags` tag), so the lanes that could run anywhere stop competing with the lanes that can run only there.

- **Exclusion, not a penalty.** The finish model already prices a slow runner (`speedFactor`). What it cannot see is the lane that has
  nowhere else to go. Any finite penalty would still lose to a deep enough queue elsewhere.
- **Rebalance.** The runner a ticket is queued on is probed with the destinations and judged by the same rule, but never chosen. While
  it is up, the ticket is not moved onto an avoided runner. Once it is not (paused, drained, `offline`, outside its schedule), the
  avoided runner is a destination again. At the `remoteRefusedMaxQueuedMs` deadline an idle avoided runner is taken rather than
  refusing with `76`. A ticket queued on an avoided runner moves to a runner without the tag by the ordinary rules.
- **Config.** Lane level only, the same name shape as `requiresTags`, deduplicated, inherited by an `undeclaredLanes: {"as": ...}`
  lane. A lane that both requires and avoids a tag, at lane or repo level, is a config error.
- **Probe.** The tags are asked in the same `--tags` flag as `requiresTags`, so every runner that answers `requiresTags` answers these
  too. A runner that answers no tags at all (one older than `requiresTags`) avoids nothing. An avoided tag is never a readiness gap.
- **Pull dispatch** (`lanePull.enabled`) honours it softly, in the queue. The ticket is enqueued with the lane's `avoidTags` (`tickets.avoid_tags`), and `ld_claim` skips it for an agent whose principal tags overlap them until the ticket has waited `lane_dispatch.cluster.avoid_grace_s` (default 120; set it with `UPDATE lane_dispatch.cluster SET avoid_grace_s = <seconds>`). Other agents take it at once; after the grace period any agent may, so a lone avoided runner never starves a lane. The wait counts from the first enqueue, not from a requeue, and an avoided agent notices the end of the grace period on its next poll (at most 15 s). `ld_placeable` still counts avoided agents, so placement never refuses a ticket because every eligible agent is avoided. Ordering and `requiresTags` matching are unchanged.

### Placement constraints (`--class`, `--avoid-host`, PKG-439)

A ticket can name where it may run, and the pull queue enforces it at claim time (migration 015, `lane_dispatch.placeable_on`): the candidate query of `ld_claim`, its head-reserve query, `ld_needed_tools` and the scarcity order key all call that one predicate, so a runner neither takes a ticket it may not run nor holds capacity back for one. Both are hard; the soft `avoidTags` above is unchanged and keeps its grace period. Pinning to one runner (`--runner`, or its alias `--target-host`) is not a placement column: it is the `host:<runner>` tag of "Pinning a run to a runner" above, which `eligible()` already tests.

- **Platform is admin-set**, never reported by the runner: `lane-runner-admin set-platform <host> darwin|linux|win32|none [--apply]` (a dry run prints the principal's tags, repos, max_claims and platform and the one call that changes the platform; `--apply` re-reads and fails if tags, repos or max_claims differ afterwards) and `add --platform <p>` for a new runner. `ld_set_principal` is untouched, so setting a platform can never widen a runner's repos or re-enable a disabled one. Every runner version gets the platform at once because all filtering is in the queue.
- **Class grammar**: `<platform>[+tag[+tag...]]`, platform one of `darwin`, `linux`, `win32`. The class's tags are added to the ticket's `requires_tags` (a hard filter the queue already enforces), so `linux+browser` needs a linux runner that also declares the `browser` capability tag. Tools (`requires`) stay separate.
- **Host ids** are canonical runner ids, lower-case. The config key `hostAliases` (`{"WinTop-WSL": "wintop"}`; keys lower-case, values runner ids, no key may also be a value) maps other spellings before the queue sees them. The queue then refuses (`76`, "unknown host <id>") an id it has never known, so a missing alias can never silently bypass an avoidance: `--avoid-host` takes a current runner or a host that appears on a retained ticket or attempt (so the failed host of a runner since removed can still be avoided). A runner pin is answered by the pre-enqueue check of the pinning section (exit `76`). When an alias is applied the queue is asked for its known hosts and an alias key that is itself a known host is refused (`64`): an alias must never map one real runner to another.
- **Pull only.** A class, an avoided host or a runner pin forces the ticket onto the pull queue, decided before a nested lease, local-first or speed-aware policy, push runner selection, rebind or rebalance can move it: a placed ticket never runs locally, never on a push runner, never falls back to local when the queue is unreachable (`localFallbackWhenUnreachable` and a lane's `pullLocalFallback` are ignored for it), and is never rebalanced. A run that would not be dispatched at all (`--local`, an exclusive lane, a nested run, pull dispatch off) is refused `76`.
- **Exit codes.** `64`: a malformed class or host, a runner both pinned and avoided, an alias that shadows a runner, an `--id` reused with another placement. `76`: the queue decided it cannot be placed (no runner satisfies it, an unknown host, a queue below migration 015, a dispatch key held by a ticket with other placement); nothing was enqueued. `75`: the queue was not reached before anything was sent, so nothing was enqueued and submitting again is safe; once the enqueue was sent, an ambiguous failure follows the ordinary recovery (the same ticket id or dispatch key) and is not claimed safe to retry as a new submission.
- **Cache.** A run whose only placement is a host pin (`--runner`, `--target-host`, `--tag`) follows the pinning section: its result cache is keyed by the tags. A run with `--class` or `--avoid-host` is never answered from history: it skips the result cache, the known-red refusal and every history verdict, as an explicit `--id` does, so a confirm-elsewhere run is not stopped by the original red.
- **Dispatch keys.** The queue stores the canonical placement on the ticket. A placed request for a key (or an id) held by a ticket with another placement is refused `76` ("dispatch key held by a ticket with different placement"), never adopted: a confirm-elsewhere attempt must use a fresh dispatch key. An unconstrained request adopts any holder, placed or not (the holder ran under a placement at least as strict). A placed submission cannot be combined with `--id` (exit `64`, "placement constraints cannot be combined with --id; use --dispatch-key for idempotent resubmission", before any network call or file write): `--dispatch-key` is the idempotency handle for a placed run. A host alias that is itself a known runner is refused (`64`) before any adoption; if the queue cannot be reached to check it, nothing is submitted and the run exits `75`; a queue too old for the check adopts nothing and the supervisor publishes the `76`. `--timeout` is one deadline over that check, the key lookup and the wait: each queue call gets what is left of it, and a budget spent before the wait ends the run `75`. 
- **Unplaceable after enqueue.** A ticket stays queued if its only runner is removed or re-platformed. The owner view the poller reads carries `unplaceable` (`no-runner`, `tags`, `class`, `avoid` or `cpu`, the first failing test across the agent principals with `max_claims > 0`; `cpu` means every otherwise-eligible runner's stored CPU budget is below the ticket's floor need), the poller copies it into the local attempt, and `lane status` shows `queued (unplaceable: <reason>)` beside the pull stage, ahead of the `tags=[...]` of a pinned run. A ticket with no `lanePull.queuedTimeoutMs` waits indefinitely: nothing expires it except that timeout.
- **Detached.** `--detach` with a placement (or a key) waits for the durable supervisor acknowledgment, so a refusal is the exit, not an id. If it has not arrived within `--timeout`, an unkeyed submission prints its id (a bare line, or `{"id": ..., "pending": true}` with `--json`), says `lane wait <id>` and exits `75`; it never says to retry.
- **Mixed versions.** The placement arguments are never trimmed off against an older queue: it answers 42883 and the run is refused (`76`, "queue too old for placement constraints"). A placed envelope is version 3, which the PKG-438 reader (versions 1 and 2) refuses, so an older recovery process cannot enqueue the run without its placement. An older client against this queue sends no placement and is unaffected; older agents are safe because the filtering is in `ld_claim`, whose signature is unchanged.
- **Follow-up outside this repo.** The zirkbot collector `ops/monitoring/collectors/lane-pull.sql` reimplements `eligible`; it does not know placement yet.

### Prewarming a runner (`prewarm`, `lane runner prewarm`, BRAIN-649)

`"prewarm": true` on a lane marks its `remoteDeps`/`remoteSetup` as worth warming (a cold `art:pull` is minutes). From a checkout of the repo,
`lane runner prewarm [--lane <name>] [--runner <name>] [--dry-run]` sends that lane's snapshot to each online runner (or one) with the command
`true` at `low` priority, so the runner's own broker runs the setup and leaves its per-machine caches warm for the first real ticket. The
lane is `--lane`, else the repo's only `prewarm: true` lane. Give it a dedicated lane with the same setup. It exits 1 if any runner did not warm. It is manual: nothing schedules it yet, and a running prewarm is an
ordinary low-priority ticket on the runner (not preempted by later work).

### Dependencies and setup on the runner (BRAIN-320)

```json
// .lane-broker.json (the repo)
"lanes": {
  "default": {
    "weight": 2,
    "remote": true,
    "remoteDeps": ["."],
    "remoteSetup": [["npm", "run", "build"]]
  }
}
```

- `remoteDeps`: dirs (relative to the repo root, `.` for the root) whose
  `package-lock.json` the runner installs from with
  `npm ci --no-audit --no-fund`, or from the runner's installed-deps cache
  when it has seen the same lockfile and environment before (below).
- `remoteDepsCache`: `false` opts this lane out of that cache.
- `remoteDepsCacheRootScriptsSafe`: `true` declares that the root lifecycle
  scripts produce reusable dependency trees. In a workspace repository, all
  repository source bytes and executable modes are keyed: a deterministic
  generator may write inside dependency trees when its inputs are entirely
  covered by that key and the keyed install environment. Writes outside those
  trees prevent publication. Custom root scripts are not replayed on a hit;
  their generated dependency output must be complete in the cached tree.
  In a repository without npm workspaces nothing bounds those inputs, so the
  flag also needs `remoteDepsCacheKeyFiles` (below) and the cache refuses
  (`skip`) without it. Scripts reading external state or fetching
  unpinned generator inputs do not satisfy this declaration; leave the flag off.
- `remoteDepsCacheKeyFiles` (PKG-277): a non-empty array of repo-root relative
  files or directories (no absolute path, `..`, `.`/empty segment, backslash,
  trailing slash, duplicate, or anything under `node_modules` or `.git`) whose
  bytes, executable modes and names key the cache, for a lane whose root
  scripts generate code into `node_modules` from known repo files (bewks:
  `prisma/schema.prisma` into `node_modules/.prisma/client`). It requires
  `remoteDepsCacheRootScriptsSafe: true` and may not name a path the lane's
  `remoteExclude` removes (both are config errors); each path must exist in
  the snapshot or the cache skips. A workspace repository whose lock has a
  dependency install script keeps keying the whole source tree and ignores the
  list, unless the lane also sets
  `remoteDepsCacheKeyFilesCoverInstallScripts` (below); without one, the list
  replaces the whole-tree key. The field rides in
  the protocol-2 header only with the safe flag, and the lane is placed only
  on runners advertising `deps-key-files/1` (an older runner would ignore the
  field and key without it); `lane runner prewarm` does not probe, so warm
  such a lane only on upgraded runners.
- `remoteDepsCacheKeyFilesCoverInstallScripts` (BRAIN-926): `true` extends that
  key-files list to a workspace repository whose lockfile has a dependency
  install script, which otherwise keys the whole source tree on every commit.
  It requires `remoteDepsCacheKeyFiles` (and so
  `remoteDepsCacheRootScriptsSafe: true`), and defaults to `false`. Setting it
  is a trust contract: the listed paths must be **every** repository input
  that the root *and* the dependency install scripts read, transitively —
  schemas, generators, config, vendored sources — and no install script may
  read an unkeyed external input (a network fetch of unpinned content, another
  checkout, host state). Anything those scripts read that is not listed, and
  not already in the key (the lockfile, every `package.json`, the install
  environment), can serve a stale cached tree; publication only detects
  *writes* outside dependency trees, never an omitted read. A key path holding
  a symlink below it is refused (`key: null`), because the digest hashes the
  link text rather than its target's bytes. The covered key carries its own
  marker, so it never collides with a non-covered one over the same files.
  The field rides in the protocol-2 header only when the lane sets it *and*
  the chosen runner advertises `deps-key-files/2`; it adds no placement
  requirement, so a `deps-key-files/1` runner still takes the lane and simply
  keys the whole tree. `lane runner prewarm` does not probe and therefore
  never sends it: warming keys the whole tree.
- `remoteSetup`: argv arrays run in the repo root after deps, before the
  command.
- `remoteExclude` (BRAIN-642): an array of at most 64 patterns (each at most 256 characters) naming paths to leave out of
  the remote snapshot to shrink it. `*` stays within one path segment, `**` is a whole segment, and a trailing `/` means
  a directory and everything under it. Excluded files are never read or hashed, and are out of consideration entirely
  (an excluded `.env` is not an ineligibility refusal). No `!`, absolute paths or `..`. A pattern that would exclude
  `.lane-broker.json`, a `remoteDeps` dir's `package.json` or lockfile, or the directory the lane runs in is refused
  (config load, or `lane run` for the working directory). Dispatch prints `lane: remote snapshot excludes N files / X MB
  (pattern: count)` and warns about a pattern that matched nothing. Caveat: the runner's synthetic git repo only sees the
  included files, so a command that needs an excluded file fails remotely. Client-side only; works with any runner.
- `remoteOmitEscapingSymlinks` (BRAIN-334): `true` leaves a tracked symlink
  whose target points outside the repo root (a relative target that climbs
  above it, or any absolute target) out of the snapshot instead of making the
  lane ineligible. Default `false`: such a link keeps the lane local, exactly
  as before. Only those two plain escapes are omitted; a link whose ancestor is
  a symlink, or whose target walks through another symlink entry, still
  refuses. Use it only when the lane's command tolerates the links being absent
  (an agent-brain-style repo whose `projects/*` mirrors point at sibling
  repos). The omission is submitter-side only: the runner never sees the flag
  and still rejects any escaping symlink that arrives in a manifest. Omitted
  paths are logged (`lane: remote snapshot omits N symlink(s) ...`, first 10
  names) and recorded on the history row as `remoteOmittedSymlinks` (count) and
  `remoteOmittedSymlinkNames`. Inherited through `undeclaredLanes.as`.

Both apply only when the lane runs remotely; a local run (including a
fallback) uses the local worktree as it is. A lane with either option
speaks protocol 2 and is only sent to runners that offer it; a lane with
neither speaks protocol 1 exactly as before.

On the runner, deps, setup and the command run as one pipeline under the
ticket's single admission, in one process group, so the CPU/memory grant
and cancellation cover all of them. `npm ci` runs with a controlled
environment: inherited `npm_config_*` and `NODE_ENV` are removed, and the
download cache (`<root>/npm-cache`, integrity-checked by npm and the only
thing reused between runs), user and global npmrc (`<root>/npmrc`,
`<root>/npmrc-global`) belong to the runner. A tracked repo `.npmrc` still
applies. Lifecycle scripts run, as they would locally.

Eligibility is checked on both ends: every deps dir must have a
lockfile, `package-lock.json` or `npm-shrinkwrap.json` but not both (npm would prefer the shrinkwrap), no
tracked files under its `node_modules`, and no two dirs may overlap. On
the client a violation keeps the run local; on the runner (which also
rejects a deps dir that is missing or reached through a symlink) it is a
rejection, which falls back.

A run is green only if the **command** phase exited 0. A failure in deps
or setup is a final red with that exit code — it is not re-run locally,
because the local tree's own dependencies could turn it green — and prints
`lane: remote failed during deps (exit N); this can also be a registry or
network failure on <runner>`.

### Installed-deps cache (BRAIN-389)

`npm ci` costs 25-45 s on every remote run, which dwarfs a short lane. The
runner keeps each installed `node_modules` under
`<root>/deps-cache/<key>/` and a later run with the same key gets a copy of
that tree instead of installing. The cache must never hand a run a different
tree than a fresh `npm ci` would, so it fails closed: anything it cannot
prove reproducible is installed normally and logged as `skip` with the
reason.

- **Eligibility**, per `remoteDeps` dir. The lockfile (`package-lock.json`,
  or `npm-shrinkwrap.json` when present) must be v2 or v3 with a `packages`
  map, and every non-root entry must be a tarball with a valid SRI `integrity` (`sha512-<base64>` etc.; `""` or `"x"` is refused) on a
  registry in `depsCacheRegistries` (default `https://registry.npmjs.org/`),
  a `git+...#<40-hex sha>`, or a `file:*.tgz` with `integrity`. A tarball on
  any other registry is refused naming its origin (`resolves to a registry
  not in depsCacheRegistries`). Matching parses the `resolved` URL and
  compares it to each configured URL by prefix (scheme, host, port, path), so
  `registry.npmjs.org.evil` or `host@evil` never match. `file:` dirs, unresolved entries and anything else are
  refused. An npm-workspace repo (BRAIN-466) is eligible: a `link: true` entry
  whose `resolved` is a plain relative path inside the repo, with a lock entry
  of its own, is accepted; one that is absolute or escapes the repo with `..`
  is refused, as is any path that is not plain (trailing slash, backslash,
  `.`/`..`/empty segment, case alias) or whose real path passes through a
  symlink (checked before every read, copy, move and delete). The
  `workspaces` globs of the root `package.json` are re-discovered on every run
  and must equal the lock's links exactly (empty included, whenever the root
  declares `workspaces`), with unique package names. Only plain segments, `*`
  and `**` are understood: a `!` pattern, any other glob syntax or the object
  form is refused. A workspace with a lifecycle script, `binding.gyp` or lock
  install script is always ineligible, even with `remoteDepsCacheRootScriptsSafe`.
  The key covers the discovered set and each workspace's path, lock entry and
  whole `package.json` (canonical JSON). A source link that dangles but points inside the keyed tree (cairn's `.agent-brain` links, absent on a runner) is keyed by its text, marked dangling; one that dangles outside the tree is still refused (BRAIN-856). A workspace declaring `bin` is refused until its executable links can be restored. In a workspace repo, when a dependency has an install script, or the lane declares root scripts safe, the key also covers repository source bytes and executable modes outside `.git` and `node_modules` (PKG-277: a safe lane with `remoteDepsCacheKeyFiles` and no dependency install script keys only those paths instead; a repo without workspaces keys only its `remoteDepsCacheKeyFiles` and is refused without them; BRAIN-926: a safe lane that also sets `remoteDepsCacheKeyFilesCoverInstallScripts` keys only those paths even with a dependency install script, adds a `key-files-cover` marker so its key cannot collide with a non-covered one, and is refused if a key path holds a symlink below it). Source links escaping that keyed tree are refused; an install that writes outside dependency trees still cannot publish a cache entry.
  The store holds only installed packages, never the workspace symlinks or
  sources, and records which workspaces had a nested `node_modules`: a hit
  recreates each `node_modules/<name>` link (relative, as `npm ci` makes it)
  and restores exactly those trees, and it is refused (so `npm ci` runs) if any
  workspace already has a `node_modules` or a stored tree is missing. An entry with no `resolved` is allowed only when
  an enclosing package bundles it (the parent's `bundleDependencies`, or
  `inDepBundle`) and that parent passes the same checks; a top-level
  bundled entry gets the normal checks. Every root script `npm ci` can run
  (`predependencies`, `dependencies`, `postdependencies`, `preinstall`,
  `install`, `postinstall`, `prepublish`, `preprepare`, `prepare`,
  `postprepare`; from npm 11.9.0's `arborist/reify.js` and `lib/commands/ci.js`)
  must be an exact command on the allowlist (today only
  `git config core.hooksPath .githooks || true`), or the lane must declare
  `remoteDepsCacheRootScriptsSafe: true` under the lifecycle-input contract above.
  Declaring a workspace generator safe requires a cold/warm restore check and
  a changed-input check that verifies regenerated output, not just a cache hit.
- **Key**: sha256 of the lockfile and `package.json` bytes, the `.npmrc` of
  that dir and of the repo root, the bytes of every `file:` tarball the
  lockfile names, the node version, platform and arch, the glibc runtime
  version and `/etc/os-release` `ID` and `VERSION_ID`, the npm version, the
  exact `npm ci` argv, and the WHOLE deps-phase environment (plus the bytes
  of the runner's user/global npmrc). When any lock entry has an install
  script, the first line of `cc --version` and `python3 --version` too (a
  missing tool is a value). Also in the key: npm's effective `ignore-scripts` and
  `script-shell` (asked of `npm config get` in the install's own env and cwd),
  and, for each of `TMPDIR`, `TMP` and `TEMP` BY NAME (`unset`, or the fs
  type and `noexec`/`nosuid`/`nodev`/`ro` of its target; plus the
  `os.tmpdir()` fallback when `TMPDIR` is unset), the filesystem properties of
  the temp dirs (from `/proc/self/mountinfo` on Linux or `mount` on macOS),
  since a build can behave differently where it cannot execute from its temp
  dir. The paths themselves differ per run and are not hashed; they join the
  relocatability scan instead. The variables that differ on every run are
  REMOVED from the environment npm and every script see, not just left out of
  the key: `PWD`, `OLDPWD`, `SHLVL`, `_`, `GIT_CEILING_DIRECTORIES`, systemd's
  per-invocation `INVOCATION_ID`, `JOURNAL_STREAM`, `SYSTEMD_EXEC_PID`,
  `NOTIFY_SOCKET` and `MEMORY_PRESSURE_*`/`LISTEN_*`, logind's `XDG_SESSION_*`,
  and any `LANE_*` (BRAIN-423: left in, they gave every run its own key).
  Every other value is hashed verbatim. Each entry's `meta.json` records a
  digest per key input (`keyParts`, an HMAC under a host-local 0600 secret in
  the store root, never a plain hash), and a miss logs `keydiff=<labels>`
  against the newest entry, so a still-unstable input names itself. Only these named variables reach the install without being
  hashed: authentication (`SSH_AUTH_SOCK`, `SSH_AGENT_PID`, `GIT_SSH`,
  `GIT_SSH_COMMAND`) and ssh per-connection info (`SSH_CONNECTION`,
  `SSH_CLIENT`, `SSH_TTY`). Credentials decide whether a pinned git
  dependency can be fetched, not which commit it is; a pin does not constrain
  what a dependency's own lifecycle scripts generate, so every other `SSH_*`
  variable is hashed like any other. Any other change is a miss.
- **Hit**: the stored tree is COPIED into the work dir (on macOS one APFS
  `clonefile(2)` of the whole tree, then made writable; elsewhere file by file), as private writable files, so nothing a lane does to
  its tree can reach the store. The store itself is read-only. The copy is
  slower than a hardlink farm and is the price of that isolation. Recorded
  install paths are then substituted: the stored copy of each recorded
  file holds placeholder tokens (`@@LANE_PREFIX_<roles>_<nonce>@@`, the
  nonce per entry in `meta.json`) where the install path was, and a restore
  replaces each token, as exact bytes, with the new path of its role (via a
  temp file renamed over the original with its mode kept; symlinks
  re-created with the substituted target). It then verifies that each
  recorded entry held a token and that no file or symlink target anywhere in
  the restored tree still holds a token of that nonce. At store time the
  published copy is verified the same way before it is committed (each
  recorded entry templated, no raw install path or token in any other file). Roles
  that shared a path at store time must still map to one path (else
  `relocation: ambiguous roles`), and every recorded role must exist. A
  failure discards the tree and installs normally, logging
  `deps-cache materialize failed, installing instead: relocation: ...`. `npm ci`
  is skipped, so the allowlisted root scripts (whose effect is on the work
  dir's `.git/config`, not on `node_modules`) are REPLAYED, in npm's order,
  by calling npm's own `@npmcli/run-script` the way `lib/commands/ci.js`
  does, with the install's env plus what `npm ci` adds (`npm_command=ci`,
  `INIT_CWD`, `npm_execpath` and friends; compared against a real `npm ci`).
  Not reproduced are the informational `npm_config_{prefix,global_prefix,
  init_module,noproxy,npm_version,user_agent}` echoes, which no allowlisted
  command reads. Nothing is replayed when npm's effective `ignore-scripts` is
  true, because a miss would not have run them.
- **Miss**: `npm ci` runs exactly as before, then the result is copied into
  the store and published with an atomic rename. Two runs missing on the same
  key at once both install; one publish wins and the other is discarded. The
  tree is NOT published when
  - the install changed a file outside `node_modules` (a hit would skip
    whatever wrote it). The only exception is the one `.git/config` line the
    allowlisted script writes (`hooksPath = .githooks`); a new hook file or
    any other `.git` write is not cached. The synthetic snapshot commit runs
    with `gc.auto=0` and `maintenance.auto=false`, because a snapshot of a few
    thousand files made git start a detached `gc --auto` that rewrote `.git` into the deps phase;
  - npm's own record (`node_modules/.package-lock.json`) lacks a lock entry
    that applies to this platform (`os`, `cpu`, `libc`), as when npm skips an
    optional dependency: `reason=incomplete-optional missing=<names>`;
  - a file names an install path (the work dir, its real path or a per-run
    temp dir) and is not rewritable text: it has a NUL byte, is not valid
    UTF-8, or its extension is not one of `.js .cjs .mjs .ts .json .map
    .prisma .txt .md .sh .yml .yaml` (or a `#!` script under `.bin/`):
    `reason=absolute-install-path-binary file=<rel>`;
  - an occurrence of an install path is not followed by a path terminator
    (`/`, a quote, a backtick, `) ] }`, whitespace, or the end), or is not preceded by a path
    start (start of file, a quote, a backtick, whitespace, `( [ {`), so `/backup/runs/job` and
    `/backup:/runs/job` never count as `/runs/job`; file-name-legal bytes such as `: = ; , \`
    on either side make the tree ambiguous: `reason=absolute-install-path-ambiguous
    file=<rel>`. A symlink target counts only when it is the install path or starts with it
    plus `/`.

    **Accepted residual:** only `/` and NUL are illegal in file names, so no byte rule can
    prove that `"/backup /runs/job/x"` names the install path rather than a directory called
    `backup ` (trailing space). The prefixes matched are the run's own per-ticket paths
    (`.../remote/tickets/<id>/work` and its temp dirs), which text only contains when it was
    generated from that path, so this case cannot arise from content not written for that run.

  Build leftovers that name the install path but are never loaded are
  neither scanned nor stored, and only these exact ones: under `<pkg>/build/`
  with `<pkg>/binding.gyp` beside it, `Makefile`, `binding.Makefile`,
  `*.target.mk`, `config.gypi`, `gyp-mac-tool`, `Release|Debug/.deps` and
  `Release|Debug/obj.target` (`build/deps/`, `build/Release/*.node` and the
  rest stay); and node-gyp's own `__pycache__` under `pylib/` where each
  `.pyc` has its `.py` beside it; and `node_modules/.cache/jiti`
  (the root one or a workspace's own: jiti's transpile cache, written when a
  postinstall such as `prisma generate` loads a `.ts` config), which embeds the
  work dir in forms the scan cannot bound. It is not scanned, stored or counted in
  the entry's size, so a hit has no `node_modules/.cache/jiti` and jiti rebuilds it.
  The list is an allowlist of caches that are pure and self-regenerating; any other
  `.cache` entry may hold data a package's runtime reads, so it is scanned and
  stored like any file. A symlink pointing into a pruned path of any published tree (the root or a workspace)
  skips the cache (`reason=symlink-into-pruned-or-unresolvable`); every symlink is resolved with `realpath`, and one that leaves the tree or does not resolve is refused too (unless its text names an install path, which relocation handles). `npm rebuild`
  still works, as it runs `node-gyp rebuild`, which configures again.

  Every other tree that names an install path in text files or symlinks is
  published anyway (conda-style relocation, what Prisma's generated client
  needs): the decision is made once, here, against the original tree. Each
  occurrence in the stored copy becomes a placeholder token, and the places
  are recorded in `meta.json` (`relocation`: `nonce`, `prefixes` as
  `{ roles, path }` with roles sharing a path in one group, `entries` as
  `{ relPath, kind: text | symlink }`). Every file is scanned, large ones in
  chunks; a fresh nonce is drawn if the tree already holds the token text.

  The run still uses its own tree in every case, and the log says why.
- **Leases and eviction**: least recently used first, whenever a publish or a
  lease release leaves the store over `remoteDepsCacheMaxBytes` (runner
  global config, default 10 GiB). A run holds a lease on its key until its
  pipeline ends; taking and dropping a lease, and choosing and quarantining
  eviction victims, each happen under the broker lock, so a lease either
  protects its key or finds it already gone (a miss). An unreadable lease
  counts as live; one left by a dead process is ignored.
- **Config** (runner machine's global config): `remoteDepsCache` (default
  `true`), `remoteDepsCacheMaxBytes`, and `depsCacheRegistries` (BRAIN-1010:
  a non-empty array of `https://` registry URLs ending in `/`, no credentials,
  query or fragment; default `["https://registry.npmjs.org/"]`; a bad entry is
  a config error). To cache a private registry add it beside npmjs, e.g.
  `"depsCacheRegistries": ["https://registry.npmjs.org/", "https://npm.tail615381.ts.net/"]`.
  The package ships only the npmjs default; a fleet's private registry is
  runner config, so the package stays generic. The list is an eligibility gate,
  not key material: the lock's `integrity` pins the tarball bytes, so the same
  lock yields the same tree whichever allowlisted host served it, and changing
  the list never invalidates existing entries. A lane's `remoteDepsCache: false`
  opts that lane out.
- **Install locale** (BRAIN-429): the dependency install (`npm ci` and the
  install-time checks) runs with every `LC_*` and `LANG` removed and `LC_ALL`
  pinned to `C.UTF-8` (plain `C` on a host whose `locale -a` lacks it), and the
  pinned value is hashed as `install-locale`, so submitters with different
  locales share a key. The lane's own command still gets the submitter's locale.
- **Observability**: the run logs `deps-cache hit|miss key=<12 hex> dir=<d>
  ms=<n>` (`skip` when caching is off or refused, with a reason), and the
  result and history row carry `depsCache` (`hit`, `miss` or `skip`) and
  `depsMs` for the whole deps phase.

Not covered: native code that links against system libraries beyond glibc,
the compiler and python versions (a toolchain or library upgrade that keeps
the same versions); clear `<root>/deps-cache` after a runner OS or toolchain
change that those do not reflect.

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
`A draining: <reason>` instead of `queued Ns on A`, see below). `waitedMs` includes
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

### Environment a lane command sees (BRAIN-597)

| Variable | Value |
|---|---|
| `LANE_BROKER_EXECUTOR` | `remote` when the command (and `remoteDeps` / `remoteSetup`) runs on a runner; `local` otherwise. |
| `LANE_BROKER_RUNNER` | On a runner: the runner's name as the submitter's `runners[]` config names it, carried in the dispatch header (`runnerName`). Never set for a local run; absent when the submitter is older than 0.45.0, in which case only `LANE_BROKER_EXECUTOR` is exported. |
| `LANE_BROKER_CPU_CORES` | The CPU grant the command was spawned with, local, push or pull alike: the declared `cpuCores`, an elastic or pull claim's smaller grant, or the `maxExecutionCpuCores` ceiling, whichever applies. Unset when the lane declares no CPU. Size worker pools from it (below). |
| `LANE_BROKER_MEMORY_BYTES` | The lane's memory claim in bytes: its `memoryBytes`, else `defaultMemoryBytesPerWeight` times its weight. |
| `LANE_BROKER_RUNNER_SPEED_FACTOR` | On a runner: that runner's `speedFactor` from the submitter's `runners[]` config (carried as `runnerSpeedFactor`, a number in (0, 4]), so a repo can scale test time budgets on slow runners. Never set for a local run; absent when the runner has no `speedFactor` or the submitter is older than this feature. |
| `TMPDIR`, `TMP`, `TEMP` (BRAIN-937) | A per-lease `lb-*` directory (mode 0700) under `/var/tmp` (`LANE_BROKER_TMP_BASE` overrides it, for tests), as a runner already provides. It is renamed away and removed in a detached `rm` before the result is published, so a suite that skips its own cleanup cannot fill the shared temp volume, and a file the command left there is gone once `lane run` returns. Tool caches kept under `os.tmpdir()` go cold on every run, as they already do on runners. A nested `lane run` inherits its parent's directory, which outlives the nested run. If the directory cannot be created the run proceeds with the inherited `TMPDIR` and a line in the admission log. |

All of these are set by the broker, so a value exported in the caller's shell is replaced. `LANE_BROKER_LOCAL_REASON` is unchanged.
`LANE_BROKER_EXECUTOR`, `LANE_BROKER_RUNNER` and `LANE_BROKER_RUNNER_SPEED_FACTOR` reach the `remoteDeps` install and so are part of its deps-cache key.

**Sizing a test runner to the grant (PKG-403).** Nothing stops a command from using more cores than it claimed: macOS has
no cgroups, and `cpuLimit` is off by default. A test runner sizes its pool from the host's core count, so a 1-core lane
runs several files at once beside whatever else the host is doing, and a fixed time budget fails under it. Read the grant
instead, keeping the runner's own default when the variable is unset (outside a lane):

```sh
# node --test (this repo's scripts/test-run.sh, which test-shard.sh and the train gate run through, also caps it at 4)
node --test --test-concurrency="${LANE_BROKER_CPU_CORES:-2}" ...
# vitest / jest
vitest run --maxWorkers="${LANE_BROKER_CPU_CORES:-50%}"
jest --maxWorkers="${LANE_BROKER_CPU_CORES:-50%}"
# playwright
playwright test --workers="${LANE_BROKER_CPU_CORES:-50%}"
```

A fractional grant (an elastic `1.5`) needs rounding down to a whole worker count, at least 1, before a runner that
takes only integers sees it. Declare the lane's `cpuCores` as what its runner really uses at that count.

### Keeping client credentials from a local command (TPWR-674)

A client that needs its own ssh agent to reach runners but runs untrusted commands can set `LANE_BROKER_SCRUB_COMMAND_ENV` to a
comma-separated list of variable names (for example `SSH_AUTH_SOCK,SSH_AGENT_PID`). When the command runs on this machine, `lane`
removes those variables, and `LANE_BROKER_SCRUB_COMMAND_ENV` itself, from the command's environment (the supervisor path and a
nested direct run alike). `lane` and its supervisor keep them, so runner ssh still works. Names that are not valid variable names are
ignored. Unset, the command's environment is unchanged. A runner never receives the client's environment. Advertised as capability `scrub-command-env/1`; clients should check it
(`lane capabilities --json`) before relying on the scrub, since an older `lane` ignores the variable.

### Runners that are scheduled to be off (BRAIN-533)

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

### Pull transport configuration (BRAIN-1036)

A runner entry may take work by pull instead of ssh: the ticket waits in the lane queue (Postgres) and the runner claims it.
Nothing dispatches this way until `lanePull.enabled` is true; this section is the config, the activation check, the client building blocks and the placement hook (`src/pull-placement.js`, called from the supervisor's `dispatchRemoteAttempt`).

```json
{ "runners": [ { "name": "wintop", "transport": "pull" } ],
  "laneQueueUrl": "postgres://lane_submit_train@pitelite:5432/lane_queue_db?sslmode=verify-full",
  "lanePull": { "enabled": false, "passwordFile": "...", "caFile": "...",
                "rustfs": { "endpoint": "https://pitelite:9000", "credentialsEnvFile": "..." } }
}
```

- `runners[].transport` is `"push"` (default, ssh) or `"pull"`. A pull entry needs only `name`; `ssh` is optional. Placement,
  rebind, rebalance, heartbeat pings, runner status and `lane runner prewarm` read `pushRunners(cfg)`, so those never dial a pull entry
  (`prewarm --runner <pull runner>` is refused). Cancel, wait, reconcile and status route a pull attempt (`transport: 'pull'`, `runner: null`) to the pull step machine; none of them looks a runner up by name for it.
- `laneQueueUrl` must be one direct `postgres://` endpoint of the lane queue database, named `lane_queue_db` or, after the BRAIN-1098 rename, `lane_queue_db`. The config is refused, naming the key, for
  a `svc:` host, a `pg-primary` first DNS label, a multi-host URL, any connection-routing query key (`host`, `hostaddr`, `port`, `dbname`, `database`, `service`, `target_session_attrs`), or any other database. It is checked as `pg-connection-string` parses it, which is what `pg` connects to.
- `lanePull` defaults: `enabled false`, `pollMs 15000`, `unprovenCancelLostAfterMs 600000` (10 minutes: how long a cancel without proof that the run stopped stays unresolved before it settles lost 75), `queueUnreachableAfterMs 900000` (15 minutes: below), `prepareBudgetMs 600000`, `localFallbackWhenUnreachable false` and `localFallbackAfterMs 600000` (10 minutes; **Local fallback while the queue is unreachable**, below), `blobGc true`, `blobRefreshAfterDays 7`, `rowRetentionMs 604800000` (the queue's row retention, matching `ld_prune`), `rustfs.region us-east-1`, buckets `lane-snap` and
  `lane-out`. `enabled: true` needs `laneQueueUrl`, `passwordFile`, `caFile`, `rustfs.endpoint` and `rustfs.credentialsEnvFile`. A `laneQueueUrl` (or `lane pull gc --queue-url`) whose host is a Unix socket directory (`postgres://lane_submit_train@%2Fvar%2Frun%2Fpostgresql/lane_queue_db`) connects by peer auth with no TLS and no password, so it needs no `passwordFile` or `caFile`, and the config is refused if either is set with it.
  `pullConfigured(cfg)` answers from the config alone and does no I/O. The credentials file holds `AWS_ACCESS_KEY_ID` and
  `AWS_SECRET_ACCESS_KEY`, mode 0600, owned by the user.
- **Placement.** The hook runs only when the push loop (`selectRunner(pushRunners(cfg))`) placed nothing, so a ticket a push runner takes reads no pull config, file, store or queue and its flow is unchanged. With no push runner chosen: if `pullConfigured` is false (pull off, no pull runner, or a missing key) today's flow runs untouched, with no I/O. Otherwise readiness (credential files readable, no lifecycle rule on either bucket, the queue login answering) and `ld_placeable(repo, requiresTags)` decide. The readiness verdict is kept in `<state>/pull/readiness.json` for 5 minutes, a failure included, so every `lane run` shares it (a changed queue URL, endpoint or bucket name discards it); the lifecycle reads carry a few seconds' deadline, and the queue login and `ld_placeable` use `QUEUE_PROBE` (BRAIN-1275: 4 attempts, 6s connect and 3s query deadline, sized for a DERP-relayed tailnet where a TLS login takes 1.5s and an occasional attempt times out; a connect timeout is retried because nothing was sent), so one transient timeout does not refuse a lane, a dead queue still fails in about 25s and a queue that logs in but answers slowly in about 37s; a TLS certificate failure is not retried. The ticket's requested priority tier is written to the queue's `priority` column (low 0, medium 4, high 7, the start of the band the queue's `eff_score` reads for each tier; unrequested is medium). Not ready, or `ld_placeable` fails: today's flow, with one `lane: pull-dispatch:` line saying why; when no push runner is configured (every runner is `transport: pull`) there is no flow to fall to, so the ticket is refused with `fallbackOrRefuse(null, 'pull dispatch unavailable: ...', {rebindable, noRunner, retryable: true})` (exit **76**) naming the pull reason, never "no runners configured". `ld_placeable = 0`: `fallbackOrRefuse(null, ..., {rebindable, noRunner, retryable: true})`, so a dispatch-only host exits **76** (a locally runnable ticket falls back locally as before). A ticket this machine can never run (`localIneligibility()` or dispatch-only) is enqueued; one it can admit or bypass right now runs locally; any other is enqueued. An enqueued ticket's attempt is `transport: 'pull'`, and `lane run`'s supervisor steps it with `runPullTicket`, publishing through `publishAttemptTerminal`. The envelope carries a `publication` block (log path, result path, the ticket fields `historyRow` and `settledContentKey` read, `createdAt`, `placement`, `attemptStartedAt`, the refusal exit), and `src/pull-publication.js` builds the result writer (`recordSettledResult`, the same `historyRow` builder) and the finished result from it, so the live supervisor, the reconcile sweep, `lane cancel` and `lane wait` all publish the same record: one history row (a result rebuilt from the ledger never adds a second), the same result fields, and the log tail in the ticket's own `--log`. The exec header's `runnerName` and `runnerSpeedFactor` come from the first configured pull runner, not from the agent that claims the ticket; R8 must show the real agent there (`runner` in the result is already the claiming host).
- **Local fallback while the queue is unreachable (PKG-401).** Off unless the host sets `lanePull.localFallbackWhenUnreachable: true`; a lane opts out with `pullLocalFallback: false`; a dispatch-only host never falls back. On a host that sets the key (nothing below happens on any other host: no health file, no readiness change, no status line), every queue call (supervisor, reconcile sweep, `lane cancel`, `lane wait`) records its result in `<state>/pull/queue-health.json`, under `queue-health.lock` so concurrent processes cannot erase each other's failure: a failed call (connect or query, the same transport failures `queueUnreachableAfterMs` counts) records `downSince`, and the host is marked up again only after two answered calls at least 30 seconds apart with no failure between (a server error is an answer). A store (S3) failure never marks the queue down. While the host is marked down, `lane status` prints `pull queue: unreachable since <time>, local fallback active`, and for an opted-in lane: a failed call since the probe started drops the cached positive readiness verdict (a verdict is stamped when its probe starts), a negative verdict is reused for 30 seconds instead of 5 minutes, the preparation budget is 60 seconds instead of `prepareBudgetMs`, and a ticket that is actually taking the pull-unreachable path (the never-enqueued fallback, once no push runner can take it) runs locally, including a `localRefused` lane and an e2e or train lane outside `localWindow`. The marker alone lifts nothing: local-first, speed-aware and ordinary push placement still refuse a `localRefused` lane while a push runner is usable. The refusals that need no queue (dispatch-only, the resource budget) still apply, the lane's `requires` tools are checked on this host's PATH, and nothing changes while the queue answers. A ticket already enqueued falls back only when the host has been down for `lanePull.localFallbackAfterMs` (10 minutes), the last row state seen was `queued` (a `claimed`, `running`, finished-and-downloading or withdrawn row keeps waiting and ends as `queue-unreachable` as before) and this host could admit the lane now. Under one ticket lock the cancel the row is owed is written to `cancel-owed.json` (the reconcile sweep sends it once the queue answers), the same ticket id moves to a local attempt one generation up, and the pull attempt is ledgered lost `queue-unreachable-local` (in that order, so a death between the steps leaves a local attempt the existing recovery settles, never a published `queue-unreachable-local`), so `lane run` and `lane wait` keep following one id; nothing is published for the pull attempt. The run is not a `--local` run: no `--local-reason` is asked for, and the history row records `transport: local`, `fallbackReason: pull-unreachable` and `localReason: fallback:pull-unreachable`. **A double run is accepted:** if a runner claimed the row while this host could not see the queue, the command can run twice, once there and once here; the owed cancel only stops the pull side after the queue returns. **The fallback runs in the live worktree** (the same trap as every local fallback: there is no snapshot, so edits made while it runs are what it runs).
- **Exit codes.** A finished ticket exits with the job's own code (the push confirmed-result fields, `transport: "pull"`, `runner` the claiming host); a proven cancel 130; lost 75; unresolved 1 (the attempt is kept for `lane status` and `lane cancel`); a queue-committed withdraw takes the never-started path with `retryable: true`, so a dispatch-only host exits **76** and any other host falls back locally. `fallbackOrRefuse` and `abandonRebind` throw for a pull attempt unless a committed `ld_withdraw` recorded `pull.withdrawProof` or the ticket lock proved no enqueue attempt was ever recorded (`pull.neverEnqueued`); a push attempt reads nothing extra, because the supervisor only checks once it has queued the ticket for pull. `tryRebind` never moves a pull attempt. A snapshot that cannot be prepared (a worktree file changing during the upload, an S3 4xx) takes that never-started path with `retryable: true`; a transport failure or S3 5xx is waited out and the preparation resumed from the envelope. A supervisor that dies after either proof and before its fallback leaves a ticket nothing ran: the reconcile sweep, `lane cancel` and `lane wait` settle it ledgered as lost with the retryable refusal's exit (76 where the host is dispatch-only, else 75), never as `withdrawn` forever. A cancel never makes the supervisor poll faster: the abort cuts short only the wait it interrupts. **Queue unreachable.** When every queue call fails (a transport failure, a timeout, 53300, 57P01 or 08xxx; a store outage never counts) for `lanePull.queueUnreachableAfterMs` with no answered call in between, the ticket settles lost **75** `queue-unreachable` at once, ledgered and published like any decision, so `lane run` exits 75 and no later answer can replace it. The `ld_cancel` the row is owed goes into `<state>/pull/<id>/cancel-owed.json`; the next reconcile sweep sends it (a queued row is cancelled, a held one told to stop) and removes the marker only once the queue answered. **Preparation** retries a store outage for `lanePull.prepareBudgetMs` (10 minutes, checked between attempts: one upload already in flight is bounded by the store's own PUT deadline, 10 minutes, because abandoning it midway could leave a half-written envelope) and stops on a cancel (`PrepareAbandoned`), also one that arrives while the upload was succeeding, before anything is enqueued; with nothing enqueued, a cancel publishes 130 and a spent budget takes the never-started refusal or fallback (76/75). `lane run` reads a missing result from how the supervisor really ended: only a clean exit (0 or 130, no signal) of a caller that was interrupted is "cancelled before the lane started" (130); the watchdog's 74, a signal and any other exit with no result are 1, whatever the attempt record holds. A cancel that is in force when `enqueueOnce` is about to record its intent (nothing sent) settles the ticket cancelled 130 (`source: never-enqueued`) with no row, ledgered inside the same lock that proved nothing was sent. A retried `--id` submission's supervisor exits 78 (never 0); the detach path does not wait on it. A pull step keeps its own budget (the sweep's deadline only bounds how long it waits and whether a step starts); an object an earlier pass staged and verified is not fetched again, the first object a pass has to fetch is always attempted whatever its budget (so a pass makes progress), an object that failed for good (hash or size mismatch, over the limit) is recorded in the attempt (`pull.objectWarnings`), so no later pass downloads it again and its warning reaches the result, and one a step never reached costs no retry but never raises the 5-pass cap either: at the cap the ticket settles with a warning for each object missing. The owed-cancel phase tries the markers tried longest ago first (`lastTriedAt`), so undeliverable ones cannot starve the rest, and the sweep bounds a pull step by its own deadline. gc keeps a ticket directory while its `cancel-owed.json` is undelivered, and one marker that cannot be delivered is reported by the sweep and never stops the push recovery that follows it. `lane run` never turns an unresolved attempt into 130: a SIGINT whose cancel the queue did not prove exits 1.
- **Queued timeout.** A pull ticket waits as long as it takes (BRAIN-509: no queue timeout on train/pr lanes). Set `lanePull.queuedTimeoutMs` (positive integer) to withdraw a ticket nobody claimed within that long, or `lanePull.queuedTimeoutMsByLane` (`{"<lane>": ms}`, wins over the global value) for chosen lanes; both are absent by default. The effective timeout is stored in the envelope and checked in the shared step, only while the row is `queued` and measured from the enqueue answer, so reconcile and `lane wait` enforce it after the supervisor has died; a live supervisor takes the committed withdraw to its fallback, a recoverer settles it as above, and nothing leaves the queue without a committed withdraw.
- `lane pull check [--json]` exits 1 unless **neither** bucket has an enabled lifecycle rule and both lifecycle configurations are
  readable (only the sweeper may delete objects, by ticket state). It also removes leftover probe objects, then PUTs, re-PUTs and deletes a probe object under
  `lane-snap/probes/` to learn whether HEAD returns a `Last-Modified` and a re-PUT refreshes it, and prints `blobGc on` or
  `blobGc off`; with `off`, set `lanePull.blobGc` to false.
- `src/queue-client.js` is the one Postgres client for the submitter `ld_*` calls. It refuses a `laneQueueUrl` the config would refuse,
  connects per call, for a TCP URL over TLS against `lanePull.caFile` with the password from `lanePull.passwordFile` (a socket URL connects by peer auth with neither), and gives every connection and query a deadline.
  It retries SQLSTATE 53300 for every call (nothing was sent) and a guard kill or dropped connection only for idempotent calls (`ld_queue_ref`, `ld_get`,
  `ld_list_mine`, `ld_placeable`, and the admin `ld_prune_candidates`, `ld_prune`, `ld_blobs_live` that `lane pull gc` sends), with jitter. `ld_enqueue_fenced`, `ld_withdraw` and `ld_cancel` are never sent twice by the client: they throw, and the caller decides what an unanswered call means.
- `src/pull-envelope.js` is `<state>/pull/<id>/envelope.json`, written once and fsynced (with every ancestor directory) before any upload: everything a
  recovery needs to enqueue without rebuilding from a changed worktree. The snapshot descriptor is added after the upload and never replaced.
- `src/pull-enqueue.js` sends `ld_enqueue_fenced` from the envelope (an optional `minProtocol` in the envelope goes to `min_protocol`; the queue's default is 1; the envelope's `avoidTags`, the lane's, go to `avoid_tags`). Before **every** send it fsyncs a pending intent into the attempt record
  (`pull.enqueue`). A replay reuses the ref of any attempt not durably recorded as stale. The ref is refreshed only when every earlier attempt is
  recorded stale. A stale answer after an attempt that may have been sent settles lost (`enqueue-crossed-restore`, exit 75), and so does an attempt
  that may have been sent more than `rowRetentionMs` ago (`enqueue-past-retention`: the queue may have pruned the row). Each attempt records `sentAt`. `enqueueOnce`,
  `createEnvelope` and `recordSnapshot` run under a per-ticket lock (`<state>/pull/<id>/recover.lock`, lock group `broker` so `updateAttempt` nests inside it).
- `src/pull-snapshot.js` uploads cached blobs to `lane-snap/blobs/<ns>/<sha256>` (HEAD first; a blob older than `blobRefreshAfterDays` is
  uploaded again, aged by HEAD `Last-Modified`, else `<state>/pull/blob-index.json`, else treated as old) and the gzipped stream to
  `lane-snap/streams/<ticketId>-<generation>-<sha256>.gz`. It returns the descriptor `{key, sha256, bytes, blobs}` (`key` is relative to the bucket) and the header with `repoIdentity` set.
- `src/pull-ticket.js` is the per-ticket step machine. `stepPullTicket(ctx)` is one bounded, idempotent pass that returns `{state, next}`;
  `runPullTicket` loops it (retry timing belongs to that loop; a queue, store or lock failure is waited out, never a state change). Every pass takes the ticket lock and
  reads `<state>/pull-ledger/<id>.json` **first**: with an acceptance on disk nothing else is read, from the queue or the store, and the effects (the log write, the artifacts
  install, the publish) run from the entry alone. Otherwise it reads the row (`ld_get`) and decides: a runner result goes through `classifyRemoteResult` (a bound `rejected` result is lost 75,
  `snapshot-blob-missing` for a `cache-miss|cache-corrupt` reason, else `runner-rejected`), a queue-authored cancel (`ld_cancel`, a release) by its `source`.
  Only a queued or runner-confirmed stop (a cancelled run that never started counts: the agent reports it `cancelConfirmed`) is a cancel (130); an operator cancel or a runner's unconfirmed one stays unresolved (exit 1, attempt kept) until `unprovenCancelLostAfterMs`, then lost 75 `cancel-unproven`. A missing row
  settles lost 75 `queue-row-missing`; a `lost` row settles lost 75 with the reason the queue wrote in `result.reason` (`queue-restored` after a restore, `release-cap` after the sixth return to the queue, `runner-lost` from the reaper; anything else reads `runner-lost`), and that queue-authored record is never taken for a runner's result. The decision is ledgered before anything is done with it, then published with `cancelPrecedence: 'decision'`
  so a local cancel marker cannot turn a completed run into 130. `withdrawQueued` proves a withdraw only from a committed `withdrawn`, re-reading the row when the answer is lost.
  Errors: only a transport failure, a timeout, SQLSTATE 53300/57P01/08xxx, an S3 5xx/408/429 or a lock timeout is waited out by `runPullTicket`; any other server SQLSTATE (23505, 42501, 22023, ...) or an S3 4xx
  ends the run `unresolved` (attempt kept, `unresolved: pull-error: ...`), neither lost nor green.
  **Outputs.** Nothing streams. A runner holds its own store credentials and PUTs `lane-out/<host>/<ticketId>/e<epoch>/{log,artifacts}`; the supervisor derives the same key from the row's `host` and `epoch` (never transmitted), GETs it with a size bound of the length the fenced `ld_finish` result records (a result that names no size, or one past the limit, gets a warning and no download: log 50 MB plus 1 MiB, artifacts `remoteArtifactMaxTotalBytes` plus 1 MiB), compares the hash it names, and at settle copies the whole log, 1 MiB at a time and never read whole into memory, through `CappedLogWriter` (50 MB cap, one truncation marker) and forwards it to the caller. A replay or a rebuild behind the write truncates the log back to the size it had when the decision was ledgered (`logBase` in the ledger entry) and rewrites it, so it is never appended twice. A runner-confirmed cancel's log is fetched too; its artifacts are not. A held row asks nothing of the supervisor. An envelope with no snapshot is `prepare-interrupted`
  only when the attempt's supervisor is dead (`supervisorAlive`); a live preparer yields `preparing`. With a ledger entry but no attempt and no `result.json`, the entry rebuilds the result durably, once
  (the exit a waiter reads is the ledgered one). Effects are skipped when the attempt's generation is not the caller's (`stale`). The divergence report runs after publication and outside the ticket lock under a 2 s deadline.
  A server-authored cancel is trusted only when the row is `cancelled` and its result carries `author: 'queue'`, which `ld_cancel` writes and `ld_finish` strips from any runner result.
  Notes: T7's canary is removal of the ledger-first branch; `objectRetries` lives in the attempt's `pull` record because the envelope has no update path; the published cancel result is the push-faithful 130 shape so the `cancelPrecedence` canary bites; `getObjectToFile` writes a unique `.part` per call; T28's "different pid" is a fresh `ctx` with no in-memory state, not a second process.
- `src/pull-ledger.js` is that ledger: one file per ticket, created by `link` (so exactly one racing creator wins), its directory fsynced before anyone trusts an existing entry. A result is keyed
  `(epoch, attempt_ref, resultSha256)`, a queue-authored decision `(epoch, kind, source|proof)`; a different acceptance for the same ticket is refused and the stored one stands.
Pull recovery surfaces (BRAIN-1036 R6). All act only on pull attempts that already exist; nothing creates one yet.

- **No tender.** Nothing holds a lease or a URL for a dead supervisor's ticket any more: the runner already has what it needs, so the ticket runs to the queue's terminal state on its own. Its record is settled by the reconcile sweep (`sweepOrphans`, at most once per 5 minutes, run by `lane reconcile` and `lane runner watch`; **the 60 s `train-lane-runner-watch.timer` on pitelite must stay enabled for pull**), `lane wait` or `lane cancel`, each stepping the same `stepPullTicket` (the sweep takes every `executor: remote` attempt whose supervisor is dead, pull ones included). `lane wait` also rebuilds a result from the ledger when the attempt and `result.json` are both gone. They need the connection keys but not `lanePull.enabled`, so tickets in flight stay recoverable after the switch is turned off.
- `neverDispatched` (the orphan sweep's "never sent" test) skips pull attempts, which use the pull step machine for queue recovery. The sweep settles an interrupted pre-dispatch attempt after 30 minutes. A queued ticket stays `running`. `cancelAttempt` branches for a pull attempt before the cancel marker, the offline check and the runner loop into `cancelPullAttempt`: ledger first, then the first `ld_cancel` answer persisted, then the row; only a ledgered decision is published, and an unproven stop leaves the attempt held (exit 1). `lane wait` returns the ledgered exit when the attempt and `result.json` are both gone. `lane status` shows `pull@<host> stage=<stage>` and `[ORPHANED-PULL]`. `pullTransport(queue)` in `src/runner-transport.js` is the seam's pull adapter (`fetchResult`, `cancel`, `withdraw` in the ssh return shapes); recovery itself goes through the step machine because it persists the first cancel answer.
- `lane pull gc --queue-url <admin url> [--password-file <file>] [--ca-file <file>] [--rows-after <dur>] [--budget <dur>]` (`src/pull-gc.js`, `ops/pull/lane-pull-gc.{service,timer}`, hourly) runs as the **admin** login and holds no submitter credentials. A TCP `--queue-url` needs its own `--password-file` and `--ca-file` (gc never reads `lanePull.passwordFile` or `lanePull.caFile`); a socket `--queue-url` connects by peer auth and refuses both. Order: the objects of tickets terminal for 24 h (`lane-snap/streams/<id>-*`, and `lane-out/<host>/<id>/*`, looked up under every host the out bucket holds, which one delimiter LIST per run reads, because the prune candidates carry no host); then `ld_prune` for rows older than `rows_after`, only the ids whose objects are gone; then blobs older than 14 days that `ld_blobs_live` does not report live, each re-HEADed (age again over 14 days) just before its delete. `rows_after` is `lanePull.rowRetentionMs` (the enqueue horizon depends on it); `--rows-after` below it is refused. Paging is keyset over `ld_prune_candidates` with `<state>/pull/gc-state.json` holding `rowsFrom` (rows before it are pruned) and `objectsDone` (objects up to it are clean), advanced after every page, under a 5 minute budget that the next run resumes from. `lanePull.blobGc: false` skips the blob step. Exit 1 when any delete failed. It first expires local state: a ticket's ledger entry and `pull/<id>/` after `lanePull.ledgerRetentionMs` (45 days by default, at least 35; never while an attempt exists), and a published result drops its staged log and artifact copies. A cancel recorded in the attempt with no answer (or a cancel marker) is sent by whoever next steps the ticket. `lane wait --timeout` bounds the pull step and the ledger rebuild. `gc-state.json` also carries `resume`, the database cursor of a budget-cut run, and the blob sweep stops at the same budget. The sweeper alone deletes objects: there is no lifecycle rule on either bucket (`lane pull check`).

### Pull agent client core (BRAIN-1035)

`src/agent/` is the library a runner's `lane agent` is built from and `lane agent [--check] [--root <remoteRoot>]` runs it. It runs as a bosun child on Linux/WSL (wintop, skybox) and as a root LaunchDaemon on the Macs (below).

- **Config** is read from `~/.config/lane-agent/` by `loadAgentConfig`: `config.json`, the password file (default `password`) and the CA (default `ca.pem`) must each be a regular file, not a symlink, mode 0600 and owned by the running uid. Keys: `laneQueueUrl` (the same single-endpoint rules as the broker's, with no password and no query: TLS is always verify-full), `passwordFile`, `caFile`, `schedule`, `stopClaimingBeforeCloseMs` (30 min), `pollMs` (15000), `speedFactor` (1; at most 4), `runnerName` (required: the host name the queue registers this login as, checked after `ld_register`), `fetchBudgetMs` (10 min), `maxRunMs` (6 h; see *Pull-lane guard in the agent*), `rustfs` (`endpoint`, `region`, `snapBucket`, `outBucket`) and `rustfsEnvFile` (default `rustfs.env`, `AWS_ACCESS_KEY_ID`/`AWS_SECRET_ACCESS_KEY`, read under the same private-file rule), and the optional absolute paths `brokerHome`, `stateDir` and `metricsTextfileDir` (see *Textfile metrics*; the first two default to the broker's own defaults; the agent never reads `LANE_BROKER_HOME` or `LANE_BROKER_STATE`, because under bosun it gets a minimal environment). `lane drain` and `lane status` aimed at an agent must use the same `stateDir`, or they act on a different broker. `pollMs` may not exceed 15000. Every pg connection carries `keepAlive`, `connectionTimeoutMillis` 10000 and `query_timeout` 20000, so a dead server surfaces as a retryable error instead of a hung call. It refuses to load unless the broker config has `remoteBlobCache: true`. Device limits (thermal, power, memory) are the broker config's `deviceGates`, which the agent reads from that same config; `requireAcPower`, a key that was accepted but never enforced, is refused with a pointer to `deviceGates.power.requireAc`.
- **Registering a runner.** `ops/runner/lane-runner-admin.js add|remove|status <host>` creates or removes a pull runner's role, `pg_hba` entry, RustFS user and train-config entry (dry run unless `--apply`; `add --platform <p>` records its platform, and `set-platform <host> darwin|linux|win32|none` changes only that for an existing one, PKG-439): `docs/guides/lane-dispatch-db-runbook.md`, *Adding and removing a pull runner*. `add-submit|remove-submit <node>` does the same for a node's submit login (*Dispatch-only node*, below).
- **One owner per remote root.** `<remoteRoot>/agent/owner.json` is `{pid, start, kernelBootId}`, written under a lock file in `<remoteRoot>/agent/` (not the state home, so two state homes over one root still serialise); a second agent refuses while that process is alive (pid and start time) and takes over a dead owner. The owner writes `agent/status.json` on each tick; `readAgentStatus` reports `no-owner` when nothing live owns the root.
- **Records.** `agent/executions/<execId>.json` holds one execution (`subphase`, the claim, the outbox). Subphases are `FETCHING`, `STARTING`, `SPAWNING`, `RUNNING`, `SETTLING`, `OUTBOX`, `KILLING`, `DONE`. A write is fsynced with its directory before memory sees it, and a record that cannot be read or does not match its name stops the agent rather than being skipped. Startup fsyncs every directory up to the remote root's parent before the first database call.
- **One queue (`LdClient`).** Every `ld_*` call runs through one FIFO on one connection (a second connection only LISTENs on `ld_work` and `ld_host_<host>`; reconnecting it does not re-register). Each new call connection starts with `ld_register(version, protocol, schedule)`, before any queued call. A job is the call plus its `persist` callback. Retries are verbatim after connection errors, client-side timeouts (`Query read timeout`, `timeout exceeded when trying to connect`), `57P01`, `57014`, `57P02`, `57P03`, `55P03`, `53300` and class `08`; `42501`, `22023` and anything else fail loud. A FIFO turn makes at most two attempts. A call that fails retryably twice goes to the tail with the same request and the same req id, and the next job runs, so a heartbeat waits behind at most one turn of any other call. The caller's promise stays pending until the call's real answer, and `persist` runs once, on that answer. The LISTEN loop keeps backing off on any error until `close()` (reporting `listen-failed`); `close()` during a pending connect ends that connection and sends nothing.
- **No reassert.** A restore settles every non-terminal ticket `lost` in the queue itself (`docs/guides/lane-dispatch-db-runbook.md`), so a runner has nothing to re-adopt: its next heartbeat answers `fenced: true` and it kills. A call can carry `live()`: it is asked before the first send, so `{skipped: 'not-live'}` (`NOT_LIVE`) means "never sent", and once an attempt has gone out the call retries to a real answer whatever `live()` says now (an `ld_claim` whose reply was lost must still be adopted, then released by the drain handling if intake is blocked). Only a caller that declares its call dispensable with `dropWhenNotLive: true` (the execution heartbeat) has `live()` asked again before every retry and the call dropped as `NOT_LIVE` when it turns false.

- **Claims.** `pending-claim.json` (a `randomUUID` req, no age window) is fsynced before `ld_claim` and cleared only after the claimed record is persisted, so a lost answer is replayed and adopts exactly one ticket. `none` clears it; `upgrade` clears it, stops claiming for good and logs `UPGRADE REQUIRED` on every poll tick while running executions carry on. A tick is skipped when drain, the schedule window (or `stopClaimingBeforeCloseMs`) or a null headroom measurement says so. In active mode the memory a claim offers is `admissibleMemoryBytes` (the largest candidate this host's own memory admission accepts, over its held leases' reservations and growth reserve) less the memory of lanes waiting in its local queue and of executions it has claimed whose lanes are not yet queued or leased, so it does not claim a ticket its admission would refuse at that moment (PKG-470). With `lanePull.budgetEnforce: true` (default false, read live) and a current bosun grant, the claim also offers no more CPU or memory than the grant's `free` and caps its CPU budget at the grant's `ceiling`; without a grant (no bosun, or one past its `expiresAt`) the claim is what admission alone computed, so enforcement never fails closed (BRAIN-1328 M6b). Each lease's supervisor also asks bosun's `overBudgetVerdict` on every heartbeat, its tree's observed CPU and memory against its own reservation with `maxGapMs` at twice `sampleMs`. This is shadow only (BRAIN-1372): the streak is stamped on the lease as `overBudget`, a streak that reaches `kill` (memory over twice, or CPU over three times, the reservation for 60 s) sets `overBudgetWouldKill` and logs `lane: over-budget (shadow): would kill <id>: <reason>` once, and nothing is signalled. The loop runs on NOTIFY plus a poll of at most 15 s, which is also a liveness call; heartbeats are the liveness at `max_claims` and while settling.
- **Fetch (no URL wait).** A claim goes straight to FETCHING: signed GETs through `src/s3-client.js` with the runner's own RustFS key, `lane-snap/<snapshot.key>` and `lane-snap/blobs/<ns>/<sha256>`. A 404 (or a 403 while `lane-snap/.probe` still reads, since the key has no List) and a hash or binding mismatch finish the ticket `rejected` (`stream-missing`, `stream-corrupt`, `binding-mismatch`, `cache-miss: 1`, `cache-corrupt: 1`); an unreachable store is retried with backoff and heartbeats for `fetchBudgetMs` after the claim, then released `never-started`. A blob failure never releases.
- **Start.** STARTING re-hashes the spool, checks the drain marker, then calls `ld_start`; `true` goes SPAWNING (with the kernel boot id) and a detached `lane remote-exec --epoch N --runner-name <host> --runner-speed-factor <f>`, then RUNNING. A STARTING record found on restart means "start attempted, outcome unknown": `ld_start` is called again, `true` finishes `rejected` `start-uncertain` and nothing is ever spawned after a restart, `false` releases. A release answered `{refused: 'started'}` is converted to that finish; a release answered `fenced` is an acknowledgement.
- **Running and settling.** Heartbeats every 15 s; `fenced` goes to KILLING with no finish, `cancel` goes to `cancelRemoteExecution` (`cancelConfirmed` only when the runner proved the stop). Every exit after `ld_start` finishes, except a run whose local supervisor died before the broker admitted it: the queue requeues that finish (see Weight-aware claims). Logs go up at finish only: a signed PUT of the full log and the artifacts (spooled to a temp file first) to `lane-out/<host>/<ticketId>/e<epoch>/{log,artifacts}`, retried for 10 min, then `uploadError`; `ld_finish` carries `logSha256`, `artifactsSha256` and sizes. KILLING retries the local cancel every 5 s until stop evidence, a boot-id change or 24 h, sends the queue nothing, then DONE.
- **Claims local admission refuses (PKG-601).** The memory a claim offers is `admissibleMemoryBytes`, the figure local admission itself tests (OS-available less the held leases' growth reserve less `memoryReserveBytes`, less locally queued and not-yet-queued memory), so a ticket the host cannot admit is not claimed. Memory still falls after a claim, so a record in RUNNING whose local broker ticket has not leased, and whose latest admission decision (`admission-last.json`, `memoryDenied`: the current rule's `memory-critical` / `memory-pressure`, phase 1's `memory-headroom` / `memory-reservations`, or a CPU denial memory also made) has been fresh for 60 consecutive polls (`RESOURCE_DENIAL_PASSES`, 5 s each, 5 minutes; `src/agent/admission-stall.js`), is cancelled locally and finished as `unfinished` / `admission-memory-stalled` with `neverStarted`. The lease is read under the same broker lock that writes the cancel marker (`cancelRemoteExecution` with `unlessLeased`), so a ticket admitted meanwhile is left running. The queue (`ld_finish`) requeues that finish without counting a requeue (no 3-requeue cap, no `lost`) and holds it 60 seconds (`not_before`, ticket-wide; the claim figure is what keeps a memory-tight host from taking it back). A cancel that does not confirm, or a result that appeared meanwhile, leaves the record as it was. An older queue treats the reason as an ordinary `unfinished` finish: migrate the queue first.
- **Under bosun (S2g).** The agent is a bosun child (`restart: always`, `stopSignal: SIGTERM`, `stopDeadlineSeconds: 60`) with a minimal environment, and running lanes must survive an agent or bosun restart.
  - **Supervisor scope.** On Linux the agent starts `remote-exec` as `systemd-run --user --scope --collect --quiet --unit=lane-exec-<execId> -- …` (`supervisorLaunch` in `src/cpu-limit.js`, built by `cpuLimitArgv(null, …)`: lifetime only, no quota). The scope lives under `user@UID.service`, outside bosun's system cgroup, so `KillMode=mixed` cannot reach it; this needs linger for the runner user. `systemd-run --scope` execs in place, so the recorded `pid` and `pidStart` are the supervisor's. The lane command inside keeps whatever CPU-quota scope `remote-exec` already gives it.
  - **Scope probe and claim gate.** `probeLifetimeScope` runs `systemd-run --user --scope … -- sh -c 'cat /proc/self/cgroup'` asynchronously at agent start, never inside a call's persist path, and passes only when the scope's cgroup is under `user@<uid>.service`. Only a success is kept; a failure is re-probed every 60 s. **On Linux, while no scope is available the agent claims nothing** (`no-scope`: a supervisor started bare would die with the agent's cgroup; an adopted record that reaches its start is released `never-started` for the same reason), logs each change of state once, reports `lane_agent_scope_available`, and shows `claims: paused:no-scope` in `agent/status.json`. On macOS the detached setsid spawn plus bosun's `AbandonProcessGroup=true` suffice and claiming is unaffected. `systemd-run --user` reaches the user manager through `XDG_RUNTIME_DIR`, which bosun's environment lacks, so on Linux the agent sets `XDG_RUNTIME_DIR=/run/user/<uid>` whenever none is set (the directory may not exist yet at boot), in its own environment and its children's.
  - **Textfile metrics.** The agent itself writes `lane-agent.prom` atomically (temp file and rename), once per poll tick and at most once per `pollMs`, into one directory: `metricsTextfileDir` in the agent config, else `BOSUN_TEXTFILE_DIR` (which bosun sets for the agent it supervises); neither set writes nothing. This is the only export path: bosun does not scrape the agent, it only supplies the directory, so a host with no bosun (the Macs, whose agents run as root LaunchDaemons) sets `metricsTextfileDir` to a directory its node_exporter textfile collector reads. The file must be readable by node_exporter (the writer's umask must allow 0644). Series: `lane_agent_last_tick_timestamp_seconds`, `lane_agent_executions{subphase}` (every subphase, 0 when empty), `lane_agent_claims_total` (executions this process claimed; use this for claim volume), `lane_agent_claim_attempts_total{answer}` (every `ld_claim` answer: `claimed`, `none`, `upgrade`, `error`; a `skipped` tick is not an answer, and an idle agent adds a `none` per poll), `lane_agent_listen_up`, `lane_agent_registered` (the call connection exists and has registered, so it reads 0 after a drop until the next call reconnects), `lane_agent_scope_available`, `lane_agent_device_gate_closed{gate}` (each active gate; `memory` is on by default), `lane_agent_memory_pressure{signal}` (the memory gate's readings this platform has), `lane_agent_budget_shadow{figure,source}` (BRAIN-1328 M6a, shadow only: `cpu_free`, `cpu_ceiling`, `mem_free`, `mem_ceiling`, `items`; `source=bosun` is the grant read through `budgetClient` from `@andrewpopov/bosun`, `source=standalone` is the agent's own cpu budget cores and memory budget, which a silent bosun leaves in force once its grant's `expiresAt` passes; `claimFigures` decides every claim unless `lanePull.budgetEnforce` is set) and `lane_agent_info{version}`. The agent also sends bosun a usage heartbeat every 20 s: what the live lanes hold, their `{pid,start}` roots, and as demand its standalone budget (never less than it holds). bosun sets the ceiling from demand, so declaring only what is held shrank an idle agent's ceiling to 0, and under `budgetEnforce` a 0 ceiling never let it claim the work that would raise it (seen on mac-grandy, BRAIN-1328). `@andrewpopov/bosun` lives on the fleet registry: the tracked `.npmrc` names it for this checkout, and a global install must pass `--@andrewpopov:registry=https://npm.tail615381.ts.net/` (agent_brain's `install.sh` does). Both counters are monotonic within a process and restart at 0 with it, which `increase()` and `rate()` handle. A write failure is logged and never stops the agent.
  - **SIGTERM.** Claiming stops at once (an `ld_claim` not yet sent is not sent). In-flight fetches and uploads are aborted. A STARTING record whose `ld_start` is not yet sent is released as `never-started`, so a start that never landed requeues cleanly. A record in `OUTBOX` (a finish, or that release) keeps retrying until acknowledged or `STOP_SETTLE_MS` (45 s) passes; a call already in flight when it began (an `ld_start`, a claim) is cut when the queue closes, and a start whose outcome is unknown is recovered by the next agent. Closing a queue connection waits at most 3 s before destroying its socket, and `lane agent` ends the process with exit 0 by 55 s after the signal whatever handles are left, inside bosun's 60 s. Running lanes are left running; the next agent adopts their records.
- **`lane agent --check`** loads the config, connects to pg, GETs `lane-snap/.probe`, and PUTs then HEADs `lane-out/<runnerName>/.probe`; it registers nothing.
- **`lane agent --claimable`** prints an upper bound on how many queued tickets this runner could claim within its stored budget (`ld_claimable_count`). The count ignores the tools, held-key, `max_claims` and `reserved_for` gates and is 0 when the runner has never registered. The command registers nothing and exits 1 when the queue cannot be asked.

### Taking a runner out of rotation (BRAIN-520)

```
lane drain ["reason"]    # on the runner: stop sending it remote work
lane undrain             # put it back
```

Run these on the runner itself (the machine whose `lane remote-exec` receives the work). `lane drain` writes
`remote-drain.json` under the runner's state root, so it survives restarts and reboots; `lane status` shows `drain: draining
(<reason>) since <time>` with how much is still running and queued there, and `lane undrain` removes it. Re-draining keeps the
original `since` and replaces the reason. A marker that cannot be read counts as draining (`drain marker unreadable`), and
`lane undrain` still removes it. Pause and drain are independent: `lane resume` does not undrain, `lane undrain` does not
resume, and each prints a hint when the other is still set.

Owned and expiring drains (`--owner`, `--reason`, `--expires`) are in "Config overlays and bosun" above; this section describes the ownerless drain, which is owner `human`.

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

Run it just before the machine goes down; on a Windows host running the runner in WSL, `ops/windows-shutdown-drain/` runs it
from the user's session. It writes a drain marker that records the boot it was written in, so it ends with that boot: the runner
takes work again after it comes back, with no `lane undrain`. Then, under the broker lock, every remote ticket that has not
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

### Returning files from a remote run (BRAIN-398)

A gate that leaves a stamp for a later check (a lane stamp, a report) writes it on the runner, not in your worktree. List
those files and a remote run brings them back:

```json
"lanes": {
  "default": {
    "remote": true,
    "remoteArtifacts": ["artifacts/test-lane/default-latest.json", "reports/*.json"],
    "remoteArtifactsOn": "success"
  }
}
```

- `remoteArtifacts`: paths relative to the repo root, or simple globs (`*` within one path segment, `**` as a whole
  segment for any depth). At most 50, canonical, no `..`, no absolute paths, and each under a glob-free directory
  (`reports/*.json` is fine; `*.json`, `**/*.json` and a root-level file are config errors).
- `remoteArtifactsOn`: `success` (default, only when the command exits 0) or `always` (also when it fails; never for a
  cancelled, refused or unfinished run).
- Remote only. A local run, including a fallback, ignores both: the files are already in the worktree.

The runner, and the branch code it runs, are less trusted than the submitter, so the submitter is strict.

How it travels: after the command, and before the work dir is deleted, the runner copies the matches next to the
ticket's `result.json` (sha256 per file; nothing is created for zero files). The result carries only a summary. The
submitter then runs `lane remote-artifacts <ticketId>` over ssh (a framed stream, the same framing and reader as the
snapshot, protocol 1 exactly), checks every path, cap and sha256, and writes each file atomically at the same relative
path in your worktree, creating parent directories. On every exit path, success or not, it asks the runner to delete its
copies (`lane remote-artifacts-release`), and every `remote-exec` and `remote-probe` on a runner drops any older than
24 hours. What a runner prints to the submitter's ssh calls is captured only up to its last 64 KiB (1 MiB for the other
calls). The log gets `lane: remote artifacts: N file(s) returned: <names>`, and the history row records `remoteArtifacts`.

What it refuses, as a warning and never a change to the exit code or to the published result:

- Runner side: a protected path (below), a symlink, a directory or other special file, a path whose realpath is outside
  the work dir. Any of these refuses the whole set, as does a cap: 16 MiB per file, 64 MiB in total, 200 files (global
  config `remoteArtifactMaxFileBytes`, `remoteArtifactMaxTotalBytes`, `remoteArtifactMaxCount`; the runner and the
  submitter each apply their own). The walk stops at the count cap, and bytes are read through an `O_NOFOLLOW` fd limited
  to the cap, never trusting an earlier size.
- Submitter side: a path that is not canonical, not under the literal directory of a declared pattern it matches, or
  protected; a sha256 mismatch or an unknown stream version (the whole stream); a destination that is not a regular file
  or has ANY symlink ancestor directory; and any file git tracks, checked on the canonical spelling too. An artifact never
  overwrites tracked content, whether declared by glob or by exact path.
- Protected paths, wherever they appear: any segment equal to or starting with `.git` (so `.git` files in linked
  worktrees, `.github`, `.githooks`, `.gitmodules`), `.env*`, `.yarnrc*`, `.npmrc`, `.lane-broker.json`,
  `node_modules`, `package.json`, `package-lock.json`, `npm-shrinkwrap.json` and `*.lock`, compared case-insensitively.
- Writes go to a temp file in the destination directory; the ancestors and containment are re-checked, then the file is
  renamed into place. Residual race, out of scope: a process on the submitting machine that swaps a directory for a
  symlink between that re-check and the rename. The runner cannot touch that filesystem, and a local mutator can already
  write the worktree.
- A runner that does not advertise `artifacts/1` in `remote-probe` still runs the command; the submitter warns that
  nothing will be returned.

A warning shows in the log as `lane: warning: remote artifacts: ...` and in the history row as
`remoteArtifactsWarning`. The lane's success is about the command: a stamp that did not arrive shows up when whatever
reads it refuses.

### Enforced leases: CPU quota per lane, memory measured (`cpuLimit`, `memoryLimit`, BRAIN-651 L1-L3, BRAIN-695)

A booking is a cap on CPU and a measured figure for memory (BRAIN-695, 0.62.0).
`"cpuLimit": "off" | "prefer" | "require"` (global config, default `"prefer"`; any other value is a config error naming the key)
enforces a lane's admitted CPU grant on a **Linux** host with a transient systemd scope, `CPUQuota=<grant x 100>%`.
With `"prefer"` or `"require"` and a passing probe, the supervisor spawns each lane child inside `systemd-run --user --scope --unit=lane-<leaseId>.scope -p CPUQuota=<grant x 100>% --quiet --collect`,
The grant is the one admission gave (an elastic grant included, the same number as `LANE_BROKER_CPU_CORES`); the quota is that exact number of cores, never rounded up (a 1.5-core grant is `CPUQuota=150%`; the percent is an integer, at least 1).
A lane can set a separate execution ceiling as described below. A nested `lane run` that reuses an inherited lease spawns directly inside the parent's scope and never opens a second one.
`"memoryLimit": "off" | "measure" | "enforce"` (default `"measure"`) is resolved independently of the CPU quota: the probe reads the scope's `memory.peak` (or `memory.current`) back separately, so a host that delegates only `cpu` (pitelite) still enforces CPU.
With `"measure"` and a readable memory controller the scope also sets `MemoryAccounting=yes` (no cap), and each heartbeat reads the scope's `memory.peak` (fallback: the running max of `memory.current`) into the lease as `observedCgroupMemoryPeakBytes`;
it lands on the history row and travels through the remote result to the submitter. `lane status` flags a lease `[MEM-OVER ...]` when that peak exceeds the memory it booked. Report-only: admission never reads it. The peak is sampled on each heartbeat and once at exit; a spike in the final seconds can be missed if systemd collects the scope first (hard caps and exact capture: BRAIN-696).
`"enforce"` (a hard `MemoryMax`) is refused at config load, naming the key, until BRAIN-696.
`--scope` execs the command in place, so `nice`, cwd, env, stdout/stderr and the exit status are unchanged. A remote protocol-2 pipeline is the lane child,
so its deps install, setup and command share one scope. The unit name is recorded on the lease as `cpuScopeUnit` (only when a scope was made).
With `"off"`, on macOS, or under `"prefer"` with a failed probe, the spawn is exactly what it was before (macOS children get `nice` only; there are no cgroups).
Cancel semantics (L3): when a lease carries `cpuScopeUnit`, every way a lane is ended also runs `systemctl --user stop <unit>`, in addition to the
process-group and tracked-descendant signals that always ran. The scope stop signals every process in the scope (control-group kill: SIGTERM, then SIGKILL
after the unit's stop timeout), a `setsid`'d grandchild included, and returns once the scope is empty. It runs for `lane cancel` of an orphaned lease, for a
supervisor reaping after a cancel, a signal or the silence/no-progress watchdog, and for orphan recovery of a dead supervisor's lease. The lease is released only
after the stop returns, or after 15 s: a stop that did not complete is logged in the admission log as `lane-broker-cpu-scope id=<id> unit=<unit> stop-incomplete reason=<why>`
and the lease is released anyway. A scope that is already unloaded counts as stopped. A lease without `cpuScopeUnit` (cpuLimit off, macOS, failed probe) behaves exactly as before.

- The probe runs `systemd-run --user --scope -p CPUQuota=100% -p MemoryAccounting=yes --quiet sh -c <read cpu.max, then memory.peak/memory.current>` as the broker's own user and requires the
  scope's `cpu.max` to read back `100000 100000`. It reports `{mode, available, reason, memory: {mode, available, reason}}`: `unsupported-platform` on macOS,
  `systemd-run-missing`, `systemd-run-exit-N: <first stderr line>`, or `cpu-max-not-applied: <readback>`. Mode `off` never probes.
- `"require"` on a host whose probe fails makes the supervisor refuse the ticket before it queues, exit `69`, with `CPU_LIMIT_UNAVAILABLE`
  named in the message. `"prefer"` logs one warning per supervisor and carries on.
- `lane status --json`, `lane remote-probe` and `lane capabilities --json` carry `cpuLimit: {mode, available, reason, memory}` and
  `enforcement: {cpu: "enforced"|"unenforced", memory: "measured"|"off"|"unavailable", reason}` (macOS: "no cgroups on darwin; children get nice only").
  `cpu-limit/1` is added to the advertised capabilities only when the mode is not `off` and the probe passed; `enforced-leases/1` additionally needs `memoryLimit` not `off`.
  The placement line `lane: running on <runner> (cpu enforced, memory measured)` names the chosen runner's enforcement (a runner older than 0.62.0 reads `unknown (runner older than 0.62.0)`), and the `lane status` RUNNERS block repeats the last one placement saw.
- Quota limits CPU time over a period, not instantaneous concurrency, and it needs a user systemd instance with the `cpu` controller delegated;
  that is what the probe checks.

### Execution ceiling (`maxExecutionCpuCores`)

A lane may set a positive-integer `maxExecutionCpuCores` independently of its reservation:

```json
{ "lanes": { "release": { "cpuCores": 9, "remote": true, "maxExecutionCpuCores": 6 } } }
```

Execution uses
`min(admitted grant, maxExecutionCpuCores)` for both the systemd quota and `LANE_BROKER_CPU_CORES`.
A 14.4-core reservation with a ceiling of 6 therefore executes at `CPUQuota=600%` and advertises
6 cores to child workers. A grant below the ceiling remains the limit; fractional allocations use an exact quota.
Omitting the field preserves existing quota rounding, environment and admission behavior.

An explicit ceiling requires usable Linux quota enforcement. If it is off or unavailable, the ticket refuses
with exit `69` and `CPU_LIMIT_UNAVAILABLE` before running its payload and releases any admitted reservation.
Remote placement requires both `execution-cpu-ceiling/1` and `cpu-limit/1`, advertised only with usable quota enforcement; it cannot silently send the field to an older runner.
Running leases and results distinguish `executionCpuCores` from the unchanged reserved/granted resources.

### Dispatch-only host (`localExecution`)

`"localExecution": "refused"` (default `"allowed"`; any other value is a config error) makes this host dispatch-only,
for a controller that must never execute a lane payload (BRAIN-634, e.g. a Pi that also hosts production Postgres).
Every ticket behaves as remote-only whatever the repo's `.lane-broker.json` says: a lane not marked `remote`, an
`undeclaredLanes` lane, `--local` and `LANE_BROKER_LOCAL=1` all dispatch to a runner, and `remoteQueueTimeoutMs`
never expires a ticket into a local run. Nothing ever falls back to local; instead:

- exit `76` when the ticket is remote-eligible but no runner can take it (runners down or busy-refused, a dispatch lost
  before it started); retry later;
  when the cause is a broken ssh transfer (`ssh stdin error`, `ssh closed before transfer finished`), the exit stays `76` but the
  result and the history row carry `failureKind: "transport"` and the message reads `(transport: <reason>)`, so a report can tell a
  flaky link from a lack of capacity; other `76` refusals carry no `failureKind`;
- exit `69`, with a stderr line naming `localExecution is refused`, when it can never go remote from here (no runners
  configured, a tree that cannot be snapshotted, an exclusive lane, a nested run inside a lease, a runner intake).

Fail-closed: the refusal is in force when the config says `refused`, **or** a file named `local-execution-refused` exists
in the broker home (`$LANE_BROKER_HOME`, default `~/.config/lane-broker`), **or** `LANE_BROKER_LOCAL_EXECUTION=refused` is
in the environment. The last two do not depend on parsing `config.json`, which loads as defaults when missing or invalid,
so provision the marker on a controller host (the systemd unit can set the env var too). The host is re-checked right before
a payload spawns and at every `lane remote-pipeline` phase (deps, cached-deps script replay, setup, command; exit `69`).
A permanent rejection by a runner, or runners that can never fit the ticket, exit `69`; unavailable or busy runners `76`.

A ticket already queued locally when the setting is turned on is refused on its next poll instead of started (`76`
if it was remote-eligible, else `69`). `lane capabilities --json` then lists `dispatch-only/1`, and `lane status`
prints `local execution: refused`.

### Dispatch-only node (BRAIN-1853)

On a fleet node under a root bosun the dispatcher runs as `_fleet` and the lane agent as `_lanerunner`. `_fleet` submits every
lane to the shared pull queue dispatch-only, so the node has one admission controller: its own `_lanerunner` agent, which claims
from the queue like any other runner. `_fleet` never runs a lane payload and never claims.

- **Its login.** `_fleet` submits as `lane_submit_<node>` (`-` becomes `_`), a member of `lane_submit` with `CONNECTION LIMIT 24`
  (it runs the pull client, so every concurrent `lane` supervisor holds a connection, as `lane_submit_train` does) and a `submit`
  principal with no host, plus its own RustFS user `lane-submit-<node>` holding the policy every submitter already shares
  (`lane-train-rw`). The lane admin creates both from the admin Mac with `lane-runner-admin add-submit <node> --ip <node tailnet IP>`;
  nothing runs on the node (`docs/guides/lane-dispatch-db-runbook.md`, *A node's submit login*).
- **Its config.** `add-submit --out <dir> --broker-home <dir on the node>` writes `submit-config.json`, `password`, `rustfs.env` and
  `ca.pem`. `submit-config.json` is a whole broker `config.json`: `localExecution: "refused"`, `laneQueueUrl` for the login,
  `lanePull.enabled` with `passwordFile`, `caFile` and `rustfs.credentialsEnvFile` under `--broker-home`, and `runners: [{name: <node>,
  transport: "pull"}]` (the one pull entry `pullConfigured` needs; it pins nothing, so any eligible runner claims). Install the four files
  in `_fleet`'s broker home (`--broker-home`) through bosun credentials, `submit-config.json` as `config.json`, owned by `_fleet`, and
  create the `local-execution-refused` marker there too, so a missing or broken `config.json` stays dispatch-only.
- **Checking it.** `lane doctor --dispatch-only` runs as `_fleet` and is read-only. Each check prints one `PASS` or `FAIL <name>: <why>`
  line; the command exits 1 when any fails, 2 on a usage error:
  - `local-execution-refused`: the config, `LANE_BROKER_LOCAL_EXECUTION` or the marker refuses local execution (`isDispatchOnly`), naming which;
  - `submit-principal-reaches-queue`: pull dispatch is configured (`pullConfigured`: `lanePull.enabled` true, a `runners` entry
    with `transport: "pull"` and every connection key), the `laneQueueUrl` user is this node's own `lane_submit_<node>` (the node
    resolved as below, `-` as `_`), and that login answers `ld_known_hosts`, which only a submit principal may call;
  - `own-runner-placeable`: `ld_placeable_detail` for `host:<node>` lists this node's runner as online (polled within 120 s) and
    allowed the repo. The node is `--node`, else `BOSUN_NODE` (bosun sets it for a module), mapped through `hostAliases`; the repo is
    `--repo`, else the origin of the current directory (`adhoc` outside a repo);
  - `no-pull-agent-state`: neither `~/.config/lane-agent` nor the agent store (`~/.cache/lane-broker/remote/agent`) exists in the home.

  `lane capabilities --json` lists `doctor-dispatch-only/1`.

### Queue timeout

`remoteQueueTimeoutMs` in the client machine's global config (unset by
default) bounds how long a remote ticket may wait in the runner's queue.
If the runner's broker has not started it by then, the runner expires it
(a ticket that has started always runs to completion) and the client runs
it locally instead. A user cancel still wins: exit `130`, no local run.

A ticket this machine can never run locally (a `localRefused` lane without `--allow-local-sim`, or a claim over the
local budget) carries no queue timeout: there is nothing to fall back to, so it never expires into a local run (BRAIN-509
still holds: no local fallback, ever). It is instead capped by `remoteRefusedMaxQueuedMs` (BRAIN-770, default 30 min, `0`
disables): the rebalance watcher moves it as usual when a runner has room, and once it has sat queued that long with no
runner to move it to, it is withdrawn from the runner and exits `76` (retryable, `waited N min on <runner>`). The refusal
needs the same proof as a move: only a `withdrawn` answer, or the runner's bound `unfinished/withdrawn` record, ends the ticket;
a lost reply stays `MOVE-INTERRUPTED` and keeps waiting, so it can never run twice. The cap counts the whole wait since the ticket was first queued on a runner (kept on the attempt, client clock; a move does not restart it). It is not a lack of capacity when moving is paused: a cooldown, or `remoteRebalanceMaxMoves: 0`, keeps the ticket waiting (logged); only a ticket that has used its moves is refused. The withdraw records `moving.kind: 'refuse'`, so a supervisor that dies after it is settled by reconcile (a bound `withdrawn` record gives the `76`; a started ticket is adopted; a ticket still queued is withdrawn again, and any answer but `withdrawn` keeps it held for the next pass). It lives inside the rebalance gate, so
`remoteRebalanceMinQueuedMs: 0` (no watcher) or a runner without `remote-withdraw/1` leaves the ticket waiting until it starts
(the latter is logged as `remote-refused`).

### When the ssh session drops mid-job

ssh keepalive (15 s x 4) ends a session after about a minute of silence
(network blip, laptop sleep), but the job on the runner keeps going. The
client then polls `lane remote-result` (5 s backoff, growing to 30 s) as
long as the runner reports the ticket `queued` or `running`, and uses the
result when it lands; it does not rerun the work locally. "Alive" means
the `remote-exec` process that will publish `result.json` is alive: it
records itself in the ticket's `publisher.json` (pid and start time)
as soon as the ticket dir exists, and `queued` vs `running` is only a
label. The client gives up (and falls back to local) as soon as the
runner reports `gone` (no such ticket, a dead publisher, or a ticket from
a runner version that writes no `publisher.json`), or after `remoteResultWaitMs` in the
client's global config (default 3 hours); on that expiry it first sends a
bounded best-effort `remote-cancel`, so the runner's copy does not keep running
beside the local rerun, then fetches the result once more: a result that landed
during the cancel is used as the run's outcome (only a valid one: after an
unconfirmed cancel, a late record from another generation or an incomplete one keeps
the ticket failed as below). Otherwise the runner must have
CONFIRMED the cancel (`cancelConfirmed: true` in its reply; an older runner that
prints no reply is unconfirmed) before the ticket falls back to local. If it did
not, the remote job may still be running, so the ticket ends as a failure (exit
`1`) naming the runner and saying it was not re-run, never a second execution. A runner too old to report a
state gets the previous behaviour: three back-to-back fetches, then local.
A cancel during the wait still sends `remote-cancel` and exits `130`, as does one during the expiry cancel or the late fetch.
Stale never-started ticket directories on the runner are not garbage
collected. `remote-exec` ignores SIGHUP, so a dropped ssh
session does not stop it. If `remote-exec` is killed some other way, the
ticket reads `gone` and the client reruns locally.

For a remote run, the history row's `waitedMs` is the time before the command
started, never the run and never the time the result took to reach the client
(poll backoff, an ssh-drop recovery). The runner reports its own pre-start wait
as `queuedMs` in the result (a duration on its clock, so host clock skew cannot
matter) and the client adds the local part it measured itself (enqueue until the
snapshot was handed to the runner); `startedAt` is `createdAt + waitedMs`. A
result from a runner that predates `queuedMs` falls back to receipt time minus
enqueue minus `runMs`, which also counts the delivery delay as wait. The runner's
`queuedMs` starts when its `remote-exec` starts and ends when the command starts,
so a protocol-2 run's deps and setup time counts in `runMs` (as it always has),
not in the wait. Known underestimate: `remote-exec` sends the client no early
signal, so the ssh connect and the runner process's startup (seconds) are counted
as neither wait nor run. The history row also records the runner-measured `runMs`,
which `lane suggest` uses for a run's duration instead of `endedAt - startedAt`
(`endedAt` is when the result reached the client).

## Scheduling

One atomic transaction, under a short-held global mutex: a queued ticket
starts only when **all** of:
- it is the head of the global FIFO, or the head is blocked in one of the ways
  the **Fairness and backfill** section below allows a bounded skip past,
- a queued ticket whose supervisor has already died is dequeued first, so a
  crashed supervisor can never wedge every other ticket behind it forever,
- no `RUNNING` **or `ORPHANED`** lease conflicts with its key — an ORPHANED
  lease still represents real, possibly-running work, so it blocks exactly
  like a RUNNING one (it just can't be auto-reaped; see ORPHANED handling),
- running weight (RUNNING + ORPHANED) + its weight fits the explicit or
  automatically detected capacity,
- CPU reservations plus measured external load fit the configured CPU budget,
- memory reservations and estimated growth leave the configured memory reserve,
- the load gate is open, **or `admissionLoadGate` is `false` (the default)**,
- macOS memory pressure is not `critical`,
- the broker is not paused.

**Fairness and backfill.** The queue is FIFO, and a head that cannot start may
be overtaken only in three bounded ways (plus express admission, below), each with its own allowance and each
ending in strict FIFO for that head once spent:

- *Conflict* (`conflictSkipLimit`, default 3): a head blocked by a lane-key
  conflict is skipped for the first non-conflicting ticket. Once the allowance
  is used, backfill is refused for `headBlockGraceMs` (default 10 minutes) and
  then resumes, so a multi-hour lease cannot stall everyone behind it. Except
  (`conflictSafeBackfill`, default `true`; BRAIN-355) a ticket that cannot delay
  the head still starts during that refusal: it conflicts with the head in
  neither direction (`*` included) and fits weight capacity, projected CPU and
  memory together with the head's own claim reserved. It is not counted as a
  skip and is logged as `lane-broker-head-block event=safe-backfill`. `false`
  restores the plain refusal.
  Before the allowance is used (BRAIN-365), if the first non-conflicting ticket
  is denied `projected-over-budget` (memory fine) it records that denial's
  ambient load and budget in `resource-skip-state.json`, marked
  `behindConflict`; while that record stands, the next ticket chosen behind the
  head is the smallest-CPU-claim one that fits (an elastic ticket at its
  `minCpuCores` floor), with the head's claim and weight reserved, no conflict
  with the head in either direction, and an unreadable record stopping the walk.
  If none fits, the first non-conflicting ticket is evaluated again, refreshing
  the record. Such a start still counts as a skip.
- *Capacity* (same `conflictSkipLimit`, counted separately): a head that does
  not fit the weight capacity is skipped for a ticket that does. No time-based
  resume: refusal is self-terminating because running work drains.
- *Resource* (`resourceSkipLimit`, default 3; BRAIN-346, memory BRAIN-772): a head
  denied by `projected-over-budget` CPU or by memory (`memory-headroom` or
  `memory-reservations`, alone or jointly with the projection; not cooldown, a
  closed CPU gate, sample-unavailable, load gate or shadow mode) may be overtaken
  by up to `resourceSkipLimit` tickets. The head's own denial records the
  ambient load, budget and memory reading it was denied against
  (`resource-skip-state.json`); the backfill candidate is the smallest-CPU-claim
  ticket that fits the remaining headroom, whose memory also fits that latest
  snapshot, that does not conflict, and that would not make the head
  conflicted. The snapshot can be stale: an optimistic pick is denied by its own
  fresh admission and spends no allowance, a pessimistic one waits for the
  head's next poll. It still goes through the normal, unchanged admission. The head
  keeps being evaluated every poll and starts the moment it fits. When the
  allowance is used the head is **reserved**: nothing but the head is admitted,
  and that also stops *capacity* backfill past the same head. The reservation is
  not absolute: a floor-slot push gate can still start past a reserved head.
  Conflict-path backfill is unaffected. The head's count and reservation survive
  any other denial of the same head (closed CPU gate, unavailable sample); such a
  denial only pauses backfill until the head is next denied by the projection or
  memory.
  They are dropped only when the head starts, leaves the front of the queue, or
  the limit is 0 (behind the priority scheduler fence, see "Priority (ordered
  selection)" below, the front moves for reasons unrelated to the owner, so they
  are dropped only when the ticket starts or leaves the queue, or the limit is 0). A backfill whose count cannot be written to disk is
  refused, never uncounted. `resourceSkipLimit: 0` restores strict FIFO for
  resource denials.

  *Futile heads* (BRAIN-418). A head that would still be denied with every lane
  lease drained (external load or memory alone rule it out, judged by the same
  predicates with the held leases' observed CPU and RSS handed back) holds no
  reservation and spends no allowance: backfill past it stays open, uncounted,
  while its latest verdict is fresh, and each futile verdict resets its count.
  With leases held that verdict is a *projection*, and on macOS (vm_stat
  available memory, RSS that under-counts what a lane tree frees) it can be
  wrong for hours. **An aged head is judged memory-futile only on a drained broker**
  (BRAIN-805): once a head has waited the starvation horizon (3 x
  `priorityAgeMaxMs`, default 60 min, the same bound as "Priority" below), a
  memory denial while lanes are held is recorded as an ordinary resource denial, so it
  earns its reservation after `resourceSkipLimit` overtakes and the host drains
  for it. With nothing held the verdict is a direct observation: if the head
  still does not fit, it is futile again and backfill reopens until its next
  ordinary denial, so a head that cannot fit this host costs throughput in
  reserve-drain-retry cycles but cannot keep the runner from ever draining.
  This bounds ordinary backfill only; the floor-slot and queue-bypass
  exceptions above still apply, and it is not a start deadline. Moving a lane
  that fits nowhere on this host is the submitter's rebalance, not this rule.
  Seen on zirkbot 2026-11-03: a 6 GiB train lane was memory-futile on every poll
  for 399 minutes while smaller lanes backfilled one after another.
  A CPU verdict stays exact with lanes held, because every held lease's CPU must be
  observed before futility is judged, so an aged head that external CPU alone rules
  out is still futile (BRAIN-1266): on 2026-11-22 a 6-core head kept its reservation
  for about 6 hours with only a 0.5-core lane held and blocked everything behind it.

**Express admission** (BRAIN-551). A ticket expected to run under `expressMaxMs`
(default 30000) starts past a waiting head as soon as it fits *now*, so a
10-second check does not queue behind a 30-minute job. Expected run time is the
median (p50) of this machine's local history for the ticket's exact command
(`cmdFingerprint`), else for its `(repo, lane)`, with at least 3 runs; no
history means not express. The ticket still has to pass everything else:
its own conflicts and key serialization (`maxConcurrent`), weight capacity, the
CPU gate, projection and cooldown, and memory (queue bypass, below, lifts the CPU denials). An express start is not counted against any skip
allowance above, and a sim never uses it behind a test head. Two bounds keep the
head from starving:

- at most `expressPerMinute` (default 6) express starts per minute per host
  (`express-admissions.json`);
- once the head has waited `expressHeadMaxWaitMs` (default 15 minutes), an
  express ticket starts only if it provably cannot delay the head: BRAIN-355's
  test, with the head's claim reserved for CPU and memory. A futile head (BRAIN-418,
  below: external load alone rules it out) is not protected, since nothing the
  lanes do could start it; reserving its claim would only idle the host
  (BRAIN-578).

Each express start is logged in `admission-decisions.log` as
`lane-broker-express event=express-admit`, and `lane status` marks queued
express tickets `[express]` (JSON: `express: true`). The estimates are cached in
`express-estimates.json` for 5 minutes. `expressMaxMs: 0` turns it off.

**Queue bypass** (BRAIN-756). A ticket predicted to run under `queueBypassMaxMs` (default 60000) starts
without waiting on the CPU gate, the CPU projection or the admission cooldown, so a 10-second check does not sit
behind a closed gate for minutes. `queueBypassCap` (default 0 = off; set it per machine, runners stay off until their
history supports it) bounds how many such leases are held at once.

- **Prediction**: from this machine's local history, the median of the last 20 successful runs of the ticket's exact
  command (`cmdFingerprint`) when it has at least 3, else of its command family (its first 3 words, without env
  assignments, flags, paths or files, so `pnpm test src/a.test.js` and `pnpm test` share one; leading `env ...` and
  `sh|bash|zsh|dash -c|-lc '...'` wrappers are looked through, and a command with shell syntax (`&&`, `||`, `;`, `|`,
  `>`, `<`, `$(`, backtick), a bare wrapper or a shell on a script has no family, only its exact command), under
  `queueBypassMaxMs`, and at most 3 of the last 20 runs that started (any outcome: failed, cancelled and signalled
  count) over `queueBypassMaxMs`. The lane median is never used; no history means no bypass. The table is cached in
  `express-estimates.json` for 5 minutes.
- **What it lifts**: only a `cpu-gate-closed`, `cooldown` or `projected-over-budget` denial. It still needs the ticket's
  own conflicts and `maxConcurrent` to clear, weight capacity, memory, the load gate, no pause, and no exclusive ticket
  ahead; train, release and sim lanes never bypass. An unavailable CPU sample never lifts.
- **Cap**: the leases are counted from the held leases (`queueBypass` on the lease). A bypass is refused while
  `queueBypassCap` are inside their first `queueBypassMaxMs`, or while `queueBypassCap` have outlived it, so a burst of
  mispredictions cannot keep stacking after its slots free: at most `2 x queueBypassCap - 1` are held. Every bypass lease
  is charged to the CPU projection and memory like any other, from admission, and nothing is killed or flipped when
  one outlives the window; repeat offenders lose eligibility through the over-60 s count.
- **Fairness**: a bypass yields to a waiting real push gate that would take the floor slot, and, once the head has waited
  `expressHeadMaxWaitMs` (and is not futile), is refused when the head would start with the held bypass leases drained
  (the host's busy cores less what those leases use under the gate's own open/close threshold, and the CPU projection
  without them). External load that keeps the gate shut, or a head that does not fit even then, does not refuse.
  Bypass leases do not start the admission cooldown for ordinary tickets.
- **Bound**: an eligible ticket starts at its next poll while a slot is free and it is not refused above; otherwise it keeps
  its ordinary queue place. A bypass uses no express rate or skip allowance.
- **Why not**: with `queueBypassCap` above 0, a queued ticket that does not start records why it did not take the bypass as
  `bypassRefused` on its queue record, rewritten only when the reason changes (a failed write never delays a start), with
  one `admission-decisions.log` line per change: `lane-broker-bypass-refused candidate=<id> reason=<reason> previous=<reason|none>`.
  Prediction: `no-history`, `median-over-max`, `too-many-strikes`. Trial: `not-active`, `cap-full`, `exclusive`,
  `excluded-lane`, `sim`, `exclusive-ahead`, `conflict`, `capacity`, `elastic-floor`. Admission: `yields-push-gate`,
  `yields-aged-head`, `memory`, `reason-not-lifted`, `load-gate`, `paused`. The last reason is copied onto the lease and the
  history row (`bypassRefused`) unless the ticket started by bypass; a ticket removed before the rule is reached (not in the
  queue, cap-denied sim, push hold, exclusive denial, unreadable head) keeps its last reason.

**Placement.** When every usable runner has a queue and this machine cannot admit the ticket now (typically a ticket
queued ahead), a ticket that is locally eligible and would pass the bypass (the gates it does not lift, the cap and the
prediction above, ignoring queue position and the cooldown) runs locally instead of joining the runner's queue, logged as
`queue-bypass: predicted short, not queuing on <runner>(<n>)`. The probe is optimistic: it does not evaluate the fairness
yields, so a lost slot means an ordinary local queue wait. An idle runner, a rebind and a locally ineligible ticket are unchanged.

A bypass start is logged in `admission-decisions.log` as `current=start:queue-bypass` with `bypass=1`, plus a
`lane-broker-head-block event=queue-bypass` line (expected ms, source, in-window/cap, the lifted reason). The lease and the
terminal history row carry `queueBypass: { expectedMs, source }`, and `lane status` tags a held in-window one `[bypass]`.

**Priority yield past a reserved head** (BRAIN-630). A ticket whose admitted tier is strictly higher than a
head's with a *resource* reservation (not the capacity-blocked kind) may start past it when it fits now on its own
(the normal admission checks) and the weight-capacity half of BRAIN-355's proof holds. It is decided before express, so
an express-sized gate past a protected head yields instead of being denied against the head's claim. The head keeps its
reservation and place, and a yield is not a skip against it. Starvation bound: the first `resourceSkipLimit` yields per head
(`yields` in `resource-skip-state.json`) do not reserve the head's CPU claim, since a head that cannot fit until leases
drain would otherwise exclude every push gate however far it aged; each later yield must also fit with the head's claim
reserved, as a protected express start does, so a stream of gates cannot keep the head from starting. Starts also share the
`expressPerMinute` window. Same-tier and lower-tier tickets still wait behind the head.

**Bounded idle exemption** (`resourceIdleOvershootCores`, default 1; `0`
disables): ambient load can make a large lane unsatisfiable even with nothing
running (9 cores of budget, 5.4 busy, a 4-core head projects 9.4). When the
broker is fully idle (no RUNNING **or ORPHANED** lease) and the head's only
denial is `projected-over-budget` with memory admitting, the head starts if it
overshoots the budget by at most that many cores. It needs neither a record nor
a reservation, so a lone head benefits too. The two knobs are independent:
`resourceSkipLimit: 0` turns backfill and the reservation off but does **not**
disable the exemption; only `resourceIdleOvershootCores: 0` does. The check and the lease write share
one lock transaction, so two supervisors never both exempt. macOS memory
pressure `warn` or unknown does not block it, only `critical` does (as for every
start). It is logged as `current=start:resource-idle-exempt`.

**Floor slot (BRAIN-727, push gates only since BRAIN-740).** While load outside
the broker keeps a push gate from starting, it may take the floor slot: one
local stamped push gate (a ticket submitted under a real `git push`,
BRAIN-731; a hand-run `lane run --lane prepush` is not one) (not `remote: true`, not
forced `--local`; never `sim` or exclusive). The head may take it as well as a
ticket behind a blocked head: the earliest such ticket in selection order whose
lane load (held leases charged as usual, plus the ticket itself) is within
`floorOvershootCores` (default 6; `0` disables the floor slot) of the budget and
whose memory admits. External load, CPU outside any lease, does not count
against the floor (BRAIN-627): 9-11 cores of agent and app load alone filled the
budget and starved pushes for hours, while the floor exists for exactly that case.
Ordinary lanes and hand-run tests never use it. A head waiting on a conflict
does not disable it, and the floor start spends none of the head's conflict skip allowance. A closed CPU gate is judged by the projection
alone; a push held by BRAIN-731 is never chosen. At most one floor lease exists
at a time (`floor: true` on the lease; an orphaned one counts). It spends no
skip, express or yield allowance, and is logged `floor=1` with
`current=start:floor-slot` (the event also logs `laneOvershoot`, the lane-only
overshoot that authorised it). This is what keeps a push gate moving when the
Mac's own use leaves lanes no room.

### Elastic CPU claims (`minCpuCores`, BRAIN-360)

A lane may declare `"minCpuCores": <n>` (a positive number, at most its
`cpuCores`, or its `weight` when `cpuCores` is unset; both `cpuCores` and
`minCpuCores` are capped at 1024; a config that violates this is refused by
name, including through an `undeclaredLanes` template). Without it, nothing below applies and every
decision is byte-for-byte what it was.

If the lane's full `cpuCores` does not fit but the CPU projection
(`projected-over-budget`, memory fine) is the ONLY thing denying it, admission
re-runs the complete predicate at each smaller INTEGER claim: from the largest
integer below `cpuCores` that also fits the CPU headroom the full-claim
evaluation measured, down to `ceil(minCpuCores)` (a fractional floor rounds up;
a grant is never fractional and never below the floor), over the same held leases, sample, gate and cooldown, and
admits at the first that passes. Nothing else is ever relaxed: a memory,
conflict, weight-capacity, load-gate, closed-CPU-gate, cooldown, pause or
unavailable-sample denial waits exactly as before, memory is always reserved at
the full declared `memoryBytes`, and `weight` always counts in full (a partial
grant frees no capacity slots; the conservative choice, since `weight` is the
exclusivity unit and not a CPU measure). If even `minCpuCores` does not fit, the
lane waits with the same `projected-over-budget` denial (and the existing
backfill, reservation and idle-exemption behaviour, which judge the full
claim). Active `schedulerMode` only; shadow never denies, so it never relaxes.

An elastic grant never exceeds this host's CPU budget (BRAIN-362). In active mode the
claim an elastic ticket is evaluated and charged at is capped at `floor(budget)`
(`capElasticClaim`), so every admission path that admits
the full claim (a cold sample, the idle exemption, a plain fit) grants at most that,
and the lease, history and the child's `LANE_BROKER_CPU_CORES` report it. The
lease keeps the declared `cpuCores` beside the grant. Because grants are whole
cores, `lane run` also refuses at once (exit 64, the usual budget message) an
elastic lane whose smallest grant, `ceil(minCpuCores)`, exceeds `floor(budget)`
(e.g. a floor of 3.2 on a 3.4-core budget), since it could never start. A
non-elastic claim over the budget is refused as before, never capped; a
non-elastic fractional claim is charged as-is and is unaffected. A budget that
shrinks after `lane run` accepted the ticket, below its floor or to under one
core, never caps the claim below `ceil(minCpuCores)` (or to zero): the ticket is
denied `elastic-below-floor` before any exemption (cold sample, idle overshoot)
could admit its full claim, and keeps waiting in case the budget grows back. As the
queue head it is recorded futile (BRAIN-418), so it holds no reservation and smaller
tickets backfill past it. The queue record keeps the declared claim; the cap is
applied where the scheduler and `lane status` read it, against the budget at that
moment, so a budget that grows back raises the grant too.

The lease records `grantedCpuCores` and keeps `resources.cpuCores` as the
declaration. Everything that charges a lease's CPU uses the grant: the CPU
projection (including settled demand, BRAIN-354), safe-backfill head
reservations (BRAIN-355), `lane status`, and `history.jsonl`
(`grantedCpuCores`, additive beside `resources`) and on the result
(`result.json`). The lease, status entry and `result.json` carry the grant only for lanes that declare
`minCpuCores`; since BRAIN-425 every history row records `grantedCpuCores` (the declaration for a non-elastic lane). The child gets the grant in
`LANE_BROKER_CPU_CORES`, so a test runner sizing its workers from it uses what
it was actually given. `lane status` marks a short grant on its RUNNING line
(`cpu=2/4 (elastic)`), and the admission log line gains `declaredCpu=` and an
`elastic-grant` event only when a grant was reduced.

Queue fairness: an elastic head is granted a partial claim when it reaches the
head (the point of the feature). Backfill never uses elasticity to get ahead:
resource-backfill selection still requires the candidate's FULL claim to fit
the head's denial headroom, a reserved head refuses every backfill candidate
regardless, and a safe backfill (BRAIN-355) is judged with the blocked head's
full claim already reserved, so a smaller grant cannot delay the head.

Remote: a runner applies the same admission (it is the same code). The submitter
sends `minCpuCores` in the exec header (only for an elastic lane), and the
runner's grant comes back as an additive `grantedCpuCores` on the remote result,
so the submitter's result and history record it too. `remote-probe` advertises
the `elastic-claims/1` capability and reports `reservedCpuCores` (grants, not
declarations). The client's static "never fits" runner check uses the floor only
for a runner that advertises `elastic-claims/1`; any other (older) runner is
judged on the FULL claim, since it would be dispatched the full claim and refuse
it terminally (exit 64) if its budget is smaller. Upgrade runners before relying
on elasticity.

Pull dispatch (BRAIN-1099, queue migration 009): the ticket carries the floor as
`tickets.min_cpu_cores` (only when it is below `cpuCores`). Until the ticket has
waited `lane_dispatch.cluster.elastic_floor_after_s` (default 600, 10 min; set it with
`UPDATE lane_dispatch.cluster SET elastic_floor_after_s = <seconds>`) `ld_claim`
needs its full `cpuCores`; after that it needs `ceil(min_cpu_cores)`, and a runner
whose free CPU is between the two claims it at the largest integer that fits
(`tickets.claimed_cpu_cores`, answered as the claim's `cpu_cores`). The agent passes
that grant to `lane remote-exec --claim-cpu-cores <k>`, which runs the ticket with
`cpuCores` k and the floor kept below it; the runner's own admission then decides the
final grant (it may shrink further, never below the floor), which is what the child
sees as `LANE_BROKER_CPU_CORES`. A full fit keeps the declared claim.

**Aged-head reservation on pull (BRAIN-1099).** `ld_claim` takes two optional
arguments, the CPU and memory this runner could offer once its own claims end
(its free figures plus what those claims hold, CPU capped at `cpuBudgetCores`;
outside load stays counted). An agent sends them only when `ld_register` answers
`head_reserve: true`, so a new agent keeps claiming from a queue still at schema 8.
The head is the top ticket this runner could ever fit (same eligibility and order
as the claim; a static test pins the two queries together). When it has waited
`age_horizon_s` (60 min), does not fit now, and the runner holds at least one
claim of its own, the answer is `{status: 'none', reserved_for: <id>}`: nothing
smaller is backfilled past it, and the freed cores go to the head. A head too big
for a runner on CPU or memory is passed over there, so a large head never wedges a
small runner and the next aged ticket that runner could fit is reserved instead. A
runner with nothing of its own running never holds (the head is futile there, as
BRAIN-418 judges a head on a drained host), so no runner is idled indefinitely. An
agent at 0.105 or older sends no capacity and never holds back.

**Weight-aware claims and requeue (BRAIN-1106, queue migration 010).** The capacity an
agent sends gains the broker's free weight and its per-ticket weight limit
(`max(1, min(maxLaneWeight, floor(capacity / 2)))`), sent only when `ld_register` answers
`claim_weight: true`. Free weight is the broker capacity less held leases, its queued
tickets and every execution whose lane has neither a lease nor a queue record yet
(fetching, or preparing the snapshot, git and deps), each charged at the limit. `ld_claim`
offers only a ticket whose `header.weight` (absent or not a number counts 0, capped at the
limit) fits, so a claim is made only for work the broker can start now. The aged head must fit
the weight now as well as cores and memory, or the answer is `reserved_for`; its age is the
credited age (a ticket with `ages = false` never reserves) and it is picked in claim order,
so a fresh priority-9 ticket outranks an aged low one. An agent on a queue below 010 claims
without weights; `claimOnce` flags that as `fallback: true` and logs it once. A ticket whose
local supervisor died before the broker admitted it (`supervisor-died-while-queued`,
`neverStarted`) is requeued by `ld_finish` at most 3 times, with the release backoff and a
cleared token, so a late call of the old attempt is fenced; after that it finishes
`unfinished` with `requeuesExhausted: true`.

### Right-sized CPU requests (`rightSizeFromHistory`, BRAIN-550)

A lane's declared `cpuCores` is usually a ceiling, not what it uses (24 h of runs: the median run used about 68% of its
reserved cores), and a runner refuses work while the reservations, not the busy cores, fill its budget. So once a
(repo, lane) has **5 finished runs with `observedCpu`** in the last 14 days (most recent 50; a run counts once it has 3 heartbeat samples, so
short ad-hoc runs count), `lane run` requests

    target = ceil(p90 of per-run mean cores x 1.2), clamped to [minCpuCores or 1, declared cpuCores]

instead of the declaration. The request is what admission charges, what the lease and the history row record as
`grantedCpuCores`, what a remote runner is asked to reserve, and what the child sees in `LANE_BROKER_CPU_CORES`. Elastic grants
still apply below it, down to `minCpuCores`. A run granted less than it requested counts at its requested-equivalent
(`mean / granted x requested`), so a throttled run cannot talk the lane down further. With fewer than 5 samples nothing changes.

Never right-sized: an explicit `--cpu`, an `exclusive` lane, a lane with `rightSize: false`, and every lane when the global
`rightSizeFromHistory` is `false` (default `true`). Memory and weight are untouched. Because the request follows the grant, a
lane whose workers size from `LANE_BROKER_CPU_CORES` can only drift down while its p90 mean stays under the request divided by 1.2;
set `rightSize: false` (or `--cpu`) on a lane that must keep its declared width.

`lane status` shows `cpu <declared>→<granted> (right-sized)` on a running lease; `--json` carries `declaredCpuCores`,
`grantedCpuCores` and `rightSized`. The history row records `requestedCpuCores` (what admission was asked for) and, only
when it differs from the declaration, `declaredCpuCores`. `lane suggest` reads `resources.cpuCores`, which is now the right-sized
request, so its `declared=` column shows that request once a lane is right-sized.

### Unapproved CPU cap (`maxUnapprovedCpuCores`, BRAIN-552)

A request is **approved** at its declared `cpuCores` only when that lane is explicitly declared under `lanes` in the repo's
**committed** `.lane-broker.json` (`git show HEAD:.lane-broker.json` from the checkout root). Everything else is capped, client side, to
`max(committed cpuCores for that lane, maxUnapprovedCpuCores)`: an undeclared or ad-hoc lane (an `undeclaredLanes.as` template's size is not
approval for an ad-hoc name), `--cpu` above the committed declaration, a working-tree config that raises a lane above HEAD, and any run with no git
or no committed file. `maxUnapprovedCpuCores` is a global config key (positive number, default 4). The cap applies to `cpuCores`, and to
`minCpuCores` when it would exceed the capped claim, before right-sizing. Each cap writes one stderr line, for example
`lane run: cpu 9 -> 4 (lane "zirk812": lane "zirk812" is not declared in the committed .lane-broker.json; maxUnapprovedCpuCores 4)`.

An exclusive run is not capped (it claims the whole budget by design). A runner never re-caps: the cores in a `lane remote-exec` header were
already capped by the submitting client, and the runner's snapshot has no git.

### `history.jsonl` record schema (BRAIN-425)

One JSON object per line, appended when a run reaches a terminal outcome. Every field except the identity and timing ones is
additive: readers must ignore unknown keys and tolerate absent ones.

| Field | Meaning |
|---|---|
| `id`, `key`, `repo`, `lane`, `configLane`, `weight`, `resources`, `command`, `headTree` | identity and the declaration (`configLane` only for an ad-hoc lane inheriting a template) |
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

### Observed CPU, the OVERRUN flag and `lane suggest` (BRAIN-361)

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
  lanes after the groups. Lane memory is retuned by hand in config; this is the report.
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
`reconciled`, `reason`, and `ranOn` once the command started, see "Where a lane ran") verbatim as one JSON object line on stdout with `--json`, or one summary line without. It only
reads state and takes no lock, and creates nothing (the pull-ledger lookup does not fsync or create directories). Because the supervisor writes the result before it removes the lease, and admission moves a ticket between queue, pending and lease, a single pass can see neither: the lookup re-reads result then live state up to 3 passes, 5 ms apart, before answering `83`. Callers detect support through the `result/1` capability (`lane capabilities --json`). Exit `0` found (the job's own exit is in the record, not the exit code), `82` known but not
finished (same notion of "known" as `lane wait`), `83` unknown id (confirmed absent from the result, lease, attempt, pending, queue and pull ledger), `84` state unreadable (a result file or live record that is malformed or cannot be read, named on stderr; never reported as 83), `2` a malformed id or arguments (rejected before any
file is read). Use it instead of reading `results/` directly.

**Checking an inherited lease (`lane lease-check <id>`, BRAIN-553).** A non-empty
`LANE_BROKER_LEASE` proves nothing: anyone can set it, and a hook that runs its suite
directly whenever it is set lets a made-up value skip the queue. `lane lease-check
"$LANE_BROKER_LEASE"` exits `0`, printing nothing, only when the id names a live lease
on this host: a lease record exists, it was written this boot, it is `RUNNING`, and its
supervisor is the process that took it (start time compared, so a reused pid does not
count). Anything else (no record, `ORPHANED`, a dead supervisor, an earlier boot, an
empty or non-ticket-id argument, a missing or extra argument) exits `1` with one line
on stderr: `lane lease-check: <id> is not a live lease on this host (<reason>)`. A job
on a remote runner needs no special case: `remote-exec` scrubs the submitter's lease
and admits the job through the runner's own broker, so the job's `LANE_BROKER_LEASE`
is the runner-local ticket (`remoteLaneId`), leased in the runner's state dir. A nested
reentrant `lane run` passes the outer lease id through, which checks as live. A hook
feature-detects the command with `lease-check/1` in `lane capabilities --json`.

### A higher tier is admitted past lower-tier leases (BRAIN-627)

Tiers set the kernel priority (`priorityNice`, above), so a `high` lane (default
nice 5, a human is waiting on it) runs ahead of `medium`/`low` leases (nice 10).
Admission trusts that: when it judges a candidate, a held lease is charged
`demand * (1 - preemptibleShare)` instead of in full if its recorded nice is
STRICTLY greater than the candidate's, at least `preemptibleNiceMin`, AND its
admitted tier ranks below the candidate's. The same two knobs as the process
discount (BRAIN-428) apply; there is no second share. A lease with no recorded
nice (written by an older broker) is charged in full, and so is any lease of an
equal or higher tier. Memory, weight capacity, conflicts, exclusive lanes, the
cooldown, pause and the load gate are unchanged. `preemptibleNiceMin: 0`
disables it, and `priorityNice: {}` leaves nothing to discount. The admission
log line carries `preemptibleLeaseCores=<n>` when the discount removed anything.
The kernel does the yielding: nothing is reniced or stopped after it starts.

### Priority (foundations, BRAIN-380 slice 1)

Without the scheduler fence (next section) the scheduler is strictly FIFO: tiers
and the priority clock are recorded but reorder nothing, and `lane status` says so
(`priority: inactive (legacy scheduler; run lane migrate-scheduler)`). Each
queued ticket persists `priorityRequested`, `priorityAdmitted` (the requested tier,
unless the per-repo high cap demoted it, see below), `priorityDemoted`, `prioOriginAt` and
`schedVersion: 2`. The resolved tier is exported to the lane child (and to a
reentrant child) as `LANE_BROKER_PRIORITY`; a `remote-exec` ticket ignores the
runner shell's value and is `medium`.

The priority clock is `nowEff = max(wall clock, hwm)`, where `hwm` is a
persisted high-water mark (`priority-hwm.json` in the state root) advanced under
the broker lock on every locked evaluation and every enqueue. `lane run` takes
the lock briefly to stamp `prioOriginAt = nowEff`, so a wall-clock step backwards
freezes a ticket's age instead of reversing it, and a ticket created during the
rollback starts at zero age. `createdAt` and every deadline derived from it stay
on the wall clock. `lane status` reads the mark and never writes it, and shows
each queued ticket's tier plus its effective rank once it has aged a step.

Global config (all optional): `priorityAgingMs` (integer in `[60000, 3600000]`,
default `600000`: one tier of age per period), `priorityAgeMaxMs` (integer in
`[priorityAgingMs, 86400000]`, default `2 x priorityAgingMs`),
`priorityWeights` `{tier, age, fairshare}` (`tier` and `age` in `[0.01, 100]`,
`age >= tier`, `fairshare` exactly `0`; defaults `2/2/0`) and
`maxQueuedHighPerRepo` (non-negative integer, default `1`; `0` demotes every high).
`src/priority.js` holds the pure score (`min(ceiling, W_tier*tierFactor +
W_age*ageFactor)`, where the ceiling is `W_tier` for a high and `0.99 * W_tier` for a
non-high until it has waited 3 x `priorityAgeMaxMs`, the starvation horizon, default 60 min,
so a fresh high strictly outranks an aged medium/low until then; this is score order only,
since reservation promotion, backfill, unreadable-record barriers and the sim-after-test rule
can still start a non-high first) and `orderQueue`; see "Priority (ordered selection)" for where they are live.

### Priority (ordered selection, BRAIN-380 slice 2)

Everything here runs only while a **valid** `sched-v2.json` (`{"version": 2,
"migratedAt": <ms>}`) is in the state root. Without one the scheduler is the
legacy FIFO over the three singleton skip files, unchanged. An unreadable,
malformed or wrong-version fence or `fairness-v2.json` also runs legacy mode and
logs `lane-broker-head-block event=scheduler-fence-invalid reason=...` (once per
process). `lane migrate-scheduler` (below) writes the fence.

- **One ordered view.** Each locked evaluation orders the queue once, with
  `nowEff = max(wall clock, hwm)`: `(score desc, seq asc)` within each run of
  readable records, never across an unreadable record. The active reservation
  owner, if any, is then moved to index 0 (never across an unreadable record,
  which suspends its reservation for that evaluation, nor while the owner is
  class-ineligible: `effectiveView` takes an `eligible(ticket)` filter that defaults
  to allow-all because BRAIN-379 allocation is shadow-only, and is to be wired to
  its enforcement when that goes live). Every selector (conflict,
  capacity and resource walks, BRAIN-365's conflict backfill, BRAIN-355's safe
  backfill) and the allocation shadow snapshot receive that one array, so
  "head" means index 0 of it. "Smallest fitting claim" ties go to the earlier
  ordered-view position. `lane status` runs the same pipeline read-only, shows
  `priority: active`, positions from that array and the promoted owner.
- **Per-ticket fairness.** `fairness-v2.json` maps ticket id to one record per
  blocking reason (`conflict`, `capacity`, `resource`), each
  `{reason, skipsCharged, ...}`: conflict adds `blockedSince`, `graceStartedAt`
  and `loggedPhase`; capacity adds `loggedPhase`; resource adds `reserved`,
  `reservationSeq`, `inScope`, `behindConflict`, `deniedAt`, `budget` and
  `externalBusy`. The skip budget applies to the current head using its own
  counter. A displaced ticket's counter pauses and its conflict grace keeps
  running from its own `graceStartedAt`. A record is deleted only when the ticket
  departs (starts, is cancelled, expires or is reaped; removal is noticed on the
  next evaluation, except while an unreadable queue record hides which ids
  left). The singleton files are never read or written behind the fence.
- **One active reservation.** A reservation record carries `reservationSeq`,
  drawn from the monotonic queue counter when the resource allowance is used
  up, never a timestamp. The lowest `reservationSeq` whose owner is queued and
  not behind an unreadable record is active and promoted; the others are
  dormant (kept with their counters, reserving nothing). A higher-priority
  arrival does not take it over. It is released when the owner starts or leaves
  the queue, or `resourceSkipLimit` is 0.
- **Backfill.** BRAIN-355 safe backfill stays poll-driven: whichever ticket
  polls and proves it cannot delay the effective head may start, an exception to
  priority order that makes no promise about other queued tickets.

### Migrating to the priority scheduler (BRAIN-380 slice 3)

Priority ordering stays off until `lane migrate-scheduler` writes the fence. The cutover is explicit, drained and
fail-closed, and it is **per broker**: it migrates the state root of the machine it runs on (`$LANE_BROKER_STATE`), so
the Mac and each runner are migrated separately, each in its own drained window. Upgrade the Mac and both runners
together, and migrate each (a mixed-version fleet is "no worse than today", see Scheduling).

Run **`lane migrate-scheduler --when-idle [--timeout <duration>]`** (default timeout 6h). It drains the broker, then
pauses, migrates and resumes in one step, and leaves nothing half-done on any outcome:

1. It writes a `draining` marker (atomically, under the lock). From then on every NEW intake refuses with exit 75 and
   "scheduler migration pending (draining)": `lane run` ticket creation, remote dispatch, attempt creation, `enqueue`
   and `remote-exec` on a runner. Tickets already in the queue and leases already running are NOT affected: the broker
   keeps admitting and finishing them, which is the point. A ticket created a moment before the marker but not yet
   queued is refused at its `enqueue` with the same exit 75 (retry it). `lane remote-probe` reports the runner as
   `draining` (and `paused`, for older submitters), so a submitter skips it the way it skips a paused runner, and
   `lane status` shows "draining for scheduler migration (pid N, since T)".
2. It polls every 5 seconds until the broker is quiescent (the same checks as the migration, below, minus "paused"),
   printing a line each time the counts change: `draining: queued 2, running 1, attempts 0, lane processes 4`.
3. At quiescence, in one hold of the lock, it pauses the broker, runs the migration unchanged (marker, checks,
   `fairness-v2.json`, the queue fence, the scheduler fence), resumes, and removes the `draining` marker, so nothing can
   slip in between. If the broker was already paused when it started, it stays paused at the end. A check that fails
   only because something became busy again (a stray `lane status` is a lane process) sends it back to waiting.
4. It exits 1, with the `draining` marker removed and the pause state exactly as it found it, on the timeout and on any
   refusal that cannot clear by waiting (an unreadable record, an unreadable process table, another migrator). Ctrl-C
   and SIGTERM do the same (exit 130 / 143). Already migrated: it exits 0 at once.

A broker that is paused while queued tickets exist never drains (a paused broker starts nothing); the command says so
and waits out its timeout. `lane resume` first, or let it drain unpaused.

**A SIGKILLed `--when-idle` leaves its `draining` marker behind.** The marker holds `{pid, startTime, startedAt}` (a drain
that cannot read its own start time refuses to start, so no marker can outlive a reused pid), so it is recognised as
stale (pid dead, or reused by a process with another start time) and then it refuses nothing. When the drain paused the
broker it also records `pausedByDrain: true` first and writes its own reason ("paused for scheduler migration (lane
migrate-scheduler --when-idle, pid N)") into PAUSE. Whoever clears a stale marker (the next `lane run`, under the
lock; a re-run of `--when-idle`, before or after the fence) resumes the broker only if the marker says the drain paused
it AND PAUSE still holds that exact reason: a pause an operator set is never lifted. `lane status` reports a stale marker.
(A kill in the sub-second migration window leaves the existing "crashed migrator" `migrating` marker too, below; intake
stays refused until a re-run finishes the job.)

**An unreadable or malformed `draining` file fails closed.** If the marker cannot be read or parsed it cannot be judged:
new intake refuses, the probe reports `draining`, `lane status` says so, no `lane` command deletes it, and
`--when-idle` will not start over it. If no `lane migrate-scheduler --when-idle` is running, remove it by hand
(`rm "$LANE_BROKER_STATE/draining"`, default `~/.cache/lane-broker/draining`).

**The manual path** is the same sequence, and its order matters: `lane pause` stops the broker admitting anything,
including tickets that are already queued, so a paused broker never empties its queue. Wait for idle FIRST, with the
broker unpaused (`lane status`: nothing queued, nothing running; a lease left by a crashed run counts until an
admission poll reaps it), and only then, with nothing new able to arrive, run it back to back:

1. `lane pause`, then at once `lane migrate-scheduler --dry-run` (reports every precondition as `ok:` or `refused:`,
   changes nothing). If anything slipped in, `lane resume` and wait again.
2. `lane migrate-scheduler`.
3. `lane resume`. The broker stays paused after a manual migrate, on purpose.

Without `--when-idle`, intake is not stopped while you wait, so under steady load the window may never come: use
`--when-idle`.

Under one hold of the broker lock the command writes a `migrating` marker, then checks (all of them, fail-closed):

- the broker is paused;
- the queue is empty;
- no lease is `RUNNING` or `ORPHANED`;
- no attempt record is left in `attempts/` (a supervisor still probing or dispatching a remote attempt is invisible
  to the queue);
- no live process runs lane-broker's `bin/lane.js`, `src/supervisor.js` or `src/remote-pipeline.js`, whatever its
  version. Every argv token of every process is examined (so `node --require x.js /old/bin/lane.js` is caught) and
  symlinks are resolved; a process that merely mentions one of those paths, an editor for instance, blocks it too.
  The check reads the machine's process table, so a lane process serving a different state root blocks it too.
  The migrator and its ancestors are excluded. It is a snapshot, taken once, so it is defence in depth: the queue
  fence below is what stops an old process that starts after it.

Lease, attempt and queue records are read strictly: an unreadable record refuses the migration instead of being
skipped. On any failure the marker is removed, the broker stays paused, and the command exits 1 naming every failed
check with its ids or pids. While the marker exists, `lane run`, remote dispatch, `enqueue`, attempt creation and
`remote-exec` on a runner all refuse with exit 75 and "scheduler migration in progress" (the `draining` marker refuses
the same entry points, with "scheduler migration pending (draining)").

If everything holds, it writes `fairness-v2.json` (`{"version": 2, "tickets": {}}`, all there is at a drained
point), then fences the queue (below), then writes `sched-v2.json` (the commit point), each fsynced along with its
directory, then renames the legacy
`conflict-skip-state.json`, `capacity-skip-state.json` and `resource-skip-state.json` to `*.migrated-<timestamp>`
and removes the marker. Re-running is safe: `fairness-v2.json` without a fence redoes the cutover, and a valid fence
prints "already migrated" and exits 0. A marker left by a crashed migrator is taken over by the next run.

**The queue fence.** Old code ignores `migrating` and the scheduler fence, so the migration also makes old code fail by
itself. It renames the (empty) `queue/` directory to `queue.legacy-<timestamp>/` and creates a regular FILE named
`queue` holding "lane-broker scheduler migrated to v2; upgrade lane-broker". New code keeps its queue in `queue-v2/`
(every queue read and write goes through `paths().queue`; `seq` stays shared). An old `lane run` then fails at its
first `mkdir queue`, and an old supervisor that was already past it fails at its first queue write (ENOTDIR). Old
`tryStart` starts only a ticket it finds in the queue, so no old process can be admitted. If a valid fence is found
together with a non-empty legacy `queue/` directory (a crash or manual tampering), new code refuses admission with an
error naming the directory rather than guessing.

A migrator that dies after the fence leaves its `migrating` marker behind. Re-running `lane migrate-scheduler` sees the
valid fence, removes the marker (fsyncing the directory) and reports "already migrated (recovered)".

Behind the fence, a queue record without `schedVersion` (only an escaped pre-migration process can write one) is
moved to `queue-quarantine/`, logged as `lane-broker-head-block event=legacy-record-after-fence`, and never
selected. Its supervisor finds its queue file gone and exits as cancelled. If the quarantine rename itself fails, the
record is still never selectable: it reads as an unreadable-record barrier for that evaluation and the failure is
logged as `action=quarantine-failed`. A valid fence over a missing or malformed `fairness-v2.json` (every field a
selector reads is type-checked) runs the legacy scheduler and logs `scheduler-fence-invalid`. Turning resource
backfill off (`resourceSkipLimit` 0, or shadow mode) releases every reservation latch; turning it back on makes a
ticket earn one again.

### The high cap, the remote hop and the audit (BRAIN-380 slice 4)

**The high cap.** At most `maxQueuedHighPerRepo` (default `1`) tickets of one repo can sit in the queue as `high`.
`enqueue` counts them under the same state-root lock that allocates the sequence number and writes the queue record
(so two racing `lane run`s cannot both see "none queued"), across lanes and worktrees. A queued high whose supervisor
is dead (pid plus start time, a read-only check) does not count; `enqueue` never reaps or otherwise changes other tickets.
A high at or over the cap is admitted as `medium`: the record keeps `priorityRequested: high` and gets
`priorityAdmitted: medium`, `priorityDemoted: true`, and `lane run` prints
`lane run: priority high demoted to medium (repo already has a queued high ticket)` to stderr. A demoted ticket does
not hold the slot. The cap is recorded in legacy mode too, but it only reorders anything behind the scheduler fence.

**Shards share a slot.** `lane run --group <id>` (1-128 characters of `A-Za-z0-9._:/-`, else exit `64`; BRAIN-894) marks a ticket
as one shard of a job. Queued highs of one repo that share a `group` occupy a single slot of the cap, so a high joining
a queued high of its own group stays high, while a different group, or no group, counts as its own slot as before. The
group rides in the remote header and a runner advertising `priority-group/1` applies it; an older runner ignores it and
caps the shard on its own. `lane status` prints `group=<id>` on the queue line.
The lane child sees the admitted tier in `LANE_BROKER_PRIORITY`.

**The cap is per broker.** Remote dispatch happens before the local enqueue, and every runner has its own broker and
its own cap. A repo can therefore hold one queued high on the Mac and one on each runner at the same time. That is
deliberate.

**Remote.** The submitter adds two fields to the `remote-exec` header: `priorityRequested` (the tier before any cap)
and `priorityAccruedMs` (`max(0, nowEff - prioOriginAt)` on the submitter's own priority clock, so it includes any
probing or waiting before dispatch; ssh and snapshot transfer time is not counted). No wall-clock timestamp crosses
the hop, so clock skew between hosts cannot change a ticket's age. The runner validates both (an unknown tier is
`medium`; a wait that is not an integer in `[0, 86400000]` is `0`), applies its own cap in its own `enqueue`, and
sets `prioOriginAt = runnerNowEff - priorityAccruedMs` on its own clock. It never touches `createdAt`, and it never
reads the runner shell's `LANE_BROKER_PRIORITY`. The probe advertises the capability `priority/1` next to
`elastic-claims/1`. A runner without it ignores the fields and its tickets are effectively `medium`; runner
selection does not change. If the remote attempt falls back to local, the local ticket keeps its own original
`prioOriginAt`: the time spent on the attempt counts once, through the local clock, and no remote age is added.

**Audit.** When a ticket is admitted, its lease records `priorityRequested`, `priorityAdmitted`, `priorityDemoted`,
`effectiveRankAtStart` and `scoreAtStart`, and its terminal `history.jsonl` row carries the same fields next to
`waitedMs`. Each `admission-decisions.log` decision line also ends with `headTier=`, `headRank=` and `headScore=`
(the queue head's tier, effective rank and score at that evaluation). Polls by a ticket that is not up are still not
logged. Tier and rank describe what the scheduler saw. They cannot show how much time a tier saved anyone, and
nothing here claims it: compare wait distributions by tier, and do not read a causal effect into them.

### Re-tiering a queued ticket (BRAIN-518)

`lane priority <id> high|medium|low` changes the tier of a ticket that is still waiting in this broker's queue, without
a cancel and resubmit. It rewrites the queue record in place, under the same lock `enqueue` and admission use, and logs
`lane-broker-priority event=retier ticket=<id> repo=<repo> seq=<n> from=<req>/<adm> requested=<t> admitted=<t> demoted=<bool>`
to `admission-decisions.log`. It prints `lane priority: <id> <old> -> <new>` (or `already <tier>; nothing changed` with
exit 0 and no write when the tier would not change).

**What it keeps.** The record is rewritten at the same path, so the sequence number and filename, `prioOriginAt` (the
age it has earned, so an aged low moved to medium keeps that age), `createdAt`, `localSince` and `exclusive` are
untouched. The fairness counters and the reservation records are not touched either: a ticket keeps its earned count
and a held reservation across a re-tier. An exclusive ticket never ages, whatever tier it is moved to.

**The per-repo cap still applies.** The new tier goes through the same check as `lane run --priority`
(`maxQueuedHighPerRepo`, counted under the lock), except that the ticket itself is never counted against the cap. A
re-tier to `high` over the cap is recorded as `priorityRequested: high`, `priorityAdmitted: medium`,
`priorityDemoted: true`, and the command says so. Nothing cascades: moving one high down does not promote a ticket that
was demoted earlier, which has to be re-tiered again. Racing a `lane run --priority high` for the last slot admits exactly one.

**Audit.** A re-tiered record carries `priorityRetiered: true` and `priorityRetieredAt`; the lease and the terminal
`history.jsonl` row copy both. A ticket that was never re-tiered has neither key.

**Refusals.** It acts only on a ticket in the queue of a v2 (fenced) scheduler, and refuses, changing nothing, when the
ticket is running or has finished (result, cancel, expire or withdraw marker), is queued on a runner or owned by a
submitter, is mid-rebind, has a dead supervisor, or has a queue record from before the priority scheduler or one that
cannot be read. Exit codes are in the table below. **A remote ticket is refused (81): `lane cancel` it and resubmit with
`--priority`.** Do not re-tier on the runner: a rebalance re-dispatches from the submitter's tier and would silently undo it.
Forwarding a re-tier from the submitter to its runner was considered and declined (BRAIN-805): it needs an
ownership-aware runner verb the protocol does not have (`queue-retier/1` only covers a ticket queued on that host), and
the starvation that prompted it was a futile-head reservation bug, not a tier problem (the lane had already aged to the
top score). Cancel and resubmit loses the ticket's queue age and any reservation it earned.

**Rollout.** A waiting supervisor from an older version caches the tier it was submitted with and puts that tier in
the header of a later rebind or rebalance dispatch, so a ticket re-tiered while such a supervisor waits can still go to a
runner at its old tier. Current supervisors re-read the tier from the queue record at the moment they withdraw it.
Local admission always reads the record, so ordering here is correct either way. An older supervisor also removes a
cancelled ticket's queue file without the broker lock; a re-tier racing that can leave a record behind whose supervisor
is dead, which the next admission poll reaps.

Re-tiering reorders the queue; it is not a guarantee against starvation. A reservation owner is promoted by its reservation
order, but that promotion has eligibility, unreadable-record and sim-class exceptions (see the selection rules above), so
do not read "re-tier to high" as "it will start next".

### Estimates engine and `lane estimates` (BRAIN-408 slice A)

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

### Result cache (BRAIN-549)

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

### Known-red refusal (BRAIN-700)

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
  written before this release carry no `contentKeyVerified`, so they never cause a refusal (they can still be served as passes).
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

## Push gates (BRAIN-731)

A **push gate** is a foreground `lane run` on a `prepush` or `prepush-*` lane whose nearest git ancestor (at most 8 hops) is a
real `git push`; `git hook run pre-push`, `--detach` and hand-run `lane run` are never gates. Such a ticket is stamped with
`pushGate` (git pid and start, client pid, caller, worktree, branch, a sha256 of the args after `push`; raw args are never
stored). The caller is `CLAUDE_CODE_SESSION_ID`, else `CODEX_THREAD_ID`, else `CODEX_SESSION_ID`, else the worktree. Three rules:

- **Supersede.** A repeat of the same push (same repo, worktree, branch and args hash, another git process) replaces the older
  one, queued or running: the older ticket ends with exit `130`, `reason: "superseded"`, `supersededBy: <id>`, and its client
  prints `lane run: superseded by <id>`. Order is by git start time then pid, never submission time. Pushes with different
  args are not superseded; they are held (below).
- **Reap.** A queued gate whose git push or lane client died is removed with exit `75`, `reason: "push-abandoned"`. A client
  that gave up at `--timeout` leaves a release marker, so its ticket stays queued for `lane wait` even though its push is gone.
- **Hold.** A push waits behind another push of the same caller, across repos: a running one always holds, among queued ones the
  earlier holds. The held ticket prints `waiting behind your other push <id> (<repo>)`, leaves every selection so it blocks no
  one, polls every 5 s, and is never rejected; the hold lifts when the holder ends or its lease is orphaned.

History rows of a gate also carry `worktree`, `branch`, `caller`, `pushArgsHash`, and `pushHeldMs` / `heldBehind` when held.
Limits: a running gate is never reaped; a terminal panel has no session id, so its caller is the worktree; the superseded,
released and cancel markers are removed with their ticket and nothing sweeps one a dead supervisor left behind.

## Exit codes

| Code | Meaning |
|---|---|
| `0` | The command's own exit code (or a normal `0`). |
| the child's exit code | Passed straight through on completion. |
| `1` | The command errored, was signalled, or the supervisor died unexpectedly. |
| `2` | Bad CLI usage (missing command / argument). |
| `64` | Nested `lane run` would widen the inherited lease — refused; or an invalid `--priority` / `LANE_BROKER_PRIORITY` / lane `priority`; or an invalid tier given to `lane priority`; or an `--exclusive` lane nested under another lane; or `exclusiveHooks` in host or repo config (not supported yet); or a remote-eligible command naming a path that exists only on this machine (BRAIN-721). |
| `69` | Local-sim lane refused (fleet-offload message); use `--allow-local-sim`. |
| `76` | A remote-only (`localRefused` + `remote`) lane found no runner able to take it right now (BRAIN-455). Also `lane run --tag/--runner/--target-host` when no online runner carries the tags (PKG-468), and a run with `--dispatch-key` or a placement (`--class`, `--avoid-host`) that the pull queue cannot take as asked (PKG-438, PKG-439). Retryable, unlike `69`; `--allow-local-sim` runs it here. |
| `74` | `lane wait`: the attempt's supervisor is gone (ORPHANED post-fallback, or MOVE-INTERRUPTED) and no result will ever be produced; `lane cancel` it. |
| `75` | `--timeout` elapsed while still queued/running — **"waited, not failed."** Not a test failure; report it as such. Also `lane run` / `remote-exec` refused with "scheduler migration in progress" while `lane migrate-scheduler` runs, or "scheduler migration pending (draining)" while `--when-idle` waits. `lane priority` also exits `75` (nothing changed, retry) on a lock timeout, a migration in progress, or a ticket mid-rebind to a runner. `lane wait` also exits `75` for an ORPHANED-REMOTE attempt its runner could not settle (unreachable, unreadable global config): it may still settle. |
| `77` | BRAIN-769: a ticket that fell back from a remote attempt to a local run failed to prepare the tree (`remoteDeps` install or `remoteSetup`); the command never ran, or the tree stayed held by another run past `localTreeLockWaitMs` (global config, positive integer ms, default 6 h). Prints `lane: local-setup failed (<phase>) — infrastructure, not the command`. |
| `79` | BRAIN-700: refused to re-run byte-identical content that already failed ("Known-red refusal"); pass `--retry "<why>"`. |
| `80` | `lane priority`: no such ticket, or it already finished (result, cancel, expire or withdraw marker). |
| `81` | `lane priority`: the ticket is in the wrong state: running, or queued on a runner / owned by a submitter (cancel and resubmit with `--priority`). |
| `82` | `lane result`: the id is a known job (queued, running, or settling) with no result yet. |
| `83` | `lane result`: no such job: the id is neither queued, leased, attempted nor resulted. |
| `84` | `lane result`: the result file or a live record for the id is malformed or unreadable; absence is not claimed. |
| `85` | `lane priority`: the queued ticket's supervisor is no longer alive. |
| `89` | `lane priority`: legacy scheduler (no valid fence or `fairness-v2.json`); priority reorders nothing until `lane migrate-scheduler`. |
| `124` | Killed by the no-progress watchdog (`reason: "no-progress"`) or the silence watchdog (`reason: "silence"`), see below. |
| `130` | Cancelled (SIGINT/SIGTERM) while still queued, before the lane ever started. |

### No-progress watchdog (BRAIN-431)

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

#### Silence watchdog (BRAIN-576)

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

#### Spawn deadline (PKG-495)

A pull-lane lease is admitted before its command is spawned. A supervisor that hangs or is stopped in between (the CPU-scope spawn, a dispatch-only config reload, a blocked or `SIGSTOP`ped supervisor process) holds its lease with no `childPgid` and a live PID, so neither the silence window (which starts at spawn) nor the supervisor's own watchdog reaps it, and its capacity stays held until the 6 h run limit. The agent's guard kills such a run once its lease's `admittedAt` is older than `spawnDeadlineMs` and `childPgid` is still unset; once the command is spawned the deadline never fires. Dependency install and `remoteSetup` run inside the spawned pipeline, after `childPgid`, so a slow setup is never cut by it.

| Setting | Where | Default | Meaning |
|---|---|---|---|
| `spawnDeadlineMs` | global `config.json` (the runner's broker config) | `300000` (5 min) | Time from admission to spawn that triggers the kill; `0` disables. A non-negative integer. |

No command process group was recorded within the window, so this is an infra outcome, not a command failure: the agent finishes the ticket as `unfinished` with `reason: "spawn-deadline"` and `spawnDeadlineMs`, and the submitter's `lane run` settles it as lost, exit `75` with `reason: "spawn-deadline"` (never exit `124`, which train would read as a red test). The runner's lane log, which the submitter receives with the lost result, ends with `lane run: command not spawned 5m after admission — killed (spawn deadline)`. The stop is the guard's usual one: graceful cancel, then SIGKILL of the supervisor and a reap of the lease, which releases the lease and its capacity. A cancel the queue recorded first still wins.

#### Run deadline (BRAIN-940)

Every run has a wall-clock deadline. In this release (R1) it is carried and validated but **nothing enforces it**: no timer starts and no run is killed by it; the kill arrives in a later release.

| Setting | Where | Default | Meaning |
|---|---|---|---|
| `deadlineMs` | global `config.json` | `21600000` (6 h) | The deadline of a run whose lane and command line name none. An integer from `60000` to `86400000` (24 h); anything else, `0` and `null` included, fails the config load. |
| `deadlineMs` | a lane in `.lane-broker.json` | absent: the global value | Per-lane value in the same range (an undeclared lane inherits its `as` template's). An explicit `null` or `0` is refused: a lane cannot turn the deadline off, it can only omit the key. |
| `deadlineEnforcement` | global `config.json` | `audit` | `audit` or `enforce`. Read only on the host that executes the run and never sent to a runner. In this release it changes nothing; the kill arrives in R2. |
| `--deadline <dur>` | `lane run` | none | See the flags table; refused (exit `64`) inside an inherited lease. |

The effective deadline is the first of `--deadline`, the lane's `deadlineMs`, the global `deadlineMs`. The ticket records it as `deadlineMs` with `deadlineSource` (`cli`, `lane` or `global`). It is not yet sent in the dispatch header.

The agent's wall-clock kill (`maxRunMs`, below) settles as `exit: 124`, `reason: "run-limit"` with `runLimitMs`, and that reason now survives every hop, push and pull: the runner's result, the submitter's result, adoption by `lane reconcile` and the history row all carry it, so `lane result --json` shows `reason: "run-limit"` instead of a bare exit 124. The shared relay is `relayedSettlement` in `src/reasons.js`, which forwards `reason` with its window (`noProgressTimeoutMs`, `silenceTimeoutMs`, `runLimitMs` or `deadlineMs`) plus `deadline`, `guard` and `stopProven`; the reserved reason `deadline_exceeded` travels the same way.

#### Pull-lane guard in the agent (PKG-397)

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

### Descendant reap (BRAIN-419)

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

## `lane capabilities --json`

Prints one JSON line: `{"version", "capabilities": [...], "schedulerMode", "admissionMode", "classes": {"mode", "configHash", "stateRoot", "valid"}}`. `capabilities` is the
same list `lane remote-probe` advertises (`elastic-claims/1`, `priority/1`, `artifacts/1`, `sim-safe-backfill/1`,
`lane-aging/1`, `group-reap/1`, `remote-withdraw/1`, `exclusive/1`, `attempt-logpath/1`: a remote attempt record carries the submitter's `logPath` and `cwd`, so a caller that crashed between `lane run --detach` and learning the id can find its attempt by `--log` path, BRAIN-462, `classes/1`, `remote-drain/1`, `queue-retier/1`: `lane priority` works on a ticket queued here, `lease-check/1`: `lane lease-check <id>` exists, BRAIN-553). `classes` reports the work-class caps in force (see "Work classes and per-machine caps"). `schedulerMode` is `priority` when a valid `sched-v2.json` fence is present and
`legacy` otherwise; `admissionMode` is the global config's `schedulerMode` (`active` or `shadow`). A caller that needs
a feature (for example a pool gate that requires `group-reap/1`) checks this before relying on it.

## ORPHANED handling

A lease is reaped (removed) only when **(the supervisor is dead AND its child
process group is dead AND no recorded descendant is alive) OR the machine's boot id has changed** (a reboot). PID
existence alone never decides this — process start-time is compared against
what was recorded at spawn time, to defeat PID reuse.

If the supervisor dies but the child group is still alive, the lease is
marked **ORPHANED** and is *never* auto-reaped — `lane status` flags it, and
the scheduler continues to treat it as held (see Scheduling above): it blocks
conflicting keys and counts against capacity exactly like a RUNNING lease.
Use `lane cancel <id>` to tear it down: it TERMs the process group, waits a
grace period, KILLs, verifies the group is gone, and only then releases the
lease. This is intentionally conservative: an ORPHANED lease still represents
real, possibly-important, running work.

Ordinary `lane cancel` reports success once it has verified the outcome. If
the lease's supervisor is alive but unresponsive (stopped, starved) and does
not release the lease within its grace period, `lane cancel` exits non-zero
and reports the lease as still held, rather than silently declaring success —
it does not take over killing the group out from under a supervisor that
might still resume and act on its own.

`lane cancel --force-settle <id>` records an orphaned remote attempt as lost locally (result exit 75, reason `force-settled`). The command exits 0 after settlement and refuses attempts with live supervisors or interrupted moves. It makes no runner or pull queue calls, so remote work may continue.

## The current-load caveat

The load gate reads the *current* machine-wide loadavg, not "load this broker
caused." On a heavily loaded machine (many concurrent agent sessions, none of
them going through `lane run`), the broker will refuse every new lane
immediately and keep refusing — correctly, but it cannot repair processes it
did not start. Bringing load back down (stopping stray sessions, `pkill`ing
runaway processes) is a human job; `lane status` shows the current load and
the queue so you know what's waiting and why.

## Node runtime flags (BRAIN-577)

Every lane-broker node process (the CLI, the supervisor, spawned `lane` helpers) runs with
`--no-maglev --no-concurrent-sparkplug`. Node 24 can deadlock in `process.exit()` while a concurrent
Maglev or Sparkplug compile job is in flight, which left finished supervisors hung forever
([nodejs/node#64274](https://github.com/nodejs/node/issues/64274); fix in
[#66171](https://github.com/nodejs/node/pull/66171), not yet released). Self-spawned processes get the
flags in argv; `bin/lane.js` and `bin/lane-store.js` set them at startup with `v8.setFlagsFromString`
(`src/node-exit-safe.js`), so only node's own bootstrap code is not covered. A `--maglev`/`--no-maglev` (or
sparkplug equivalent) in `execArgv` or `NODE_OPTIONS` is respected.

## State

`$LANE_BROKER_STATE` (default `~/.cache/lane-broker`): `leases/`, `queue/`,
`priority-hwm.json` (the priority clock's high-water mark), `remote-drain.json` (present only while `lane drain` is in effect; survives reboots, removed by `lane undrain`), `migrating` (present only while `lane migrate-scheduler` runs), `draining` (present only while `lane migrate-scheduler --when-idle` waits for the broker to go idle), `queue-quarantine/` (see below), `sched-v2.json` and `fairness-v2.json` (the priority scheduler fence and its per-ticket fairness records), `logs/` (per-run, capped at 50MB with a truncation notice), `results/` (both pruned, see Garbage collection),
`history.jsonl` (one line per completed run, plus one `dequeuedDeadSupervisor: true`
row `{id, key, error, supervisorPid, endedAt, executor}` (`error: "supervisor died while queued"`, so a history reader counts it as an error, not a failed run) when a queued ticket whose
supervisor died is dropped from the queue; it is written only once the queue
record is actually removed), and `PAUSE` (present while paused). All writes are atomic (temp file + rename) and never follow
symlinks.

## Garbage collection (BRAIN-438)

What a run leaves behind is collected; what a live one owns never is. Everything here is also available on demand as
`lane gc [--dry-run] [--max <n>] [--root <remoteRoot>]` (every sweep, unbounded unless `--max`, one JSON summary line;
`--dry-run` reports and removes nothing).

- **Runner ticket GC** (global config `remoteTicketRetentionMs`, default 7 days; `remoteGcMaxTicketsPerRun`, default 10).
  Runs at the start of every `lane remote-exec` and from `lane gc`. A ticket's `work/` and tmp dir (recorded in its
  `tmp-dir` file) are removed once it has a terminal `result.json`; the whole ticket directory is removed once it is older
  than the retention. Either way only if all of these hold, checked under the broker lock: its `publisher.json` pid is
  dead, its broker ticket (`remote-id`) has no lease and no queue entry, no cancel/withdraw/expiry marker is pending for
  it, and its id has no tombstone. A marker stops holding a ticket once it is finished (`result.json` published) and past the
  retention (PKG-424: a supervisor that died never clears its markers); GC then removes the ticket's markers with the directory.
  A marker on a past-retention ticket with no result still holds it and is counted as `skippedMarker` (`skippedLive` counts
  publisher, lease, queue and within-retention marker holds). A directory is first renamed into `<remoteRoot>/gc-trash` inside the lock and deleted
  afterwards (detached from `remote-exec`, so the submitter's ssh session never waits on it). `tickets/` and `gc-trash/` must
  be real directories inside the runner root (a symlink is refused, and only real directories inside `gc-trash` are ever
  deleted). At most `remoteGcMaxTicketsPerRun` directories are acted on and `remoteGcMaxExaminedPerRun` (default 50) even
  looked at per `remote-exec`, resuming from a persisted cursor (`gc-cursor`) so all are eventually visited.
- **Tombstones are never pruned.** A tombstone (BRAIN-436) is the only thing refusing an exec for an id that was cancelled
  before it arrived, and nothing bounds how late that exec can be (a suspended process or long-lived ssh session is not
  covered by `ConnectTimeout`). Expiring one would let it recreate and run a cancelled ticket. They are tiny files. GC also
  never touches a tombstoned id's ticket directory.
- **Logs and results** (`logRetentionMs`, default 14 days; `logGcMaxFilesPerRun`, default 5000). Only broker-generated names
  are pruned: `logs/<uuid>.log` and `results/<uuid>.json` older than the retention, whose uuid has no lease, queue entry or
  attempt record. A custom `lane run --log <path>` file is never touched, so no alias or new-user race exists. `logs/` and
  `results/` must be real directories inside the state root; otherwise that sweep is skipped with one
  `lane-broker-gc warning` line in the admission log. Runs from `lane gc` and, at most once a day (marker `gc-last-run`), at a
  supervisor's start, never on the admission path. A sweep that stops at its bound leaves the marker unclaimed so the next
  supervisor continues.
- **Tmp dirs.** `remote-exec` writes `.lane-broker-owner` (the ticket id) inside each ticket's tmp dir. GC deletes a recorded
  tmp dir only if it is a real `lb-*` directory directly under the tmp base (`LANE_BROKER_TMP_BASE`, default `/var/tmp`) carrying a marker naming that ticket; a legacy
  dir without a marker, or with another ticket's, is left and reported as `tmpSkipped`.
- **Lease tmp dirs** (BRAIN-937). A local run's supervisor retires its own `lb-*` dir at lease end; one left by a supervisor that
  was killed outright (SIGKILL, power loss) is collected by a sweep of the tmp base, run from `lane gc` and the daily GC, at most
  `logGcMaxFilesPerRun` per run, reported as `tmp` in the JSON line. The marker inside is JSON (`kind`, `root`, `id`, `pid`,
  `start`); a runner's plain-id marker is never judged here. A dir is removed only if it is a real `lb-*` directory directly under
  the base (never a symlink), its marker names this broker's state root, its id has no lease (an ORPHANED one counts), queue entry
  or attempt record (read strictly: an unreadable record aborts the sweep), its supervisor is dead (a failed probe counts as alive)
  and the marker is over an hour old. The `tmpDir` on a lease is display only and never trusted. Removal is a rename to
  `lb-dead-*` inside the lock and a detached `rm` after it; an `lb-dead-*` dir (a name only the broker's own retire and sweep produce, after an ownership check) is removed on its name alone once the dir itself is over an hour old, read-only subtrees included. The supervisor retires its own dir even if the command deleted the marker; a marker that is present but names another root or id is refused.
- **Threat model.** Accidental configuration (a symlinked directory, a stale recorded path, a custom log path) and ordinary
  concurrency between broker processes. A same-uid adversary swapping directories for symlinks during a sweep is out of scope:
  they can already delete anything that uid owns.
- **Off the dispatch path.** `remote-exec` schedules ticket GC after it has read its header and created its ticket (a later
  event-loop turn), so dispatch latency never includes it; failures go to the broker log.
- **`admission-decisions.log`.** Each line starts with an ISO-8601 UTC timestamp. A `lane-broker-admission` line is written
  only when a candidate's (current decision:reason, new decision:reason) differs from the last one written for it (kept in
  `admission-last.json`; an admitted candidate is forgotten). The log rotates to `admission-decisions.log.1` at 10 MiB,
  replacing the previous `.1`. Readers that match a line by content (`candidate=...`) are unaffected by the prefix; one
  an unchanged decision is written again every 60 seconds (`ADMISSION_LOG_REFRESH_MS`, 60 s; polls are every 5 s, so dedup still
  cuts ~12x), so a waiting candidate's line in the tail is never more than 60 s stale.

## Testing hooks

- `LANE_BROKER_HOME` / `LANE_BROKER_STATE` — relocate config/state (used by
  the test suite to isolate runs).
- `LANE_BROKER_LOADAVG_FILE` — if set, `lane` reads the 1-minute load from the
  first line of this file instead of `os.loadavg()`, for deterministic gate
  tests.
- `LANE_BROKER_CPU_BUSY_FILE` — `hostBusy,cores[,preemptibleBusy]` replaces every host CPU reading (PKG-498): admission's
  sample, the `cpuSample` sidecar it persists (which the supervisor's `localBlocked` and the runner probe's stored headroom
  read), and the probe's read-only measure. The read-only measure ignores `preemptibleBusy`. Unset, nothing changes.
- `LANE_BROKER_TEST_HOST_CORES` — the CPU core count `detectResourceCapacity()` reports instead of
  `os.availableParallelism()` and the cgroup's `cpu.max`/`cpuset` (BRAIN-860); a caller's explicit
  `parallelism` (a sampler's fixture CPU list) still wins. `npm test` sets it to
  the machine's core count, so the suite behaves the same inside a 1-core runner lane as on a bare host.
- `LANE_BROKER_TEST_HOST_MEMORY` — `<totalBytes>,<availableBytes>`: the memory `detectResourceCapacity()`
  reports instead of `os`, `vm_stat` and the cgroup's `memory.max` (PKG-471; source tag `test-memory`); a
  malformed value is ignored. `npm test` sets it to 64 GiB total / 48 GiB available, so admission
  tests do not depend on how much memory the runner has free.
- `LANE_BROKER_TEST_MEMORY_PRESSURE` — `vmPressureLevel,psiSomeAvg10,swapBytes` (a blank field is unknown; `swapBytes` is the since-boot counter) replaces
  the memory gate's reading (PKG-404). `npm test` sets it to `,,`, so a busy test host's real paging never closes the gate mid-suite.
- `LANE_BROKER_BOOT_ID` — override the detected boot id, to simulate a reboot.
- `LANE_BROKER_BOOT_TIME_MS` — override the host boot time (epoch ms; non-numeric means unknown). BRAIN-1013: a lock whose
  `owner.json` is empty or unparsable and was last written before this boot (a power cut; the file is now fsynced at acquire, but older
  locks are not) is reclaimed through the same tombstone CAS as a dead owner, keyed on that file's inode and mtime. Unknown boot time
  or a newer file keeps the old wait-and-time-out. `.lock-stage-*` leftovers of a dead pid, or from before boot, are removed on acquire.
- `LANE_BROKER_TEST_ROUNDS` — override the dead-owner-lock contention sweep's
  round count (default 4; the original suite ran 10) for a fuller sweep, e.g.
  `LANE_BROKER_TEST_ROUNDS=10 npm test`.
- `LANE_BROKER_TEST_LOCK_TIMEOUT_MS` — overrides `withLock`'s default 15s
  acquire deadline, so a test can force a lock-acquire timeout (BRAIN-345: a
  queued supervisor must treat one as contention and keep polling). Since BRAIN-730 the supervisor sets a process-wide lock
  contention policy (`setLockContentionPolicy` in `state.js`): every default-deadline acquisition that times out against a live
  holder logs `lane: lock-timeout: … still waiting, retrying`, backs off (jittered, up to 2 s) and tries again with a fresh
  deadline, so a supervisor never dies of contention. Only acquisition is retried, never the callback; an explicit `timeoutMs`
  still throws; an owner.json that stays unreadable for three consecutive deadlines still throws; a holder in the same process is never waited
  out (it may be an awaited nested acquisition), so that still throws at the deadline.
- `LANE_BROKER_TEST_SUPERVISOR_ERROR_AT` — a supervisor phase name (`remote`, `queued`, `running`, `finalize`);
  entering that phase throws a `TypeError`, to exercise the crash recorder (BRAIN-730).
- `LANE_BROKER_TEST_TRANSFER_MAX_BYTES` — lowers `lane remote-exec`'s decompressed and compressed transfer caps (BRAIN-642), so a gzip-bomb
  test never needs 2 GiB.
- `LANE_BROKER_TEST_PAUSE_AFTER_TICKET_ID` — if set, `lane remote-exec` pauses
  right after writing its ticket's `remote-id` file AND checking its own
  ticket-local `cancelled` marker (finding it not yet set), until the named
  file appears -- so a test can deterministically land `lane remote-cancel`
  inside the window that check cannot see: after `remote-id` is recorded but
  before the supervisor (not yet spawned) has enqueued or leased that same id
  with the local broker.
- `LANE_BROKER_TEST_WAIT_READY_FILE` — `lane wait` writes its pid to this file once its SIGINT and SIGTERM handlers are
  installed, so a test signals it only after it can forward the cancel (a fixed sleep raced Node's startup on a loaded runner).
- `LANE_BROKER_TEST_PAUSE_BEFORE_WAIT_ORPHAN` — if set, `lane wait` pauses,
  right after finding no result yet and an attempt record whose supervisor
  is dead, until the named file appears -- so a test can deterministically
  land a supervisor's publish-then-exit (result written, attempt removed)
  inside the exact gap between wait's own unlocked reads of result.json and
  the attempt's liveness, the race BRAIN-319 fixed (a completed run
  observed mid-publish must never be reported as ORPHANED-REMOTE).
- `LANE_BROKER_TEST_RECONCILE_INTERVAL_MS` — overrides the 30 s minimum gap between
  `lane wait`'s re-asks of a runner that still reports an ORPHANED-REMOTE ticket's
  job running (BRAIN-515), so a test can watch the re-ask without waiting 30 s.
- `LANE_BROKER_TEST_RESULT_POLL_MS` — overrides the 5 s first backoff between result fetches
  while a remote dispatch waits on a runner (`remote-client.js`); the doubling cap scales with it
  (6x, production 30 s), so a test can walk the whole backoff without waiting out 5 s, 10 s, ....
- `LANE_BROKER_TEST_CANCEL_GRACE_MS` — overrides the 10 s TERM-to-KILL grace shared by `lane cancel`
  (`cancel.js`), the supervisor's reap of its child group and descendants (`supervisor.js`), and the
  orphan reap's grace (`lease.js`), so a test of a TERM-ignoring or stopped process need not wait 10 s.
- `LANE_BROKER_TEST_NO_STATUS_RECONCILE=1` — `lane status` does not spawn the detached `lane
  reconcile` sweep it otherwise starts whenever it lists an ORPHANED-REMOTE row (BRAIN-515), so a
  status test does not fork sweeps.
- `LANE_BROKER_TEST_PAUSE_IN_RECONCILE_CLAIM=<dir>` — a `lane reconcile` sweep parks inside its
  claim, right after reading `reconcile-last-run` (under the broker lock), writing `<dir>/ready-<pid>`
  and waiting for `<dir>/go`, so a test can hold several concurrent sweeps at the claim and prove
  exactly one runs.
- `LANE_BROKER_TEST_HOLD_AT=queue-timeout` (with `LANE_BROKER_TEST_HOLD_READY` and `LANE_BROKER_TEST_HOLD_GO`) — a
  queued supervisor holds right after `tryStart` returns `reason: 'queue-timeout'`, before its own recheck of the
  durable cancel marker, so a test can land a `lane cancel` write inside the window between an expiry being recorded
  and the expiry being finalized (BRAIN-320 review fix B: a cancel that lands in that window must still win over the
  expiry). The READY file says the supervisor is there; a fixed sleep raced a loaded runner.
- `LANE_BROKER_TEST_HOLD_AT=remote-exec-before-result` (with `LANE_BROKER_TEST_HOLD_READY` and `LANE_BROKER_TEST_HOLD_GO`) — `lane remote-exec`
  holds after its command has ended, before it reads the broker's result and any shutdown evidence (BRAIN-1035).
- `LANE_BROKER_TEST_STDOUT_FILL_BYTES` — `lane drain --shutdown` writes that many bytes to stdout before its flush, so a test can
  block the pipe and prove the flush stays inside `--wait-ms`.
- `LANE_BROKER_TEST_HOLD_AT=local-finalize` (with `LANE_BROKER_TEST_HOLD_READY` and
  `LANE_BROKER_TEST_HOLD_GO`) — a local supervisor pauses after its child has ended and its
  output is drained, before writing the result, so a test can land a `lane cancel` in that
  window (BRAIN-364: it must not change the child's own outcome). `local-admitted` pauses after admission,
  before the spawn, to land a cancel there instead. `spawned` pauses right after the lease write that names the
  command's group, before the tree scan writes the lease again, so a test reads exactly that write (PKG-500).

## `lane-store` (BRAIN-407, unified queue P0b)

`bin/lane-store.js` is the content-addressed snapshot store behind detached submit (spec `.spec/unified-queue-spec-rev11.md`
8.1-8.3, 9.3). Zero dependencies (`http`, `crypto`); code in `src/store/`; systemd templates (not installed) in `ops/lane-store/`.

- **Objects.** Blobs live at `blobs/ab/cd/<sha256>`: streamed to `tmp/`, hashed while written, refused on mismatch or over
  `--max-blob-bytes`, fsynced, renamed, then journaled. A re-upload is hash-checked and deduplicated, never overwritten.
  Job manifests (`manifests/<job>.json`, immutable per job, every referenced blob must already be stored) register the file list.
- **Reads are job-scoped.** A `read` token carries `job`; it may fetch only that job's manifest and the blobs it references.
  Tokens are verified by a pluggable `verifier` (`createStore({verifier})`); `src/store/auth.js` is an HMAC stand-in
  (`LANE_STORE_SECRET`) until the DB-backed principal check lands. Roles: `submit`, `read`, `replica`, `admin`.
- **Receiver.** `materializeSnapshot` (`src/store/materialize.js`) replays the blobs as the same framed stream a remote runner
  gets, so path/symlink/hash refusal is `remote-manifest.js` / `remote-stream.js`, not a second implementation.
- **Replication runs inside the primary.** `serve --replicate-to URL` (token `LANE_STORE_REPLICA_TOKEN`, role `replica`)
  starts a loop in the serving process, one round every `--replicate-interval-s` (default 300). It ships `journal.log`
  records in `seq` order over HTTP (the replica is a second lane-store; it hash-verifies on write and again on
  `GET /verify/<path>`, which re-reads its own disk), reading the journal only through the in-memory committed view.
  Nothing outside the serving process reads the journal while it runs (no marker file). Exclusive ownership is
  kernel-held on Linux (the production hosts): the process binds an abstract Unix socket named after the store root, so a
  second owner gets `EADDRINUSE` and a dead process (even SIGKILL) frees it instantly, with no stale state. On macOS
  (dev and tests only) it is a best-effort link-created `store.lock` plus a per-write self-check fence (`LockLostError`).
  The file lock refuses to run on Linux, and only `ObjectStore.open` constructs a store, so each platform has one lock
  mechanism. The lock guards against concurrent processes using the entry points (`lane-store serve`, the CLI); the
  internal classes (`ObjectStore` with a hand-built lock, `Journal`) are not a security boundary against code that sets
  out to bypass it.
  An offline tool (`rebuild-watermark`) takes the same lock and refuses while a server holds it. At open the journal is fsynced before it becomes readable.
  `replicated_seq` (`replication.json`, `{format: 2, seq, offset, ...}`) advances only after the replica's own check matches.
  Metric `oldest_unreplicated_object_age_seconds` (plus `lane_store_replicated_seq`, `_journal_head_seq`,
  `_replication_failed_rounds`, `_lost_objects`, `_bytes`) is served live at `GET /metrics`. `lane-store compare [--deep]
  [--repair] --url URL` (weekly timer) asks the running primary to compare itself with its replica (`POST /admin/compare`);
  exit 2 on divergence or a lost object. An unrecognised `replication.json` refuses to start: recompute it offline with
  `lane-store rebuild-watermark --root DIR --seq N`.
- **Lost objects.** Retention deletes in three durable steps: `delete-intent`, unlink, `delete`. At startup an object that is
  missing with an intent gets its `delete` journaled (interrupted retention). An object missing with NO intent is a loss:
  it is never tombstoned (that would delete the replica's intact copy), replication of that path blocks, and it is counted
  in `lane_store_lost_objects` and compare's `lostAtPrimary`. Recovery is an operator step: re-upload the blob
  (`PUT /blobs/<sha>`), or fetch it from the replica (`GET /blobs/<sha>` with a replica token) and PUT it to the primary.
- **Deletions are never replicated.** Replication ships puts (blobs, manifests) and pin/terminal state only; `delete-intent`,
  `delete` and `delete-cancel` records stay local. A put whose object is gone from the primary is skipped only if the journal
  holds a committed `delete` for it later; otherwise replication blocks there. The replica runs its own time-based retention
  (`serve --replica [--replica-grace-hours N]`, default 336 = the primary's 14-day terminal retention, so `compare` never reports a replica sweep as missing): it sweeps a manifest only when the replicated state says terminal and
  unpinned and it received it more than the grace ago, and a blob only when no remaining manifest references it and it is
  older than the grace, so a manifest still in flight keeps its blobs. A stall longer than the grace is already alerting via
  `oldest_unreplicated_object_age_seconds`. (`compare` can therefore report `missingAtReplica` for primary objects the replica
  already swept; the primary keeps terminal manifests 14 d.) Registering a manifest or a duplicate upload cancels a pending
  delete-intent for the blobs it needs (`delete-cancel`).
  Store-wide: nothing under the root may be a symlink (ancestors lstat-checked, leaves opened `O_NOFOLLOW`, root `realpath`ed);
  manifests count toward `--cap-bytes`, and admission reserves declared bytes atomically.
  Accepted residual risk: `O_NOFOLLOW` protects only the final path component, so an ancestor directory swapped for a symlink
  between the lstat check and the open is not caught; exploiting it needs a local actor with write access to the store root.
  A store started with `--replica` keeps no in-memory journal tail.
  `POST /admin/sweep` (and `--sweep-interval-s`): manifests expire 14 d after `PUT /jobs/<job>/terminal`,
  pinned jobs (`PUT /pins/<job>`) never expire, unreferenced blobs go after 24 h, above 80% of `--cap-bytes` the oldest
  terminal unpinned groups are evicted, and uploads are refused (507) at 95%.

## Verify locally

```bash
npm install
npm test
npm run lint
```

Run `npm run hooks` once after cloning to enable the pre-push gate.

The pre-push gate is lint only and takes no lane, so a push never queues. Tests run
on the PR: the train checks every open PR with the full suite
(`scripts/train-gate.sh`), and `train pr add <pr>` merges it once that commit is
green; `train pr wait <pr>` reports the result. `npm run verify` is the full suite.

`npm run lint` is `node --check` — a syntax parser, not a full linter. It
catches parse errors only (no unused vars, no shadowing, no undefined
globals); the pre-push hook's real coverage is `npm test`.

Before committing, run `npm run verify` — it runs exactly what the pre-push
hook runs: lint, then the suite through `lane run` when the broker is on
PATH (falling back to a direct `npm test` otherwise). That distinction
matters — a test can pass standalone and still fail only under `lane run`,
so a `verify` that just called `npm test` directly would miss exactly the
failure the hook is there to catch.

## License

[MIT](./LICENSE)

### Running the tests

`npm test` (`scripts/test-run.sh`) runs the files several at a time: one per core of the lane's CPU grant
(`LANE_BROKER_CPU_CORES`), at most 4, or `LANE_BROKER_TEST_CONCURRENCY`. The suite waits far more than
it computes, because its tests drive real processes (detached supervisors, process groups, signals, a
fake ssh transport) and wait on them: one serial run used 1,793 CPU-seconds in 2,428 s of wall time.
Four at a time ran the whole suite in 603 s on one machine where one at a time took about 1,800 s, but
on a busy 2-core PR runner four files took a shard from 389 s to 767 s and broke tests on timing, so the
default is one file per granted core. The
suite once starved itself when run in parallel; the timing races behind that (fixed sleeps standing in
for "the other process got there") have been replaced by ordering signals and release files. The
tmp-leak guard runs alone, after every other file has finished, because it checks what they left behind.
The 8×200 mutex hammer is in `tests/heavy/`.

Every test file runs under `node --test --test-timeout` (`scripts/test-run.sh`, 600 s, `LANE_BROKER_TEST_TIMEOUT_MS` to
override): a test or suite with no `timeout` of its own that is still running then fails by name, so a hang is one red
test and not a silent file until the train's 20-minute watchdog. 600 s is over three times the slowest suite without its
own timeout (186 s on the throttled zirkbot runner); a suite that needs longer sets its own `timeout`, as the scenario and
pull-dispatch suites do. `npm run test:heavy` does not go through `test-run.sh` and keeps its own per-suite timeouts.
Waits in tests are bounded by events (an idle agent, a sample taken) or by bounds far from the budget under test, never
by a sleep that assumes the host got somewhere: PR CI shards run on runners 3x slower than a dev machine.

The scale, perf and soak tests live in `tests/heavy/` and run with `npm run test:heavy`, not
`npm test`: claim latency at 60,000 queued jobs, the Postgres lock-order soak and the 8×200 mutex
hammer. They measure the host as much as the code, so PR CI leaves them out, and the merge train's
master verify runs them on every master tip (`.train.json` top-level `command`, `scripts/train-gate.sh
heavy`). A red there opens the train's master-red incident, as any master verify does.

PR CI splits `npm test` across 4 lanes (`.train.json` `prCi.shards: 4`), and so do the train's batches and master verify (`shards: 4`; the `train` lane allows 4 at once). Run whole, the suite is about 100 minutes of serial test time, too long to ride on one lane (PKG-405). The master verify's `heavy` tier gives each shard its share of `tests/heavy` (`node scripts/test-files.js tests/heavy`), and a shard with none passes at once. The suite waits far more than it computes (one full run used 1,793 CPU-seconds in 2,428 s of wall time), so each `pr` lane claims a fixed 2 cores (`minCpuCores` 2 and `rightSize: false`, PKG-472: an equal floor is dropped from the request, so history right-sizing would otherwise still shrink it to 1; a 1-core grant ran each shard's files serially, which stretched the wall-clock-sensitive tests past their windows). When the merge train sets `TRAIN_SHARD=i/N`, `scripts/train-gate.sh`
runs `scripts/test-shard.sh`, which lints and runs only the files `scripts/test-files.js` deals to shard `i`.
A shard re-runs its failed files once when there are at most 3 of them (`LANE_BROKER_RETRY_FAILED=1` in `scripts/test-run.sh`,
the same once-only retry a release candidate gets), and passes if they go green, printing `test-run: FLAKY` with the
files. PR CI has no flake retry of its own, so before this one timing flake in about 1,300 tests failed the whole check.
`npm test` never retries.
PR CI is batched (`prCi.batch: true`, `batchMaxSize: 4`, PKG-501): the train squashes up to 4 enrolled PRs onto the
current main tip, tests that tree, and pushes exactly what it tested. A verdict on a PR's own stale base never lands:
#339 went green on a base without the `@requires pg` gate and broke two canaries on main that nothing re-ran, because
the master tier runs only `tests/heavy`. No PR bumps the version: it adds a release-note fragment under `changes/` (see `changes/README.md`), and the train cuts the version, the CHANGELOG section and the `v<version>` tag when it lands the batch (`.train.json` `release`, merge-train 0.57.0, PKG-502). A PR
that edits a `gatePaths` file (`scripts/train-gate.sh`, `.lane-broker.json`) is not landable by the train and lands on
the operator path; every other PR runs under main's copy of them.
Given the train's re-run hint (`TRAIN_RERUN_FAILED=1`, `TRAIN_FAILED_FILES`) whose every line is an existing
top-level `tests/*.test.js`, it lints and runs only those files instead; any other list runs as without it (PKG-298).
Files go longest first to the shard with the least time so far, weighted by `tests/durations.json` (seconds
per file, measured on a runner); a file missing from it counts as the median. Each shard runs its files through
`scripts/test-run.sh` as `npm test` does: several at a time, then `zz-tmp-leak-guard` alone.

A test file that needs a capability declares it in a leading `// @requires pg` comment (`requirementsOf` in `scripts/test-files.js` is the only reader; `tests/test-requirements-guard.test.js` holds the tag to the file's use: tagged if and only if the file reaches `tests/lane-db-harness.js` or `tests/helpers/pg-bin.js` through its imports, or starts `initdb`/`pg_ctl` itself, PKG-494; it also fails a requirement name with no probe). Names today: `pg`, and `openssl` (`tests/runner-admin.test.js` needs both). The `train` and `pr` lanes carry `requiresTags: ["pg"]` in `.lane-broker.json`. Pull dispatch sends such a ticket only to a runner whose queue principal carries the `pg` tag (`lane_dispatch.principals.tags`, matched by `ld_placeable`/`eligible()`); `runnerTags` in the runner's config is only the readiness probe of push dispatch. Routing applies when the submitter dispatches remotely: merge-train's controller is dispatch-only, so train runs always route, but a developer's local `lane run --lane pr` runs on the developer's machine and still skips the Postgres tests when it has none, since only `scripts/train-gate.sh` exports `LANE_TEST_REQUIRE_PG=1`. That script exports it on every tier, so a missing Postgres fails the test instead of skipping it, and first runs `scripts/check-requirements.js` on the shard's files: when one needs `pg` and `tests/helpers/pg-bin.js` finds no binaries it prints `train-gate.sh: INFRA missing requirement pg on <host>` and exits 78, with no `gate FAILED` line, which the train reads as infra, not red. Any other preflight exit (a crash, an unknown requirement name) prints `gate FAILED` and is red. `findBin` looks for `initdb`, `pg_ctl`, `postgres` and `psql` together in the Homebrew kegs (`/opt/homebrew/opt/postgresql@{17,16}/bin`, then `/usr/local/opt/...`), `/usr/lib/postgresql/{18,17,16}/bin`, then `/opt/homebrew/bin` and `/usr/local/bin`; `LANE_TEST_PG_BIN` pins one directory and nothing else is tried.

### Gate-cost scorecard: `lane report cost` (BRAIN-529)

Per repo and window `[since, until)` (UTC, one frozen cutoff for history rows by `startedAt`, the
merge-train journal `~/.cache/merge-train/<repo>/journal.jsonl` and PRs): testing cost per landed PR by
spend class (`gate` = lane `prepush`; `train-batch`; `master-verify` = lane ids of journal `lane-start`
events whose `runId` starts `master-`; `ad-hoc` = the rest, plus TOTAL), reported as reserved core-min
(run x granted cores, else declared, else weight), measured CPU-seconds (rows that carry `cpuSeconds`),
wall-min and wait-min. A remote row's run time is `runMs` (`endedAt - startedAt` includes result
delivery). The PR denominator is the union of GitHub merged PRs, GitHub closed PRs labelled
`train-landed`, and journal `landed` events, with the reconciliation counts printed. Latency is first
journal `enqueue` (an eject keeps it; `remove`/`drop` resets it) to `landed`: p50/p90/max, unfinished PRs
listed apart. `--prs` takes `gh pr list --json number,mergedAt,closedAt,labels` output: run it with
`--state merged --search 'merged:>=<since>'` and again with `--state closed --label train-landed
--search 'closed:>=<since>'`, concatenate the arrays, and pass one file per repo (`repo=file,...`).

### Runner losses: `lane report losses` (BRAIN-350)

`lane report losses --since <iso> --until <iso> [--repo <a[,b]>] [--history <file>] [--json]` reads the history rows in
`[since, until)` (by `startedAt`; every repo unless `--repo`) and prints, per runner: settled-lost rows by `reason` with the
lane-hours spent before settling (`endedAt - startedAt`), re-dispatched rows by `redispatchReason` (one per runner in
`redispatchedFrom`), and local fallbacks by `localReason: fallback:<reason>`, plus a total line. Rows without these fields are ignored.

### Where a remote run spends its time: `lane report phases` (BRAIN-530)

`lane report phases --repo <a[,b]> --since <iso> --until <iso> [--history <file>] [--json]` reads the
`remotePhasesMs` of every remote history row in `[since, until)` (by `startedAt`) and prints, per runner,
the median and p90 of each phase (`uploadMs`, `queuedMs`, `snapshotMs`, `depsMs`, `setupMs`, `commandMs`,
`artifactsMs`, `artifactReturnMs`), the deps-cache outcome counts (`hit`/`miss`/`skip`, from the row's
`depsCache`), and the overhead share: (`snapshotMs` + `depsMs` + `setupMs`) / (that + `commandMs` +
`artifactsMs`), summed over the runner's rows. Use it to tell cold setup (high share, `miss` outcomes) from
a slow CPU (a large `commandMs` with a low share) from contention (a large `queuedMs`). A row from a
runner that predates a phase is left out of that phase's stats (an old runner's `setupMs` holds deps and setup,
so the share still counts it once); a row with no `remotePhasesMs` is not counted. `lane status` is unchanged.

### How accurate the finish model is: `lane report placement` (BRAIN-899)

`lane report placement --since <iso> [--until <iso>] [--history <file>] [--json]` (`--until` defaults to now) reads the
`placement` every scored remote dispatch records — the prediction of the FINAL dispatch of that attempt, so a rebind, a
rebalance move or a re-dispatch is measured against the runner it actually ended on — and joins it to what that same dispatch
saw: `remotePhasesMs.queuedMs` for the wait and `runMs` for the run. Per runner it prints the sample count, the median
predicted and actual wait and run, the median predicted/actual ratio, and how many predictions were over 2x or under 2x their
actual. The ratio pads both sides by 30 s, so a runner that admitted a ticket instantly is still measurable instead of dividing
by zero. A row whose `placement.runner` is not the runner that ran it, a local row, a row with no `placement`, a repeated id and
anything outside `[since, until)` (by `startedAt`) are not counted. A run that did not exit 0 is counted as `non-green` and left
out of the run stats — it says nothing about how long the command takes — but its wait still counts, because it waited however
it ended. A ratio consistently above 1 means the model is over-predicting that runner's wait (it loses placements it would have
won); below 1 means it is under-predicting (it wins placements that then queue).
