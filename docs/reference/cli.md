---
kind: reference
summary: "The lane run flags and the lane capabilities output: every flag a run takes, with its exit codes"
---
# CLI reference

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
| `--class <platform[+tag...]>` | PKG-439: a capability class, a hard claim filter: `darwin`, `linux` or `win32`, optionally followed by `+tag` runner capability tags (`linux+browser`; tags `[a-z0-9][a-z0-9-]{0,62}`). Only a runner whose recorded platform is the class's, and whose tags include the class's tags, may claim the ticket; a runner with no platform recorded never claims one. The class is stored lower-case with its tags sorted and de-duplicated. See [Placement constraints](runner-placement.md#placement-constraints---class---avoid-host-pkg-439). |
| `--avoid-host <host>` | PKG-439: repeatable. A runner id (`lane_dispatch.principals.host`, e.g. `evo-x2`) that must never claim this ticket. Hard, unlike the soft `avoidTags`: it holds however long the ticket waits. Spellings are lower-cased and mapped through the config's `hostAliases`; the queue refuses (exit `76`) an id it has never known. |
| `--target-host <host>` | PKG-439: an alias of `--runner`, a `host:<host>` pin (a quarantine canary or a confirmation on a named host). Mapped through the config's `hostAliases` like `--avoid-host`, and may not also be `--avoid-host` (exit `64`). A runner the queue has no principal for exits `76`, as for `--runner`. |
| `--priority high\|medium\|low` | BRAIN-380 priority tier (default `medium`). Beats env `LANE_BROKER_PRIORITY`, which beats the lane's `priority` in `.lane-broker.json` (an `undeclaredLanes.as` template passes its tier on), which beats `medium`. Any invalid value from any of the three exits `64`. See [Priority (foundations)](priority.md#priority-foundations-brain-380-slice-1). |
| `--group <id>` | BRAIN-894: shards of one job share one slot of the per-repo high cap (see [The high cap](priority.md#the-high-cap-the-remote-hop-and-the-audit-brain-380-slice-4)). Invalid id exits `64`. |
| `--exclusive` | BRAIN-403 v1: claim the whole host for this run. A maintenance class (host upgrade, calibration), not a way to run tests: it requires both `--exclusive-purpose` and `--exclusive-deadline` (exit `64` without). See [Exclusive lanes](exclusive-lanes.md#exclusive-lanes-brain-403-v1). The lane config key `lanes.<name>.exclusive: true` does the same. |
| `--exclusive-purpose upgrade\|calibration` | BRAIN-695: why the run needs the whole host. Config key `exclusivePurpose`. Without `--exclusive` it exits `64`. |
| `--exclusive-deadline <dur>` | BRAIN-695: the hard limit on an exclusive run, from 60000 ms to 2 h: an integer in ms, or `30s`, `20m`, `2h`. Config key `exclusiveDeadlineMs` (integer ms). Without `--exclusive` it exits `64`. Not `--timeout`, which only stops *waiting* (exit `75`). |
| `--tag <tag>` (repeatable), `--runner <name>` (alias `--target-host`) | PKG-468: tags this one ticket requires of a runner, added to the lane's `requiresTags`; `--runner x` is `--tag host:x`. See [Pinning a run to a runner](runner-placement.md#pinning-a-run-to-a-runner---tag----runner-pkg-468). Needs a remote-eligible lane (exit `64` otherwise); no online runner can claim it: exit `76` with `waiting: no online runner has [host:x]`. |
| `--deadline <dur>` | BRAIN-940: this run's wall-clock deadline, from 60000 ms to 24 h: `90s`, `20m`, `6h`; a bare number means seconds, as for `--timeout`. Beats the lane's `deadlineMs` and the global one (see [Run deadline](watchdogs-and-reaping.md#run-deadline-brain-940)). Out of range or not a duration exits `64`; so does a run inside an inherited lease (a reentrant or nested run), where the enclosing run owns the deadline. |
| `--no-cache` | BRAIN-549: run even if the same command already passed on identical content (env `LANE_BROKER_NO_CACHE=1` does the same). See [Result cache](result-cache.md#result-cache-brain-549). |
| `--no-reuse` | BRAIN-700: answer nothing from history: neither a cached pass nor a known-red refusal. Advertised as capability `reuse-green/1`. See [Known-red refusal](result-cache.md#known-red-refusal-brain-700). |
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

## `lane capabilities --json`

Prints one JSON line: `{"version", "capabilities": [...], "schedulerMode", "admissionMode", "classes": {"mode", "configHash", "stateRoot", "valid"}}`. `capabilities` is the
same list `lane remote-probe` advertises (`elastic-claims/1`, `priority/1`, `artifacts/1`, `sim-safe-backfill/1`,
`lane-aging/1`, `group-reap/1`, `remote-withdraw/1`, `exclusive/1`, `attempt-logpath/1`: a remote attempt record carries the submitter's `logPath` and `cwd`, so a caller that crashed between `lane run --detach` and learning the id can find its attempt by `--log` path, BRAIN-462, `classes/1`, `remote-drain/1`, `queue-retier/1`: `lane priority` works on a ticket queued here, `lease-check/1`: `lane lease-check <id>` exists, BRAIN-553). `classes` reports the work-class caps in force (see [Work classes and per-machine caps](work-classes.md#work-classes-and-per-machine-caps-brain-321)). `schedulerMode` is `priority` when a valid `sched-v2.json` fence is present and
`legacy` otherwise; `admissionMode` is the global config's `schedulerMode` (`active` or `shadow`). A caller that needs
a feature (for example a pool gate that requires `group-reap/1`) checks this before relying on it.
