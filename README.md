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

## Docs

Reference material lives under [`docs/`](docs/README.md). The map by subject:

| You want | Read |
|---|---|
| Every `lane run` flag, `lane capabilities --json` | [reference/cli.md](docs/reference/cli.md) |
| Exit codes | [reference/exit-codes.md](docs/reference/exit-codes.md) |
| A config key | [reference/config.md](docs/reference/config.md), [config overlays and bosun](docs/reference/config-overlays-and-bosun.md) |
| How admission and ordering work | [reference/scheduling.md](docs/reference/scheduling.md), [CPU claims](docs/reference/cpu-claims.md), [priority](docs/reference/priority.md), [work classes](docs/reference/work-classes.md), [exclusive lanes](docs/reference/exclusive-lanes.md) |
| History, `lane suggest`, the result cache | [reference/history-and-suggest.md](docs/reference/history-and-suggest.md), [reference/result-cache.md](docs/reference/result-cache.md) |
| Push gates | [reference/push-gates.md](docs/reference/push-gates.md) |
| Remote runners | [reference/remote-runners.md](docs/reference/remote-runners.md), [placement](docs/reference/runner-placement.md), [dependencies](docs/reference/runner-dependencies.md), [rebalance](docs/reference/runner-rebalance.md), [lifecycle](docs/reference/runner-lifecycle.md), [resources](docs/reference/runner-resources.md), [pull transport](docs/reference/pull-transport.md), [remote run lifecycle](docs/reference/remote-run-lifecycle.md), [lane environment](docs/reference/lane-environment.md) |
| Watchdogs, deadlines and reaping | [reference/watchdogs-and-reaping.md](docs/reference/watchdogs-and-reaping.md) |
| State, node flags, `lane gc` | [reference/state-and-gc.md](docs/reference/state-and-gc.md) |
| `lane-store`, `lane report` | [reference/lane-store.md](docs/reference/lane-store.md), [reference/reports.md](docs/reference/reports.md) |
| Something is stuck or orphaned | [guides/troubleshooting.md](docs/guides/troubleshooting.md) |
| Testing hooks, running this repo's tests | [guides/testing.md](docs/guides/testing.md) |
| The queue database | [guides/lane-dispatch-db-runbook.md](docs/guides/lane-dispatch-db-runbook.md) |

## License

[MIT](./LICENSE)
