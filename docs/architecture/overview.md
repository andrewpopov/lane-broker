---
kind: architecture
summary: "How lane-broker is built: the CLI, the supervisor, the runner agent and the stores, where each runs, what each owns, and the main flows"
reviewed: 2026-12-20
---
# lane-broker overview

`@andrewpopov/lane-broker` is a machine-wide test-lane coordinator. A caller runs `lane run -- <command>`. The broker decides when the command may start on this host or on a remote runner, runs it, and returns its exit code. The package ships two commands (`bin/lane.js`, `bin/lane-store.js`), systemd and bosun templates, and the SQL of the queue database. Commands and flags are in [the CLI reference](../reference/cli.md). How it is built, released and run is in [operations](../guides/operations.md).

## Components

Plain JavaScript ES modules (`"type": "module"`, Node 20 or later). No build step: `files` in `package.json` ships `bin`, `bosun`, `ops`, `sql`, `docs`, `src` and `npm-shrinkwrap.json` as written.

| Component | Code | Job |
|---|---|---|
| CLI | `bin/lane.js` | Parses the command line and calls one `*Command` function per subcommand. Hidden `remote-*` subcommands serve a client that reaches a runner over ssh. |
| Run client | `src/run.js`, `src/resources.js`, `src/result-cache.js` | Resolves the ticket (repo identity, lane config, priority, resources), answers from the result cache or the known-red refusal, then enqueues and waits on the supervisor's result file. |
| Config | `src/config.js`, `src/config-effective.js` | Loads and validates the global config, its `config.d` overlays and the repo's `.lane-broker.json` ([config reference](../reference/config.md)). |
| Scheduler and admission | `src/scheduler.js`, `src/admission.js`, `src/priority.js`, `src/fairness.js`, `src/allocation.js`, `src/classes.js` | Decides whether a queued ticket may start: conflicts, caps, CPU and memory budgets, priority tiers, backfill ([scheduling](../reference/scheduling.md)). |
| Supervisor | `src/supervisor.js`, `src/descendants.js`, `src/no-progress.js` | A detached process per ticket. It polls admission, takes the lease, spawns the command, applies the watchdogs, reaps the process group and publishes the result ([watchdogs](../reference/watchdogs-and-reaping.md)). |
| State | `src/state.js`, `src/lease.js`, `src/gc.js`, `src/reconcile-sweep.js` | The state root: file layout, the global lock, leases, results, history, garbage collection and the ORPHANED-REMOTE sweep ([state and gc](../reference/state-and-gc.md)). |
| Status and control | `src/status.js`, `src/cancel.js`, `src/wait.js`, `src/pause.js`, `src/retier.js`, `src/migrate.js` | `lane status`, `cancel`, `wait`, `pause`, `drain`, `priority` and `migrate-scheduler`. |
| Push transport | `src/remote-client.js`, `src/remote-runner.js`, `src/remote-pipeline.js`, `src/remote-relay.js` | The client sends a snapshot to a runner over ssh and `remote-exec` runs it there ([remote runners](../reference/remote-runners.md)). |
| Pull transport | `src/pull-*.js`, `src/queue-client.js`, `src/s3-client.js` | The client enqueues a ticket in the queue database and uploads the snapshot to RustFS ([pull transport](../reference/pull-transport.md)). |
| Runner agent | `src/agent/` | `lane agent`: a daemon that claims tickets from the queue, fetches the snapshot, runs the command through a local supervisor and uploads the result. |
| Runner control | `src/runner-watch.js`, `src/runner-offline.js`, `src/runner-prewarm.js`, `src/node-setup.js`, `src/agent/drain-hook.js` | Heartbeats, offline marks, prewarm, node preparation and the bosun drain hook ([runner lifecycle](../reference/runner-lifecycle.md)). |
| Snapshot store | `src/store/`, `bin/lane-store.js` | A content-addressed HTTP store for snapshots, with an optional replica ([lane-store](../reference/lane-store.md)). Not wired into `lane run`: only `src/store/` uses its client, so no run depends on it today. Listens on port 7480 (`ops/lane-store/*.service`). |
| Queue database SQL | `sql/lane/migrations/`, `sql/lane/functions.sql`, `sql/lane/functions-focus.sql`, `src/lane-db.js` | The `lane_dispatch` schema and the `ld_*` functions ([queue database runbook](../guides/lane-dispatch-db-runbook.md)). |
| Runner admin | `ops/runner/lane-runner-admin.js`, `ops/runner/runner-admin-lib.js` | Creates and removes a pull runner's database role, `pg_hba` entry and RustFS user. |
| Reports | `src/cost-report.js`, `src/losses-report.js`, `src/phases-report.js`, `src/placement-report.js`, `src/suggest.js`, `src/estimates*.js` | Read `history.jsonl` ([reports](../reference/reports.md), [history](../reference/history-and-suggest.md)). |

Boundaries:

- Everything the CLI does goes through the state root. Processes share no memory: the CLI, a supervisor and `lane status` coordinate through files under one lock (`src/state.js`).
- The queue database is reached only through `src/queue-client.js` (submitters) and `src/agent/ld-client.js` (runners). Both call `ld_*` functions and never touch the tables.
- `@andrewpopov/bosun/module` supplies the over-budget policy and process liveness helpers (`src/over-budget.js`, `src/process-liveness.js`, `src/agent/budget.js`).
- Several modules are larger than 1,000 lines (`src/supervisor.js`, `src/scheduler.js`, `src/deps-cache.js`, `src/config.js`, `src/remote-client.js`). They may only shrink.

## Runtime topology

| Process | Where | How it starts | State it owns |
|---|---|---|---|
| `lane run` | Any host with the CLI | The caller | None; it waits on the supervisor's result file. |
| Supervisor (one per ticket) | The host that runs the lane | Spawned detached by `lane run` or by the agent | Its lease, log and result under the state root. It outlives a killed `lane run`. |
| `lane agent` | Each pull runner | A bosun module (`bosun/lane.yaml`: `lane.js agent`, restart `always`, SIGTERM stop with a 60 s deadline), or a hand-made LaunchDaemon on a Mac | `<remoteRoot>/agent/owner.json`, `status.json` and `executions/`. One owner per remote root. |
| `lane runner watch` | Each submitter, scheduled every 60 s | A timer or cron the operator sets | `runner-unreachable.json` in the state root. |
| `lane-store serve` | The snapshot store host (primary and optional replica) | `ops/lane-store/lane-store.service` and `lane-store-replica.service` (templates, not installed by this package) | The store root (`--root`), `journal.log`, `replication.json`. |
| `lane-store compare` | The primary's host | `lane-store-compare.timer`, Sundays 03:30 with up to 30 min delay | None. |
| `lane-dispatch-reap` | The queue database host (pitelite) | `ops/pull/lane-dispatch-reap.timer`: 30 s after boot, then every 15 s | None; it calls `ld_reap` and `ld_guard`. |
| `lane pull gc` | The train host (pitelite, user `train`) | `ops/pull/lane-pull-gc.timer`, hourly with up to 120 s delay | None; it deletes expired objects and rows. |
| `lane-shutdown-drain.ps1` | A Windows host that runs a WSL runner | A logon scheduled task | None ([ops/windows-shutdown-drain/README.md](../../ops/windows-shutdown-drain/README.md)). |

Default paths, from `src/config.js`, `src/state.js` and `src/agent/config.js`:

| Path | Default | Override |
|---|---|---|
| Broker config directory (`config.json`, `config.d/`) | `~/.config/lane-broker` | `LANE_BROKER_HOME` |
| State root (leases, queue, logs, results, `history.jsonl`) | `~/.cache/lane-broker` | `LANE_BROKER_STATE` |
| Agent config directory | `~/.config/lane-agent` | `--config <dir>` |
| Remote root (push runner tickets, agent state) | `~/.cache/lane-broker/remote` (`defaultRemoteRoot()` in `src/remote-runner.js`) | `--root <dir>` |

Which fleet host runs which role is not in this repo. The fleet docs own it (`knowledge/fleet-topology.md` and `knowledge/lane-broker.md` in agent_brain).

## Data stores

| Store | Owner | Schema or layout |
|---|---|---|
| State root | `src/state.js` (`paths()`) | `leases/`, `queue/` or `queue-v2/` (after `lane migrate-scheduler`), `logs/`, `results/`, `cancel/`, `expire/`, `withdraw/`, `pull/`, `pull-ledger/`, `waits/`, `history.jsonl`, `PAUSE`, `lock` and the gate and sample files. Files are written atomically; one global lock guards every read-modify-write. |
| Queue database `lane_queue_db` | `sql/lane/migrations/001` to `020`, `sql/lane/functions.sql`, `sql/lane/functions-focus.sql`; applied by `applyMigrations` in `src/lane-db.js` | Schemas `lane` (holds `schema_version`) and `lane_dispatch` (tickets, attempts, runners, principals, claim requests, log chunks). Postgres on pitelite, reached with TLS verify-full or a Unix socket. |
| Snapshot and output objects | RustFS (S3 API), reached by `src/s3-client.js` | Buckets `lane-snap` and `lane-out` (defaults, `lanePull.rustfs`). Runners read snapshots and write outputs under their host prefix. |
| Snapshot store | `src/store/objects.js`, `src/store/journal.js` | `blobs/ab/cd/<sha256>`, `manifests/<job>.json`, `journal.log`, `replication.json`. |
| Pull ledger | `src/pull-ledger.js` | `pull-ledger/<id>.json`, one acceptance entry per pull ticket, kept `lanePull.ledgerRetentionMs`. |
| Runner agent state | `src/agent/store.js` | `<remoteRoot>/agent/executions/<execId>.json`. |
| Deps cache | `src/deps-cache.js` | A per-runner cache of installed dependencies ([dependencies](../reference/runner-dependencies.md)). |

## External dependencies

| Dependency | Version | Pinned in | Used for |
|---|---|---|---|
| Node.js | `>=20` | `package.json` `engines` | Everything. |
| `@andrewpopov/bosun` | `1.16.6` | `package.json`, `npm-shrinkwrap.json` | Over-budget policy, process liveness, the budget client (`@andrewpopov/bosun/module`). Served only by the fleet registry. |
| `pg` | `^8.23.1` (locked `8.23.1`) | `package.json`, `npm-shrinkwrap.json` | The submitter and agent clients of the queue database. |
| `pg-connection-string` | `^2.14.1` (locked `2.14.1`) | `package.json`, `npm-shrinkwrap.json` | Parsing `laneQueueUrl`. |
| `js-yaml` | `^4.3.2` (dev, locked `4.3.2`) | `package.json` | Tests that read the bosun manifest. |
| `koffi` | `2.16.4` | `npm-shrinkwrap.json` | Transitive, through bosun. |
| Postgres | server version set by the host | the database host | The queue. |
| RustFS | server version set by the host | the object-store host | Snapshots and outputs. |
| Fleet npm registry | `https://npm.tail615381.ts.net/` | `.npmrc` | Install of `@andrewpopov/bosun` and of this package. |

## Main flows

**A local run.**

1. `lane run` resolves the repo identity and lane (`src/run.js`, `src/config.js`), then looks for a cached pass or a known-red refusal.
2. It enqueues a ticket in the state root and spawns a detached supervisor with the ticket in `LANE_BROKER_TICKET`.
3. The supervisor polls admission (`src/scheduler.js`) under the global lock until the ticket may start, then takes a lease.
4. It spawns the command (argv, no shell) with `LANE_BROKER_CPU_CORES`, `LANE_BROKER_MEMORY_BYTES` and the other lane variables, streams its output to the log and to `lane run`, and applies the watchdogs.
5. It publishes the result and history row, releases the lease and reaps the process group. `lane run` exits with the command's code.

**A remote run, pull transport.**

1. The submitter's supervisor asks `src/pull-placement.js` whether pull dispatch applies, uploads the snapshot to RustFS and calls `ld_enqueue` through `src/queue-client.js`.
2. A runner's `lane agent` claims the ticket with `ld_claim`, fetches the snapshot (`src/agent/fetch.js`), and runs the command through `remote-exec` and a local supervisor.
3. The agent heartbeats, uploads logs and artifacts (`src/agent/upload.js`) and settles the ticket. The submitter polls the queue, relays the result, and exits with the command's code.
4. The reaper (`lane-dispatch-reap`) returns an expired claim to the queue and settles a silent running ticket as lost after 30 minutes.

**A remote run, push transport.** The client sends the snapshot to a runner over ssh and calls the hidden `remote-exec` there. The result comes back over the same channel. `lane reconcile` and `lane runner watch` settle attempts whose channel dropped.

**A release.** A PR adds a `changes/<name>.md` fragment. The merge train cuts the version, the changelog and the `v<version>` tag, and the registry publishes from the tag ([operations](../guides/operations.md#release-and-deploy)).

## Diagram

```mermaid
flowchart LR
  caller["caller: lane run"] --> cli["bin/lane.js"]
  cli --> run["src/run.js"]
  run --> state[("state root: leases, queue, results, history")]
  run --> sup["supervisor (one per ticket)"]
  sup --> state
  sup --> cmd["the command"]
  sup -->|pull| qc["src/queue-client.js"]
  sup -->|push, ssh| rexec["remote-exec on a runner"]
  qc --> pg[("lane_queue_db, schema lane_dispatch")]
  sup -->|snapshot| s3[("RustFS: lane-snap, lane-out")]
  agent["lane agent on a runner"] --> pg
  agent --> s3
  agent --> rsup["runner supervisor"]
  rsup --> rcmd["the command"]
  reap["lane-dispatch-reap timer"] --> pg
  gc["lane pull gc timer"] --> pg
  gc --> s3
  store["lane-store serve"] -.-> replica["lane-store replica"]
```

## How we got here

- 2026-12-20: created from the code as part of the system manual (BRAIN-5105, BRAIN-5113).
