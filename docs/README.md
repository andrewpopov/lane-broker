# Docs

| Folder | What it holds | Default kind |
|---|---|---|
| [architecture/](architecture/README.md) | How lane-broker is built: components, topology, data stores, flows | architecture |
| [reference/](reference/README.md) | The CLI, config keys, scheduling, remote runners, exit codes, state and reports | reference |
| [guides/](guides/README.md) | How to operate, release, recover, test and troubleshoot lane-broker | guide |

## Anchors

| Question | Doc |
|---|---|
| How do I work in this repo? | [`.agents/project-guidelines.md`](../.agents/project-guidelines.md) |
| Where are things? | this map |
| How is it built? | [architecture/overview.md](architecture/overview.md) |
| How is it built, gated, released, run, rolled back and recovered? | [guides/operations.md](guides/operations.md) |
| What does each command, config key and exit code do? | [reference/cli.md](reference/cli.md), [reference/config.md](reference/config.md), [reference/exit-codes.md](reference/exit-codes.md) |

This package has no UI, no screens and no user-facing features, so it has no design system, screens or feature docs, and no `architecture/rules.md`. The rulebook holds the rules.

## Where does X go

- What a flag, config key, exit code or scheduler rule means: `reference/`.
- How the code is built, which process runs where, what owns which store: `architecture/overview.md`.
- How to set up, migrate or operate the queue database, add a runner, release, roll back, recover from a failure or run the tests: `guides/`.
- A change to what a release does: a fragment in `changes/`, not a doc.

## Find a topic

| You want | Read |
|---|---|
| Every `lane` and `lane-store` command and flag, `lane status` output, `lane capabilities --json` | [reference/cli.md](reference/cli.md) |
| Exit codes | [reference/exit-codes.md](reference/exit-codes.md) |
| A config key or an environment variable | [reference/config.md](reference/config.md), [config overlays and bosun](reference/config-overlays-and-bosun.md) |
| How admission and ordering work | [scheduling](reference/scheduling.md), [CPU claims](reference/cpu-claims.md), [priority](reference/priority.md), [work classes](reference/work-classes.md), [exclusive lanes](reference/exclusive-lanes.md) |
| History, `lane suggest`, the result cache | [history and suggest](reference/history-and-suggest.md), [result cache](reference/result-cache.md) |
| Push gates | [push gates](reference/push-gates.md) |
| Remote runners | [remote runners](reference/remote-runners.md), [placement](reference/runner-placement.md), [dependencies](reference/runner-dependencies.md), [rebalance](reference/runner-rebalance.md), [lifecycle](reference/runner-lifecycle.md), [resources](reference/runner-resources.md), [pull transport](reference/pull-transport.md), [remote run lifecycle](reference/remote-run-lifecycle.md), [lane environment](reference/lane-environment.md) |
| Watchdogs, deadlines and reaping | [watchdogs and reaping](reference/watchdogs-and-reaping.md) |
| State, node flags, `lane gc` | [state and gc](reference/state-and-gc.md) |
| `lane-store`, `lane report` | [lane-store](reference/lane-store.md), [reports](reference/reports.md) |
| Something is stuck or orphaned | [troubleshooting](guides/troubleshooting.md), [operations runbooks](guides/operations.md#runbooks) |
| Testing hooks, running this repo's tests | [testing](guides/testing.md) |
| The queue database | [lane_dispatch database runbook](guides/lane-dispatch-db-runbook.md) |
