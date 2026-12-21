# Reference

How lane-broker behaves: commands, config keys, scheduling, remote runners, exit codes, state and reports.

<!-- doc-index:begin -->
| Doc | Kind | Summary |
|---|---|---|
| [cli.md](cli.md) | reference | Every lane and lane-store command with its flags, the lane run flag table, lane status output and the lane capabilities output |
| [config-overlays-and-bosun.md](config-overlays-and-bosun.md) | reference | Per-host config overlays, the bosun module manifest and how a node runs lane-broker under bosun |
| [config.md](config.md) | reference | Every key of the lane-broker config file, its default and what it changes |
| [cpu-claims.md](cpu-claims.md) | reference | Elastic CPU claims, right-sized requests and the unapproved CPU cap |
| [exclusive-lanes.md](exclusive-lanes.md) | reference | Running a command with the whole host to itself: the exclusive flag and what it guarantees |
| [exit-codes.md](exit-codes.md) | reference | The exit codes lane run and the other lane and lane-store commands return, and what each means |
| [history-and-suggest.md](history-and-suggest.md) | reference | The history.jsonl record schema, observed CPU, the OVERRUN flag and lane suggest |
| [lane-environment.md](lane-environment.md) | reference | The environment a lane command sees, and how client credentials are kept from a local command |
| [lane-store.md](lane-store.md) | reference | The content-addressed snapshot store behind detached submit: what it holds and how it is run |
| [priority.md](priority.md) | reference | Tier admission, priority tiers, ordered selection, migration, the high cap and re-tiering a queued ticket |
| [pull-transport.md](pull-transport.md) | reference | The pull transport configuration and the pull agent client core |
| [push-gates.md](push-gates.md) | reference | What a push gate is, how it is stamped, superseded and queued, and what a hook must do |
| [remote-run-lifecycle.md](remote-run-lifecycle.md) | reference | Returning files from a remote run, the queue timeout and what happens when the ssh session drops |
| [remote-runners.md](remote-runners.md) | reference | How a lane runs on a remote runner: transport, setup, queue dispatch and what a runner needs |
| [reports.md](reports.md) | reference | The lane report subcommands: cost, losses, phases and placement |
| [result-cache.md](result-cache.md) | reference | The estimates engine, the result cache and the known-red refusal |
| [runner-dependencies.md](runner-dependencies.md) | reference | Dependencies and setup on a runner, and the installed-deps cache |
| [runner-lifecycle.md](runner-lifecycle.md) | reference | Runners scheduled off, and taking a runner out of rotation |
| [runner-placement.md](runner-placement.md) | reference | Requires, capability tags, pinning, avoiding a runner, placement constraints and prewarming |
| [runner-rebalance.md](runner-rebalance.md) | reference | How queued work moves between runners, and what decides a move |
| [runner-resources.md](runner-resources.md) | reference | Enforced CPU and memory leases, the execution ceiling and dispatch-only hosts and nodes |
| [scheduling.md](scheduling.md) | reference | When a queued ticket starts: the admission conditions, caps, reservations and ordering |
| [state-and-gc.md](state-and-gc.md) | reference | The node runtime flags, the state directory and what lane gc collects |
| [watchdogs-and-reaping.md](watchdogs-and-reaping.md) | reference | No-progress, silence, spawn and run deadlines, the pull-lane guard, and group and descendant reaping |
| [work-classes.md](work-classes.md) | reference | The test and sim lane classes and the per-machine reservation caps on sim |
<!-- doc-index:end -->
