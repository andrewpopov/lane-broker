---
kind: guide
summary: "How lane-broker is built, gated, released, installed, upgraded, rolled back, monitored and recovered"
reviewed: 2026-12-20
---
# lane-broker operations

This guide covers the package, its runner agents, the snapshot store and the queue database timers. How the parts fit is in [the overview](../architecture/overview.md). The queue database itself has its own runbook: [lane_dispatch database setup](lane-dispatch-db-runbook.md).

## Environments

| Environment | Where | Who changes it |
|---|---|---|
| Development checkout | A worktree of this repo on a Mac or Linux host. `npm run hooks` once turns on the pre-push gate. | Any contributor. |
| PR CI and master verify | Runners that carry the tags `pg` and `fullrun` (`.lane-broker.json`, lanes `pr` and `train`). The merge train drives them (`.train.json`). | The train. |
| Submitter | Every host that runs `lane run`. Config in `~/.config/lane-broker`, state in `~/.cache/lane-broker`. | The host's operator. |
| Runner | A host that runs `lane agent` (pull) or accepts `remote-exec` over ssh (push). | The host's operator, through bosun on most hosts. |
| Queue host | pitelite: Postgres `lane_queue_db`, the reap timer, the pull gc timer. | The database administrator ([runbook](lane-dispatch-db-runbook.md)). |
| Store host | Hosts that run `lane-store` (primary and replica). | The operator, from the templates in `ops/lane-store/`. |

Which fleet host plays which role is recorded in agent_brain (`knowledge/fleet-topology.md`, `knowledge/fleet-tool-versions.md`, `knowledge/lane-broker.md`), not here.

## Build and gates

There is no build step. The package ships its source.

| What | Command |
|---|---|
| Syntax check (parse errors only) | `npm run lint` |
| Pre-push gate (lint only, takes no lane) | `npm run verify:fast` |
| Full suite through the broker | `npm run verify`, which is `npm run lint && sh scripts/verify-suite.sh` and runs `lane run --repo lane-broker --lane verify -- npm test` |
| One test file | `lane run --repo lane-broker --lane verify -- sh scripts/test-run.sh tests/<file>.test.js` |
| Scale, perf and soak (`tests/heavy/`) | `npm run test:heavy`. Run only by the master verify. |
| PR CI | `sh scripts/train-gate.sh`, 8 shards, batched up to 4 PRs (`.train.json` `prCi`) |
| Master verify | `sh scripts/train-gate.sh heavy`, 1 shard (`.train.json` top-level `command`) |

Details of the test hooks and the flake retry are in [testing](testing.md). A test file that needs Postgres starts with `// @requires pg`. `scripts/check-requirements.js` exits `78` when a runner lacks a required capability, and the train retries elsewhere.

A PR that edits `scripts/train-gate.sh` or `.lane-broker.json` (the `gatePaths`) is not landable by the train. It lands on the operator path.

## Release and deploy

1. Add `changes/<name>.md` to the PR with `bump: patch|minor|major` ([changes/README.md](../../changes/README.md)). Do not edit the version, `npm-shrinkwrap.json` or `CHANGELOG.md`.
2. Land the PR with `train pr add <pr>`. Follow it with `train pr wait <pr>`.
3. The train raises the version by the largest bump, writes the `## <version>` section of `CHANGELOG.md`, rewrites `/version` in `package.json` and `npm-shrinkwrap.json`, deletes the fragments, tests that tree, pushes it and tags `v<version>` (`.train.json` `release`).
4. The fleet registry publishes versions it is missing from the `v*` tags (`knowledge/package-registry.md` in agent_brain: `registry-publish.timer` on pitelite, every 5 minutes). Versions are immutable.
5. Read the published version: `npm view @andrewpopov/lane-broker version --registry https://npm.tail615381.ts.net/`.

Nothing deploys by itself. A consumer picks up a version when its pin moves. The pins are in agent_brain: `install.sh` (`LANE_BROKER_PIN`), `ops/pitelite-controller/tools.manifest` for pitelite, and the bosun node configs under `global/fleet/nodes/` for hosts that run `lane` as a bosun module. The fleet owner doc is `knowledge/fleet-tool-versions.md`. `global/bin/fleet-versions` prints installed against registry latest for every host.

Upgrade every runner before a repo adopts a feature of the new version. Mixed versions break placement.

## Install and upgrade on a host

Install from the registry, with the registry flag. The `@andrewpopov/bosun` dependency is served only by the fleet registry, and without the flag the install fails with a 404.

A first install, on a host with no `lane` yet, has nothing to pause:

```sh
V=$(npm view @andrewpopov/lane-broker version --registry https://npm.tail615381.ts.net/)
npm i -g @andrewpopov/lane-broker@$V --registry https://npm.tail615381.ts.net/
```

For upgrades and rollbacks, pause admission and wait until all running lanes finish. Choose a pause long enough to cover both the wait and the install. The following function polls `lane status` and stops the recipe if status fails or the pause ends during the wait. Define it in the shell where you run the recipe.

```sh
wait_for_paused_lanes() {
  while :; do
    status=$(lane status --json) || return 1
    idle=$(printf '%s\n' "$status" | node -e '
      const status = JSON.parse(require("node:fs").readFileSync(0, "utf8"));
      if (!status.paused || (status.pausedUntil && !(Date.parse(status.pausedUntil) > Date.now()))) {
        console.error("The maintenance pause has ended. Stop before installing.");
        process.exit(1);
      }
      console.log(status.running.length === 0 ? "idle" : "busy");
    ') || return 1
    [ "$idle" = idle ] && return 0
    sleep 5 || return 1
  done
}
```

The subshell resumes admission when it exits. It arms the trap only after the pause succeeds.

```sh
(
  V=$(npm view @andrewpopov/lane-broker version --registry https://npm.tail615381.ts.net/) || exit 1
  lane pause 'upgrade' --expires 1h || exit 1
  trap 'lane resume' EXIT
  wait_for_paused_lanes || exit 1
  npm i -g @andrewpopov/lane-broker@"$V" --registry https://npm.tail615381.ts.net/
)
```

If the install takes longer than the pause, tests start again at its end. An older `lane` (before PKG-756) takes `--expires 1h` as part of the reason and pauses until `lane resume`, which the trap runs.

If the registry is unreachable, pack the tag first. Set `V` to the desired version. For a first install, run the tarball install directly. For an upgrade, omit the registry version lookup and replace the registry install command in the recipe above with the tarball install. Never run `npm install -g github:owner/repo#tag` directly: on npm 11.9.0 with node 24 that form can exit 0 and leave a dangling symlink into npm's git-clone cache, an empty package directory with no `bin/lane.js`.

```sh
tmp=$(mktemp -d)
(cd "$tmp" && npm pack "github:andrewpopov/lane-broker#v$V")
```

The tarball install command is `npm install -g "$tmp"/*.tgz "--@andrewpopov:registry=https://npm.tail615381.ts.net/"`. Remove the temporary directory after the install.

- Pause intake, then wait until nothing is RUNNING (`lane status`). `npm install -g` replaces the package directory, and a process that lazily imports a module afterwards fails: a supervisor exits with `supervisor exited unexpectedly with no result`, and `lane wait`, `lane cancel` and `lane reconcile` load `pull-recover` and `pull-services` on first use. Do not rely on a running lane keeping the code it loaded. An exclusive maintenance lane is the other safe form: `lane run --exclusive --exclusive-purpose upgrade --exclusive-deadline 20m --lane upgrade -- <install command>`.
- After draining, restart all resident broker processes including the pull agent. Older processes can still reap live leases after clock corrections.
- Verify by running it, not by reading a version: `npm ls -g @andrewpopov/lane-broker` still shows the right version on a broken install. `lane --help` must work, `lane --version` must print the new version, and `lane status` must show `pause: not paused`. A correct version string can sit on a stale or broken package directory.
- A running `lane agent` keeps the code it loaded. Restart the agent through its supervisor after an upgrade (bosun restarts the `lane` child when its pin changes).
- On pitelite, `lane` belongs to the `train` user under `/data/train/npm-global`. Add `--prefix /data/train/npm-global`, or the install targets `/usr/lib` and fails with EACCES.
- A host with a bosun-managed `lane` module changes `manifest.version` and `integrity` in its bosun config instead of running `npm`. The commands are in `knowledge/fleet-tool-versions.md`.
- Keep one install source per host. A second `npm -g` prefix on PATH shadows the one the service runs.

A new pull runner needs its database role, `pg_hba` entry, RustFS user and agent files first: `node ops/runner/lane-runner-admin.js add <host> --ip <tailnet IPv4> ...` (see [the runbook](lane-dispatch-db-runbook.md#adding-and-removing-a-pull-runner)). A node under bosun is prepared by `lane node-setup` (`bosun/lane.yaml` `setup`). The Windows shutdown drain is installed from `ops/windows-shutdown-drain/README.md`.

The templates under `ops/` are not installed by this package, and their `ExecStart` paths (`/opt/lane-broker/bin/...`) are stale: no host has `/opt/lane-broker` (checked pitelite and bigpi on 2026-12-21; skybox did not answer).
The one live unit is `lane-pull-gc` on pitelite, installed by agent_brain's `ops/pitelite-controller/provision.sh --install-pull-gc` from its own copy at `/opt/lane-pull-gc/lane-broker`.
To upgrade it, bump lane-broker in `train`'s npm prefix, then run `sudo bash ops/pitelite-controller/provision.sh --install-pull-gc` in agent_brain on pitelite; it re-copies the package (`agent_brain/ops/pitelite-controller/README.md`, BRAIN-5148).

| Unit | Installs on | Schedule |
|---|---|---|
| `ops/pull/lane-dispatch-reap.service` and `.timer` | The queue host, as `postgres`; script at `/opt/lane-dispatch-reap/lane-dispatch-reap.sh` | 30 s after boot, then every 15 s |
| `ops/pull/lane-pull-gc.service` and `.timer` | The train host, as `train` | Hourly, up to 120 s random delay |
| `ops/lane-store/lane-store.service` | The primary store host, as `lane-store` | Always on, `Restart=on-failure` |
| `ops/lane-store/lane-store-replica.service` | The replica host | Always on |
| `ops/lane-store/lane-store-compare.service` and `.timer` | The primary host | Sundays 03:30, up to 30 min random delay |

## Config and secrets

Names only. No value is ever written in a doc or in the repo. Key lists are in [config](../reference/config.md).

| Name | What | Where it lives |
|---|---|---|
| `config.json`, `config.d/*.json` | Global config and live-reload overlays | `$LANE_BROKER_HOME` (default `~/.config/lane-broker`) |
| `.lane-broker.json` | Repo lanes | The repo's default branch (or the worktree with `LANE_BROKER_CONFIG_FROM=worktree`) |
| `config.json`, `password`, `ca.pem`, `rustfs.env` | Pull agent config, queue login password, queue CA, RustFS credentials (`RUSTFS_ACCESS_KEY`, `RUSTFS_SECRET_KEY`) | `~/.config/lane-agent/` on each runner, mode `0600`, owned by the agent's uid. Under a root bosun they sit in the `agent-password`, `ca` and `rustfs-env` slots. |
| `gc-admin.pass` | The `lane_admin_pitelite` login password for `lane pull gc` | `/etc/lane-pull/gc-admin.pass`, passed to the unit by `LoadCredential` |
| `LANE_QUEUE_URL` | Admin URL of the reap script | The unit's `Environment=` line (Unix socket, peer auth, no password) |
| `LANE_STORE_SECRET`, `LANE_STORE_REPLICA_TOKEN` | Store token secret and replica token | `/etc/lane-store/env` |
| `LANE_STORE_ADMIN_TOKEN` | Token for `lane-store compare` | `/etc/lane-store/compare.env` |
| `LANE_RUNNER_ADMIN_BOT_VAULT` | The vault id `lane-runner-admin` looks up | The admin's shell; the role passwords and RustFS keys are 1Password items named `lane-agent <host>` |
| `registry` auth | `@andrewpopov:registry=https://npm.tail615381.ts.net/` | `.npmrc` in this repo (no token) |

## Health checks and alerts

| Check | Command or source | Healthy |
|---|---|---|
| Local broker | `lane status` (add `--json --no-reconcile` for a collector) | No `lockError`, `pause: not paused`, no ORPHANED lease |
| Runners | `lane runner status` | Each runner `up` with a recent last-ok age (other states: `offline`, `off-schedule`, `unreachable`, `down`). `lane runner watch` must run every 60 s on a submitter. |
| Pull storage (RustFS lifecycle and blob gc; does not contact Postgres) | `lane pull check` | Exit `0`; `refusals` empty |
| Queue reachable from a submitter | `lane doctor --dispatch-only` (checks `submit-principal-reaches-queue` among others) | Every line `PASS` |
| Queue reachable from a runner | `lane agent --check` on the runner (logs in to Postgres, then reads and writes RustFS) | Every line `ok`, exit `0` |
| Runner agent, live | `lane-agent.prom` in the bosun textfile dir (`lane_agent_last_tick_timestamp_seconds`, `lane_agent_listen_up`, `lane_agent_registered`, `lane_agent_executions`) | Bosun readiness (`bosun/lane.yaml`: `textfile-fresh`, 120 s) stays ready |
| Claimable work | `lane agent --claimable` | A number; `1` or more with idle runners means claims are stuck |
| Snapshot store | `GET /metrics` on the store (`lane_store_replicated_seq`, `lane_store_journal_head_seq`, `lane_store_replication_failed_rounds`, `lane_store_lost_objects`, `lane_store_bytes`, `oldest_unreplicated_object_age_seconds`) | `lane_store_lost_objects` is `0`; replication age stays below the replica grace (336 h) |
| Store replica | The weekly `lane-store compare --deep` unit | Exit `0` (exit `2` is divergence or a lost object) |
| Queue reaper | `systemctl status lane-dispatch-reap.timer` on the queue host | Fires every 15 s; the unit exits `0` |
| Queue retention | `systemctl status lane-pull-gc.timer` on the train host | Last run exit `0` |

Dashboards and alert rules are not stored in this repo. The store's replication-age metric is the signal behind the replica alert. The agent's textfile feeds the node's bosun and Grafana setup (agent_brain `knowledge/` owns them).

## Rollback

Set `V` to the previous version and use the same [wait function as for an upgrade](#install-and-upgrade-on-a-host). Registry versions are immutable, so every older version stays available.

```sh
(
  : "${V:?set V to the previous version}"
  lane pause 'rollback' --expires 1h || exit 1
  trap 'lane resume' EXIT
  wait_for_paused_lanes || exit 1
  npm i -g @andrewpopov/lane-broker@"$V" --registry https://npm.tail615381.ts.net/
)
```

A version before PKG-756 reads a timed pause file as a pause with no end, even after its end has passed; the trap's `lane resume` removes it.

On a bosun host, put the previous `manifest.version` and `integrity` back and apply the config. On pitelite, put the previous version back in `ops/pitelite-controller/tools.manifest` (agent_brain) and re-run its `provision.sh` with the previous tarballs. Restart each `lane agent` after the install. Verify with `lane --version`, `lane status` and `lane agent --check`.

What a rollback leaves behind:

| State | Survives a downgrade? | Why |
|---|---|---|
| State root files (leases, results, `history.jsonl`, logs) | Yes | Plain files. A reader ignores a field it does not know. |
| `lane migrate-scheduler` fence (`queue-v2/`, scheduler fence, `fairness-v2.json`) | **No.** A version without the fence breaks on the state root. | The migration replaces `queue/` with a fence file. Old code's `mkdir queue` and every queue write fail with EEXIST or ENOTDIR (`src/migrate.js`, `src/state.js`). Do not roll back past the version that added `lane migrate-scheduler` on a migrated host. |
| Queue database schema (`sql/lane/migrations/001` to `020`) | Yes, nothing is undone | Migrations only move forward. There are no down scripts. `applyMigrations` in an older checkout refuses a database whose version it has no file for. Functions keep older call forms, so an older agent still claims (`ld_claim` takes the 4-argument form), and the queue answers `upgrade` to a runner below `protocol_min()` (`1`). |
| Config keys of a newer version | Mostly ignored | The global and repo loaders do not refuse an unknown top-level key, so an older version silently drops a setting it lacks. They do refuse an unknown key inside `classes` and `localWindow`, a hook key, and `remoteExclusive`. The agent config refuses any unknown field. |
| A drain somebody set, after a shutdown drain and a restart | **No** | It is kept inside the shutdown marker (`kept` in `remote-drain.json`), which an older version ignores, so the runner takes work. Reapply the drain before rolling back as described below. |
| Pull tickets in flight | Yes | They live in the queue database and RustFS. A rolled-back agent finishes or the reaper settles them lost (30 minutes after the last heartbeat). |

Before rolling back, use the current version's `lane hold list` to find the restored drain's reason and end. Reapply it with `lane drain "<reason>" --expires <end>`. Add `--keep` if the restored drain was a keep drain. Older versions read a keep drain as one with no expiry. If the old review time is overdue or the drain has no end, choose a future review time within the machine hold limit. Check `lane hold list` again and confirm the drain is in force with the intended reason, end and keep setting before rolling back.

## Runbooks

### The state store is unreadable

Symptoms: `lane status` prints `lockError` and exits `1`; `lane result <id>` exits `84`; `lane run` waits and prints `lock-timeout: ... still waiting, retrying`.

1. Run `lane status --json --no-reconcile` and read `lockError`. A `holderPid` that is alive means a busy holder: wait, or find that process. The lock is held for short critical sections, and a timeout behind a live holder is contention, not corruption.
2. `lockError.code` `EACCES` means the state root (`$LANE_BROKER_STATE`, default `~/.cache/lane-broker`) belongs to another user. Fix the owner or point `LANE_BROKER_STATE` at the right directory. A dead holder's lock is reclaimed on the next acquire.
3. `readOnly: true` with exit `0` means a read-only mount (EROFS). The broker reads and reports but writes nothing. Mount the state root read-write.
4. A lease, result or ticket record that cannot be parsed stops admission for that record on purpose (`UnreadableRecordError`). Read the named file under `leases/` or `results/`. Remove a lease only after its supervisor and process group are dead; `lane cancel <id>` does this safely.
5. Disk full: `lane gc --dry-run`, then `lane gc`. See [state and gc](../reference/state-and-gc.md#garbage-collection).

### A host or runner is down

1. `lane runner status` shows the state and last-ok age of every runner. A runner whose last ping failed is `unreachable`, and `down` once that has lasted `runnerDownAfterMs` (300000); placement then skips it.
2. Stop sending it work: `lane runner offline <name>`. This writes the state file and leaves config untouched. `lane runner online <name>` clears it.
3. Settle what was on it: `lane reconcile --now`. An attempt whose runner stays unreachable settles lost after `runnerLostAfterMs` (7200000, 2 hours), or at once, without contacting the runner, for a runner marked offline. One that still will not settle: `lane cancel --force-settle <id>` (it makes no call to the runner, so remote work may continue).
4. A pull runner: on the host run `lane agent --check`, then restart its supervisor. The queue reaper returns an expired claim to the queue and settles a running ticket lost 30 minutes after its last heartbeat. A runner that stops polling for 120 s is no longer placeable.
5. A planned stop: `lane drain "reason" --expires 4h` before it (a reason and an end are required), `lane undrain` after. On a Windows host, `lane-shutdown-drain.ps1` does it at shutdown (`ops/windows-shutdown-drain/README.md`).
6. The queue database down: prove it with `lane agent --check` (runner) or `lane doctor --dispatch-only` (submitter); `lane pull check` does not reach Postgres. A submitter refuses a pull-only placement it could not queue with exit `75` (queue not reached, nothing enqueued, retry is safe). Exit `76` means the queue was reached and decided that no runner fits. With `lanePull.localFallbackWhenUnreachable: true` a host that is not dispatch-only runs the ticket itself after `lanePull.localFallbackAfterMs` (600000). Restore and failover are in [the runbook](lane-dispatch-db-runbook.md#restores).

### A daemon is stuck

**`lane agent`.**

1. Read `<remoteRoot>/agent/status.json` (the owner writes it each tick) and the `lane_agent_last_tick_timestamp_seconds` metric. A stale tick with a live process is a stuck agent.
2. Send SIGTERM through the supervisor (`bosun` restarts a `restart: always` child). The agent stops claiming and exits when its stop finishes, or after 55 s with `lane agent: stop did not finish within ... ms; exiting anyway`. Running executions keep running; a new agent adopts them.
3. `lane agent` refuses to start while `<remoteRoot>/agent/owner.json` names a live process. A dead owner is taken over. A start that fails with "owned" means a second agent is running: find it with `ps`.

**A supervisor or a lane.** `lane status` shows RUNNING or ORPHANED. `lane cancel <id>` terminates the process group, waits, kills and releases the lease. If the supervisor is alive but unresponsive, `lane cancel` exits `1` and reports the lease as still held. See [troubleshooting](troubleshooting.md).

**A migration that never finishes.** `lane migrate-scheduler --when-idle` times out after 6 h (`--timeout`) and removes its `draining` marker. A paused broker with queued tickets never drains: `lane resume` first.

**`lane-store` down.** Nothing in the run path breaks: `lane run` does not call the store today. Check `systemctl status lane-store` and `GET http://<tailnet ip>:7480/metrics`, and restart the unit.

**`lane-store`.** It exits `70` when another process takes the store lock. A lost object (`lane_store_lost_objects` above `0`) is repaired by re-uploading the blob or fetching it from the replica ([lane-store](../reference/lane-store.md)). An unrecognised `replication.json` refuses to start: `lane-store rebuild-watermark --root DIR --seq N`.

## Backups and data recovery

| Data | Backup | Restore |
|---|---|---|
| Queue database | Owned by the Postgres host (agent_brain `knowledge/lane-pull-dispatch.md`). Pull ledgers under `pull-ledger/` are kept `lanePull.ledgerRetentionMs` (45 days, at least 35) to match the queue's backup retention. | [Restores](lane-dispatch-db-runbook.md#restores): a restore settles every non-terminal ticket lost, and the caller resubmits. |
| Snapshot store | The replica (`lane-store serve --replica`), compared weekly. | Re-upload from the replica as in [lane-store](../reference/lane-store.md). |
| State root | None. Leases and queue are working state; `history.jsonl` feeds reports and estimates only. | A lost state root starts empty. |
| Config | In the host's own config management (bosun config, `global/fleet/nodes/`). | Re-apply it. |

## How we got here

- 2026-12-20: created from the code and `.train.json` as part of the system manual (BRAIN-5105, BRAIN-5113).
