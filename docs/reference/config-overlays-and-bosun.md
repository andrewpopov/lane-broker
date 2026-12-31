---
kind: reference
summary: Per-host config overlays, the bosun module manifest and how a node runs lane-broker under bosun
---
# Config overlays and bosun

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

**`expiresAt` (PKG-714).** An overlay may name its end time with a top-level `"expiresAt"`: ISO 8601 with `Z` or an offset,
such as `"2026-12-31T18:00:00Z"`. From that moment the next config reload ignores the overlay, with no restart and no warning
(`loadEffectiveGlobalConfig` lists it under `expired`, and each active overlay's end under `expires`). A bad `expiresAt` (no
zone, not a time) drops the whole overlay with a warning, like any bad overlay. Only overlays have an end time; `config.json`
has none. While `config.json` itself cannot be read, the last good config stays whole, as above, including an overlay whose
end has passed; the next good reload drops it. An overlay that sets `capacity` or `cpuAdmissionPercent` with no `expiresAt`
still applies, and `lane config effective` warns that it stays until removed. That notice is not a failed config: `lane status`,
the supervisors and the agent do not report it. **Update first:** a lane-broker older than this drops a whole overlay that has
`expiresAt` (as a key it cannot set), so update a machine's lane-broker before writing one there.

**`_` keys.** A top-level key that starts with `_` is ignored in every config file. Use it for notes and for provenance such as
`"_writtenBy": "bosun"`. Nested keys are data, so a lane named `_lint` keeps its entry in `lanePull.queuedTimeoutMsByLane`.

**`lane config effective [--json]`** prints the merged config and, for each top-level key, the file that set it: `config.json`,
`config.d/<name>` or `default`. `--json` prints `{home, files, warnings, config, sources, liveReload}`. It reads the files and changes none
of them.

**Live reload.** Overlays are re-read wherever `config.json` is, so every live-reload key below takes effect without restarting
the agent or any supervisor: the supervisor's poll loop re-reads the config every `sampleMs`, and the agent re-reads it on every
claim and device-gate sample, keeping its last good config if the file cannot be read. The list is the exported `LIVE_RELOAD_KEYS` and appears as `liveReload` in `lane config effective --json`:

`capacity`, `cpuAdmissionPercent`, `cpuReserveCores`, `memoryReserveBytes`, `schedulerMode`, `sampleMs`, `laneNice`,
`priorityNice`, `localExecution`, `localLanes`, `deviceGates`, `cpuLearning`.

`localLanes` is the one exception to dropping a bad overlay whole: a wrong list (not an array of `"<owner>/<repo>/<lane>"`) is set
aside as `[]` with the warning `"localLanes" must list "<owner>/<repo>/<lane>"; ignored`, and the rest of the overlay, including
`localExecution`, stays in force. A wrong list never lets a `refused` host run anything ([resources](runner-resources.md#lanes-this-host-still-runs-locallanes-pkg-505)).

**Upgrade before setting `localLanes` in an overlay.** A version without the key drops the whole overlay that names it, its
`localExecution: "refused"` included, so a base `config.json` that allows local execution then lets every lane run here. Upgrade
lane-broker on the host, restart the agent and let the `lane run` processes started before the upgrade finish, then add the key.
Until every process is new, keep the refusal in `config.json` (where an old version ignores an unknown `localLanes`) or in an
overlay that does not name `localLanes`. The same order applies in reverse before a downgrade: remove the key first.

A lane that is already running keeps the nice, the CPU quota and the heartbeat (from `sampleMs`) it got at spawn; the new values
apply to the next lane that starts. Every other key is read when a process starts or needs it, so a change reaches new processes but is not a promise for
a long-running one: treat it as needing a restart. The pull agent's own `~/.config/lane-agent/config.json` (`pollMs`,
`speedFactor`, `schedule`, ...) is never live.

**Drain owners.**

```
lane drain --owner tuner --reason "tuning" --expires 30m
lane undrain --owner tuner
```

Several owners can hold a drain at once, each with its own marker, and the host is draining while any marker is unexpired. `lane
drain` needs a reason and `--expires`. Use a duration such as `30m` or `2h`, or pass a future ISO timestamp to `--expires`.
The end must be within the `longest` length of kind `machine` in the hold settings, whatever the owner (PKG-747, see [runner lifecycle](runner-lifecycle.md#taking-a-runner-out-of-rotation)). A marker
with `--expires` is ignored from that moment and removed by the next `lane drain`, `lane undrain` or `lane status`. With `--keep`
the marker has no expiry: its end is in its `drainId` (`lane-keep:<ms>:<hex>`), it stays in force, and `lane hold list` shows it
overdue after the end. bosun's own marker is written by `lane drain-hook` (below), which needs no end and is never read as a keep drain. `lane undrain --owner x` removes only `x`'s marker; when others remain it prints who.
Re-draining under the same owner keeps `since` and replaces the reason and expiry. An owner is lowercase letters, digits, `.`, `_`
or `-`. `lane drain "reason" --expires <end>` and `lane undrain` with no `--owner` are owner `human`, with the same file (`remote-drain.json`) and
output as before, so an ownerless `lane undrain` no longer clears another owner's drain. Other owners' markers are
`drain-owners/<owner>.json` in the state root. `lane status` lists each active marker with owner, reason and expiry (`drainMarkers` in `--json`), and the
agent's status shows `claims: paused:draining (bosun)`, naming every owner.

**Drain hook (bosun `drain: kind: exec`).** `lane drain-hook --apply|--lift|--status [--config <dir>] [--root <remoteRoot>]` is a top-level verb (an older lane-broker exits 2 on it) that bosun runs against a runner's agent config (`stateDir` and the agent root come from it). The drain arrives as `BOSUN_DRAIN_ID`, `BOSUN_DRAIN_MODE` (`wait` or `interrupt`), `BOSUN_DRAIN_REASON` and `BOSUN_DRAIN_EXPIRES_AT` (ISO, optional); `BOSUN_DRAIN_OWNER` is not read, the marker is always owner `bosun`. All verbs are idempotent and the agent keeps running: it stops claiming, and running lanes keep heartbeating and finish.

- `--apply` writes the `bosun` marker with the drain id, mode, expiry and a fresh `applied` nonce on every call (extra keys, so an older lane-broker still loads it). Exit 0, or 2 for a missing or invalid variable.
- `--lift` removes the `bosun` marker. Exit 0, also when there was none.
- `--status` exits 1 when there is no unexpired `bosun` marker, or it carries another id or mode. It is 75 until the agent's last tick lists this id with this marker's `applied` under `drains` in its status (a host with no live agent counts as observed), so a reapplied id is never acknowledged by an earlier application. Then `interrupt` is 0. `wait` is 0 only when, in addition, every execution record on disk is DONE and no remote (submitter-owned) ticket is leased or queued here. Stale leases and orphaned queue entries are reaped first, and leases and queue are read under the broker lock. Only an entry positively identified as local (a cwd outside `<remote root>/tickets/`, and no `remote-id` naming it) is ignored; one that is malformed, lacks a cwd, or whose ownership cannot be read counts as remote. The marker is read again before a 0 is returned, and a change gives 1 or 75. Any other failure, such as an unreadable agent config, exits 1.

**bosun module.** `bosun/lane.yaml` is the module manifest bosun loads from this package's store path for the `lane agent` runner (kind `service`, darwin and linux). `run` is `${node} ${self}/bin/lane.js agent`; `drain` is `kind: exec` calling `${node} ${self}/bin/lane.js drain-hook` (bosun appends `--apply`, `--lift` or `--status`) with modes `wait` and `interrupt`; `compat.capabilities` names `exec-drain`. `setup` runs `${node} ${self}/bin/lane.js node-setup`, which runs `${self}/bosun/runner-prereqs.sh` with `--path ${param:runnerPath} --browsers ${param:browsers}` (so it never resolves through PATH) and then writes the agent config and repo read-key ssh blocks (next paragraph). The script branches on `uname -s`: Darwin installs the system tools with Homebrew; Linux (WSL, the node-bootstrap nodes) checks the same capabilities, installs only what needs no root (the PyPI wheels with `pip --user` and, when asked, the Playwright browsers), and reports a missing bash, timeout, flock, python3 or node as `missing: ...` with its apt fix and exit 1; any other platform exits 2. `--wheels-only` (PKG-464) narrows it to python3 >= 3.12 and the PyPI wheels: no Homebrew, system tools or Playwright browsers. It is for a dispatch host that is no runner but runs `default`/`focused` lanes locally on fallback, which bosun gets as a disabled child (`enabled: false`) whose `setup` is this script with `--wheels-only --path <service path>`, applied by `bosun setup --config <yaml> --module <name> --apply`. `mac-runner-prereqs.sh` stays as a wrapper that execs it, because installed configs name it. `survivesStop` is an overridable instance param (default `"false"`); bosun's manifest schema has no `drain` field to carry it yet, so it is declared and not yet read. The lane-runner assets ship in the same directory (`runner-prereqs.sh`, `Brewfile.lane-runner`, `requirements.lane-runner.txt`, `playwright.lane-runner.txt`; the script reads its siblings next to itself). agent-fleet still ships copies until every host's config names this package's script. `tests/bosun-manifest.test.js` checks the manifest against the documented schema (bosun's own parser is not a dependency).

**Node setup: agent config and repo read keys (BRAIN-1853 L-1, L-4).** `setup` is `${node} ${self}/bin/lane.js node-setup (--check | --dry-run | --apply) ...`: it runs `runner-prereqs.sh` first with the same mode, `--path` and `--browsers`, then provisions the account's home, so after `lane-runner-admin add --out` the only hand step left is putting the credentials into bosun's slots (`agent-password`, `ca`, `rustfs-env`, and `lane-ssh-ro --name <repo>` per repo). It refuses to run as root. Every step runs even after one fails, and the exit is 0 only when nothing is left to do. Params (all strings, overridable, `"-"` means not given, except as `deny` and `firstWork` say):

| Param | Written to | Notes |
|---|---|---|
| `laneQueueUrl` | `laneQueueUrl` in `~/.config/lane-agent/config.json` | the agent's single-endpoint rules apply (no password, no query) |
| `runnerName` | `runnerName` | the host name the queue registers this login as |
| `rustfsEndpoint` | `rustfs.endpoint` | an http(s) origin such as `http://pitelite:9000` |
| `repos` | one `Host github-<repo with _ as ->` block each (agent-fleet's catalog alias: `agent_brain` is `github-agent-brain`; the key stays `~/.ssh/agent_brain_ro`) | comma-separated repo names, each optionally `name=<ssh host alias>`, each name a bosun credential name (`[a-z0-9][a-z0-9_-]*`): the repos this node is tagged `<repo>-read` for. The queue holds the tags, not the node, so the module takes the list as a param (as agent-fleet's dispatch module does) |
| `memoryReserveBytes` | `memoryReserveBytes` in the broker config (`brokerHome` of the agent config, else `~/.config/lane-broker/config.json`), other keys kept | a non-negative integer of bytes, `"-"` leaves the config alone (default 2 GiB). Under bosun, set it lower when bosun's budget already holds the system reserve: the agent offers available memory minus this reserve, so the default double-counts on a small node and a heavier ticket is never claimed. `--check` reports `drift:`; a non-integer is `refused:` |
| `budgetEnforce` | `lanePull.budgetEnforce` in the broker config (PKG-774), other `lanePull` keys kept | exactly `"true"` or `"false"`; `"-"` (default) leaves the file's value, so removing the param does not switch a machine off: `"false"` does. Any other text is `refused:`. Enforced, bosun's grant alone bounds this machine's tests (PKG-722), and a local lane there is bounded only by the machine, so a machine where people run local lanes stays off. No machine is switched on by default |
| `budgetFallback` | `lanePull.budgetFallback` in the broker config (PKG-774), replaced whole | a JSON object such as `{"cpuCores":2.5,"memoryBytes":4294967296}`, each figure a positive number (the loader then wants `cpuCores` of 0.25 or more and an integer `memoryBytes`); `"-"` (default) leaves the file's value. Text that is no JSON object is `refused:` |
| `deny` | `deny` in the agent config (BRAIN-2082), an array | comma-separated entries (`repo:<owner>/<name>`, `lane:<owner>/<name>/<lane>`, or a requirement string of the grammar), `"-"` removes the key (default). `--check` reports `drift:`; an entry that is none of those is `refused:` and the config is not written |
| `firstWork` | `firstWork` in the agent config (PKG-646), an array: see [`firstWork`](config.md#firstwork) | the list as JSON; `"-"` removes the key; `"keep"` (default) leaves the config's own value, so it is neither added nor removed. `--check` reports `drift:`; text that is not JSON, or a list the agent refuses, is `refused:` and the config is not written. A list or `"-"` without the three config params names each missing one. An agent older than the key refuses to start on it: update the node's package before setting the param, and remove the key before rolling the package back |

- **Agent config (L-1).** With none of the three config params given and `firstWork` at `keep`, the step is skipped and a hand-written config stays. With some given, each missing one is named (`missing: param runnerName ...`). The file is `config.json` with the params plus `passwordFile`, `caFile` and `rustfsEnvFile` as absolute paths of the slot files (`password`, `ca.pem`, `rustfs.env`), mode 0600. An existing `config.json` that is a symlink or not a JSON object is refused. A slot file that is absent is refused by slot name (`missing: ca at <path>; bosun credentials put ca < <file>`) and nothing is written. The candidate is loaded by `loadAgentConfig` from a private temp directory before it is written, so a config the agent would refuse (a bad runner name, a loose-mode slot file) is `refused: agent config ...` and the existing file is left alone. Keys the module does not manage (`schedule`, `speedFactor`, `pollMs`, ...) are kept, and a managed key that drifted is corrected. An identical file (compared as JSON, mode 0600) is not rewritten; `--check`/`--dry-run` reports `drift: ...` and exits 1.
- **Broker config (L-1, PKG-774).** The agent needs the broker's `remoteBlobCache` on, which is the default, so the agent config step writes no broker config. It reads the one the agent config points at (`brokerHome`, else `~/.config/lane-broker/config.json`) and is `refused:` when that does not load or turns the blob cache off. Only `memoryReserveBytes`, `budgetEnforce` and `budgetFallback` write it, and only when at least one is given (with all three at `"-"` the file is not read or written). That step reads the file once, builds the result with every other key kept, and checks it before one atomic write, or none: a refused value (any of the three), a symlink, a file that is no JSON object, a result that says `budgetEnforce: true` without `budgetFallback.cpuCores` (also when only the memory reserve is given), a `config.d` overlay that overrides the given `memoryReserveBytes`, or a result the config loader refuses (checked under the real overlays) leaves the whole file as it was. The checks read the broker's state dir and change nothing in it (the classes fence included), also on `--check`/`--dry-run`. The same values again (compared by content) are `ok:` and not rewritten.
- **Repo read keys (L-4).** For each `repos` entry the `lane-ssh-ro --name <repo>` key (`~/.ssh/<repo>_ro`) must exist (`missing: lane-ssh-ro --name <repo> at <path>`; a symlink or a mode other than 0600 is `refused:`), and `~/.ssh/config` gets a managed `Host` block for the alias (`# lane-broker repos: begin|end <repo>` markers; `HostName ssh.github.com`, `Port 443`, `HostKeyAlias github.com`, `User git`, the key, `IdentitiesOnly yes`, `BatchMode yes`, `StrictHostKeyChecking yes`), and `~/.ssh/known_hosts` gets GitHub's ed25519 host key (`GITHUB_KNOWN_HOST` in `src/ssh-hosts.js`; the same line as agent-fleet's `infra/node/node-bootstrap.sh`) when it is not already pinned. The planner follows agent-fleet's: a block for the alias that uses the slot key and is not ours, hand-written or agent-fleet-managed, is kept, one that uses another key is `refused:` and left as it is, unbalanced markers, a dangling config link, and another ed25519 key or a certificate authority for github.com are refused too. Nothing hand-written is changed. A repo's refusal does not stop the other repos.

**Pinned wheels (BRAIN-1853).** `requirements.lane-runner.txt` pins numpy and Pillow with `==` and one `--hash=sha256:` per wheel, and the script installs them with `pip --require-hashes --only-binary=:all:`, so pip takes only those exact files. The hashes cover CPython 3.12 to 3.15 on macOS arm64, macOS x86_64 (zirkbot), manylinux x86_64 (the WSL nodes) and manylinux aarch64 (the AWS t4g node): Homebrew's `python` on the Macs, Ubuntu 24.04's 3.12 and Ubuntu 26.04's on WSL. numpy 2.5 needs 3.12, so the script requires python3 >= 3.12. A host outside the matrix (another architecture, a new Homebrew python minor) finds no wheel and fails setup until the pins are bumped: take the new wheel names and digests from `https://pypi.org/pypi/<name>/<version>/json`, keep one comment line per wheel above its hashes (the test checks the matrix from them). `--check` (and `--dry-run`) compares each installed version with its pin, so a bump reports `missing: python3 numpy==<pin> (<old> installed)` and the next `--apply` reinstalls it.

**Playwright browsers (BRAIN-1853).** The manifest's `browsers` param (default `"false"`) is passed as `--browsers`: a node that takes browser lanes (mac-grandy) sets `params: { browsers: "true" }`, every other node installs no browsers and needs no npx. Run with no `--browsers` (configs written before the flag, such as agent-fleet's `infra/node/bundle.mjs`), the script still installs the browsers and never prunes; only an explicit `--browsers true` prunes. With browsers on, the script installs the single version `playwright.lane-runner.txt` pins (BRAIN-1346) with the browsers its line names after the version (chromium, chromium-headless-shell, firefox for the Desktop Firefox projects of bewks, sano and admin-kit, and webkit; the script has no list of its own) and then, with `--browsers true`, prunes the account's Playwright cache: a directory of a Playwright build family (`chromium`, `chromium_headless_shell`, `chromium_tip_of_tree`, `firefox`, `firefox_beta`, `webkit`, `ffmpeg`, `winldd`, `android`) followed by `-<revision>`, holding Playwright's `INSTALLATION_COMPLETE` marker, that the pinned version's `install --dry-run` does not name is removed by `--apply` and reported as `would prune: <dir>` by `--check`. `.links`, files, links, incomplete installs and any other name are never touched. Nothing is pruned when no version is pinned (the check then reports `missing: a pinned Playwright version`), when the dry run fails, when it lists no build for a pinned browser (or no `ffmpeg` build for chromium or webkit), or when it names a build outside the cache. The cache is resolved the way Playwright resolves it: `PLAYWRIGHT_BROWSERS_PATH` when it is an absolute path (`0` or a relative path: nothing is pruned), else `~/Library/Caches/ms-playwright` on macOS and `${XDG_CACHE_HOME:-~/.cache}/ms-playwright` on Linux. The agent sets none of these and lanes inherit its environment, so setup and lanes agree as long as the host sets `PLAYWRIGHT_BROWSERS_PATH` for both or for neither (leave it unset). **Not hash-pinned:** `npx -y playwright@<version> install` resolves the exact version from the registry without an integrity check, and the browser downloads are Playwright's own; installing `playwright@<version>` from a committed lockfile into a private prefix first, then running its CLI, would pin the package by integrity.

**Running the module from a pinned package (macOS root daemon).** On a node where a root bosun runs each module as its role account (`_lanerunner` for `lane`, bosun `docs/daemon.md`, "System store"), the lane child is the pinned form: the package at an exact version from the account's package store, never a floating Homebrew global (`npm install -g`, `/opt/homebrew/lib/node_modules`). The host config names no path into the package; every hook in `bosun/lane.yaml` is under `${self}` (the store package root) or `${node}` (the daemon's node):

```yaml
modules:
  children:
    lane:
      manifest: { package: "@andrewpopov/lane-broker", version: 0.129.1, path: bosun/lane.yaml }
      params: { runnerPath: "/opt/homebrew/bin:/usr/local/bin:/usr/bin:/bin", browsers: "true", laneQueueUrl: "postgres://lane_agent_<host>@<queue host>:5432/lane_queue_db", runnerName: "<host>", rustfsEndpoint: "http://<rustfs host>:9000", repos: "<repo>,<repo>" }
```

Beside `manifest` bosun accepts only `params` (strings, each an overridable param of the manifest), `envFile`, `limits` and `enabled`. The package goes into the account's store with `bosun install-package --tarball <file> --sha256 <registry digest> --commit <sha> --state-dir <the account's state dir>`; bosun resolves it when the daemon starts and verifies it before every start, so an upgrade is: install the new version, move `version`, restart bosun. **Mixed versions:** a pinned agent and the queue schema overlap across one release. A queue migration keeps the previous release's agent calls resolving through defaults, and an agent sends a new argument only to a queue that says it supports it ([`docs/guides/lane-dispatch-db-runbook.md`](../guides/lane-dispatch-db-runbook.md), "Apply order"). So migrate the queue first, then move the pins, and never leave a node's pin more than one release from the queue. `tests/bosun-manifest.test.js` parses the block above and checks it against the pinned form.

**What bosun reads.** The agent's textfile metrics are the `lane_agent_*` families documented under "Textfile metrics" in
[Pull agent client core](pull-transport.md#pull-agent-client-core) (`lane_agent_last_tick_timestamp_seconds`,
`lane_agent_executions{subphase}`, `lane_agent_claims_total{answer}`, `lane_agent_listen_up`, `lane_agent_registered`,
`lane_agent_scope_available`, `lane_agent_device_gate_closed{gate}`, `lane_agent_memory_pressure{signal}`, `lane_agent_info{version}`).

## Holds (`lane hold`)

A hold keeps memory or processors free on this machine for a reason, with an owner and an end (PKG-746). Holds live in one file,
`<home>/holds.json` beside `config.json`, and only `lane hold` writes it. Do not edit it by hand, and do not write a hold as an
overlay in `config.d`: the command never reads, replaces or deletes a file there.

```
lane hold set graphics --memory-reserve 12250000000 --owner fleet-head --reason "TowerPower check" --for 8h
lane hold set no-adhoc --deny repo:adhoc --owner fleet-head --reason "TowerPower check" --for 8h
lane hold list [--json]
lane hold clear graphics
```

- **Limits.** A hold sets one or more of `memoryReserveBytes` (`--memory-reserve`, whole bytes), `cpuReserveCores`
  (`--cpu-reserve`) and `cpuAdmissionPercent` (`--cpu-percent`, above 0 and at most 100).
- **Or test refusals (PKG-748).** A hold set with `--deny <entry>[,<entry>...]` holds `deny`, 1 to 32 entries of the agent
  config's `deny` form, in place of `limits`; it is of kind `deny`, takes no limit option and changes no limit. The lane agent
  reports its entries beside its configured `deny` while it is in force, from the next claim on and with no restart
  ([runner placement](runner-placement.md)). `set` refuses one that would make the deny holds in force name more than 32
  different entries, and prints the full path of `holds.json`: the agent reads the holds of its own `brokerHome`. `lane hold
  list` shows it as `kind: "deny"` with its `deny` entries. A broken entry with a `deny` key, or a `holds.json` that cannot be
  read, stops the agent's claims until it is repaired, since a refusal may be lost there.
- **Every hold has an end**, given with `--for <length>` (`90m`, `8h`, `7d`) or `--until <iso>`, with no exception for any name.
  The fleet's settings (`$HOLD_SETTINGS`, else `~/proj/agent_brain/global/fleet/holds.json`, `kinds.memory`, `kinds.cpu` and `kinds.deny`)
  give the longest length of each kind; a hold that sets `memoryReserveBytes` is of kind `memory`, a `--deny` hold of kind `deny`, any other of kind `cpu`. Without
  the settings the command still works and says that no longest length was checked.
- **A lifting hold stops applying at its end**, with no restart. Resource holds lift at the next config reload, and
  `loadEffectiveGlobalConfig` lists expired resource holds under `expired` and those still scheduled to lift under `expires`.
  The agent checks deny hold expiry separately when preparing claims. A hold set with `--keep` stays in force after its end,
  and `lane hold list` shows it with `overdue: true`.
- **A resource hold only adds protection.** It never lowers a reserve or raises the processor limit in force without it: a limit applies
  only when it is larger (the two reserves) or smaller (the percent) than the value from `config.json` and the overlays, which
  merge, are checked and are dropped as before. With two holds the stronger one applies, and when it ends or is cleared the
  other one does. `lane config effective` names `holds.json: <name>` as the source of a key a hold sets, and lists every resource
  hold in force under `files`.
- **A broken entry** in `holds.json` is named in the warnings and the other holds still apply; `lane hold clear <name>`
  removes it. A file that is not JSON applies no hold, is named in the warnings, and is never overwritten: `set` and `clear`
  exit `1` and leave it as it is.
- **`set` refuses while `config.json` is broken**. Running processes keep their last good config, so resource hold changes
  and expiry take effect after repair. The agent checks existing deny holds and their expiry independently of config reloads.

**Limits of this design.**

- A process that runs a lane-broker older than this does not read `holds.json`, so it does not see a hold until it is
  restarted on the new version.
- Every command that writes holds for one broker home must use the same state root (`$LANE_BROKER_STATE`), because the lock
  that keeps two writers apart is there.
- `lane node-setup` refuses another `memoryReserveBytes` while a hold sets the one in force, as it does for an overlay. It can
  still write a reserve into `config.json` lower than a weaker hold, which then stays in force until it ends.

**Replacing a hand-written overlay with a hold.** Restart the machine's lane-broker processes on a version with `lane hold`.
Run `lane hold set ...` with the same limit. Check with `lane hold list` that the hold is there with its limits and not ended;
with an equal value, `lane config effective` still names the old file as the source until it is gone. Remove the old file,
then check at once with `lane config effective` that the value comes from `holds.json: <name>`.
