---
kind: reference
summary: "Every lane and lane-store command with its flags, the lane run flag table, lane status output and the lane capabilities output"
---
# CLI reference

## Command index

`lane` is `bin/lane.js` and `lane-store` is `bin/lane-store.js` (`package.json` `bin`). Run `lane` with no arguments, or `lane --help`, to print the usage text; an unknown command exits `2`. The flags of `lane run` are in [the next section](#lane-run-flags). Exit codes are in [exit-codes.md](exit-codes.md).

| Command | What it does | Detail |
|---|---|---|
| `lane --version`, `lane version` | Prints `lane <version>` from the package's own `package.json`. | |
| `lane run [flags] -- <command...>` | Queues the command on a lane, waits for it and exits with its code. Everything after `--` is the argv, spawned without a shell: use `sh -c '...'` for pipes or globbing. | [flags](#lane-run-flags), [scheduling](scheduling.md) |
| `lane status [--json] [--no-reconcile] [--root <remoteRoot>]` | Prints the lanes, the queue and each runner's state. `--root` names the remote root of an agent started with `lane agent --root`; the default is that command's default. `--no-reconcile` skips the detached reconcile sweep, so a monitoring collector can report orphaned remote attempts without starting one. | [lane status](#lane-status) |
| `lane status --dispatch-key <key> [--json]` | Prints the ticket a dispatch key names: id, state, host. A dispatch key stays idempotent for as long as the queue keeps the ticket row (7 days by default). | [flags](#lane-run-flags) |
| `lane capabilities --json` | Prints one JSON line of capabilities (`--json` is required). | [below](#lane-capabilities---json) |
| `lane suggest [--repo <name>] [--days <n>] [--json]` | Suggests lane sizes from history; `--days` is a positive number (default `7`). | [history](history-and-suggest.md) |
| `lane estimates [--json] [--root <stateHome>]` | Prints the estimates engine's view of the history. | [result cache](result-cache.md#estimates-engine-and-lane-estimates) |
| `lane cancel [--force-settle] <id>` | Cancels a queued ticket or a running or ORPHANED lease. `--force-settle` settles an orphaned remote attempt as lost locally; it takes only the id, and exits `1` when the supervisor is alive or the attempt is not an orphaned remote one. | [watchdogs](watchdogs-and-reaping.md#descendant-reap) |
| `lane lease-check <id>` | Exits `0` only if `<id>` is a live lease on this host, otherwise `1`. | |
| `lane priority <id> urgent\|high\|medium\|low` | Re-tiers a queued ticket in place. | [priority](priority.md#re-tiering-a-queued-ticket) |
| `lane priority <id> urgent\|high\|medium\|low --reason "<why>"` | Moves one waiting test in the pull queue and logs it; exit 0 done, 1 refused or not confirmed, 2 usage. | [priority](priority.md#moving-one-waiting-test-pull-queue) |
| `lane wait <id> [--timeout <duration>]` | Reattaches to a ticket and exits with its result. A run refused before the queue, or whose command could not start, also prints its stored reason on stderr as one line of at most 500 characters, with URLs, connection values and passwords removed. | [exit codes](exit-codes.md) |
| `lane result <id> [--json]` | Reads a finished job's stored result. Exits `0` found, `82` not finished, `83` unknown, `84` state unreadable. | |
| `lane pause ("reason" \| --reason <text>) --expires <iso\|duration>`, `lane resume` | Stops and restarts admission of new work on this host. A pause needs a reason and an end, with the rules and the words of `lane drain` (PKG-756): no `--owner` or `--keep`, an end no further away than the `longest` length of kind `machine` in the hold settings, and a duration may be in days (`1d`). A reason that is only `list`, `status`, `show`, `help`, `resume` or `clear` is refused, for `lane drain` too. Once its end passes, the pause stops no test, and a waiting ticket starts with no `lane resume`. `lane resume` removes the pause at once, timed or not. `lane status --json` gives the reason as `paused` and the end as `pausedUntil` (ISO time, or `null` for a pause with no end, such as one written by an older version). | [state and gc](state-and-gc.md) |
| `lane drain ("reason" \| --reason <text>) --expires <iso\|duration> [--keep] [--owner <name>]` | Takes this runner out of remote rotation until the end. A reason and an end are required (PKG-747): `--expires` is an ISO time or a duration such as `30m` or `1d`, at most the `longest` length of kind `machine` in the hold settings. With `--keep` the drain stays in force after its end and `lane hold list` shows it overdue. `--owner` is lowercase letters, digits, `.`, `_` or `-`. | [runner lifecycle](runner-lifecycle.md#taking-a-runner-out-of-rotation) |
| `lane drain --shutdown ["reason"] [--wait-ms N]` | Drains for a host shutdown and waits up to `--wait-ms` (default `60000`). | [runner lifecycle](runner-lifecycle.md#taking-a-runner-out-of-rotation) |
| `lane undrain [--owner <name>]` | Clears a drain made by that owner. | [runner lifecycle](runner-lifecycle.md#taking-a-runner-out-of-rotation) |
| `lane migrate-scheduler [--dry-run \| --when-idle [--timeout <duration>]]` | Migrates the state root to the priority scheduler. `--when-idle` waits for the host to empty; `--timeout` needs `--when-idle`; the two modes exclude each other. | [priority](priority.md#migrating-to-the-priority-scheduler) |
| `lane gc [--dry-run] [--max <n>] [--root <remoteRoot>]` | Collects old remote tickets, logs, results and lease temp dirs, and trims the package store (not with `--dry-run` or `--max`); prints one JSON line. `--max` is a positive number. | [state and gc](state-and-gc.md#garbage-collection) |
| `lane reconcile [--now] [--json]` | Settles ORPHANED-REMOTE attempts from their runners. | [rebalance](runner-rebalance.md) |
| `lane config effective [--json]` | Prints the effective global config (`config.json` plus `config.d` overlays) with the source of each key, the config files read and warnings. | [overlays](config-overlays-and-bosun.md) |
| `lane hold set <name> [--memory-reserve <bytes>] [--cpu-reserve <cores>] [--cpu-percent <n>] --owner <o> --reason "<why>" (--for <length> \| --until <iso>) [--keep] [--ticket <KEY>]` | Keeps memory or processors free on this machine until an end, in `<home>/holds.json` (PKG-746). An owner, a reason, at least one limit and an end are required, with no exception. `--for` is a length such as `90m`, `8h` or `7d`; `--until` an ISO time with `Z` or an offset. A hold with `--keep` stays in force after its end and is listed as overdue; without it the hold lifts at its end. Setting a name that is still in force renews it: it needs a new `--reason`, keeps `since` and counts `renewals`. A lifted name starts new. Refused while `config.json` is broken. | [holds](config-overlays-and-bosun.md#holds-lane-hold) |
| `lane hold set <name> --deny <entry>[,<entry>...] --owner <o> --reason "<why>" (--for <length> \| --until <iso>) [--keep] [--ticket <KEY>]` | Refuses those tests on this machine until an end (PKG-748): a hold of kind `deny` in the same `holds.json`, with the same owner, reason, end, `--keep`, `--ticket` and renewal rules. Each entry has the form of the agent config's `deny`, which it leaves untouched; the lane agent reports both from its next claim on, with no restart, and stops reporting the hold at its end. Refused (exit `2`) together with a limit option, for an entry that is not valid, and when the deny holds in force would name more than 32 different entries. Prints the full path of `holds.json`: the agent must have the same broker home. | [runner placement](runner-placement.md), [holds](config-overlays-and-bosun.md#holds-lane-hold) |
| `lane hold clear <name>` | Removes a hold, a broken entry too. An unknown name exits `2`. | [holds](config-overlays-and-bosun.md#holds-lane-hold) |
| `lane hold list [--json]` | Lists every hold, lifted ones too, each fault of `holds.json` and the local pause. `--json` prints an array of rows: `{kind: "overlay", source: "holds.json: <name>", limits, hold: {owner, reason, since, keep, askAt, ticket, renewals}, end, expired, overdue}`, the same with `kind: "deny"` and `deny` (its entries) in place of `limits` for a `--deny` hold (PKG-748), `{kind: "unreadable", source, error}`, `{kind: "pause", source, reason, end}` (`end` is the pause's ISO end, or `null` for a pause with no end; a pause whose end has passed has no row), per handwritten overlay in `config.d` (excluding bosun’s `50-bosun.json`) that sets `memoryReserveBytes`, `cpuReserveCores`, `cpuAdmissionPercent` or `capacity` (PKG-756) `{kind: "overlay", source: "config.d/<file>", limits, hold: null, end, expired, overdue: false}` (`limits` contains the keys in force, and `overriddenLimits` is present when another source supplies any of the overlay’s keys; an expired overlay has `limits: null` and `expired: true`; one that cannot be read or verified against the effective config is a row `unreadable`) and, per drain marker in force (PKG-747), `{kind: "machine", source, hold: {owner, reason, since, keep}, end, expired: false, overdue}`, where `end` is the expiry or a `--keep` drain's end, and `null` for a marker with neither. | [holds](config-overlays-and-bosun.md#holds-lane-hold) |
| `lane pull check [--json]` | Checks whether pull dispatch may be enabled against this storage. | [pull transport](pull-transport.md) |
| `lane pull gc --queue-url <url> [--password-file <file>] [--ca-file <file>] [--rows-after <dur>] [--budget <dur>]` | Collects expired ledgers, objects and queue rows. `--password-file` and `--ca-file` are required with a TCP URL and refused with a Unix-socket URL. | [pull transport](pull-transport.md) |
| `lane job check\|plan --job <name> [--json]` | PKG-713: checks a test job made of packages (`.test-packages.json`), or prints its plan. Submits nothing. Exits `0`, `1` with one line per problem, or `64` for a missing package file, an unknown job or a checkout with no origin. | [below](#lane-job-check-and-lane-job-plan) |
| `lane job status --job <name> [--json]` | PKG-717: says for each package of a job whether it passed on this commit. Reads the queue; submits nothing. Exits `0` all green, `1` any red, `75` otherwise or when the queue cannot answer, `64` for a checkout that is not clean or any problem of the job file. | [below](#lane-job-status) |
| `lane job run --job <name>` | PKG-718: submits every package of a job that has no live and no green ticket on this commit, follows them and says which are red. The same command again runs only what did not pass. Exits as `status` does, or `64`, `75`, `130` or a refused submission's own code. | [below](#lane-job-run) |
| `lane doctor --dispatch-only [--node <runner>] [--repo <owner/name>]` | Checks that this home is a dispatch-only submitter: prints `PASS` or `FAIL` per check and exits `1` if any failed. `--node` defaults to `BOSUN_NODE`. | [resources](runner-resources.md#dispatch-only-node) |
| `lane agent [--check \| --claimable] [--root <remoteRoot>] [--config <dir>]` | Runs the pull agent daemon until SIGTERM or SIGINT. `--check` probes the queue and the object store once; `--claimable` prints the queue's claimable count. The two exclude each other. `--config` defaults to `~/.config/lane-agent`. | [pull transport](pull-transport.md#pull-agent-client-core) |
| `lane drain-hook --apply\|--lift\|--status [--root <remoteRoot>] [--config <dir>]` | The verbs bosun runs for a module whose drain is `kind: exec`. Exactly one verb. `--status` exits `75` while the drain is not finished. | [overlays](config-overlays-and-bosun.md) |
| `lane node-setup (--check \| --dry-run \| --apply) [--queue-url <url>] [--runner-name <host>] [--rustfs-endpoint <url>] [--repos <a,b=alias>] [--memory-reserve-bytes <n>] [--budget-enforce true\|false\|-] [--budget-fallback <json>\|-] [--deny <a,b>] [--first-work <json>\|-\|keep] [--path <dirs>] [--browsers true\|false]` | Prepares a pull node: config, credential slots and prerequisites. `--check` and `--dry-run` change nothing. PKG-774: `--budget-enforce` and `--budget-fallback` set `lanePull.budgetEnforce` and `lanePull.budgetFallback` in the broker config; `true` is refused unless the result holds `budgetFallback.cpuCores`, `false` switches enforcement off, `-` (the default) changes nothing. On an enforced machine a local lane is bounded only by the machine, so a machine where people run local lanes stays off. | [overlays](config-overlays-and-bosun.md) |
| `lane runner [status] [--json]` | Each runner's state, last-ok age and lost-settle time, then who blocked which pull runner, why, since when and until when. `--json` prints only the runner array. An older queue or a failed read of the blocks prints one stderr line and keeps the exit code. | [runner lifecycle](runner-lifecycle.md) |
| `lane runner watch` | One heartbeat tick: ping every runner, then one reconcile sweep. Schedule it every 60 s. | [rebalance](runner-rebalance.md) |
| `lane runner offline <name>`, `lane runner online <name>` | Marks a configured runner offline in the state file (config untouched), or clears it. | [runner lifecycle](runner-lifecycle.md) |
| `lane runner block-tests <host> --reason "<why>" --for <duration>` | Stops a pull runner taking new lanes for `--for` (`30s`, `5m`, `2h`), which is required and at most the `longest` length of kind `machine` in the hold settings (PKG-747); `allow-tests` lifts it sooner. The reason is one line of at most 200 characters. Writes to the queue over ssh to the database host; exit 1 without writing unless `laneQueueUrl` names that same queue, exit 1 unless the queue returned the block, 2 on a usage error. Prints how many running tests will finish. | [pull transport](pull-transport.md#blocking-tests-on-a-runner) |
| `lane runner allow-tests <host>` | Lifts the block. Exit codes as above. | [pull transport](pull-transport.md#blocking-tests-on-a-runner) |
| `lane runner why [--json] [--root <remoteRoot>]` | On a pull runner, why this machine takes no more: its CPU and memory limit, what set each (a config file and key, `host` for the machine's own CPU cap with no file, or the grant's source), when it ends, and what blocks the next claim: no free CPU, memory or weight (weight only when the queue checks it), `no-headroom`, load pacing, a queue reservation, a drain with its end, and this host's block in the queue. Free figures come from the agent's last tick; a tick that measured nothing says "not measured". A status whose tick is older than 60 s is marked `STALE`. With no agent it says so and prints the configured limit; a queue that cannot be read prints "queue blocks: not checked". Always exit 0. Run it as the runner's own account: the agent's files are private. | [pull transport](pull-transport.md) |
| `lane runner prewarm [--lane <name>] [--runner <name>] [--dry-run]` | Warms a runner's per-machine caches with a lane's `remoteSetup`. | [placement](runner-placement.md#prewarming-a-runner-prewarm-lane-runner-prewarm) |
| `lane report cost --repo <a[,b]> --since <iso> --until <iso> [--prs <file \| repo=file,...>] [--journal-root <dir>] [--history <file>] [--json]` | Gate-cost scorecard. `--journal-root` defaults to `~/.cache/merge-train`. | [reports](reports.md) |
| `lane report losses --since <iso> --until <iso> [--repo <a[,b]>] [--history <file>] [--json]` | Runner losses and re-dispatches. | [reports](reports.md) |
| `lane report phases --repo <a[,b]> --since <iso> --until <iso> [--history <file>] [--json]` | Where a remote run spends its time. | [reports](reports.md) |
| `lane report placement --since <iso> [--until <iso>] [--history <file>] [--json]` | How accurate the finish model's predictions were. | [reports](reports.md) |
| `lane remote-probe`, `remote-exec`, `remote-have`, `remote-result <id>`, `remote-artifacts <id>`, `remote-artifacts-release <id>`, `remote-cancel <id>`, `remote-withdraw <id>`, `remote-pipeline <ticketDir>` | Hidden runner-side commands. A client invokes them over ssh (a pull agent invokes `remote-exec`); a person never does. They are not in the usage text. All but `remote-pipeline` take `--root <dir>` (default: the runner's remote root). `remote-exec` also takes `--epoch N`, `--runner-name <name>`, `--runner-speed-factor <x>`, `--claim-cpu-cores <k>` and the transfer flags. `remote-pipeline` is the pipeline `remote-exec` spawns as a protocol-2 ticket's own child. | [remote runners](remote-runners.md) |

### `lane-store`

`lane-store <command>` runs the snapshot store ([lane-store.md](lane-store.md)).

| Command | Flags | Notes |
|---|---|---|
| `serve` | `--root DIR --listen HOST:PORT [--replica [--replica-grace-hours N] \| --replicate-to URL [--replicate-interval-s N]] [--max-blob-bytes N] [--cap-bytes N] [--sweep-interval-s N] [--maintenance-interval-s N]` | Needs env `LANE_STORE_SECRET`; `--replicate-to` also needs `LANE_STORE_REPLICA_TOKEN` (role `replica`). Defaults: `--replicate-interval-s` 300, `--sweep-interval-s` 3600, `--maintenance-interval-s` 30. Runs until SIGTERM or SIGINT; exits `70` when another process takes the store lock. |
| `compare` | `--url URL [--deep] [--repair]` | Asks the running primary to compare itself with its replica. Needs env `LANE_STORE_ADMIN_TOKEN`. Exits `2` on divergence or a lost object. |
| `rebuild-watermark` | `--root DIR --seq N` | Offline: recomputes `replication.json` (format 2). Refuses while a server holds the store. |

Any other first argument, a missing required flag or a thrown error prints the usage text and exits `1`.

### `lane status`

`lane status` ends a RUNNING line with `  log file unchanged for <duration>` once the lane's log file is 5 minutes or more old (`logAgeMs` in `--json`). It describes the file, not the child: a capped log stops changing while the child keeps writing, and a quiet build looks the same as a wedged one. It never cancels anything.

On a pull runner, `pull runner: free cores are held for ticket <id> since <time>` means the agent's last `ld_claim` answer was `reserved_for` ([CPU claims](cpu-claims.md)); `claimHold: { id, since, seenAt }` in `--json`, times in epoch ms. It reads `agent/claim-hold.json` under the remote root and shows nothing once the agent has not seen the hold for 2 minutes. For an agent started with `--root`, pass the same `--root` here.

It says what each queued ticket waits on, taken from the scheduler's own `tryStart` outcome: a line `head <id8>: waiting on <label> for <duration> (checked <duration> ago)` (or `no recorded wait yet`), and a `  waiting: <label>` suffix on each QUEUE line (`wait: { reason, label, since, at }` per queued entry in `--json`). The record is one file per ticket, `<state root>/waits/<id>.json`. The supervisor that polls the ticket writes it after it releases the lock, only when the reason changes or the record is a minute old. The file goes away when the ticket starts or ends, and the next admission pass prunes the files of tickets no longer queued. Admission never reads it.

When the state root is a read-only mount (EROFS, for example in a sandbox), `lane status` skips the stale-lease reap and the reconcile sweep instead of waiting out the 5 s lock timeout. It reads a missing subdirectory as empty, reports from the persisted files, sets `readOnly: true` in `--json`, notes it on stderr and exits `0`. Any other refusal to write (EACCES from a wrong owner) and a lock timeout behind a live holder set `lockError` (with `code` for the former) and exit `1`. `lane remote-probe` marks a read-only snapshot `stale`.

### Where a lane ran

Whichever supervisor spawns the command writes one line to the lane's log, and to `lane run`'s stderr when it waits, just before the command's first output:

`lane: executing on <host> via <local|push|pull> (ticket <id>, cpu <n>, mem <m>[, runner <name>])`

- `<host>` is that machine's hostname.
- `<id>` is the ticket `lane run` printed, also for a remote run, where the runner's own lane id never appears.
- `cpu` is the grant the command was spawned with (the same number as `LANE_BROKER_CPU_CORES`).
- `mem` is the lane's memory claim: its `memoryBytes`, else `defaultMemoryBytesPerWeight` times its weight.
- `runner` is the runner name a push or pull dispatch used.

On a runner the supervisor of the runner writes the line, so it travels back with the command's output. A runner older than this records nothing.

The result record (`lane result <id> --json`) carries the same fields as `ranOn`: `{ host, transport, ticket, cpuCores, memoryBytes, runner }` (null where unknown). Push, pull and `lane reconcile` relay it from the runner's own record. A pull run cancelled after it started keeps `ranOn`, relayed from the runner's cancelled result. A cancelled push run has none: push brings back no structured runner record for a cancel, and the log line is output the command could forge, so nothing parses it back. A cached pass, a refusal and a run cancelled before it started have no `ranOn`, since nothing executed.

## `lane run` flags

| Flag | Purpose |
|---|---|
| `--repo <name>` | Repo label, used only as a fallback for the lease key. When `cwd` is inside a git repo, the git identity (`git rev-parse --git-common-dir`) always wins, so the same repo resolves to the same key whether or not `--repo` is passed; `--repo` only determines the key outside a git repo. |
| `--lane <name>` | Lane name (`default` if omitted); looked up in `.lane-broker.json`. If the repo config declares `lanes`, an undeclared name is refused (exit `64`) rather than silently keying on a private, unconflicting lane — unless the repo config sets `"undeclaredLanes": "allow"`, in which case an undeclared name resolves like the no-config-file case (default weight, never remote-eligible) instead of being refused. |
| `--weight <n>` | Override the configured weight for this run; must be a positive number (validated before enqueueing, exit `2` otherwise). |
| `--cpu <cores>` | Override the lane's CPU reservation; fractional cores are supported. |
| `--memory <size>` | Override the lane's memory reservation, e.g. `768MiB` or `4GiB`. |
| `--id <ticket-id>` | With `--detach` only: a client-supplied ticket id (`[A-Za-z0-9._-]`, up to 128 chars) that makes the submission idempotent. An id the broker already knows (queued, leased, finished or mid remote attempt) is returned as the same ticket: no new queue sequence and, for a remote-eligible lane, no second dispatch (the check runs before any probe). A remote-eligible lane needs a UUID id. A UUID is stored and printed in lowercase whatever case you pass, and `lane cancel`, `wait`, `result`, `lease-check` and `priority` accept either case. |
| `--dispatch-key <key>` | PKG-438: a caller-supplied idempotency key (1-200 chars of `[A-Za-z0-9:._/-]`, global: namespace it, e.g. `train:<repo>:<attempt>:<shard>`; invalid exits `64`). The pull queue keeps one live ticket per key: a resubmit returns it instead of queueing another, also after the first `lane run` was killed, and a finished ticket keeps the key, so its result is reported and it never runs again. Needs the pull queue: a run that would go local, to a push runner or the legacy flow is refused (exit `76`), never run unkeyed. Idempotency lasts as long as the queue keeps the ticket row (`lanePull.rowRetentionMs`, 7 days by default): use attempt-scoped keys and never resubmit one after that. Exclusive with `--id`. Look the ticket up with `lane status --dispatch-key <key>`; see docs/guides/lane-dispatch-db-runbook.md. |
| `--class <platform[+tag...]>` | PKG-439: a capability class, a hard claim filter: `darwin`, `linux` or `win32`, optionally followed by `+tag` runner capability tags (`linux+browser`; tags `[a-z0-9][a-z0-9-]{0,62}`). Only a runner whose recorded platform is the class's, and whose tags include the class's tags, may claim the ticket; a runner with no platform recorded never claims one. The class is stored lower-case with its tags sorted and de-duplicated. See [Placement constraints](runner-placement.md#placement-constraints---class---avoid-host). |
| `--avoid-host <host>` | PKG-439: repeatable. A runner id (`lane_dispatch.principals.host`, e.g. `evo-x2`) that must never claim this ticket. Hard, unlike the soft `avoidTags`: it holds however long the ticket waits. Spellings are lower-cased and mapped through the config's `hostAliases`; the queue refuses (exit `76`) an id it has never known. |
| `--target-host <host>` | PKG-439: an alias of `--runner`, a `host:<host>` pin (a quarantine canary or a confirmation on a named host). Mapped through the config's `hostAliases` like `--avoid-host`, and may not also be `--avoid-host` (exit `64`). A runner the queue has no principal for exits `76`, as for `--runner`. |
| `--priority urgent\|high\|medium\|low` | BRAIN-380 priority tier (default `medium`). Beats env `LANE_BROKER_PRIORITY`, which beats the lane's `priority` in `.lane-broker.json` (an `undeclaredLanes.as` template passes its tier on), which beats `medium`. Any invalid value from any of the three exits `64`. See [Priority (foundations)](priority.md#priority-foundations). |
| `--group <id>` | BRAIN-894: shards of one job share one slot of the per-repo high cap (see [The high cap](priority.md#the-high-cap-the-remote-hop-and-the-audit)). Invalid id exits `64`. |
| `--exclusive` | BRAIN-403 v1: claim the whole host for this run. A maintenance class (host upgrade, calibration), not a way to run tests: it requires both `--exclusive-purpose` and `--exclusive-deadline` (exit `64` without). See [Exclusive lanes](exclusive-lanes.md#exclusive-lanes). The lane config key `lanes.<name>.exclusive: true` does the same. |
| `--exclusive-purpose upgrade\|calibration` | BRAIN-695: why the run needs the whole host. Config key `exclusivePurpose`. Without `--exclusive` it exits `64`. |
| `--exclusive-deadline <dur>` | BRAIN-695: the hard limit on an exclusive run, from 60000 ms to 2 h: an integer in ms, or `30s`, `20m`, `2h`. Config key `exclusiveDeadlineMs` (integer ms). Without `--exclusive` it exits `64`. Not `--timeout`, which only stops *waiting* (exit `75`). |
| `--tag <tag>` (repeatable), `--runner <name>` (alias `--target-host`) | PKG-468: tags this one ticket requires of a runner, added to the lane's `requiresTags`; `--runner x` is `--tag host:x`. See [Pinning a run to a runner](runner-placement.md#pinning-a-run-to-a-runner---tag----runner). Needs a remote-eligible lane (exit `64` otherwise); no online runner can claim it: exit `76` with `waiting: no online runner has [host:x]`. |
| `--deadline <dur>` | BRAIN-940: this run's wall-clock deadline, from 60000 ms to 2 h: `90s`, `20m`, `2h`; a bare number means seconds, as for `--timeout`. It only shortens the limit the run already has (the host's `laneDeadlines`, the lane's `deadlineMs` or the global one); a longer value changes nothing (see [Run deadline](watchdogs-and-reaping.md#run-deadline)). Out of range or not a duration exits `64`; so does a run inside an inherited lease (a reentrant or nested run), where the enclosing run owns the deadline. |
| `--no-cache` | BRAIN-549: run even if the same command already passed on identical content (env `LANE_BROKER_NO_CACHE=1` does the same). See [Result cache](result-cache.md#result-cache). |
| `--no-reuse` | BRAIN-700: answer nothing from history: neither a cached pass nor a known-red refusal. Advertised as capability `reuse-green/1`. See [Known-red refusal](result-cache.md#known-red-refusal). |
| `--retry "<why>"` | BRAIN-700: re-run content that already failed (env `LANE_BROKER_RETRY_REASON`; the flag wins; blank is usage exit `2`). Also bypasses serving a pass. The reason is recorded on the history row as `retryReason`. |
| `--detach` | Print the run id and return immediately instead of waiting. |
| `--leave` | PKG-708: submit and leave. Needs `--detach` and `--dispatch-key` (exit `64` without either; nothing is submitted). `lane run` returns exactly when `--detach --dispatch-key` does, with the same output and exits: a return with an id means the queue has the test. If the queue stays unreachable after the enqueue was sent, the supervisor exits `1` with the ticket unresolved: it is not settled lost, moved local or cancelled, and the reconcile settles it. Afterwards the supervisor ends by itself at its next poll, so no process waits on this machine while the ticket is queued or running. The ticket settles later through `lane reconcile` (also started by `lane status`), `lane wait` or `lane cancel`, also after a restart; `lane status` shows it as `[left]` (`left: true, orphaned: false` in `--json`). It ends only through the queue: `lane cancel --force-settle` refuses it, and the sweep never ages it out. A relative `--log` is stored resolved against the submitting directory, and the printed line keeps the path you gave. A result fetched late never replaces a file in the checkout that changed after the submit (`refused <path>: changed since this ticket was submitted`; the exit code stays) and is dated by the queue's end of the run. Limit: the queue keeps the row (result and exit code) 7 days, but the runner's log object only 24 hours after the run ended; if nothing reconciles on this host for a day, the result arrives without its log (`remoteLogWarning` in `lane result --json`). Advertised as capability `leave/1`. |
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

### `lane job check` and `lane job plan`

PKG-713. A repo names the packages of one long test job in `.test-packages.json` at its root. Each package is a set of test files that runs, fails and is rerun alone. `lane job check --job <name>` says whether the file is sound. `lane job plan --job <name>` runs the same checks, then prints the lane and each package with its files, limit and exact command. Neither submits anything or reaches the queue. `lane job status` ([below](#lane-job-status)) says which packages passed; `lane job run` ([below](#lane-job-run)) runs a job and, run again, only what did not pass. To run one package or one file by hand, take its command from `plan` into an ordinary `lane run --detach`.

```json
{"version":1,"inventory":["tests/**/*.test.js"],
 "jobs":{"deep":{"lane":"job-deep","limitMinutes":15,
  "command":["node","--test","{files}"],
  "packages":{"queue":{"match":["tests/queue-*.test.js"]}}}}}
```

- Files come from `git ls-files`. In a pattern `*` matches inside one path segment and `**/` any number of directories; no other character is special. A job's inventory is its own `inventory`, else the top-level one. Every file of it must be in exactly one package of the job. A package may not match a file outside it, and must select at least one. `check` reads one job: it does not say whether jobs with their own inventories together cover the top-level one.
- `{files}` is one whole argument of `command`, exactly once. It becomes one argument per file, sorted.
- A job has at most 8 packages. Job and package names are `[A-Za-z0-9._-]+`. An unknown key anywhere is a problem.
- `limitMinutes` is a whole number from 1 to 55; a package may set its own. Over 15 needs a non-empty `slow` reason (on the package or the job).
- The group is `job:<repo>:<job>` (at most 128 characters) and each package's dispatch key is `job:<repo>:<job>:<tree>:<package>:<attempt>`, checked at its longest: a 64-character tree id and attempt 5, at most 200 characters. `<repo>` is the origin's `owner/name`, as `lane run` stamps it, so two clones of one origin give the same names. A checkout with no such origin exits `64`.
- The lane is read from the checkout's own `.lane-broker.json`, not the default branch's. It must be `remote`, not `exclusive`, weigh at most the global `maxLaneWeight`, and declare no `remoteArtifacts`. A lane whose smallest grant is above 2 cores needs a non-empty `wide` reason on the job. The smallest grant is `cpuCores`, or for an elastic lane `min(ceil(minCpuCores), cpuCores)`.
- Every selected file must reach the runner: a file `remoteExclude` drops, a symlink the snapshot leaves out (`remoteOmitEscapingSymlinks`), a symlink whose target the snapshot does not hold as a file, or a file missing from the working tree is named.
- `plan` starts with one line for the lane: its smallest grant, its memory (its `memoryBytes`, else the global `defaultMemoryBytesPerWeight` times its weight, as `lane run` reserves) and how many of its tests one machine runs at a time (`maxConcurrent`, else 1). `--json` prints the same as one object.
- **A job of parts** (PKG-717) names `"parts": N` (2 to 8) in place of `packages`; one of the two, never both. Its packages are `part-1` to `part-N`, and each runs the job's command as merge-train runs a gate part: `env TRAIN_SHARD=<i>/<N> TRAIN_SHARDS=<N> <command>`. The command has no `{files}`, and such a job needs no `inventory`. The repo's gate stays the one place that deals out files, so `check` and `plan` do not check them; they say `parts: the repo's own gate deals out the files; not checked here`, and `--json` carries `parts`. A snapshot that cannot be built is still a problem.
  - Use `parts` only for a repo whose gate honours `TRAIN_SHARD`. A gate that ignores it runs the whole suite N times, and each part still reads green. Look at the output of `part-1` before the first real use.
  - A part gets the train's `TRAIN_SHARD` and `TRAIN_SHARDS`, not its other variables (`TRAIN_TIER`, `TRAIN_CHANGED_FILES` and more). A gate that reads those may choose other tests; fixed values can go in the job's command.

Which jobs packages are for, and what to expect:

- **Only the few longest jobs**, such as Durvivors `deep` (median 260 minutes) and TowerPower `sweep`, not ordinary PR and train tests. Packages do not shorten the queue by themselves: the work stays the same and the number of tests rises. The gain is that one failed part runs again, not hours.
- **Two processors per package where the tests allow it**, so a package fits on a smaller runner.
- **Setup is paid once per package.** Measured per test: 5 seconds in the median, 35 at the 90th percentile. Setup inside the test command itself is not measured; measure it per repo before you choose the package size.
- **One test per machine per lane** unless the lane sets `maxConcurrent`. A job has at most 8 packages because each waiting package holds one of the 24 queue connections a login has, so a longer run becomes several jobs, each with its own `inventory` naming its share of the files. For example `deep`, about 260 minutes, is three jobs of 6 to 8 packages of about 12 minutes, started one after another. A higher `maxConcurrent` is a change to that repo's protected `.lane-broker.json`, in its own PR.

### `lane job status`

PKG-717. `lane job status --job <name> [--json]` says, for each package of the job, whether it passed on exactly this commit. It reads the checkout and the queue and submits nothing; `lane job run` (PKG-718) uses the same functions, so there is one answer to "did this package pass".

- It is about HEAD, and needs a clean checkout: no edited, staged or untracked file, no file marked assume-unchanged or skip-worktree, and `.test-packages.json` (and the root `.lane-broker.json` when there is one) tracked as a regular file, not a symlink. HEAD and the files must stay the same from the first read to the last. Otherwise it exits `64`: commit or stash first. Any problem `check` would name, and a checkout with no origin, is also `64` here: in `status`, `1` means a red package.
- For each package it looks up the keys of attempts 1 to 5 (`job:<repo>:<job>:<tree>:<package>:<attempt>`) and judges each ticket found. The highest attempt decides; earlier ones are shown, so a pass on a second attempt is visible.
- Green comes only from the broker's own classifier, with the protocol (from the checkout's own lane: 2 with `remoteDeps` or `remoteSetup`, else 1), generation 0 and the snapshot hash all worked out from this checkout, never read from the result. A result for other files is `lost`, never green. Exit 0 outside phase `command`, exit 0 with a signal, a run refused before its start (`infraError`), a refused or rejected run and a lost run are `lost`: never green, never red. A non-zero exit is red only when it is the command's own: 1 to 127, not one of the broker's non-verdict exits (64, 69, 75, 76, 77, 79, 124, 126, 127, 130), no signal, and under protocol 2 in phase `command`. Exits 124, 130 and 128 or higher, any signal and a cancel are `cut`. A non-zero exit in `deps` or `setup` (the command never ran) and the other non-verdict exits are `lost`. A ticket still queued or running is `live`.
- One line per package: verdict, attempt, ticket id, host, wait, run time, a reason, and the earlier attempts. A package with no ticket reads `not started`. `--json` prints the same as one object.
- Exit `0` when every package is green, `1` when any is red, else `75`. A queue lookup that fails ends the whole read with `75` and says so; it is never read as "no ticket".
- The queue deletes a finished ticket after a time (7 days by default, `lanePull.rowRetentionMs`); after that the package reads `not started`.
- Two clones of one origin look up the same keys. Clones whose git writes files differently (line endings, LFS) have another snapshot hash, so each reads the other's result as `lost`; they cannot share a job.
- A package that passed but left processes behind (`groupReaped: true`; the runner stopped them) is green: the command itself ended with 0, so `run` does not run it again. The result cache is stricter and never serves such a result.
- A withdrawn ticket holds no key, so it is no attempt: the package reads `not started`, also when the ticket was withdrawn during the lookup.
- A setup or dependency step that was killed is `lost`, not `cut`: the command never ran. The one exception is the package's own deadline (`deadline_exceeded`), which is `cut` in every phase.

### `lane job run`

PKG-718. `lane job run --job <name>` submits every package of the job that has no live and no green ticket for this commit, follows them all and ends with the lines of `lane job status`. **Run the same command again and only what did not pass runs again.** There is no second command for that.

- It needs what `status` needs (a clean checkout, a sound job file), and two more things, checked before anything is submitted: the job's lane sets `"localRefused": true` (a keyed run on a machine with room for it would be refused with `76`), and no package's `limitMinutes` is above the lane's own limit (the host's `laneDeadlines`, the lane's `deadlineMs`, else the global one; `--deadline` can only shorten it). Otherwise `64`.
- It reads attempts 1 to 5 of each package once, at its start. A package whose highest attempt is live or green is not submitted. Any other gets the highest attempt found plus one. After attempt 5 it gets none: change a file and commit it. An empty commit or a new message keeps the git tree, and so the used keys. A failed read ends with `75` and submits nothing.
- Each package is a child `lane run --detach --lane <lane> --group <group> --deadline <limitMinutes>m --timeout 10m --dispatch-key <key> -- <command>`, started without a shell in the checkout with `LANE_BROKER_CONFIG_FROM=worktree`. A child that ends `75` or `76` is tried again with the same key, three times in all, 15 seconds apart. A key held by a ticket of this login that another machine submitted (`73`) is that ticket. Any other refusal stops the submissions; the child's own message is printed as it is and its code is the exit. A key held by another login is `64`, and the message says so. After a failure that does not rule out a ticket (anything but a usage error), the command says the package may have been submitted; the next `run` finds that ticket or submits it.
- A package with an attempt that ended without a confirmed stop is not submitted again on this tree, because that test may still be running: the queue wrote it `lost` (except `release-cap`, which never started), a cancel was not confirmed, or the runner's result does not prove the stop. The line names the ticket. The queue never confirms it later, so make sure the test has stopped on its host, then change a file and commit it. When the queue deletes that ticket (7 days), the package can be submitted again.
- Before each submission it checks that the checkout is still clean and on the same commit and tree. A new commit stops the submissions with `64`, also when it changes no file. Tickets already submitted go on.
- It follows each ticket by its id every 15 seconds, never by its key. A withdrawn ticket is `lost`, and so is one gone from the queue. After 10 minutes without a good read of a ticket it ends with `75`; a read still unanswered then is abandoned.
- Verdicts come from the same function as in `status`. A result for other files (an edit made during the run reached it) reads `lost`, never green, and the next `run` runs it again.
- A job's lane cannot be named `--`.
- Ctrl-C ends this command only (`130`), also while it waits for the queue or a submission. It cancels no ticket; the same command picks the job up.

What it promises, and what it does not:

- **One command starts at most one test per package,** and a job has at most 8 packages. A ticket withdrawn before it ran may be replaced by a second one.
- **A live ticket is shared.** Two commands at once, or a command killed and started again, never have two live tests for one package, as long as the files are the same byte for byte and the queue login is the same. The queue gives one ticket per key, and a package with a live ticket gets no new attempt.
- **A finished red one is not shared, on purpose.** A command that starts after attempt 2 ended red submits attempt 3, also while the command that started attempt 2 still waits for other packages. Each command reports the attempts it chose or found at its start. Five attempts per package is the limit for all commands together.
- **One exception, accepted on purpose.** The queue deletes finished tickets after 7 days. If that happens between the reads of two commands, they can choose different numbers, and one package can run twice at the same time. Both results are honest and the higher attempt decides. The cost is one extra run.
- **It does not freeze the checkout.** A file edited while packages are being submitted reaches the later ones; their results read `lost`.
- **Packages do not shorten the queue.** The work stays the same and the number of tests rises. It is for the few longest jobs started by hand, where losing a whole run is dear. The merge train already runs parts and reruns only the failed ones.
- **No clock covers the whole job.** `--deadline` limits each attempt, and there are at most five.

### `lane capabilities --json`

Prints one JSON line: `{"version", "capabilities": [...], "schedulerMode", "admissionMode", "classes": {"mode", "configHash", "stateRoot", "valid"}}`. `capabilities` is the
same list `lane remote-probe` advertises (`elastic-claims/1`, `priority/1`, `priority-urgent/1` (`--priority urgent` is accepted), `artifacts/1`, `sim-safe-backfill/1`,
`lane-aging/1`, `group-reap/1`, `remote-withdraw/1`, `exclusive/1`, `attempt-logpath/1`: a remote attempt record carries the submitter's `logPath` and `cwd`, so a caller that crashed between `lane run --detach` and learning the id can find its attempt by `--log` path, BRAIN-462, `classes/1`, `remote-drain/1`, `queue-retier/1`: `lane priority` works on a ticket queued here, `lease-check/1`: `lane lease-check <id>` exists, BRAIN-553). `classes` reports the work-class caps in force (see [Work classes and per-machine caps](work-classes.md#work-classes-and-per-machine-caps)). `schedulerMode` is `priority` when a valid `sched-v2.json` fence is present and
`legacy` otherwise; `admissionMode` is the global config's `schedulerMode` (`active` or `shadow`). A caller that needs
a feature (for example a pool gate that requires `group-reap/1`) checks this before relying on it.
