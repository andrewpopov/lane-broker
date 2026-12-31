---
kind: reference
summary: Requires, capability tags, pinning, avoiding a runner, placement constraints and prewarming
---
# Runner placement

### Tools a lane needs on the runner (`requires`)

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

`deny` (agent config key, `lane node-setup --deny`, the lane module's `deny` param) is a per-runner preference list: `repo:<owner>/<name>` (any ticket of that repo, by the full lowercase name the submitter stamps; `adhoc` for a repo without one), `lane:<owner>/<name>/<lane>`, or any requirement string a ticket carries. It is read from `runners.deny` by `ld_claim` (signature unchanged, so an agent before this release claims as before, with an empty deny), and one predicate, `lane_dispatch.denied`, is applied to `ld_needed_tools` (a requirement only denied tickets carry is not returned, so it is not probed), to `ld_claim`'s candidate selection and to its head reservation (a denied aged head neither reserves nor holds this runner back: permitted work behind it claims). It is a preference the runner enforces on itself, not a security fence: it keeps work off a host that could run it, it does not stop a credential from being used, and another runner or an operator can still run the ticket there. Use admin-owned principal fences and credential isolation for that. `scarcity` does not yet count deny.

**A setting or a hold (PKG-748).** The agent config's `deny` is a setting: read once at start and lifted by hand. A refusal for a while is a hold instead: `lane hold set <name> --deny <entry>[,<entry>...] --owner <o> --reason "<why>" (--for <length> | --until <iso>)` writes it to `<broker home>/holds.json` (the agent's `brokerHome`), with an owner, a reason and an end, and leaves the config's `deny` untouched. Before each claim the agent reports the config's entries plus those of every deny hold in force, each once, so a hold takes effect at the next claim and stops at its end with no restart. A test that alone needs some tool may have to wait for another poll after the first report following expiry, since `ld_needed_tools` reads the refusals stored before that report. A claim sent again after a lost answer takes nothing new while the refusals in force differ from those last reported, the queue cannot enforce an active hold, or the current connection has yet to report the deny list. The agent claims no new test, and says why, while a refusal may be lost: `holds.json` cannot be read, or an entry in it is broken and has a `deny` key or is not an object (the claim state reads `paused:holds-unreadable`; a broken memory or processor hold does not stop claims); the config's and the holds' entries come to more than 32 together (`paused:deny-too-many`, and `ld_report_facts` is not called); or a deny hold is in force and the queue has no `ld_report_facts` (before migration 016, `paused:deny-unsupported`). Without a deny hold such a queue is claimed from as before. An agent older than PKG-748 ignores deny holds.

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
cannot see tools, so a lane whose tool no agent has waits queued until `queuedTimeoutMs`.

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

### `remoteExclusive` (removed)

`remoteExclusive` is refused at config load, by name, with exit `64` (on `lane run` and on a runner's intake of a snapshot that still carries it, `true` or `false`):
`lane "<name>": "remoteExclusive" is no longer supported: it holds a whole runner. Remove it and book cpuCores/memoryBytes honestly; leases are CPU-enforced (BRAIN-695).`
A lane that holds a whole runner is the opposite of an enforced lease: book `cpuCores` and `memoryBytes` and let the scheduler share the runner.
The `remote-exclusive/1` capability is no longer advertised.

### Runner capability tags (`requiresTags` / `runnerTags`)

A runner declares what it supports in its **own** global config, `"runnerTags": ["browser"]` (names as for `requires`; default none). A lane (or
the repo) lists `"requiresTags": ["browser"]`; the sets merge like `requires`. It is one more readiness check (`tags`, `src/runner-readiness.js`):
the submitter sends `--tags browser` in the probe it already makes, the runner answers `tags: { browser: true|false }`, and a runner that
lacks a tag, or an older one that answers nothing, is **not ready** and shows `missing tag browser` in `lane status`. Use it to keep a lane off
a runner whose OS or tooling the repo does not support (Playwright on an unsupported distro) by leaving the tag off that runner.

### Pinning a run to a runner (`--tag` / `--runner`)

`lane run --runner evo-x2` runs the ticket only on the pull runner named `evo-x2` (`--target-host evo-x2` is the same flag by another name, PKG-439); `--tag t` (repeatable) adds any tag. It stays a **claim filter**, not a push: the ticket is enqueued with
`requires_tags = <lane requiresTags> + <per-run tags>` and the queue's `eligible()` lets a runner claim it only when its principal's tags cover all of them.

- **Identity tag.** Every agent principal carries `host:<its host>` in `lane_dispatch.principals.tags` (migration 012: a trigger adds it on insert and update, and drops any other `host:` tag an admin sets), so no runner needs config. `runnerTags` in a runner's own config stays plain names and cannot start with `host:`. Pinning is pull dispatch only: a push runner is not matched.
- **Live runners only (PKG-600).** `ld_placeable`, the count `lane run` asks before it routes a pull run, counts only the placeable runners whose `last_seen` is within the same 120 s online window, for tagged, pinned and unpinned runs alike (`live_placeable_count`; claim ordering still counts every principal). When none polled in that window but runners are registered (a queue outage, a reconnect backoff), `placeForPull` asks again every 5 s for up to 30 s before refusing ("no queue principal is eligible for this ticket"); with none registered it refuses at once. Either way a run is never queued behind a runner that stopped polling. A ticket a runner claimed and then requeued drops its recorded host, so `lane status` no longer shows `pull@<host>` beside `stage=QUEUED`. A ticket already queued still waits as long as it takes unless `lanePull.queuedTimeoutMs` is set (it is absent by default, BRAIN-509).
- **Fail fast.** Before enqueuing, `lane run` asks `ld_placeable_detail(repo, tags)` (with the class platform and avoided hosts when the run names them, and the refusal then names them too): the agent principals that could claim it, the same set `ld_placeable` counts, and when each last polled the queue. None registered: `waiting: no runner has [host:x]`; all of them silent for more than 120 s: `waiting: no online runner has [host:x]; offline: x (last seen 3h ago)`; both exit **76**, and nothing is enqueued. A host without pull dispatch refuses a `host:` pin outright (exit 76). A queue without migration 012 is asked `ld_placeable` instead, which still catches "no runner has it"; an unreachable queue skips the check. A pinned ticket is never locally eligible (`localIneligibilityOf`): no local-first, speed-aware choice, queue timeout or fallback runs it here, so a runner that goes offline after enqueue leaves the ticket queued; `lane status` shows `tags=[...]` on it.
- A tagged or pinned run also exits **76** before enqueue if every matching runner reports a CPU budget and the run’s CPU need exceeds them all. The need is the CPU claim, or the rounded-up CPU floor capped at the claim for an elastic lane. For example, `lane run: needs 2 cores; largest eligible budget is 1 (aws)`. If an older queue returns error `42883` for the six-argument `ld_placeable_detail`, the client falls back to the older signature and applies the same CPU refusal rule using any `budgetCpu` values it returns. The five-argument SQL function returns host and last-seen information, so its response skips the CPU refusal.
- **Result cache.** The effective tags join the content key of a run that has per-run tags, so the same content pinned to another machine is neither served another machine's pass nor refused (exit `79`) for another machine's failure; the ticket carries them as `contentKeyTags` so the finished run's history row is keyed the same way. A run without per-run tags keeps its old key.
- **Old runners.** The filter is in the queue, so a runner of any version sees only tickets whose tags its principal covers; none needs an upgrade for pinning. The lane-broker release must be installed on the Mac that submits.
- **Use.** `--runner` is a debugging and canary tool: it takes the ticket off every other runner, so a pin to a busy or drained runner waits for it.

### Keeping a lane off a scarce runner (`avoidTags`)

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

### Placement constraints (`--class`, `--avoid-host`)

A ticket can name where it may run, and the pull queue enforces it at claim time (migration 015, `lane_dispatch.placeable_on`): the candidate query of `ld_claim`, its head-reserve query, `ld_needed_tools` and the scarcity order key all call that one predicate, so a runner neither takes a ticket it may not run nor holds capacity back for one. Both are hard; the soft `avoidTags` above is unchanged and keeps its grace period. Pinning to one runner (`--runner`, or its alias `--target-host`) is not a placement column: it is the `host:<runner>` tag of "Pinning a run to a runner" above, which `eligible()` already tests.

- **Platform is admin-set**, never reported by the runner: `lane-runner-admin set-platform <host> darwin|linux|win32|none [--apply]` (a dry run prints the principal's tags, repos, max_claims and platform and the one call that changes the platform; `--apply` re-reads and fails if tags, repos or max_claims differ afterwards) and `add --platform <p>` for a new runner. `ld_set_principal` is untouched, so setting a platform can never widen a runner's repos or re-enable a disabled one. Every runner version gets the platform at once because all filtering is in the queue.
- **Class grammar**: `<platform>[+tag[+tag...]]`, platform one of `darwin`, `linux`, `win32`. The class's tags are added to the ticket's `requires_tags` (a hard filter the queue already enforces), so `linux+browser` needs a linux runner that also declares the `browser` capability tag. Tools (`requires`) stay separate.
- **Host ids** are canonical runner ids, lower-case. The config key `hostAliases` (`{"WinTop-WSL": "wintop"}`; keys lower-case, values runner ids, no key may also be a value) maps other spellings before the queue sees them. The queue then refuses (`76`, "unknown host <id>") an id it has never known, so a missing alias can never silently bypass an avoidance: `--avoid-host` takes a current runner or a host that appears on a retained ticket or attempt (so the failed host of a runner since removed can still be avoided). A runner pin is answered by the pre-enqueue check of the pinning section (exit `76`). When an alias is applied the queue is asked for its known hosts and an alias key that is itself a known host is refused (`64`): an alias must never map one real runner to another.
- **Pull only.** A class, an avoided host or a runner pin forces the ticket onto the pull queue, decided before a nested lease, local-first or speed-aware policy, push runner selection, rebind or rebalance can move it: a placed ticket never runs locally, never on a push runner, never falls back to local when the queue is unreachable (`localFallbackWhenUnreachable` and a lane's `pullLocalFallback` are ignored for it), and is never rebalanced. A run that would not be dispatched at all (`--local`, an exclusive lane, a nested run, pull dispatch off) is refused `76`.
- **Exit codes.** `64`: a malformed class or host, a runner both pinned and avoided, an alias that shadows a runner, an `--id` reused with another placement. `76`: the queue decided it cannot be placed (no runner satisfies it, an unknown host, a queue below migration 015, a dispatch key held by a ticket with other placement); nothing was enqueued. `75`: the queue was not reached before anything was sent, so nothing was enqueued and submitting again is safe; once the enqueue was sent, an ambiguous failure follows the ordinary recovery (the same ticket id or dispatch key) and is not claimed safe to retry as a new submission.
- **Cache.** A run whose only placement is a host pin (`--runner`, `--target-host`, `--tag`) follows the pinning section: its result cache is keyed by the tags. A run with `--class` or `--avoid-host` is never answered from history: it skips the result cache, the known-red refusal and every history verdict, as an explicit `--id` does, so a confirm-elsewhere run is not stopped by the original red.
- **Dispatch keys.** The queue stores the canonical placement on the ticket. A placed request for a key (or an id) held by a ticket with another placement is refused `76` ("dispatch key held by a ticket with different placement"), never adopted: a confirm-elsewhere attempt must use a fresh dispatch key. An unconstrained request adopts any holder, placed or not (the holder ran under a placement at least as strict). A placed submission cannot be combined with `--id` (exit `64`, "placement constraints cannot be combined with --id; use --dispatch-key for idempotent resubmission", before any network call or file write): `--dispatch-key` is the idempotency handle for a placed run. A host alias that is itself a known runner is refused (`64`) before any adoption; if the queue cannot be reached to check it, nothing is submitted and the run exits `75`. `--timeout` is one deadline over that check, the key lookup and the wait: each queue call gets what is left of it, and a budget spent before the wait ends the run `75`. 
- **Unplaceable after enqueue.** A ticket stays queued if its only runner is removed or re-platformed. The owner view the poller reads carries `unplaceable` (`no-runner`, `tags`, `class`, `avoid` or `cpu`, the first failing test across the agent principals with `max_claims > 0`; `cpu` means every otherwise-eligible runner's stored CPU budget is below the ticket's floor need), the poller copies it into the local attempt, and `lane status` shows `queued (unplaceable: <reason>)` beside the pull stage, ahead of the `tags=[...]` of a pinned run. A ticket with no `lanePull.queuedTimeoutMs` waits indefinitely: nothing expires it except that timeout.
- **Detached.** `--detach` with a placement (or a key) waits for the durable supervisor acknowledgment, so a refusal is the exit, not an id. If it has not arrived within `--timeout`, an unkeyed submission prints its id (a bare line, or `{"id": ..., "pending": true}` with `--json`), says `lane wait <id>` and exits `75`; it never says to retry.
- **Mixed versions.** A placed envelope is version 3, which the PKG-438 reader (versions 1 and 2) refuses, so an older recovery process cannot enqueue the run without its placement. An older client against this queue sends no placement and is unaffected; older agents are safe because the filtering is in `ld_claim`, whose signature is unchanged.
- **Follow-up outside this repo.** The zirkbot collector `ops/monitoring/collectors/lane-pull.sql` reimplements `eligible`; it does not know placement yet.

### Prewarming a runner (`prewarm`, `lane runner prewarm`)

`"prewarm": true` on a lane marks its `remoteDeps`/`remoteSetup` as worth warming (a cold `art:pull` is minutes). From a checkout of the repo,
`lane runner prewarm [--lane <name>] [--runner <name>] [--dry-run]` sends that lane's snapshot to each online runner (or one) with the command
`true` at `low` priority, so the runner's own broker runs the setup and leaves its per-machine caches warm for the first real ticket. The
lane is `--lane`, else the repo's only `prewarm: true` lane. Give it a dedicated lane with the same setup. It exits 1 if any runner did not warm. It is manual: nothing schedules it yet, and a running prewarm is an
ordinary low-priority ticket on the runner (not preempted by later work).
