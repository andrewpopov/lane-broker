# lane-broker — release history

Version-by-version history of `@andrewpopov/lane-broker` as it affected this
fleet: what each release changed, and the incident behind it. Read it only when
debugging a specific version's behaviour. **Current rules live in
[`lane-broker.md`](https://github.com/andrewpopov/agent_brain/blob/main/knowledge/lane-broker.md); where a release note below states a rule, the
reference restates it as of the installed 0.34.0.** Its release commits
(`lane-broker <version> (...)`) are the other release-by-release source; this
changelog keeps the fleet-specific incidents and install notes that are not there.

## 3.0.0

- `lane pause` needs a reason and an end, with the rules, the words and the exit code 2 of `lane drain`: `lane pause "<why>" --expires <iso|duration>`, at most the `longest` length of kind `machine` in the hold settings (PKG-756). A pause whose end has passed stops no test, and a waiting ticket starts with no `lane resume`. A reason that is only `list`, `status`, `show`, `help`, `resume` or `clear` is refused, for `lane drain` too, and `--expires` takes days (`1d`) for both. `lane status --json` keeps `paused` as the reason and adds `pausedUntil`. `lane hold list` shows the pause's end and the overlays a person wrote in `config.d`. `lane resume` and the migration's own pause work as before; an old plain pause file still pauses until `lane resume`.
  
  An older lane-broker reads the new file as a pause with no end: it pauses while the file exists, shows the whole line as the reason, and does not lift it at its end. That needs `lane resume`, as before, also after a rollback.
  
  Breaking: `lane pause` without `--expires` is refused. Two agent_brain guides hold the old recipe, `knowledge/fleet-tool-versions.md` and `knowledge/lane-broker.md` ("Reinstalling under running lanes"): `trap 'lane resume' EXIT; lane pause 'upgrade'; npm i -g ...`. With this version the pause is refused and, because of the `;`, the install goes on without a pause. Update both guides to follow the [operations upgrade recipe](../docs/guides/operations.md#install-and-upgrade-on-a-host). Pause admission, arm the resume trap after the pause succeeds, and wait for zero running lanes while the pause remains active before installing. Choose a pause long enough to cover the wait and installation. (#485)

## 2.4.0

- A pull request check runs the tests its change can affect, and main runs the whole suite at most every four hours. The leak guard now sees every test file's temp dirs, a retry can no longer hide another failure, and a red run names the files that ran.
- The runner's package store now leaves room on a small disk: it holds at most the smallest of `remoteDepsCacheMaxBytes`, 20% of its disk and what leaves 5 GiB free. It also drops the half-finished sets of dead processes. The agent's hourly `lane gc` trims it without a test running (`depsCache` in the summary; skipped with `--dry-run` or `--max`). A store, entry or `leases` folder that is a link or lies outside the runner's root is refused, and nothing in it is written or deleted. (#483)

## 2.3.0

- `lane hold set <name> --deny <entry>[,<entry>...]` refuses tests on a machine with an owner, a reason and an end, in `holds.json`; the lane agent reports it beside its configured `deny` from the next claim on and stops at its end. While a refusal may be lost (an unreadable `holds.json`, a broken deny entry, more than 32 entries, or a queue without `ld_report_facts`) the agent claims no new test and says why. (#482)

## 2.2.1

- `lane pull gc` now tries a blob folder whose listing fails once more at the end of the same run, and fails the run only when the second try fails too or the budget leaves no time for it. The summary gains `foldersRetried`. (#481)

## 2.2.0

- `lane runner why [--json]` says why a pull runner takes no more: its CPU and memory limit, what set it (a config file and key, the machine's own CPU cap, or the grant), when it ends, and what blocks the next claim (no free CPU, memory or weight, load pacing, a queue reservation, a drain, a block in the queue). The agent publishes the limit in `status.json` and as `lane_agent_cpu_limit_cores{reason}`. (#480)

## 2.1.0

- `lane.pull_tickets`, the queue view monitoring reads as `lane_reader`, now ends with the ticket's `dispatch_key`, so a package's run can be followed by its key. Run `applyMigrations` as shown in `docs/guides/lane-dispatch-db-runbook.md` to apply `functions.sql` and `functions-focus.sql` in one transaction. After upgrading, keep the new view definition because PostgreSQL cannot remove a column with `CREATE OR REPLACE VIEW`. (#478)

## 2.0.0

- A machine pause needs a reason and an end (PKG-747). `lane drain` refuses to run without a reason and `--expires`, and `lane runner block-tests` without `--for`; both refuse a length over the `longest` of kind `machine` in the hold settings (`7d`), for every owner and host. `lane drain --keep` keeps the drain in force after its end, and `lane hold list` lists every drain marker, a keep drain `overdue` once its end has passed. `lane drain --shutdown` and bosun's `lane drain-hook` are unchanged. **Before this version is installed on the Mac that runs the test fixer, change agent_brain's `global/hooks/test-fixer-lane-guard.sh` to pass an end (`lane drain "<reason>" --expires 30m`), or its drain is refused.** (#479)

## 1.5.0

- A remote test job's throwaway snapshot repository now stores files without compression, so `git add` takes about a third less time before each job (measured on a 9,768-file, 133 MB repository: about 4.1 s to 2.6 s). (#477)
- `lane hold set|clear|list` keeps memory or processors free on a machine in `holds.json`, with an owner, a reason and an end for every hold. A hold only adds protection, lifts at its end unless `--keep`, and is applied after the overlays (PKG-746). (#472)

## 1.4.0

- A pull job cancelled while it waited in the shared queue, and that no machine ever took, now says so in `lane result`: `neverClaimed: true` and `waitedMs`, the time it waited in the queue. A stop that reaches the supervisor during a queue read is sent at once instead of a poll later. (#475)

## 1.3.2

- The pull agent runs `lane gc` for its own root in a child process 60 s after it starts and then hourly, so a quiet runner clears finished runs by itself. `lane gc` without `--max` now sweeps one list of ticket folders in short batches and waits for each removal, so read-only trees go too. A marker stops holding a past-retention ticket killed by a restart, and a tmp dir that cannot be moved, or whose owner cannot be checked, keeps its ticket whole until a later sweep. (#470)

## 1.3.1

- A test sent from a fleet build's branch `fleet/task/<taskId>-<12 hex attempt>`, or from the bare `fleet/task/<taskId>`, now carries `<taskId>` as its work key, so it ranks and counts by its task instead of by its repo alone. (#473)

## 1.3.0

- A waiting `lane run` whose run the kernel killed for memory (`memory-killed`) runs once more with at least 1.5 x its peak, never a third time, and later leases of that lane on the same machine hold at least 1.5 x that peak for 14 days as far as free room allows. `rightSizeFromHistory: false` or a lane's `rightSize: false` turns both off. (#465)

## 1.2.1

- `lane wait` of a run refused before the queue now prints the stored reason on stderr (one line, at most 500 characters, URLs, connection values and passwords removed), so it lands in the caller's own output. The exit code is unchanged. (#469)

## 1.2.0

- The bosun lane module takes `budgetEnforce` and `budgetFallback` (both default `-`, which changes nothing); `lane node-setup --budget-enforce true|false --budget-fallback <json>` writes `lanePull.budgetEnforce` and `lanePull.budgetFallback` into the runner's broker config together with `memoryReserveBytes`, in one checked write or none. Enforcement without fallback processors is refused, `"false"` switches a machine off, and no machine is switched on by default (PKG-774). Checking a broker config in `node-setup` no longer changes the classes fence in the state dir. (#466)

## 1.1.0

- Pull queue: each focus group can have a target and a maximum of running tests (`ld_set_focus_groups(groups, low_hold_s, limits)`, migration 025), so one project cannot take every test place; `ld_focus()` reports `limits` and `running`, and the list takes up to 40 groups. Urgent tests pass a maximum and still go first. (#463)

## 1.0.0

- `lane status` names who uses the machine outside every lease: program, account, start time and, on Linux, the script after an interpreter and the working folder. It no longer prints any command line, which can hold a key: `cmd` is gone from `lane status --json`, and `program`, `user` and `startedAt` replace it. (#459)

## 0.158.1

- `localLanes`: a test whose lane is added to the list while it waits in the pull queue now runs here when its wait ends; a local run's pipeline asks for its lease's exception before every phase, so a supervisor that dies during setup leaves the command unstarted; and a list naming an owner or repository that cannot exist (upper case, `*`, `..`) is set aside with the existing warning. (#461)

## 0.158.0

- With `lanePull.budgetEnforce` true, bosun's grant alone bounds the processors a machine offers for tests, up as well as down: `cpuAdmissionPercent` and `cpuReserveCores` no longer limit them. With no grant or no bosun the `budgetFallback` applies, never the whole machine, and the demand and fallback follow the supervisors' capacity. Nothing changes while `budgetEnforce` is false, its default. (#460)

## 0.157.0

- Pull queue: while a focus list is in force, a test that has waited 3 hours (`starve_horizon_s`) ranks with the first focus group, so an off-list test is no longer overtaken for as long as the focus repos keep submitting. (#455)

## 0.156.0

- `localLanes` (PKG-505): a host with `localExecution: "refused"` still runs the lanes it lists as `<owner>/<repo>/<lane>`, and sends every other lane to a runner as before. The marker file and `LANE_BROKER_LOCAL_EXECUTION=refused` still refuse every lane, a wrong list is set aside with a warning and opens nothing, and `lane status`, `lane capabilities` and `lane doctor --dispatch-only` report the listed lanes. The default empty list changes nothing. (#457)

## 0.155.1

- Removed client support for queue schemas older than 15. A placed or keyed run against such a queue fails with the database error instead of the "queue too old" refusal, and the queue client always sends the full enqueue call. (#453)

## 0.155.0

- A runner test killed by a machine restart now gives back its `work/` copy and tmp dir at the next cleanup, when it has no lease and no queue entry, instead of after the 7-day retention: `publisher.json` records the kernel boot id, and a ticket whose publisher ran in an earlier boot counts as finished for that cleanup. Tickets written by an older version have no boot id and still wait for the retention. The lease tmp-dir sweep now skips an `lb-*` folder it may not read instead of stopping there. The pull agent's recovery after a restart no longer writes a cancel marker that would hold such a ticket, and a tmp dir the cleanup cannot verify keeps its record for a later sweep.
- Pull queue: a test now carries the work it is for (`header.work`: the ticket key of its branch, or a fleet task id), and a focus list may name work keys as well as repos, up to 4000 entries. A test whose key is listed ranks by it, also for the head reservation; any other test ranks by its repo as before. The focus functions moved to `sql/lane/functions-focus.sql`, applied with `functions.sql` in one transaction. Takes effect when the function files are applied to the queue database; no migration. The key is read from the branch at submission, not at dispatch. `ld_set_focus_groups` refuses a list with a work key while the installed `ld_claim` ranks by repo alone. (#448)
- New switch `cpuLearning` (`"off"` by default, live reload). With `"on"`, a run past its first two minutes is counted, for admission and for what a runner offers, at its lane's usual processor use on this machine (p90 of the mean of its last 50 counted runs in 14 days, from 5 runs), never under half its grant and never under its own recent mean. Its CPU limit and grant do not change. The admission log marks such a lease `(learned)`. A pull run that the queue shrank below its request no longer counts as a full grant, here or in history-informed CPU; a pull row written before this version is not counted either. (#454)
- `lane job run --job <name>` submits every package of a test job that has no live and no green ticket on this commit, follows the tickets by id and says which packages are red; the same command again runs only what did not pass. `lane job status` now reads a withdrawn ticket as no attempt, and a killed setup or dependency step as `lost`, not `cut` (the package's own deadline stays `cut`). A keyed `lane run` that the queue refuses now names the queue's reason, such as a key held by another owner. (#450)

## 0.154.0

- `lane run --detach --leave --dispatch-key <key>` submits a test and leaves: it returns when the queue has the test, as `--detach --dispatch-key` does, and its supervisor then ends, so no process waits on the submitting machine. `lane reconcile`, `lane wait` and `lane cancel` settle the ticket later; `lane status` shows it as `[left]`, `--force-settle` and the sweep's age-out never end it, a queue outage leaves a submitted ticket unresolved instead of lost, and a late result never replaces a file changed since the submit. Advertised as `leave/1`.
- The machine that runs a test now reserves its memory from that lane's own measured cgroup peaks there (1.15 x the highest of its last 50 passing runs in 14 days, at least 512 MiB, from 5 runs), lower or, where nobody else here has asked for the room, higher than declared. Placement and admission still use the declared memory. The event `memory-learned` shows declared, learned and granted; `rightSizeFromHistory: false` turns it off.
- With `lanePull.budgetEnforce` on, a runner under bosun whose grant is missing or expired now claims within `lanePull.budgetFallback` (half its standalone figures by default) instead of its whole self, and a claim send whose offer was overtaken by a config or budget change takes nothing new.
- The queue keeps room for a big waiting test only while that room can come free soon, so one long small test no longer keeps a runner idle; after 6 hours of waiting the room is kept whatever runs, and `reserve_run_s = 0` (migration 024) gives the old rule back.
- Tests only: the remote test harness copies one git repository template per test file instead of running `git init` per fixture, the deadline-cancel and lease-key cases end on the event they wait for instead of a fixed sleep, and the `lane runner` usage errors are checked in process with two program starts.

## 0.153.0

- The pull queue's focus list takes up to nine ordered groups (`ld_set_focus_groups`), can hold waiting low tests behind the rest of their group and keeps them from reserving cores, and has an off switch (`ld_focus_off`). Needs queue migration 023.
- Internal: the keyed-enqueue wait moves out of `run.js` into `src/keyed-enqueue.js`, and the pull dispatch envelope builder moves out of `supervisor.js` into `src/pull-dispatch-envelope.js`. No behaviour change.
- `lane pull gc` lists old blobs one `blobs/<ns>/` folder at a time, starting at another folder each hour, so a store that cancels long listings no longer stops the whole blob sweep and one folder that cannot be listed is reported while the others are still swept.
- The Windows shutdown drain attaches to WSL. It passed the distro's name in quotes, which `wsl.exe` takes as part of the name, so it logged `WSL_E_DISTRO_NOT_FOUND` every minute and would have drained nothing; `-Check` starts WSL another way and still passed. Reinstall `lane-shutdown-drain.ps1`.

## 0.152.0

- `lane job status --job <name>` says, for each package of a test job, whether it passed on exactly this commit, using the broker's own result classifier; it reads the queue and submits nothing. A job can now name `"parts": N` in place of `packages`, running its command as merge-train runs gate parts (`TRAIN_SHARD=i/N`). (#435)
- A config overlay can carry an `expiresAt` end time, after which the next reload ignores it with no restart; `lane config effective` warns about an overlay that sets `capacity` or `cpuAdmissionPercent` with no end. (#437)
- The Windows shutdown drain works again. Its WSL half now starts at sign-in, because Windows refuses to start `wsl.exe` once a shutdown has begun, and it drains the account the `lane agent` runs as instead of the signed-in user. The agent now gives a job stopped by a host shutdown 8 seconds to upload its log, not 10 minutes, before it tells the queue. A drain somebody set by hand now survives a shutdown drain and the restart after it. Hosts that use it must reinstall both files (`ops/windows-shutdown-drain/README.md`). (#438)

## 0.151.1

- The capacity a pull runner reports with a claim no longer includes the cores of a claimed simulation that holds no lease, so the queue does not hold cores for a ticket the runner cannot reach (PKG-697). (#434)

## 0.151.0

- A run that fails after the kernel killed one of its processes for memory now records `reason: "memory-killed"` and `memoryPeakBytes`, locally and through every remote hop, and keeps its exit code. The proof is the scope's `memory.events` `oom_kill` count; macOS has no detection.
  A measured scope now sets `OOMPolicy=continue`, so systemd no longer ends the whole run when one helper is killed: the run's own command decides. A pass stays a pass, and a command that waits forever for the dead helper now ends at its enforced deadline or a watchdog instead of at once; with neither, it keeps waiting. (#431)

## 0.150.0

- `lane priority <id> urgent|high|medium|low --reason "<why>"` moves one test that waits in the pull queue to another priority; it keeps its age and the move is logged. Without `--reason` the local command is unchanged. Needs queue migration 022. (#430)
- `lane job check` and `lane job plan` read a test job made of packages from `.test-packages.json`: check says whether every test file is in exactly one package and the lane fits, plan prints each package's files, limit and command. Neither submits anything. (#432)

## 0.149.1

- A pull runner no longer offers the processors of tests (sims excepted) it has claimed but that hold no lease yet, so it does not claim a second test it has no room to run (PKG-697). (#424)
- CPU admission now measures "how busy is this machine" against every processor on it, not this account's cgroup CPU quota: `cpuReserveCores` and `cpuAdmissionPercent` apply to the host, and our own leases are still held to the quota. On a machine with a CPU quota the budget RISES (12 of 16 CPUs with a reserve of 6: from 6 to 10), so check `cpuReserveCores` in the same step as the upgrade. Unchanged without a quota. (#425)

## 0.149.0

- A pull runner now claims a waiting test of a focus repo before other repos' tests, and holds its cores free for one that does not fit yet; priority 9 still goes first and reserves at once too. New `--priority urgent` (queue priority 9). The list is empty until an admin sets it with `ld_set_focus`. Needs queue migration 021. (#422)
- Every run is now stopped after 1 hour by default (`deadlineEnforcement: enforce`): exit 124, reason `deadline_exceeded`, with the last output line. The most any run may ask for is 2 hours; a longer `deadlineMs` in a host or repo config, or `--deadline`, is refused. A host names slow lanes in `laneDeadlines`. An exclusive run keeps the deadline it names. (#423)
- A runner's `deny` list takes the full repo name (`repo:<owner>/<name>`, `lane:<owner>/<name>/<lane>`), the name the queue compares. The short form was accepted but never held a ticket back, and is now refused. A runner whose config still holds a short `repo:` or `lane:` entry does not start until the entry is changed or removed; going back to an older version needs the full-name entries removed first. (#426)

## 0.148.1

- A job on a runner no longer deletes other projects' Playwright browsers when it installs its own (PKG-705). The runner sets `PLAYWRIGHT_SKIP_BROWSER_GC=1` unless its environment already sets it. (#421)
- A pull runner returns a claim its local admission has refused for CPU (`projected-over-budget`) for 5 minutes, as it already did for memory, and the result names what it stalled on (`stalledOn`). On Linux the CPU it offers is now measured from the user manager's cgroups, where its supervisors run local admission, instead of the agent's own. (#420)

## 0.148.0

- `lane runner block-tests <host> --reason "<why>" [--for <duration>]` stops a pull runner taking new tests until lifted or for a duration, `lane runner allow-tests <host>` lifts it, and `lane runner status` shows who blocked which machine and why. Needs queue migration 020. (#417)
- Set activeHeartbeatMs to cap the running lane heartbeat interval independently of queue polling. (#418)
- A green re-run of failed test files no longer reports a file as run when any of its tests was skipped or todo. (#416)

## 0.147.0

- `lane node-setup` takes `--first-work <json>`, and `bosun/lane.yaml` a `firstWork` param, to set the runner's `firstWork` list (`-` removes it; the default `keep` leaves the config as it is). Update a node's package before setting it. (#411)
- A `firstWork` hold now replays a claim request left pending by a crash, so the claimed ticket is released instead of waiting out its lease. On clock-change days a hold covers a repeated window start from its first reading and a repeated end to its second, and a window inside the skipped hour holds nothing. (#411)
- The history row of a clean run of the repo's committed `.train.json` `receiptCommand` records the exact `argv`, the repo slug (`receiptRepo`) and, for a remote run, the git tree id of the dispatched snapshot (`snapshotTree`). Nothing publishes it yet. (#412)

## 0.146.0

- The lane agent's config takes a `firstWork` list: from a lead time before a window of the machine's own work until the window ends, the agent claims no queue job and returns a claimed job that has not started. A started job is not stopped. An older agent refuses the key, so update the agent before adding it and remove it before a rollback. (#409)
- - A supervisor now starts with `--max-semi-space-size=1`. One supervisor lives for each lane's whole queue wait and only polls the queue, but on the train's controller 19 of them held about 1.15 GB. In a synthetic poll loop on Node 24 the flag cut anonymous memory from 38 MB to 25 MB. A `--max-semi-space-size` in `NODE_OPTIONS` still wins. (PKG-668) (#410)

## 0.145.1

- A runner now reports `groupReaped` and `infraError` (a spawn error, or a refusal before the command started) with a result. A row from a protocol 1 pull run that did run its command records `remotePhase: command`, so known-red refusal now works for optionless pull lanes. A remote row records `treeClean` only when its runner said `infraError: false`, so upgrade runners to get it.
  A runner result whose leftover processes had to be killed (`groupReaped: true`) is neither served from the cache nor refused as a known red. A red that ran inside a `systemd-run` CPU scope carries no `infraError`, so on a protocol 1 pull run it is not refused as a known red. (#407)

## 0.145.0

- On a pull runner, `lane status` now says which queued ticket the machine is holding its free cores for, and since when (`claimHold` in `--json`). (#408)

## 0.144.3

- Pull queue: an aged low or medium ticket now ties a high-priority one only after 3 hours, not 1. From 1 hour it still goes ahead of younger low and medium work, so a waiting high is claimed first and no cores are held against it. A high-priority ticket that has waited 10 minutes is claimed oldest first, ahead of the preference for tickets fewer hosts can run. Takes effect when `sql/lane/functions.sql` is applied to the queue database. (#406)

## 0.144.2

- History rows record the commit a run tested (`headSha`) and whether the worktree was clean before and after it (`treeClean`). (#405)

## 0.144.1

- Keep live leases and their CPU readings across clock corrections on WSL and macOS. A real reboot still invalidates them. (#404)

## 0.144.0

- Migration 019 adds `runners.drain_until` and the admin function `ld_set_drain`, plus the read `ld_runner_drains`; `ld_claim` hands a draining runner no new ticket (leases it already holds keep running). The CLI and client methods follow in later changes. (#401)

## 0.143.5

- The lane runner's pinned numpy and Pillow wheels now cover manylinux aarch64 (CPython 3.12-3.15), so `runner-prereqs.sh` and the lane child's `bosun setup` succeed on a Linux arm64 node such as the AWS t4g worker; before, pip's `--require-hashes` found no matching wheel and setup failed. (#400)

## 0.143.4

- A pull agent whose local admission keeps refusing a claimed ticket for memory (60 consecutive polls, about 5 minutes) now returns it to the shared queue as `admission-memory-stalled` instead of holding it until cancelled by hand. The queue requeues it without counting a failure and holds it 60 seconds; the lease is checked under the broker lock that writes the cancel marker. `functions.sql` changes: apply the queue before moving agent pins. (#395)

## 0.143.3

- `ld_placeable` counts only runners that polled within the 120 s online window, so pull work is never placed on a runner that stopped polling; when runners are registered but quiet the run waits up to 30 s for one to return, then is refused. A requeued ticket no longer shows its previous runner in `lane status`. (#394)

## 0.143.2

- A lane agent whose queue connection is refused (Postgres 53300, a role over its connection limit) no longer holds a bosun drain open forever: a claim that was never sent is dropped as soon as a drain marker blocks claiming, even before a connection exists, and the status the agent writes after a failed listen keeps the last tick's drain acknowledgement instead of erasing it (PKG-588). (#393)

## 0.143.1

- `lane status` now reports and exits 0 when the state root is a read-only mount, EROFS (a sandboxed collector): it skips the stale-lease reap instead of timing out on the lock, sets `readOnly: true` in `--json`, and notes it on stderr.
  Other write refusals such as EACCES stay loud (`lockError.code`, exit 1), and `lane remote-probe` marks a read-only snapshot stale. (#391)

## 0.143.0

- `lane run --runner` and `--tag` refuse to enqueue when all matching runners report CPU budgets below the run's minimum claim. The refusal names the largest budget and its runner. (#389)

## 0.142.0

- Queued tickets report `unplaceable: cpu` when their minimum CPU need exceeds every eligible runner's stored budget. CPU-aware placement detail includes each eligible runner's budget.
  The submit-time refusal (`src/queue-client.js`, `src/run-tags.js`) still calls the 5-argument detail function; wiring CPU into it is a later step. (#386)

## 0.141.0

- Add `lane agent --claimable` to print the runner's claimable ticket count without registering with the queue. (#384)

## 0.140.1

- `lane-runner-admin add` now refuses wildcard repository access for an enforcing principal during both dry run and apply, and prompts for an explicit `--repos` list. (#383)

## 0.140.0

- The queue stores each runner's cpu and memory budget when it claims (migration 017), and `ld_claimable_count` reports how many queued tickets fit that budget, so placement and idle-stop can see it. (#382)

## 0.139.2

- `lane-runner-admin add --repos` refuses a repo that is not a lowercase `owner/repo`, `*` or `adhoc` (the forms tickets carry), and `status` shows `repo_mode` and, for an enforcing principal holding such a name, prints a PROBLEM line and exits 1. (#381)

## 0.139.1

- lane-broker no longer pauses claims on systemd older than 254. The scope probe retries without `--expand-environment=no` when `systemd-run` rejects that option (such a systemd never expands `$VAR` in scope argv), and lease and supervisor scopes then omit the flag. Every other probe failure still fails closed. (#380)

## 0.139.0

- A pull runner admits more than one claim for the same lane key, up to that lane's `maxConcurrent`, which the pull header now carries when it is above 1 (PKG-529). Before this, a runner took only one ticket per lane key, so a repo's sharded PR checks ran one shard per host. Releases #378. (#379)

## 0.138.1

- A queued lane is no longer settled as `supervisor-died-while-queued` (exit 75) when only the `/proc/stat` btime boot id drifted (WSL2): a boot change now needs the kernel boot id, otherwise the supervisor liveness check decides (PKG-513). (#374)

## 0.138.0

- Add `lane status --no-reconcile` for monitoring collectors to report orphaned remote attempts without launching a detached reconcile sweep. (#372)

## 0.137.0

- The orphan sweep ages out interrupted pull preparation and persistent reconcile errors. Status shows orphan age and the latest sweep error. Operators can record a lost orphan locally with `lane cancel --force-settle`. (#371)

## 0.136.0

- Migration 016: a runner reports its satisfied and unmet requirements and a `deny` list (`ld_report_facts`, `runners.facts/unmet/deny`); `ld_claim`, its head reservation and `ld_needed_tools` skip tickets the runner denies (`repo:<name>`, `lane:<repo>/<lane>` or a requirement); the lane module and `lane node-setup` take a `deny` param; `ld_enqueue` bounds `requires` to 16 entries of 120 characters in the grammar's shape. (#369)

## 0.135.0

- The lane agent evaluates requirement strings at claim time (BRAIN-2073 slice 1, BRAIN-2074): `tool:<exe>[>=version]`, `os:`, `arch:`, `browser:`, `repo-read:[<owner>/]<repo>` beside bare executable names (unchanged). Probes are async with fixed argv, timeouts that kill the probe's process group, output caps, a TTL and negative cache keyed by resolved executable, and a per-cycle probe budget with rotation; the satisfied list goes to the queue as before (`p_has_tools`). The local fallback checks the same grammar. (#368)

## 0.134.0

- The bosun lane module takes `memoryReserveBytes` (default `-`, unchanged); `lane node-setup --memory-reserve-bytes <n>` writes it into the runner's broker config, refusing a conflicting `config.d` overlay or an invalid agent config. Under bosun, a small node whose bosun budget already holds the system reserve sets it lower so it can claim tickets that budget allows (BRAIN-2038).

## 0.133.1

- The package ships `npm-shrinkwrap.json` (renamed from `package-lock.json`), so bosun can install it into an account store from a version and integrity pin: bosun refuses a package with dependencies and no shrinkwrap (BRAIN-1853, #366).

## 0.133.0

- BRAIN-1853 L-1/L-4: the lane module's setup is now `lane node-setup`, which runs the prerequisites script and then writes the agent config (from the new `laneQueueUrl`, `runnerName` and `rustfsEndpoint` params and the slot files) and, for each repo in the new `repos` param, writes a catalog-style `Host github-<repo>` ssh block (`agent_brain` is `github-agent-brain`) on the `lane-ssh-ro` key and pins GitHub's ed25519 host key. It is idempotent, refuses a missing slot or a conflicting hand-written block by name, and `--check` reports drift. (#365)

## 0.132.2

- Cancelling a lane that was still queued on its runner (never started) now settles as a confirmed cancel at once. Before, the agent reported it unconfirmed, so the submitter waited out `unprovenCancelLostAfterMs` and then reported it lost 75 `cancel-unproven`. (#363)

## 0.132.1

- A ticket uuid now has one stored form, lowercase. `lane run --id <uuid>` stores and prints the lowercase id even when you pass uppercase (macOS `uuidgen`), and `lane cancel`, `wait`, `result`, `lease-check` and `priority` accept either case. A pull record already on disk under an uppercase id no longer fails every `lane reconcile` pass with "pull ticket id must be a ticket uuid": the sweep settles it under its on-disk name like any other orphan. (#362)

## 0.132.0

- `lane --version` and `lane version` print `lane <version>` from the package's own package.json and exit 0, so the fleet toolchain manifest can pin lane by an exact version (BRAIN-1948). (#360)

## 0.131.0

- The lane module's setup installs numpy 2.5.5 and Pillow 13.0.0 from hash-pinned wheels (`pip --require-hashes`, CPython 3.12-3.15 on macOS arm64/x86_64 and linux x86_64, so python3 >= 3.12 is now required), and `--check` reports an installed version that differs from its pin. The Playwright browsers are a manifest param, `browsers` (default `"false"`, passed as `--browsers`); with them on, setup installs the browsers `playwright.lane-runner.txt` names for the pinned version, firefox now among them, and prunes browser builds in the Playwright cache that the pinned version does not install (`--check` reports them, `--apply` deletes them). The README documents running the module from a pinned package on a macOS root daemon (BRAIN-1853). (#357)

## 0.130.0

- `lane-runner-admin add-submit|remove-submit <node>` creates and removes a fleet node's own submit login: `lane_submit_<node>` (`CONNECTION LIMIT 24`, a `submit` principal, a `pg_hba` block keyed apart from the node's runner block), a RustFS user `lane-submit-<node>` on the shared submitter policy `lane-train-rw`, their secrets in the bot vault, and with `--out`/`--broker-home` a complete dispatch-only `config.json` plus `password`, `rustfs.env` and `ca.pem`. The role carries the comment `lane-runner-admin submit <node>`, and neither command touches a role without it (`--force` included); `remove-submit` disables the login and ends its sessions before its locked live-ticket check, puts the login back as it was (recorded on the role, so a resumed run can) on any failure, and archives the vault item. `lane doctor --dispatch-only` checks a node's dispatch-only submitter: local execution refused, pull dispatch is configured (`lanePull.enabled` and a pull runner entry) and the configured login is this node's own `lane_submit_<node>` and answers `ld_known_hosts` as a submit principal, the node's own runner is online and placeable, and no pull-agent state in its home. `lane capabilities --json` lists `doctor-dispatch-only/1`. (#358)

## 0.129.1

- Releases are cut by the merge train: a PR adds a `changes/` fragment instead of bumping the version, and the train writes the version, the CHANGELOG section and the `v<version>` tag when it lands (PKG-502).

## v0.117.0 (2026-11-25): GC collects finished cancelled tickets

- **GC reclaims finished cancelled tickets past retention, with their markers** (PKG-424, lane-broker #299). Before this, a cancelled ticket's directory and marker were never collected, so wintop's ticket store grew to 1891 dirs / 18G. Installed on wintop and this Mac 2026-11-25; GC drains the backlog on its own.

## v0.116.0–v0.116.2 (2026-11-24): pull-runner liveness, stuck-run backstop

- `ld_claim`/`ld_heartbeat` refresh `runners.last_seen`, so a pull-only fleet stops reporting "no runners configured" (BRAIN-1301); the push-only external-load placement check is gone (BRAIN-1266); unreadable queue records are quarantined instead of wedging every claim (BRAIN-1217).
- A pull lane's run limit is a 6 h backstop and a silent run is killed (PKG-413); a reap tag finds lane processes whose suite deleted `LANE_BROKER_LEASE` (BRAIN-1197).

## v0.115.0 (2026-11-24): offline local fallback, ran-on logs, claim-pinned concurrency, memory gate

- **Local fallback while the pull queue is unreachable** (PKG-401, lane-broker #284): opt-in per host with `lanePull.localFallbackWhenUnreachable`. After 10 minutes down, an opted-in host runs its queued and new lanes locally. A double run is accepted. Turned on for workbook-pro only.
- **Every lane log opens with `lane: executing on <host> via <local|push|pull> (ticket, cpu, mem[, runner])`**, and results carry `ranOn` (PKG-402, #287). merge-train shard summaries showed `on unknown` until this release was installed.
- **Test concurrency follows the CPU claim** (PKG-403), and **memory pressure (swap, compressor) gates claims and local admission** (PKG-404).
- **The train shards lane-broker's full suite 4 ways** (PKG-405, #290): about 4,300 tests per run, where the unsharded run took about 100 min serially.
- **Installed by tarball** on zirkbot and wintop (lane module restarted through bosun 1.3.0), mac-grandy (old agent-fleet bosun: the lane child was stopped by PID and respawned), pitelite (`train`, `--prefix /data/train/npm-global`, idle broker), workbook-pro's client, and `lanerunner` (Andrew ran `/Users/Shared/lb-0115-install.sh` under sudo: npm install, then `launchctl kickstart -k system/com.andrew.agent-fleet-bosun`). Running lanes survived every restart.

## v0.110.0 (2026-11-21): `lane drain-hook` for bosun exec drains

- **`lane drain-hook --apply|--lift|--status`** (BRAIN-1220, lane-broker #278): the hook bosun's `drain.kind: exec` calls (contract v1.6). `--apply` writes an owner-`bosun` drain marker carrying `drainId`, `mode` and an `applied` nonce. `--status` exits 0 when drained, 75 when not yet, and 1 when the marker belongs to another drain. `wait` counts remote work fail-closed: work counts as local only with a string id and an absolute cwd outside `<remoteRoot>/tickets/`. Leases are validated (id, bootId, supervisorPid) before `reapAll`. The agent tick reports `drains: [{owner, id, applied}]`.
- **Rollout:** wintop (0.107.0) and zirkbot (0.101.0) are drained first with owner `upgrade-0110`, because neither old agent has the hook. Then 0.110.0 is installed from the registry, the bosun child restarted and the drain lifted. `install.sh`'s pin moves from the stale v0.101.0 to v0.110.0.

## v0.109.0 (2026-11-20): `lane result <id> --json`

- **`lane result <id> [--json]`** (BRAIN-1198, lane-broker #276; version bump #277): the published read of a finished job's result, so merge-train can stop reading `results/<id>.json` directly (BRAIN-1199). Exit 0 found, 82 known but not finished, 83 confirmed unknown, 84 state unreadable (an unreadable, malformed or non-object record), 2 usage. It takes no lock and re-reads result → live state → result for up to 3 passes, because the supervisor publishes the result before it releases the lease. A new `peekLedger` validates the pull ledger without `ensureDurableDir`. Capability `result/1`.
- #275 and #276 both bumped to 0.108.0 in parallel; `v0.108.0` tags #275 (BRAIN-627, the floor slot judges lane load), so this change ships as 0.109.0.

## v0.107.0 (2026-11-20): weight-aware pull claims; lane_reader views

- **Weight-aware claims** (migration 010, lane-broker #270): `ld_claim` takes the ticket's weight, so a runner's `max_claims` budget counts weighted work, not ticket count. Migration 010 was already applied on pitelite before the agents moved.
- **`lane_reader` views:** `lane.pull_tickets`, `lane.pull_principals` and `lane.pull_runners`. Monitoring reads these and never `lane_dispatch` (BRAIN-1154).
- **Installed by tarball** on wintop, zirkbot, mac-grandy (agents restarted under bosun; their running lanes were adopted), pitelite (`train`, `--prefix /data/train/npm-global`, under `lane pause`) and workbook-pro's own client. workbook-pro's `lanerunner` agent needs sudo, so Andrew installs it.
- **Wedge seen during this rollout (PKG-392):** `lane-dispatch-reap.timer` was never deployed on pitelite. A lease that the mac runner dropped stayed `running` for 12 h, and merge-train froze lane-broker's PR CI behind it.

## v0.104.0 (2026-11-14): a Unix-socket queue URL connects by peer auth; lane avoidTags

- **A socket `laneQueueUrl` uses peer auth** (BRAIN-1035, lane-broker #248). A `laneQueueUrl` whose host is a socket directory, such as `postgres://lane_submit_train@%2Fvar%2Frun%2Fpostgresql/lane_queue`, connects with no TLS, no password file and no CA. `lanePull.passwordFile` and `caFile` are refused alongside one.
  - Pitelite's submitter and admin logins are socket-only, per the zirkbot pg_hba design. The old client always asked for TLS, which a socket can't do, so pull couldn't be enabled on pitelite.
  - A TCP URL is unchanged: always TLS verify-full, password required.
- **`lane pull gc` takes its own `--password-file` and `--ca-file`** for a TCP `--queue-url`, and refuses both for a socket one.
- **Lane `avoidTags`** (BRAIN-1072, #247): keeps a lane off runners carrying a scarce tag while another eligible runner is up.
- Installed by tarball on skybox, wintop, zirkbot, mac-runner, pitelite (`train`, `--prefix /data/train/npm-global`) and workbook-pro.

## v0.103.0 (2026-11-14): the lane agent's execution path, the lane agent as a bosun child, and pull recovery; all inert

- `lane agent [--check] [--config]` (BRAIN-1035, rev 6 slices 2+3, lane-broker #242):
  - it claims from `lane_queue`, fetches inputs from RustFS under the runner's own keys, and runs the lane;
  - logs and artifacts are uploaded only at finish, to `lane-out/<host>/<ticketId>/e<epoch>/`;
  - before a claim, it proves no earlier run of that ticket is still going.

  `bin/lane.js` imports the agent module only for `lane agent`. An eager import added 0.1-0.2 s to every `lane` process on a loaded zirkbot, enough to turn the train's timing-sensitive tests red.
- The lane agent as a bosun child module (S2g, #244, test fix #246), for agent-fleet BRAIN-1062/1067:
  - On Linux each remote-exec supervisor runs in a quota-free `systemd-run --user --scope` under `user@<uid>.service`, never in bosun's cgroup.
  - `XDG_RUNTIME_DIR=/run/user/<uid>` is always set, because bosun's environment is minimal.
  - With no scope available, claims pause and status reports `claims: paused:no-scope`. The probe is retried every 60 s.
  - On SIGTERM, running work settles within 45 s, and there is a 55 s hard exit.
  - `lane-agent.prom` is written to `BOSUN_TEXTFILE_DIR`.
- Pull recovery, the placement hook and plan rev 6 conformance (BRAIN-1036 S3, #243).
- Nothing changes on any host until `lanePull.enabled` is set and the agent is started. Migration 006 is still not applied to pitelite.
- Installed by tarball on skybox, wintop, zirkbot, mac-runner, pitelite (`train`, `--prefix /data/train/npm-global`) and workbook-pro, the same way as v0.102.0.

## v0.102.0 (2026-11-13): a lock left by a power cut recovers itself (BRAIN-1013); pull-dispatch slices, inert

- A broker lock whose `owner.json` is empty or unparsable and predates the current boot (`/proc/stat` btime, `kern.boottime`) is reclaimed through the dead-owner tomb path; an unknown boot time never reclaims. `owner.json`, `lock/` and its parent are fsynced after the winning rename, and leaked `.lock-stage-*` dirs are collected (renamed aside first). Before this, skybox stalled after its power-offs on 2026-11-12 and 2026-11-13 until `~/.cache/lane-broker/lock` was moved aside by hand.
- Ships the pull-dispatch slices S2a-c, S3 R1-R5 and rev 6 slice 1's queue SQL (migration 006). All inert while `lanePull.enabled` is `false` (the default); 006 is applied to pitelite's `lane_queue` only as a separate, approved step.
- Installed by tarball on skybox, wintop, zirkbot, mac-runner (`lanerunner`, `zsh -lc`), pitelite (`train`; needs `sudo -u train -H` or `--prefix /data/train/npm-global`, since `sudo -u train` alone keeps the caller's HOME and npm tries `/usr/lib`) and workbook-pro. The fleet registry published the tag on its own.

## v0.101.0 (2026-11-12): the deps cache accepts allowlisted registries (BRAIN-1010)

- Runner config `depsCacheRegistries` (default `["https://registry.npmjs.org/"]`) lists the registries whose tarballs the installed-deps cache accepts. Every runner (wintop, skybox, zirkbot, mac-runner) carries `["https://registry.npmjs.org/", "https://npm.tail615381.ts.net/"]` since 2026-11-12, so repos migrated to the fleet registry ([`package-registry.md`](https://github.com/andrewpopov/agent_brain/blob/main/knowledge/package-registry.md)) keep their cache. A registry or `file:*.tgz` entry now also needs a valid SRI integrity; an empty one made npm verify nothing.
- First release installed on the runners from the fleet registry itself (`npm install -g --@andrewpopov:registry=https://npm.tail615381.ts.net/ @andrewpopov/lane-broker@0.101.0`). On zirkbot and mac-runner the runner's `lane` is the one on the `zsh -lc` PATH, not `bash -lc`'s: zirkbot had a stale 0.58.0 under `/usr/local`, mac-runner was on 0.90.0.

## v0.91.0 (2026-11-07): BRAIN-805 aged-head futility (not BRAIN-867)

- This entry used to say v0.91.0 shipped BRAIN-867's `elasticFloorAfterMs`. It did not: that branch (`claude/brain-867-elastic-floor-age`) never landed, and no release has the setting. Local admission still shrinks an elastic claim at once. Pull dispatch got a server-side wait in 0.106 (BRAIN-1099, `cluster.elastic_floor_after_s`).

## v0.86.0 (2026-11-01): a local fallback prepares its tree first (BRAIN-769)

- A remote lane falling back to local reconciles `remoteDeps` and runs `remoteSetup` first, through the remote pipeline in the admitted scope. Before this, the `train` lane in a merge-train clone failed with `command not found` inside `localWindow` and the train recorded a false red.
- A failed preparation exits 77, which is never a cached verdict, and the command does not run. A tree with no lockfile skips the install. Explicit `--local` runs are unchanged.
- Durvivors' window runs exit 77 on the Mac, because its d2data extract is not at the runner path there.
- **Installed** 2026-11-01 on the Mac, from a tarball packed at tag v0.86.0, under a trapped `lane pause`. The runners were not reinstalled.

## v0.85.0 (2026-11-01): a memory-denied head gets bounded backfill (BRAIN-772)

- A head denied on memory now allows `resourceSkipLimit` backfills, then is reserved, like a head denied by the CPU projection. On skybox the head was memory-denied 36-53% of queued time while tickets that fit waited up to 20 minutes.
- The head's record keeps a memory reading, and selection skips a ticket that would not fit it.
- **Installed** 2026-11-01 on the Mac, skybox-runner, wintop-runner and zirkbot from a tarball packed at tag v0.85.0, under a trapped `lane pause`.

## v0.84.0 (2026-11-01): bypass follow-ups and remote queue status (BRAIN-771, BRAIN-770)

- A ticket predicted short stays local when the chosen runner already has a queue and a bypass slot is free. Idle runners still win, and the fallback stays rebindable.
- `commandFamily` looks through `env` and `sh -c`. Shell syntax, newlines, bare wrappers and scripts get no family.
- A queued ticket records why it did not bypass as `bypassRefused`, carried to the lease and history row, with one `lane-broker-bypass-refused` line per change in `admission-decisions.log`.
- `lane status` shows remote queue wait as `queued@runner` (BRAIN-770, landed under the same version number).
- **Installed** 2026-11-01 on the Mac, skybox-runner, wintop-runner and zirkbot from a tarball packed at tag v0.84.0, under a trapped `lane pause`.

## After v0.82.0 (2026-10-31): lint on push, tests on the PR (BRAIN-763)

- `git push` runs lint only, takes no lane and took 5 s. The train runs the full suite on every open PR; land with `train pr add <pr>`, then `train pr wait <pr>`. `verifyMaster` is off, so each PR pays for one suite.
- **Why:** the hook ran the whole serial suite, 32-39 min, and queued on the `prepush` lane.

## v0.82.0 (2026-10-31): runs predicted under 60 s skip the CPU queue (BRAIN-756)

- New `queueBypassCap` and `queueBypassMaxMs`; off by default. Rule: *Queue order and backfill* in `lane-broker.md`.
- **Why:** over 14 days to 2026-10-31, 18,246 of 21,663 local runs took under 60 s and held 806 of 1,143 wait-hours. Replay of the chosen predictor: 13,052 runs, 93.4% actually under 60 s, 30 over 10 m.
- **Installed** 2026-10-31 on the Mac only, from a tarball packed at tag v0.82.0 under a trapped `lane pause`, with `queueBypassCap: 3`. Runners stay off.

## v0.77.0, v0.79.0 (2026-10-31): the floor slot is for real pushes only (BRAIN-740)

- The BRAIN-727 floor slot now admits only a stamped push gate (`pushGate`, set under a real `git push`), the head included, within the new `floorOvershootCores` (default 6; `0` disables). Ordinary lane-local tickets and hand-run prepush-lane tests no longer take it. One floor lease at a time, memory, cooldown, critical pressure and the BRAIN-731 per-caller hold still apply.
- 0.79.0: a head waiting on a same-repo conflict no longer switches the floor slot off, and the floor start spends none of the head's skip allowance. The 0.77.0 after-check under a closed gate showed a free floor slot idle for 230 s behind a durvivors conflict.
- **Why:** since 0.72.0, 105 prepush runs waited p50 1.8 / p90 14.4 / max 57.5 min with ~8-11 cores busy outside any lease; 22 of 24 floor wins went to durvivors `local`/`default` lanes, a prepush at the head could never use the floor, and the 3-core `resourceIdleOvershootCores` cap refused observed overshoots of 3-5.

## v0.72.0 (2026-10-30): push gates supersede, reap and hold (BRAIN-731)

- A real `git push` gate is stamped; a repeat of the same push ends the older gate (exit 130), a queued gate whose push died leaves (exit 75, `push-abandoned`), and a second push from one caller waits behind the first. Contract: package README, "Push gates".
- **Why:** 7 days to 2026-10-30, 174 of 1,564 gates overlapped same-repo, 54.8 h waited (`ci_waste_report.py`); one idle session held three gates at once. 57% of prepush-lane tickets are hand-run tests, so the rules key on a git ancestor, never the lane name.
- **Installed** 2026-10-30 on the Mac only: `prepush` lanes are Mac-local, so runners never see a stamped ticket.

## v0.71.0 (2026-10-30): `remoteDepsCacheKeyFiles` keys a safe root script's inputs (PKG-277, BWK-360)

- **What changed:** a lane declaring `remoteDepsCacheRootScriptsSafe` can list repo-relative files or dirs in `remoteDepsCacheKeyFiles`; they are hashed into the deps cache key. On a repo without npm workspaces the safe flag alone now refuses the cache: it used to key on the lockfile alone, which could restore a stale generated client. Workspace repos without key files keep byte-identical keys. Probe capability `deps-key-files/1` keeps such lanes off older runners, which ignore the header field.
- **Measured on bewks:** wintop hit 7.4 s, miss 131 s, uncached install 48 s. zirkbot hit 94-136 s, miss 214-248 s, at load average about 17; the cause of the slow zirkbot hits is not established.
- **Installed** 2026-10-30 on the Mac, wintop-runner, zirkbot and skybox-runner from a tarball packed at tag v0.71.0.

## v0.70.0 (2026-10-30): a supervisor waits out lock contention; a crash leaves a history row (BRAIN-730)

Under load, supervisors died with `LockTimeoutError` outside the polling loop and left no result: 126 transcripts mention it and 79 hold the death itself, recurring since 10-05. A 240 s sample at load 29-37 showed the lock held 98.7% of the time with a longest hold of 1.06 s, so this is starvation and the 15 s per-attempt deadline stayed. Every default-deadline acquisition in the supervisor now retries against a live holder in another process. A crash appends `event: "supervisor-error"` with `errorClass` to `history.jsonl`, and history readers skip such rows. Count these rows for this failure; zero with `errorClass: "LockTimeoutError"` is the acceptance check. This is installed on the Mac only until the runners are upgraded.

## v0.65.0 (2026-10-28): `remoteExclusive` refused by name; `exclusive` needs a purpose and a deadline (BRAIN-695)

- **What changed:** `remoteExclusive` (true or false) is refused with exit 64 at config load and at runner intake, and `remote-exclusive/1` is no longer advertised; a local `exclusive` without `exclusivePurpose` and `exclusiveDeadlineMs` is refused with exit 64, naming the missing key. 0.62.0 warned about both.
- **Numbering:** planned as 0.63.0; BRAIN-350 (#152) and BRAIN-630 (#154) took 0.63.0 and 0.64.0 while it was in review.
- **Installed** 2026-10-28 on wintop-runner, zirkbot and the Mac from a tarball packed at the merge commit e16f3f8. skybox was powered off for the night and stayed on 0.62.0 until its next start; that is safe because no repo sets `remoteExclusive`.
- **Canary:** on the installed release, a lane with `remoteExclusive: true` exits 64 naming the key; 0.62.0 had queued the same lane.

## v0.62.0 (2026-10-28): CPU bookings are enforced, memory is measured, exclusivity is bounded (BRAIN-695)

- **Why:** a booking was an accounting estimate, so a lane could take a whole runner (and `remoteExclusive` did so by design). Andrew: a lane must never hold a machine, and admission must count what leases actually use.
- **What changed:** every lease runs in its own `systemd-run --user --scope` with `CPUQuota` at the exact grant (`cpuLimit` defaults to `prefer`); each scope's cgroup `memory.peak` is recorded and `lane status` flags `MEM-OVER` (hard memory caps wait for BRAIN-696); `enforced-leases/1` and an `enforcement` field in `remote-probe`/`capabilities`; local `exclusive` needs `--exclusive-purpose upgrade|calibration` and `--exclusive-deadline` (exit 124 on expiry); `remoteExclusive` warns, and 0.65.0 refuses it by name.
- **Live bug found on the way:** systemd 259 (skybox, wintop) expanded `$` in a scoped command's argv, so `$$` reached the command as `$`; scopes now pass `--expand-environment=no`.
- **Installed** 2026-10-28 on skybox-runner (from 0.55.0), wintop-runner (0.58.0), zirkbot (0.55.0) and the Mac (0.61.0, an untagged BRAIN-700 build), from a tarball packed at the merge commit c15625b, under a trapped `lane pause`. Probe: skybox and wintop `cpu enforced, memory measured`; zirkbot and the Mac unenforced (no cgroups on darwin).
- **Canary:** on wintop's installed 0.62.0 a 4-thread burner used 3.98 cores bare and 1.01 cores under `--cpu 1`.
- **Gate note:** the BRAIN-363 rebind test raced the supervisor's post-publish cleanup under full-suite load; its unreleased hold then stalled the file until the 30-minute lane watchdog killed the gate. Fixed in the same release.

## v0.34.0 (2026-10-11): ORPHANED-REMOTE attempts settle from the runner's answer (BRAIN-515)

- **Incident:** on 2026-10-10, 11 remote attempts sat ORPHANED-REMOTE on skybox, 22–989 minutes old, and one paused the zirkbot merge train. Each was dispatched shortly before skybox's nightly power-off (21:56) or a morning restart (08:48). The ssh session dropped, the client's 3 result fetches all failed within about 2 minutes, and the supervisor exited "outcome unknown". Nothing ever asked the runner again. All 11 were dead on skybox (`remote-result` → `state: gone`, or a finished cancel) and were cleared by hand with `lane cancel`.
- **What changed:**
  - `reconcileRemoteAttempt` adopts a runner result only when it is bound to a dispatch binding the supervisor now stores before spawning ssh. It settles a `gone` job as lost (exit 75, `runner-lost`) only after a confirmed `remote-cancel`. It never re-runs anything.
  - `lane wait` asks the runner inline.
  - `lane reconcile` runs a sweep, which `lane status` starts detached.
  - `publishTerminal` is exactly-once.
  - `lane cancel` keeps an orphan whose remote cancel was not confirmed.
  - `recoverRebinding` no longer resurrects a settled ticket. That bug was already reachable through `lane cancel`.
- **Installed** 2026-10-11 on mac-mbp2, skybox-runner and wintop-runner, from a tarball packed at the merge commit 89c547c, under a trapped `lane pause`.
- **Lesson:** the first sweep after the install found a pre-0.34.0 orphan that had **finished green** on skybox hours after the Mac gave up on it. Before this release, every such job was reported as lost work.
- **Gate note:** landing took most of a day, because lane-broker's own full suite failed intermittently on main and on 0.32.0 alike (fake-runner probes missing their 3–7 s deadlines). That is tracked in BRAIN-544.

## v0.28.2 (2026-10-08): attempt records carry `logPath` and `cwd` (BRAIN-462)

- A remote attempt record now carries the submitter's `logPath` and `cwd`; capability `attempt-logpath/1`. A caller that crashed between `lane run --detach` and learning the id can find its attempt by `--log` path (merge-train 0.4.0 adoption uses this; see `merge-train.md`).
- Installed 2026-10-08 on mac-mbp2, skybox-runner and wintop-runner.
- **Lesson:** pushing a release TAG runs the repo's pre-push hook in the PRIMARY checkout, which re-runs the full suite against whatever that checkout has (often the previous version). Fast-forward the primary checkout to the merge commit before pushing the tag, so the hook at least tests the released code.

## v0.27.0 (2026-10-08): exclusive lanes, weight cap, honest CPU charges, symlink omission

0.26.0 never shipped on its own. Its Mac gate failed three times on load-timing tests, and 0.27.0 fixed those tests (BRAIN-453).

- **`maxLaneWeight` (BRAIN-452), default 4.**
  - **What is refused:** `lane run` exits 64 when a lane's `weight` is over the cap, unless the lane is `exclusive`. The rule applies on every host, runner intake included.
  - **Why:** weight is a slot unit, not a size. Three times on 2026-10-07, a weight at or near the Mac's capacity of 8 acted as an implicit machine lock while most of the CPU budget sat idle. Two of those were savoro branches cut before PTRY-710; the third was a smarthome lane whose weight was set to equal its `cpuCores`.
  - **What to do:** size a lane with `cpuCores` (plus `minCpuCores` for elastic lanes) and keep `weight: 2`.
  - **Already-queued tickets** from older configs are clamped to min(cap, capacity/2), and the clamp is logged.
  - **A refused push from an old branch:** rebase it onto the default branch.
- **Exclusive lanes (BRAIN-403 v1).** `lane run --exclusive`, or `lanes.<n>.exclusive: true`, holds the whole machine.
  - **Admission:** at the effective queue head it blocks every other admission, including backfill. It starts once no lease is held, on a full-budget lease.
  - **Defaults:** priority is high, and the ticket never ages.
  - **Local only:** runner intake suppresses it.
  - **Use it for** upgrades and calibrations (`lane run --exclusive -- npm i -g <tarball>`).
  - **No hooks yet:** acquire/release hooks are refused until BRAIN-450. Wrap any setup and teardown inside the command.
  - **Prefer `--exclusive` over a big weight:** never fake exclusivity with weight.
- **History can raise a CPU charge (BRAIN-454).** History already lowered an over-declared lane's admission charge. It can now also raise an under-declared lane's charge to its p90, capped at the sampled budget.
  - **Example:** towerpower `e2e` declared 2 cores but averaged 3.9 and peaked at 8.4. Admission charged 2, so other lanes were oversubscribed.
  - **When:** the raise applies only while other leases are held. An idle broker admits exactly as before, so a raise can never wedge the queue head.
  - **Off switch:** set `historyDemandRaise: false` in the global config.
- **`remoteOmitEscapingSymlinks` (BRAIN-334).** This per-lane opt-in leaves symlinks that point outside the repo out of the remote snapshot, instead of making the lane ineligible.
  - **Example:** agent_brain's `projects/*` mirrors (32 links).
  - **Still refused:** links whose ancestor is a symlink, or that pass through one. Runner extraction still rejects any escaping link it receives.
- **Foreground output (BRAIN-453).** `lane run` no longer drops the tail of a child's output. It used to stop reading piped output 2 s after the result appeared, and unpiped stdout/stderr before draining.

## v0.16.0 (2026-10-03): backfill past a conflicted head, measured CPU (BRAIN-365, BRAIN-361)

- **Conflict backfill falls through (BRAIN-365).** With a conflict-blocked queue head,
  conflict-safe backfill used to try only the first non-conflicting ticket behind it. If admission
  kept denying that one `projected-over-budget`, every smaller ticket waited too. On 2026-10-03 a
  4-core jun prepush held 13 lanes while 4 of 9 cores were booked. The broker now picks the
  smallest fitting ticket, with the head's claim reserved.
- **Overrun is reported, not enforced (BRAIN-361).** `lane status` shows each lease's observed CPU
  against its booking, and marks `OVERRUN` after 2 min above 1.25×. History rows carry
  `observedCpu {peak, mean, samples}` and `observedRssPeakBytes`.
- **`lane suggest`** proposes `cpuCores` per lane after at least 5 runs (sizing basis changed in
  0.16.1, below). Ad-hoc lanes group under the config lane they inherited. Read it before changing
  a lane's `cpuCores`, rather than guessing.
- **Don't force local to "be safe".** A remote run does a fresh install on a clean snapshot, so it
  is the more authoritative gate. `--local`/`LANE_BROKER_LOCAL=1` are for commands that need the
  Mac itself, or tiny runs against an already-built tree. Forcing local otherwise just adds to the
  laptop queue.
- **v0.16.1 (BRAIN-366):** `lane suggest` sizes from sustained use, ceil(p90 of each run's mean). The
  peak is shown for information only, because peaks are brief build spikes; sizing from them
  suggested 9 cores for a lane averaging 1.9.
- **v0.16.2 (BRAIN-371):** `lane suggest` judges an elastic lane by need (mean / granted ×
  declared) rather than raw use, since an elastic lane measures whatever it was granted; drops runs
  shorter than 2 minutes, which startup dominates; counts unfinished and malformed rows separately;
  takes the declaration from the newest row that has one; and labels UNDER-BOOKED only past the
  same 1.25× overrun tolerance the broker uses.
- **v0.16.3 (BRAIN-374):** a remote lane gets its own `TMPDIR` (`<ticketDir>/tmp`, on disk), removed
  with its work dir. A runner's `/tmp` can be RAM-backed: on wintop it is a tmpfs, and leaked test
  temp dirs plus node's compile cache had grown to 13 GB, which made memory headroom the top
  admission denial. A test that needs scratch space should use `os.tmpdir()`, never a hard-coded `/tmp`.
- **v0.16.4 (BRAIN-376):** that `TMPDIR` moved to `mkdtemp('/var/tmp/lb-')` (18 bytes, 0700, still on
  disk and per ticket). Under the ticket directory it was 86 bytes, so a test binding a Unix socket
  under `os.tmpdir()` exceeded Linux's 107-byte `sun_path` and `listen` failed EINVAL: zirkbot's
  remote gate lost 239 tests on 2026-10-04. Keep any remote temp path short; a test asserts the
  path plus 40 bytes stays under 107.
- **v0.16.5 (BRAIN-382):** the local-sim refusal names `ROUGE_FLEET_SUBMIT_DSN` but never prints its
  value. It used to print the DSN, password included, into every agent transcript that hit the
  refusal; the fleet_submit password was rotated. Never interpolate an env var's value into a
  broker message.
- **v0.17.0 (BRAIN-379, balancer P2):** lanes may declare `"class": "test" | "sim"` (sim claims must be
  2 cores or fewer). With `allocationShadow: true` in a host's broker config, each head poll and
  each start logs a `lane-broker-allocation-shadow` line to `admission-decisions.log`. The line
  records what test/sim soft-lock allocation would have chosen (tests 15% of B permanently, sims 30%
  while armed) next to the actual outcome. Live admission is unchanged, and a golden trace from main
  proves it. Shadow is on for skybox and wintop only, and `lane status` shows per-class used/target.
- **Installed** on mac-mbp2, skybox-runner and wintop-runner (0.16.0 and 0.16.1 on 2026-10-03,
  0.16.2, 0.16.3 and 0.16.4 on 2026-10-04, 0.16.5 and 0.17.0 on 2026-10-05); `install.sh` pins v0.17.0.

## v0.14.0 (2026-10-02): elastic CPU claims (BRAIN-360)

A lane can opt in to starting smaller instead of waiting for its full size: `"cpuCores": 4,
"minCpuCores": 2` in its `.lane-broker.json` entry, or in the `undeclaredLanes` default it inherits.

- **When the full claim is denied ONLY for CPU** (`projected-over-budget` with memory OK), admission
  retries the largest whole number of cores k, with `ceil(minCpuCores) ≤ k < cpuCores`, that passes the
  COMPLETE predicate, and admits at k.
- **Other denials never shrink a claim:** memory, cooldown, the CPU gate, conflicts, capacity, pause.
- **Weight and memory always count at the declared size.**
- **The grant k is what gets charged** (reservations, settled demand, backfill) and what the child sees
  as `LANE_BROKER_CPU_CORES`. zirkbot's `vitest.config.ts` and rouge's `scripts/lib/test-concurrency.js`
  size their worker pools from that variable, so a lane granted 2 cores runs 2 workers instead of
  oversubscribing.
- **A lane without `minCpuCores` behaves and records exactly as before.**
- **Remote:** runners advertise `capabilities: ["elastic-claims/1"]` in `lane remote-probe`. A submitter
  uses the floor only for runners that advertise it; an older runner is judged on the full claim. The
  runner-side grant is carried back to the submitter's history (`grantedCpuCores`; every terminal
  history row carries it, the lease only when elastic).
- **Config:** `cpuCores` and `minCpuCores` above 1024 are refused by name, a deliberate cap, since no
  fleet host has a tenth of that.
- **Installed** on mac-mbp2, skybox-runner and wintop-runner on 2026-10-02. Superseded the same evening
  by **v0.15.0**, which adds BRAIN-202's report-only `log file unchanged for <duration>` flag in
  `lane status` (after 5 min; `logAgeMs` in the JSON) and a durable `dequeuedDeadSupervisor` history
  row.
- **Gotcha:** pushing a TAG fires this repo's pre-push hook, which queues the full suite in the local
  `lane` queue. When that queue is congested, push a tag whose commit was already verified with
  `--no-verify`.

## v0.7.x (2026-09-27): runners install deps and run setup (BRAIN-320)

The contract is in the package README ("Dependencies and setup on the
runner", "Queue timeout"). Fleet-specific facts:

- **What it unlocks.** A snapshot carries no `node_modules` and no build
  output, so before 0.7.0 only lanes whose own command installs (a pre-push
  gate) could go remote. A lane that declares `"remoteDeps": ["."]` (and
  `"remoteSetup"` argvs for a build step, if its command doesn't build) now
  runs `npm ci` + setup + command on the runner under one admission. That is
  what lets rouge's ad-hoc `default`/`sim`/`e2e` lanes, the bulk of the Mac's
  broker hours, move off the Mac.
- **Green only from the command phase.** A deps or setup failure is a final
  red and is NOT re-run locally (the local tree's own deps could turn it
  green). Its stderr line says `failed during deps` / `failed during setup`
  and notes that a registry or network failure on the runner looks the same.
- **Upgrade the client before a repo adds `remoteDeps`/`remoteSetup`.** A
  0.6.0 client ignores both keys and still sends a `remote: true` lane over
  protocol 1, so the command runs on the runner with no dependencies and
  comes back red. Only machines with `runners` configured are affected (today
  only the Mac).
- **Runners.** The Mac's `runners` list is skybox then wintop (both WSL2,
  ssh aliases `skybox-runner` and `wintop-runner` = `wintop.tail615381.ts.net`
  port 2022). `lane remote-probe` prints `"protocols":[1,2]` plus static
  `capacity`. The client skips a runner that can never fit a lane (the
  mac-grandy stall: 8 GB total, a 4 GiB lane plus a 2 GiB reserve never
  admits) instead of dispatching and waiting forever. wintop's Windows shell is
  PowerShell: send multi-command scripts as `ssh wintop 'wsl -e bash -l -s' <
  script` rather than quoting them, and root work as `wsl -u root -e env
  PATH=<nvm bin>:… cmd` (no sudo password). Both runners carry the Playwright
  1.62.1 browsers plus WebKit/Firefox system deps.
- **`localRefused` + `remote` (0.7.2).** A lane that is both tries runners
  first; only a local fallback is refused (exit 69) unless `--allow-local-sim`.
- **Which lanes are remote (2026-09-28).** rouge `default` (with `remoteDeps: ["."]`,
  4 cores / 6 GiB) went remote once ROG-2025 let master pushes land on green
  self-hosted CI for the exact sha, so the local stamp no longer has to come from
  this tree; CI itself passes `--local`. zirkbot `prepush`, `default`, and every
  ad-hoc zirkbot lane name (via 0.8.0's `undeclaredLanes: {"as": "default"}`) are
  remote. rouge `sim` stays local: 4 of 529 files are host-dependent (git
  remote, wall-clock solver budgets; ROG-2017) and the suite is serial (skybox
  108 min vs ~55 on the Mac). rouge `e2e` stays local: its WebKit/layout tests
  fail on Linux browsers. The rouge *fleet* (balance sims via graphile-worker)
  is separate and unaffected.
- **Runner prerequisites beyond node.** zirkbot's gate runs `test:gesture`
  (Python unittest importing numpy and Pillow): each runner needs
  `python3-numpy python3-pil` from apt, or every zirkbot push that lands there
  fails. Installed on wintop 2026-09-28; skybox was offline then, so check it
  with `ssh skybox-runner python3 -c 'import numpy, PIL'` when it is back.
  cairn's `npm test` shells out to the `sqlite3` CLI (backup drills, the
  loop-event-search migration test): apt `sqlite3` on both runners (skybox
  had it; installed on wintop 2026-09-30, BRAIN-340). A runner-only failure
  in one repo usually means the two runners differ — check
  `ssh <runner> command -v <tool>` on both before splitting tests out.
  pnpm differs on purpose: skybox has a global pnpm, wintop has none. A
  lane's `remoteSetup` must not run `corepack enable` into the node bin dir —
  it persists on the runner (a jun trial left shims on wintop 2026-09-30;
  Andrew had them removed). Shim into a temp dir inside the command instead.
- **pnpm repos can't use `remoteDeps`** (it requires `package-lock.json`):
  install in `remoteSetup` via corepack, and put a corepack shim on PATH in
  the command itself for runners without pnpm — sano-os's pre-push `e2e`
  step is the worked example (SANOS-284). A repo whose tracked tree is large
  (towerpower, ~1 GB of art) loses more to snapshot transfer than it gains;
  keep it local until BRAIN-342 adds snapshot excludes.
- **Reinstall runners right away, under a trap-guarded pause** (Andrew,
  2026-10-06; do not wait for idle). Running lanes keep their loaded code;
  only intake pauses, for seconds:
  `trap 'lane resume' EXIT; lane pause '<reason>'; npm i -g <tarball>`.
  Then verify the installed `package.json` version and that `lane status`
  shows `pause: not paused`.
- **Large repos need 0.7.1 on the runner.** The snapshot header carries the
  whole file manifest (about 180 bytes per file). 0.7.0 runners capped it at
  1 MB, so rouge (8,788 files, 1.6 MB) was rejected before a ticket existed
  and the client only printed `ssh stdin error` before falling back. 0.7.1
  raises the cap to 16 MB (about 90k files) and the client checks it before
  dialing, so an oversized tree stays local with that reason.
- **A snapshot has no real git history.** It gets a synthetic one-commit
  repo. A test that resolves a specific historical commit fails on a runner
  (rouge's `e2e-freshness-checker-cli` did); make such a test skip when the
  commit is absent rather than keeping the whole lane local.
- **`remoteQueueTimeoutMs`** (client global config) is opt-in (now set on the
  Mac). Set it only once every configured runner is 0.7.0+; with it set,
  older runners are skipped.
- Recheck boundary: runner list and versions as of 2026-09-27. Check live with
  `ssh skybox-runner bash -lc 'lane remote-probe'`.

## v0.9.0 (2026-09-29): queue on a busy runner, survive a dropped ssh session (BRAIN-338, BRAIN-339)

- **Why.** In one day (2026-09-29) 35 remote-eligible runs fell back to the
  Mac. 20 of those fallbacks were `skybox: queued: 1; wintop: queued: 1`, and 4
  were `result not available after retries`. In one of those 4 (ticket 8eb7a470),
  wintop wrote a completed `result.json` 4 minutes before the client gave up and
  reran the job locally. Count fallbacks with `grep fallbackReason ~/.cache/lane-broker/history.jsonl`
  before tuning either knob.
- **Queue on the least-loaded runner (BRAIN-338).** When no runner is idle and
  this machine could not admit the ticket right now, the client queues it on
  the runner with the fewest queued tickets, up to `maxRemoteQueue` (global,
  default 2; 0 = the old behaviour). If local can admit, it runs locally as
  before. The choice is recorded as `queuedAt: "<runner>(<n>)"` on the run and
  logged as `lane: queuing on ...`. Limit: with `admissionLoadGate` on, a gate
  one sample from reopening reads closed, so a ticket may queue remotely.
- **Wait for a live remote job instead of rerunning it (BRAIN-339).**
  `remote-exec` writes `publisher.json` (pid + start time) into the ticket dir
  as soon as it creates it, and ignores SIGHUP. `lane remote-result` reports
  `state: queued | running | gone`; alive means that exact process is still
  running. The client polls a live job with 5 s→30 s backoff for up to
  `remoteResultWaitMs` (global, default 3 h). `gone` falls back as before.
- **Mixed versions are safe.** An older runner sends no `state`, and the client
  then keeps the old three immediate fetches. An older client ignores `state`.
- **Installed** on skybox, wintop and the Mac (2026-09-29): each host paused,
  confirmed idle, installed from a tarball of the tag, checked on disk and
  resumed. Proven with a real zirkbot ad-hoc lane (`npx eslint --version`) that
  ran on skybox, where the ticket dir held `publisher.json`.
- At 0.9.0 nothing garbage-collected runner ticket dirs (`~/.cache/lane-broker/remote/
  tickets/`), including never-started ones, which read `gone`. `lane gc` and
  `remoteTicketRetentionMs` (7 days) later fixed that.

## v0.8.0 (2026-09-28): ad-hoc lanes can inherit a declared lane (BRAIN-325)

- **What changed.** A repo's `undeclaredLanes` also accepts `{"as": "<declared
  lane>"}`. An undeclared lane name keeps its own key (per-ticket exclusivity is
  unchanged) and inherits the named lane's `weight`, `cpuCores`, `memoryBytes`,
  `nice`, `remote`, `remoteDeps`, `remoteSetup`, but not `localRefused`,
  `maxConcurrent`, or the template's named conflicts. The runner resolves a
  shipped snapshot through the same `resolveTicketConfig`.
- **Why.** Agents name lanes per ticket (`zirk812`), and those never went
  remote: on 2026-09-27 they held 6/9 Mac cores while skybox and wintop idled
  (seen with zirkbot's `npm run workers`, ZIRK-815).
- **Upgrade every host before a repo adopts it.** An older broker rejects the
  object form as a config error, on the client or on the runner. 0.8.0 is
  installed on the Mac, skybox and wintop (2026-09-28, each paused with `lane
  pause`, drained, installed from a tarball of the tag, verified, resumed).
- **A template lane needs `remoteDeps` unless its command installs deps.** A
  snapshot has no `node_modules`; zirkbot's first `default` (no remoteDeps) sent
  every ad-hoc lane out bare and `npm run lint` died `eslint: not found`
  (exit 127) until the hotfix. `prepush` got away without it only because its
  gate script runs `npm ci`. `remoteDeps` dirs must not overlap (`[".", "web"]`
  is refused and falls back local), so install a nested package with
  `remoteSetup: [["npm", "ci", "--prefix", "web", ...]]`. Prove a new remote lane
  with a real `lane run` that calls a dependency binary, not `true`.
- **Commands that need this Mac pass `--local`.** A remote lane gets a
  snapshot of the worktree: ssh to other hosts, `gh`, `lane`, and paths outside
  the worktree are not there.
- **A memory cap on a unit that runs lanes is the broker's budget.** Inside a
  cgroup, lane-broker sizes memory from the cgroup limit minus its 2 GiB
  reserve (`memorySource=os+cpuset+cgroup-memory`), and the cgroup counts the unit's own
  file/page cache as used (BRAIN-385). Size the cap to at least the largest
  lane's `memoryBytes` + the 4 GiB memory-headroom close threshold + the unit's
  page cache; below that the lane is denied forever (`deny:memory-headroom` in
  `~/.cache/lane-broker/admission-decisions.log`). A `lane status` run over ssh,
  outside the cgroup, shows plenty free and hides it. This hung a wintop CI job
  74 minutes at `MemoryMax=8G` (2026-09-28), and the earlier "`memoryBytes` +
  2 GiB + ~1 GiB" rule was wrong: 10G still stalled the whole queue 85 minutes
  on 2026-10-05 once 2.5G of page cache built up behind a 6 GiB lane. Recheck
  after BRAIN-385 lands (it is meant to count `inactive_file` as available), and
  reproduce a cap with `systemd-run --user --wait --pipe -p MemoryMax=<cap> lane
  run --lane <l> --local -- true`. A cancelled CI job leaves its queued ticket
  behind; `lane cancel <id>` it on that host.

## v0.6.0 (2026-09-27): remote runners (BRAIN-319)

A lane marked `remote: true` can run on another machine, and it falls back to
the local broker when no runner is usable. The contract (eligibility, the
snapshot, result binding, fallback, cancellation, REMOTE/ORPHANED-REMOTE in
`lane status`) is in the package README's "Remote runners" section; this is
the fleet-specific part.

- **Which hosts.** skybox (WSL2, Ryzen 5900X, 24 threads) is the first runner.
  The client reaches it through the `skybox-runner` ssh alias: host
  `100.82.105.10`, port `2022`, user `andre`. That port is a Windows portproxy
  into the WSL sshd. `skybox.tail615381.ts.net` on port 2022 fails host-key
  verification, because its known_hosts entry is the Windows sshd on port 22;
  the LAN IP had no route from the Mac. The 2019 Intel
  "zirkbot" Mac is not a runner by choice. mac-grandy (M1, 8 GB) has `lane`
  but was removed from the pool: its memory can never admit a 4 GiB lane.
- **A runner must run the same release.** The client calls the runner's hidden
  `lane remote-*` subcommands, which older releases lack. Install with the
  pack-then-install form in lane-broker.md, and verify with
  `ssh <alias> bash -lc 'lane remote-probe'`: `version` must match and `protocols` must
  contain 2 (0.6.0 printed only `protocol: 1`).
- **A runner needs the repo's own gate dependencies, not just node and lane.**
  zirkbot's first run on skybox failed 14 test files. zirkbot pins playwright
  1.63.0, which launches Chromium build 1243, and skybox only had 1234. Fix:
  `npx -y playwright@<version from the repo's lockfile> install chromium
  chromium-headless-shell` on the runner. A missing dependency shows up as a
  red gate, never a false green.
- **Measured (2026-09-26).** zirkbot's full pre-push gate (`npm ci` for root and
  web, then `npm run verify`) passed on skybox: all 676 test files and 17,570
  tests, exit 0, in 494 s. The Mac only took the snapshot and held the ssh
  session. A large share of that time is the two fresh `npm ci` installs, since
  every ticket gets a clean directory and there is deliberately no
  `node_modules` cache yet. The same gate's local wall-clock was not measured.
- **Upgrade the client machine before any repo uses `undeclaredLanes`.** A repo
  that wants only its prepush lane remote writes
  `{"undeclaredLanes": "allow", "lanes": {"prepush": {..., "remote": true}}}`.
  A pre-0.6.0 client ignores `undeclaredLanes` and treats the file as a strict
  lane list, so every other lane name that repo's sessions use exits 64.
- **Reinstalling the Mac's global lane needs a drained broker.** Supervisors
  load modules lazily, so run `lane pause "<reason>"`, wait until `lane status`
  shows nothing RUNNING, install, then `lane resume`. A long rouge lane can hold
  this open for 20+ minutes; if it doesn't drain, resume and try again later
  rather than install under a running lane.
- **lane-broker's own gate catches timing bugs a plain `lane run` misses.** Its
  pre-push runs the suite inside a `prepush` lane on a busy machine. That is
  how the release push found two races that passed standalone: `lane wait`
  calling a finished run orphaned (fixed in #33), and a test helper waiting on
  `isGroupAlive(null)`. That call is `process.kill(-0, 0)`, the caller's own
  process group, so it always reads alive. Treat a red release push there as
  signal, not flake.
- Recheck boundary: this is the runner fleet and the installed versions as of
  2026-09-27. Before relying on it, check `ssh skybox-runner bash -lc 'lane
  remote-probe'` and `npm ls -g @andrewpopov/lane-broker` live.

## v0.5.x (2026-09-25): foreground `lane run` output (BRAIN-308)

- **From v0.5.2, a plain `lane run` streams the child's stdout/stderr** to the
  caller's own streams. v0.5.1 streamed the child's output too but also leaked one
  telemetry line per poll into the caller's stderr while it waited. Skip v0.5.1.
- **Every build before v0.5.1 swallows the output.** The supervisor was spawned
  with `stdio: 'ignore'` and the child's output went only to the log, so the
  caller saw nothing but the exit code. Reproduced on v0.4.1:
  `lane run --repo agent_brain --lane probe -- bash -c 'echo visible-line; exit 3'`
  printed nothing, `exit=3` propagated, and `visible-line` was only in the lane
  log. That is how `lane run … > log 2>&1` produced exit 0 with an empty log for
  portfolio's `quality` lane and agent_brain's `seo-measure`.
- On a pre-0.5.1 build, **pass `--log <path>` and read it.** Naming the file up
  front beats searching the cache afterwards, and a concurrent lane writing its
  own log in between can't confuse it:

  ```bash
  lane run --repo cairn --lane test --log /tmp/mine.log -- npm run test
  echo "exit=$?"; tail -40 /tmp/mine.log
  ```

  Without `--log`, find the newest log that mentions your worktree:

  ```bash
  for f in $(ls -t ~/.cache/lane-broker/logs/*.log | head -8); do
    grep -q "<your-worktree-dir>" "$f" && { grep -E "Test Files|Tests  |FAIL " "$f"; break; }
  done
  ```

  On a pre-0.5.1 build an empty-stdout exit 0 is not proof of anything. It is the
  same shape as a shared Nx cache replaying a stale green without running. Tell
  them apart by whether a broker log exists for your run, and what it says.

## v0.4.x (2026-09-14): resource-aware admission is ACTIVE, and macOS memory is sampled from `vm_stat` (BRAIN-252)

- **v0.4.0 made three resource rules real admission vetoes**, not shadow: `memory-headroom`
  (projected available memory after the candidate's reservation must stay above
  `memoryReserveBytes`, default 2 GiB), `memory-reservations` (held + candidate reservations must fit
  total memory minus the reserve) and `projected-over-budget` (busy cores + candidate cores over the
  CPU budget). Each weight-2 lane reserves 2 GiB by default (`defaultMemoryBytesPerWeight`, 1 GiB ×
  weight; per-lane `memoryBytes` in `.lane-broker.json`, or `lane run --memory 1GiB`, override it).
- **Read `~/.cache/lane-broker/admission-decisions.log` before calling a queued lane stuck.** Each
  line names the reason (`new=deny:memory-headroom`, `deny:projected-over-budget`); `lane status`
  shows only `RUNNING: (none)` and the FIFO, and the head ticket blocks everyone behind it.
- **Why it denied everything on a Mac (BRAIN-252):** through v0.4.0 `availableMemoryBytes` was
  `os.freemem()`, which on macOS counts only free pages — 0.2–1.9 GB on a 48 GB machine that
  `memory_pressure` reported ~80 % free. Every 2 GiB ticket needed 4 GiB "available" and sat for
  hours (rouge, zirkbot and the broker's own pre-push on 2026-09-14). The fix samples `vm_stat` on
  darwin — (free + inactive + speculative pages) × page size, a hard 2 s bound with SIGKILL, falling
  back to `os.freemem` and the plain `os` source on any failure; the status line reads
  `(os+vm_stat, active)` when it was used. Linux/WSL keep the cgroup path.
- **A weight chosen for EXCLUSIVITY silently inflated both resource claims, and could make a lane
  unadmittable (PTRY-683).** `resolveTicketResources` (`src/resources.js`) derives CPU and memory
  from `weight` when they are absent, so a lane set to `weight: 8` to match capacity (savoro's
  `prepush`) was read as claiming 8 cores and 8 GiB. Admission subtracts ALL host activity from a
  9-core budget, so it only started on a near-idle machine: savoro's pre-push gate sat queued 40+
  minutes while `lane status` showed `0/8 used`, `RUNNING: (none)`. Declaring `cpuCores` and
  `memoryBytes` explicitly fixed it (`externalBusy 5.10 + 8 = 13.10 > 9` denied for 40 minutes,
  versus `externalBusy 5.14 + 3 = 8.14 < 9` admitted in 53 ms). Weight-for-exclusivity was removed
  in 0.27.0 (`maxLaneWeight`, `exclusive`); the current rule is in `lane-broker.md`, "Sizing a
  lane".
- Recheck boundary: `src/resources.js` `detectResourceCapacity` and `evaluateMemoryAdmission` are
  the live source; the numbers above are from this Mac on 2026-09-14.

## v0.3.0 (2026-09-08): forgiving admission (BRAIN-207)

- **The 1-minute loadavg no longer vetoes admission.** `admissionLoadGate`
  (global config, default `false`) turns the old refusal behavior back on; the
  gate is still sampled and shown on the `lane status` line, now suffixed
  `[informational]` when the flag is off.
- **Capacity (weights) remains the only concurrency bound.** Conflicts, pause,
  conflict-skip, and idle-exempt behavior are unchanged.
- **Lane children run under `/usr/bin/nice -n <laneNice>`** (global default
  10; per-lane `nice` in `.lane-broker.json`; `0` disables), so agent test
  lanes yield CPU to interactive work instead of being refused outright.
- **Leases now carry `observedCpuCores`/`observedAt` from the heartbeat as
  telemetry only** (feeds BRAIN-198). The projected-CPU rule from BRAIN-179 was still shadow in
  this release; 0.4.0 made it a real veto.

Why: 48h of history showed 124h of queue wait against 45h of run time with the
broker idle 35% of the time, and 1,917 of the last 2,000 denials were the load
gate; on this machine loadavg and measured busy cores disagree in both level
and direction (loadavg 158 at 56% CPU idle from Spotlight churn one day,
busy 11.9/12 cores at loadavg 15 on another). Refusing a lane never frees
ambient CPU — it only delays the lane.

## v0.2.2 (2026-09-07): the CLI fails loud

- `lane status` never exits 0 with empty output: the report is asserted
  non-empty and flushed before exit; if the broker lock cannot be taken within
  5s it says so on stderr, names the holder pid, still prints the last
  persisted view, and exits 1 (BRAIN-177). Empty output is now a bug to
  report, never "idle".
- `lane run --detach` prints the id only after the supervisor actually
  spawned, creates the `--log` file at registration, and adds a stderr hint
  with the log path and `lane wait <id>`. Exit 75 says REMAINS QUEUED (with
  position) or is RUNNING, then names `lane wait` / `lane cancel`.

## v0.2.1 (2026-09-07): lock recovery and config-under-lock

- **Dead-owner lock recovery is single-winner.** A crashed holder's lock dir is
  renamed onto a tomb path deterministic per dead owner and the tomb is kept
  for 7 days, so a stale contender's rename onto the same name fails and can
  never displace a live lock; the pre-fix blind `rmSync` let every contender
  that had seen the dead owner remove-and-acquire (BRAIN-181). Tombs live under
  the state root as `.lock-tomb-<pid>-<token>`; leave them alone.
- **Config is re-read inside the lock.** A supervisor no longer applies a gate
  transition computed from thresholds an operator replaced while it waited for
  the lock (BRAIN-182). Expect the load/CPU gate to follow a config edit within
  one poll even under contention.

## v0.2.0 (2026-09-06): scheduling semantics (BRAIN-180, BRAIN-179)

The current queue, backfill and reinstall rules are in `lane-broker.md`,
"Scheduling and admission". History:

- **A conflict-blocked queue head stopped stalling the queue** (BRAIN-180). On
  v0.1.0 this was strict FIFO: on 2026-09-06 a rouge pre-push held one slot, the
  next rouge pre-push conflicted with it, and four runnable lanes from three
  repos sat behind it for 30+ minutes with two capacity slots free.
- **Capacity- and CPU-blocked heads got bounded backfill** (BRAIN-249 part 2, then
  BRAIN-346 in v0.10.0), replacing strict FIFO.
- **Reinstall under running lanes:** observed 2026-09-06 when 0.2.0 replaced
  0.1.0 under a queued zirkbot lane; a supervisor that lazily imported a module
  afterwards exited with `supervisor exited unexpectedly with no result`.
- **Projected-CPU admission (BRAIN-179) shipped in shadow mode** (logged, no
  effect on what starts). v0.4.0 made it a real veto; the shadow instruction in
  this release's notes ("leave projected-CPU in shadow", BRAIN-198) is obsolete.
- **Admission-log census, 2026-09-08** (frozen; its premise no longer holds):
  7,836 log lines covered 1,747 candidates because the log then wrote one line per
  poll; the projected-CPU rule would have denied 1,080 of 1,727 real starts (63%)
  against a 9-of-12-core budget that sat below the machine's own p50 busy-core
  reading of 11.9. 7,799 of the lines carried `bias=self-not-subtracted` (the
  broker's own lanes counted as external pressure); only 37 carried the corrected
  `self-subtracted-when-observed` accounting. The log now writes one line per
  decision change, timestamped, with a single constant `bias=` note.
