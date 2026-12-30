---
kind: reference
summary: Enforced CPU and memory leases, the execution ceiling and dispatch-only hosts and nodes
---
# Runner resources

### Enforced leases: CPU quota per lane, memory measured (`cpuLimit`, `memoryLimit`)

A booking is a cap on CPU and a measured figure for memory (BRAIN-695, 0.62.0).
`"cpuLimit": "off" | "prefer" | "require"` (global config, default `"prefer"`; any other value is a config error naming the key)
enforces a lane's admitted CPU grant on a **Linux** host with a transient systemd scope, `CPUQuota=<grant x 100>%`.
With `"prefer"` or `"require"` and a passing probe, the supervisor spawns each lane child inside `systemd-run --user --scope --unit=lane-<leaseId>.scope -p CPUQuota=<grant x 100>% --quiet --collect`,
The grant is the one admission gave (an elastic grant included, the same number as `LANE_BROKER_CPU_CORES`); the quota is that exact number of cores, never rounded up (a 1.5-core grant is `CPUQuota=150%`; the percent is an integer, at least 1).
A lane can set a separate execution ceiling as described below. A nested `lane run` that reuses an inherited lease spawns directly inside the parent's scope and never opens a second one.
`"memoryLimit": "off" | "measure" | "enforce"` (default `"measure"`) is resolved independently of the CPU quota: the probe reads the scope's `memory.peak` (or `memory.current`) back separately, so a host that delegates only `cpu` (pitelite) still enforces CPU.
With `"measure"` and a readable memory controller the scope also sets `MemoryAccounting=yes` (no cap), and each heartbeat reads the scope's `memory.peak` (fallback: the running max of `memory.current`) into the lease as `observedCgroupMemoryPeakBytes`;
it lands on the history row and travels through the remote result to the submitter. `lane status` flags a lease `[MEM-OVER ...]` when that peak exceeds the memory it booked. Report-only: admission never reads it. The peak is sampled on each heartbeat and once at exit; a spike in the final seconds can be missed if systemd collects the scope first (hard caps and exact capture: BRAIN-696).
`"enforce"` (a hard `MemoryMax`) is refused at config load, naming the key, until BRAIN-696.
`--scope` execs the command in place, so `nice`, cwd, env, stdout/stderr and the exit status are unchanged. A remote protocol-2 pipeline is the lane child,
so its deps install, setup and command share one scope. The unit name is recorded on the lease as `cpuScopeUnit` (only when a scope was made).
With `"off"`, on macOS, or under `"prefer"` with a failed probe, the spawn is exactly what it was before (macOS children get `nice` only; there are no cgroups).
Cancel semantics (L3): when a lease carries `cpuScopeUnit`, every way a lane is ended also runs `systemctl --user stop <unit>`, in addition to the
process-group and tracked-descendant signals that always ran. The scope stop signals every process in the scope (control-group kill: SIGTERM, then SIGKILL
after the unit's stop timeout), a `setsid`'d grandchild included, and returns once the scope is empty. It runs for `lane cancel` of an orphaned lease, for a
supervisor reaping after a cancel, a signal or the silence/no-progress watchdog, and for orphan recovery of a dead supervisor's lease. The lease is released only
after the stop returns, or after 15 s: a stop that did not complete is logged in the admission log as `lane-broker-cpu-scope id=<id> unit=<unit> stop-incomplete reason=<why>`
and the lease is released anyway. A scope that is already unloaded counts as stopped. A lease without `cpuScopeUnit` (cpuLimit off, macOS, failed probe) behaves exactly as before.

- The probe runs `systemd-run --user --scope -p CPUQuota=100% -p MemoryAccounting=yes -p OOMPolicy=continue --quiet sh -c <read cpu.max, then memory.peak/memory.current>` as the broker's own user and requires the
  scope's `cpu.max` to read back `100000 100000`. It reports `{mode, available, reason, memory: {mode, available, reason}}`: `unsupported-platform` on macOS,
  `systemd-run-missing`, `systemd-run-exit-N: <first stderr line>`, or `cpu-max-not-applied: <readback>`. Mode `off` never probes.
- `"require"` on a host whose probe fails makes the supervisor refuse the ticket before it queues, exit `69`, with `CPU_LIMIT_UNAVAILABLE`
  named in the message. `"prefer"` logs one warning per supervisor and carries on.
- `lane status --json`, `lane remote-probe` and `lane capabilities --json` carry `cpuLimit: {mode, available, reason, memory}` and
  `enforcement: {cpu: "enforced"|"unenforced", memory: "measured"|"off"|"unavailable", reason}` (macOS: "no cgroups on darwin; children get nice only").
  `cpu-limit/1` is added to the advertised capabilities only when the mode is not `off` and the probe passed; `enforced-leases/1` additionally needs `memoryLimit` not `off`.
  The placement line `lane: running on <runner> (cpu enforced, memory measured)` names the chosen runner's enforcement (a runner older than 0.62.0 reads `unknown (runner older than 0.62.0)`), and the `lane status` RUNNERS block repeats the last one placement saw.
- Quota limits CPU time over a period, not instantaneous concurrency, and it needs a user systemd instance with the `cpu` controller delegated;
  that is what the probe checks.

#### Memory kill (`memory-killed`, PKG-715)

A run that fails after the kernel killed one of its processes for memory ends as failed with `reason: "memory-killed"` and `memoryPeakBytes`, locally or on a runner. The exit code is kept.
The proof is the scope's `memory.events`: its `oom_kill` count is above 0 (the `oom` and `oom_group_kill` lines do not count) and the command did not exit 0. SIGKILL or exit 137 alone proves nothing.
The peak is the scope's cgroup peak, else the sampled RSS peak; a run with neither keeps no reason. One line naming the peak and the booked memory goes to stderr and to the saved log (a pull run returns both streams as one, so its submitter gets the line on stdout); a log already cut at its 50 MB cap does not get it.
A runner also marks the result `infraError: true`, which a submitter from before this version relays, so it does not refuse the kill as known red although it drops the reason.
Any process of the run counts, a helper too: a run that then fails on something else is no longer refused as known red, since the missing helper may be why it failed. A run that exits 0 stays a pass.
A measured scope sets `OOMPolicy=continue`. With the usual `stop`, systemd ends the whole run when one helper is killed, and the kill is not reported. So after a helper is killed the run's own command decides: a pass stays a pass, and a command that waits forever for the dead helper now ends at its enforced deadline or a watchdog instead of at once; where the deadline is only audited and no watchdog is set, it keeps waiting. A systemd that refuses the property (or `--expand-environment`) is probed again without it, and keeps the CPU quota and the memory reading; the refusal text of an older systemd is assumed. Known limit: when the main process is killed while helpers still live, the run keeps `leader-exited-group-reaped`. After any exit of the main process, a process that left the run's group and dropped its lease variables is not found: it keeps running with no time limit, since the run deadline does nothing once the main process has exited, and it holds the lease for as long as it keeps the run's output open.
A cancel, a deadline, a watchdog kill or a reason already set wins over it. It is not a `WINDOW_FIELD` reason, so the queue needs no change. It cannot be seen on macOS (no cgroups), without a scope, or once the scope is gone before `memory.events` was read (so in all 5 trials on SkyBox where the main process itself was killed, which kept no peak either; also possible when it exits at once after its helper was killed): such a run fails as before, with no reason. A waiting `lane run` that ends with the reason runs once more with more memory, and later leases of the lane on that machine hold more: see "After a memory kill" in [cpu-claims.md](cpu-claims.md) (PKG-719).

### Execution ceiling (`maxExecutionCpuCores`)

A lane may set a positive-integer `maxExecutionCpuCores` independently of its reservation:

```json
{ "lanes": { "release": { "cpuCores": 9, "remote": true, "maxExecutionCpuCores": 6 } } }
```

Execution uses
`min(admitted grant, maxExecutionCpuCores)` for both the systemd quota and `LANE_BROKER_CPU_CORES`.
A 14.4-core reservation with a ceiling of 6 therefore executes at `CPUQuota=600%` and advertises
6 cores to child workers. A grant below the ceiling remains the limit; fractional allocations use an exact quota.
Omitting the field preserves existing quota rounding, environment and admission behavior.

An explicit ceiling requires usable Linux quota enforcement. If it is off or unavailable, the ticket refuses
with exit `69` and `CPU_LIMIT_UNAVAILABLE` before running its payload and releases any admitted reservation.
Remote placement requires both `execution-cpu-ceiling/1` and `cpu-limit/1`, advertised only with usable quota enforcement; it cannot silently send the field to an older runner.
Running leases and results distinguish `executionCpuCores` from the unchanged reserved/granted resources.

### Dispatch-only host (`localExecution`)

`"localExecution": "refused"` (default `"allowed"`; any other value is a config error) makes this host dispatch-only,
for a controller that must never execute a lane payload (BRAIN-634, e.g. a Pi that also hosts production Postgres).
Every ticket behaves as remote-only whatever the repo's `.lane-broker.json` says: a lane not marked `remote`, an
`undeclaredLanes` lane, `--local` and `LANE_BROKER_LOCAL=1` all dispatch to a runner, and `remoteQueueTimeoutMs`
never expires a ticket into a local run. Nothing ever falls back to local; instead:

- exit `76` when the ticket is remote-eligible but no runner can take it (runners down or busy-refused, a dispatch lost
  before it started); retry later;
  when the cause is a broken ssh transfer (`ssh stdin error`, `ssh closed before transfer finished`), the exit stays `76` but the
  result and the history row carry `failureKind: "transport"` and the message reads `(transport: <reason>)`, so a report can tell a
  flaky link from a lack of capacity; other `76` refusals carry no `failureKind`;
- exit `69`, with a stderr line naming `localExecution is refused`, when it can never go remote from here (no runners
  configured, a tree that cannot be snapshotted, an exclusive lane, a nested run inside a lease, a runner intake).

Fail-closed: the refusal is in force when the config says `refused`, **or** a file named `local-execution-refused` exists
in the broker home (`$LANE_BROKER_HOME`, default `~/.config/lane-broker`), **or** `LANE_BROKER_LOCAL_EXECUTION=refused` is
in the environment. The last two do not depend on parsing `config.json`, which loads as defaults when missing or invalid,
so provision the marker on a controller host (the systemd unit can set the env var too). The host is re-checked right before
a payload spawns and at every `lane remote-pipeline` phase (deps, cached-deps script replay, setup, command; exit `69`).
A permanent rejection by a runner, or runners that can never fit the ticket, exit `69`; unavailable or busy runners `76`.

A ticket already queued locally when the setting is turned on is refused on its next poll instead of started (`76`
if it was remote-eligible, else `69`). `lane capabilities --json` then lists `dispatch-only/1`, and `lane status`
prints `local execution: refused`.

#### Lanes this host still runs (`localLanes`, PKG-505)

`"localLanes": ["<owner>/<repo>/<lane>", ...]` (default `[]`) names the lanes a `refused` host still runs itself. The key has the
form `laneDeadlines` uses: the repo name comes from the checkout's `remote.origin.url`, lower case, and the lane is the resolved
lane name (any text, spaces and slashes included), so the same lane name in another repo is not listed. A repo with no usable origin is
never listed, whatever the list says.

```json
{ "localExecution": "refused", "localLanes": ["popovlabs/rouge/sim"] }
```

- A listed lane behaves on this host exactly as if `localExecution` were `"allowed"`: its repo's own settings decide between here
  and a runner, `--local` works, a remote attempt may fall back here, and so may a pull-queue ticket during a queue outage.
  Every other lane keeps the `refused` behaviour above, unchanged.
- The marker file `local-execution-refused` and `LANE_BROKER_LOCAL_EXECUTION=refused` stay absolute: with either, the list has no
  effect. With `"localExecution": "allowed"` the list has no effect either.
- The list is read again at every place that asks whether a ticket may run here: a ticket waiting in the local queue follows the
  list as it is when it would start, so taking a lane off the list refuses its waiting tests (`69`, or `76` if remote-eligible), and
  a pull-queue ticket whose lane left the list stays on the queue instead of moving here, and one whose lane was added while it
  waited may move here. Every ticket carries its key, with the list empty or not, so a ticket queued before the host switched to
  `refused` follows the list after it.
- The hidden `lane remote-pipeline` (a local run's deps and setup) takes the exception from the live lease whose preparation
  directory it was given, and only in a checkout of that lane's repository; `pipeline.json` cannot name a lane. It asks again before
  each phase and each step it starts, and once more after the repository lookup, so when the supervisor dies during setup the
  command does not start (`69`); a step already running is not stopped. On a host that does not refuse local runs it never asks,
  and a pipeline still outlives a killed supervisor there. The exception guards against mistakes, not against the account's owner:
  whoever starts `lane remote-pipeline` by hand with a running test's preparation directory could equally edit the list.
- A wrong value (not a list of `<owner>/<repo>/<lane>` strings, such as `["default"]` or `"x"`) never opens the host: it is set
  aside as `[]` with the warning `"localLanes" must list "<owner>/<repo>/<lane>"; ignored`, and `localExecution` stays as written.
  The owner and repository must be lower case, as the repo name is written (`acme/app`, not `Acme/app`, `*/app` or `../app`); any
  other name sets the whole list aside the same way. The lane part stays free text.
- `lane status` prints `local execution: refused, except <lanes>` (JSON: `localLanes` beside `localExecution`), during a queue
  outage it still reports the outage for the listed lanes, `lane capabilities --json` leaves out `dispatch-only/1`, and
  `lane doctor --dispatch-only` fails `local-execution-refused` with `this host still runs <lanes> itself (localLanes)`.

**Two limits on one machine.** When the machine also runs a shared runner (a second broker, as on SkyBox), each broker sees the
other only as foreign load; nothing makes them count each other. Keep the limits of both brokers together within what the machine
can give to tests, and lower this broker's own limits to what its listed lanes need. A broker's processor limit is the smallest of
its process's own limit, the machine's cores less `cpuReserveCores`, and `cpuAdmissionPercent` of the cores (`cpuBudgetCores`,
`src/resources.js`); its memory limit is the machine's memory less `memoryReserveBytes`. `lane status` on each broker shows the
result. These settings limit what each broker may start; they reserve nothing for the other. Whoever turns this on sets and checks
both numbers.

### Dispatch-only node

On a fleet node under a root bosun the dispatcher runs as `_fleet` and the lane agent as `_lanerunner`. `_fleet` submits every
lane to the shared pull queue dispatch-only, so the node has one admission controller: its own `_lanerunner` agent, which claims
from the queue like any other runner. `_fleet` never runs a lane payload and never claims.

- **Its login.** `_fleet` submits as `lane_submit_<node>` (`-` becomes `_`), a member of `lane_submit` with `CONNECTION LIMIT 24`
  (it runs the pull client, so every concurrent `lane` supervisor holds a connection, as `lane_submit_train` does) and a `submit`
  principal with no host, plus its own RustFS user `lane-submit-<node>` holding the policy every submitter already shares
  (`lane-train-rw`). The lane admin creates both from the admin Mac with `lane-runner-admin add-submit <node> --ip <node tailnet IP>`;
  nothing runs on the node (`docs/guides/lane-dispatch-db-runbook.md`, *A node's submit login*).
- **Its config.** `add-submit --out <dir> --broker-home <dir on the node>` writes `submit-config.json`, `password`, `rustfs.env` and
  `ca.pem`. `submit-config.json` is a whole broker `config.json`: `localExecution: "refused"`, `laneQueueUrl` for the login,
  `lanePull.enabled` with `passwordFile`, `caFile` and `rustfs.credentialsEnvFile` under `--broker-home`, and `runners: [{name: <node>,
  transport: "pull"}]` (the one pull entry `pullConfigured` needs; it pins nothing, so any eligible runner claims). Install the four files
  in `_fleet`'s broker home (`--broker-home`) through bosun credentials, `submit-config.json` as `config.json`, owned by `_fleet`, and
  create the `local-execution-refused` marker there too, so a missing or broken `config.json` stays dispatch-only.
- **Checking it.** `lane doctor --dispatch-only` runs as `_fleet` and is read-only. Each check prints one `PASS` or `FAIL <name>: <why>`
  line; the command exits 1 when any fails, 2 on a usage error:
  - `local-execution-refused`: the config, `LANE_BROKER_LOCAL_EXECUTION` or the marker refuses local execution (`isDispatchOnly`), naming which;
  - `submit-principal-reaches-queue`: pull dispatch is configured (`pullConfigured`: `lanePull.enabled` true, a `runners` entry
    with `transport: "pull"` and every connection key), the `laneQueueUrl` user is this node's own `lane_submit_<node>` (the node
    resolved as below, `-` as `_`), and that login answers `ld_known_hosts`, which only a submit principal may call;
  - `own-runner-placeable`: `ld_placeable_detail` for `host:<node>` lists this node's runner as online (polled within 120 s) and
    allowed the repo. The node is `--node`, else `BOSUN_NODE` (bosun sets it for a module), mapped through `hostAliases`; the repo is
    `--repo`, else the origin of the current directory (`adhoc` outside a repo);
  - `no-pull-agent-state`: neither `~/.config/lane-agent` nor the agent store (`~/.cache/lane-broker/remote/agent`) exists in the home.

  `lane capabilities --json` lists `doctor-dispatch-only/1`.
