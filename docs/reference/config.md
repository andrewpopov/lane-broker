---
kind: reference
summary: Every key of the lane-broker config file, its default and what it changes
---
# Config

## Key index

Every key the loader (`src/config.js`) accepts, with its type or range and its default. The sections below and the linked docs explain what each key changes. A key with no default is optional and unset.

### Global keys (`$LANE_BROKER_HOME/config.json`)

| Key | Type or range | Default | Detail |
|---|---|---|---|
| `version` | integer | `1` | |
| `capacity` | `"auto"` or positive number | `"auto"` | [scheduling](scheduling.md) |
| `loadClose`, `loadOpen` | positive number, `loadOpen` < `loadClose` | `15`, `11` | [history](history-and-suggest.md) |
| `loadOpenSamples` | positive integer | `3` | |
| `sampleMs` | positive number | `5000` | |
| `activeHeartbeatMs` | integer 5000–2147483647 | unset | Cap the existing local heartbeat interval for running lanes only. Set to 5000 on hosts with a slower `sampleMs` to measure CPU and memory every five seconds. The same heartbeat checks watchdogs and cancellation. No change to admission, queued retries, worker network requests or idle hosts. Applies when a lane starts. |
| `cpuClosePercent`, `cpuOpenPercent` | number in [0.01, 100], open < close | `90`, `70` | |
| `cpuAdmissionPercent` | number in [0.01, 100] | `75` | |
| `cpuOpenSamples` | positive integer | `3` | |
| `admissionCooldownMs` | non-negative number | `5000` | |
| `memoryCloseBytes`, `memoryOpenBytes` | positive number, close < open | `4294967296`, `8589934592` | |
| `cpuReserveCores` | non-negative number | `1` | |
| `preemptibleNiceMin` | integer in [0, 19] | `1` | [priority](priority.md) |
| `preemptibleShare` | number in [0, 1] | `0.8` | |
| `memoryReserveBytes` | non-negative number | `2147483648` | |
| `defaultMemoryBytesPerWeight` | positive number | `1073741824` | [lane environment](lane-environment.md) |
| `schedulerMode` | `"shadow"` or `"active"` | `"active"` | [CPU claims](cpu-claims.md) |
| `settledDemandEnabled` | boolean | `true` | |
| `settledDemandSettleMs` | non-negative number | `120000` | |
| `settledDemandWindowMs` | positive number | `180000` | |
| `settledDemandHeadroom` | number >= 1 | `1.25` | |
| `settledDemandFloorFraction` | number in [0, 1] | `0.5` | |
| `cpuLearning` | `"off"` or `"on"` | `"off"` | [CPU claims](cpu-claims.md#learned-processor-count-pkg-735) |
| `historyDemandEnabled`, `historyDemandRaise` | boolean | `true`, `true` | |
| `historyDemandMinRuns` | positive integer | `5` | |
| `rightSizeFromHistory` | boolean | `true` | [CPU claims](cpu-claims.md) |
| `maxUnapprovedCpuCores` | positive number | `4` | [CPU claims](cpu-claims.md) |
| `maxLaneWeight` | positive integer | `4` | [exclusive lanes](exclusive-lanes.md) |
| `conflictSkipLimit` | non-negative integer | `3` | [scheduling](scheduling.md) |
| `headBlockGraceMs` | non-negative integer | `600000` | [scheduling](scheduling.md) |
| `conflictSafeBackfill` | boolean | `true` | [scheduling](scheduling.md) |
| `expressMaxMs`, `expressPerMinute`, `expressHeadMaxWaitMs` | non-negative integer | `30000`, `6`, `900000` | [scheduling](scheduling.md) |
| `queueBypassCap`, `queueBypassMaxMs` | non-negative integer | `0`, `60000` | [scheduling](scheduling.md) |
| `resourceSkipLimit` | non-negative integer | `3` | [scheduling](scheduling.md) |
| `resourceIdleOvershootCores`, `floorOvershootCores` | non-negative number | `1`, `6` | [scheduling](scheduling.md) |
| `maxRemoteQueue` | non-negative integer | `2` | [remote runners](remote-runners.md) |
| `remoteRebindIntervalMs` | non-negative integer | `30000` | [remote runners](remote-runners.md) |
| `localTreeLockWaitMs` | positive integer | `21600000` | [exit codes](exit-codes.md) |
| `localFirstWaitMs` | non-negative integer | `90000` | [remote runners](remote-runners.md) |
| `remoteRebindMinLocalWaitMs` | non-negative integer | `120000` | [remote runners](remote-runners.md) |
| `runnerLostAfterMs` | non-negative integer | `7200000` | [rebalance](runner-rebalance.md) |
| `remoteLostPollMs` | non-negative integer | `60000` | [rebalance](runner-rebalance.md) |
| `runnerVersionFloor` | `null` or a version such as `"0.49.0"` | `null` | [placement](runner-placement.md) |
| `localWindow` | `null` or `{ schedule, lanes }` (only those two keys) | `null` | [placement](runner-placement.md) |
| `runnerTags` | array of tag names | `[]` | [placement](runner-placement.md) |
| `cpuLimit` | `"off"`, `"prefer"` or `"require"` | `"prefer"` | [resources](runner-resources.md) |
| `memoryLimit` | `"off"`, `"measure"` (`"enforce"` is refused) | `"measure"` | [resources](runner-resources.md) |
| `runnerDownAfterMs` | non-negative integer | `300000` | [rebalance](runner-rebalance.md) |
| `remoteProbeDeadlineMs` | positive integer up to `2147483647` | `10000` | [remote runners](remote-runners.md) |
| `remoteRebalanceMinQueuedMs`, `remoteRefusedMaxQueuedMs`, `remoteRebalanceCooldownMs` | non-negative integer | `300000`, `1800000`, `600000` | [rebalance](runner-rebalance.md) |
| `remoteRebalanceIntervalMs` | positive integer | `60000` | [rebalance](runner-rebalance.md) |
| `remoteRebalanceMaxMoves`, `remoteRebalanceQueuedMax` | non-negative integer | `1`, `1` | [rebalance](runner-rebalance.md) |
| `remoteSnapshotGzipLevel` | integer 1 to 9 | `3` | [rebalance](runner-rebalance.md) |
| `remoteBlobCache` | boolean | `true` | [pull transport](pull-transport.md) |
| `remoteBlobCacheMaxBytes`, `remoteBlobCacheMaxAgeMs` | positive integer | `10737418240`, `1209600000` | [rebalance](runner-rebalance.md) |
| `admissionLoadGate` | boolean | `false` | [scheduling](scheduling.md) |
| `laneNice` | integer in [0, 19] | `10` | [remote runners](remote-runners.md) |
| `priorityNice` | object of tier to integer in [0, 19] | `{ "high": 5 }` | [priority](priority.md) |
| `hostAliases` | object of alias to runner id | `{}` | [placement](runner-placement.md) |
| `localExecution` | `"allowed"` or `"refused"` | `"allowed"` | [resources](runner-resources.md) |
| `localLanes` | array of `"<owner>/<repo>/<lane>"` | `[]` | lanes a `refused` host still runs; a wrong value is set aside as `[]` with a warning ([resources](runner-resources.md#lanes-this-host-still-runs-locallanes-pkg-505)) |
| `noProgressTimeoutMs`, `silenceTimeoutMs` | non-negative integer, `0` disables | `0`, `0` | [watchdogs](watchdogs-and-reaping.md) |
| `deadlineMs` | integer from 60000 to 7200000 | `3600000` | [watchdogs](watchdogs-and-reaping.md) |
| `laneDeadlines` | object of `"<owner>/<repo>/<lane>"` to an integer from 60000 to 7200000 | `{}` | [watchdogs](watchdogs-and-reaping.md) |
| `deadlineEnforcement` | `"audit"` or `"enforce"` | `"enforce"` | [watchdogs](watchdogs-and-reaping.md) |
| `spawnDeadlineMs` | non-negative integer | `300000` | [watchdogs](watchdogs-and-reaping.md) |
| `hungAfterMs` | positive integer | `1800000` | [watchdogs](watchdogs-and-reaping.md) |
| `hungCpuCores` | non-negative number | `0.05` | [watchdogs](watchdogs-and-reaping.md) |
| `idleCreditBelowFraction` | number in (0, 1] | `0.1` | [watchdogs](watchdogs-and-reaping.md) |
| `idleCreditAfterMs` | positive integer | `600000` | [watchdogs](watchdogs-and-reaping.md) |
| `idleCreditMode` | `"off"` or `"shadow"` | `"shadow"` | [watchdogs](watchdogs-and-reaping.md) |
| `resultCacheTtlSec`, `knownRedTtlSec` | non-negative integer, `0` disables | `86400`, `21600` | [result cache](result-cache.md) |
| `allocationShadow` | boolean | `false` | |
| `simArmWindowMs` | positive integer | `300000` | |
| `priorityAgingMs` | integer in [60000, 3600000] | `600000` | [priority](priority.md) |
| `priorityAgeMaxMs` | integer in [`priorityAgingMs`, 86400000] | `1200000` | [priority](priority.md) |
| `priorityWeights` | `{ tier, age, fairshare }`: `tier` and `age` in [0.01, 100], `age` >= `tier`, `fairshare` exactly `0` | `{ "tier": 2, "age": 2, "fairshare": 0 }` | [priority](priority.md) |
| `maxQueuedHighPerRepo` | non-negative integer | `1` | [priority](priority.md) |
| `remoteDepsCache` | boolean | `true` | [dependencies](runner-dependencies.md) |
| `remoteDepsCacheMaxBytes` | positive integer: the store's upper bound; a small or nearly full disk lowers it (20% of the disk, 5 GiB left free) | `10737418240` | [dependencies](runner-dependencies.md) |
| `depsCacheRegistries` | array of registry URLs | `["https://registry.npmjs.org/"]` | [dependencies](runner-dependencies.md) |
| `remoteArtifactMaxFileBytes`, `remoteArtifactMaxTotalBytes`, `remoteArtifactMaxCount` | positive integer | `16777216`, `67108864`, `200` | [remote run lifecycle](remote-run-lifecycle.md) |
| `remoteTicketRetentionMs`, `logRetentionMs` | integer of at least `86400000` (one day) | `604800000`, `1209600000` | [state and gc](state-and-gc.md) |
| `remoteGcMaxTicketsPerRun`, `remoteGcMaxExaminedPerRun`, `logGcMaxFilesPerRun` | positive integer | `10`, `50`, `5000` | [state and gc](state-and-gc.md) |
| `remoteQueueTimeoutMs`, `remoteResultWaitMs` | positive integer | unset | [remote run lifecycle](remote-run-lifecycle.md) |
| `remoteChannelGraceMs` | non-negative integer, `0` disables | unset | [remote run lifecycle](remote-run-lifecycle.md) |
| `deviceGates` | object of gate to thresholds | unset (only the `memory` and `load` gates) | below |
| `runners` | array of runner entries | unset | below |
| `classes` | `{ mode, test, sim }` | unset | [work classes](work-classes.md) |
| `laneQueueUrl` | one direct `postgres://` URL of the queue database | unset | [pull transport](pull-transport.md) |
| `lanePull` | object | below | [pull transport](pull-transport.md) |

### `lanePull` keys

| Key | Type or range | Default |
|---|---|---|
| `enabled` | boolean; `true` needs `laneQueueUrl`, `passwordFile`, `caFile`, `rustfs.endpoint` and `rustfs.credentialsEnvFile` | `false` |
| `pollMs` | positive integer | `15000` |
| `unprovenCancelLostAfterMs` | positive integer | `600000` |
| `queueUnreachableAfterMs` | positive integer | `900000` |
| `prepareBudgetMs` | positive integer | `600000` |
| `localFallbackWhenUnreachable` | boolean | `false` |
| `localFallbackAfterMs` | positive integer | `600000` |
| `blobGc`, `budgetEnforce` | boolean | `true`, `false` |
| `budgetFallback` | object of optional `cpuCores` (a number of at least `0.25`, decimals allowed) and `memoryBytes` (positive integer): with `budgetEnforce` true, the limit of a runner with no bosun or whose bosun grant is missing or expired; a `cpuCores` as large as the machine's processors or larger is taken as half of them (PKG-722) | unset (each figure half of the standalone one) |
| `blobRefreshAfterDays` | positive integer | `7` |
| `rowRetentionMs` | positive integer | `604800000` |
| `ledgerRetentionMs` | integer of at least `3024000000` (35 days) | `3888000000` |
| `queuedTimeoutMs` | positive integer | unset (a queued ticket waits as long as it takes) |
| `queuedTimeoutMsByLane` | object of lane name to positive integer | unset |
| `passwordFile`, `caFile`, `ledgerDir` | non-empty path string; the first two must stay unset with a Unix-socket `laneQueueUrl` | unset |
| `rustfs.region`, `rustfs.snapBucket`, `rustfs.outBucket` | non-empty string | `"us-east-1"`, `"lane-snap"`, `"lane-out"` |
| `rustfs.endpoint`, `rustfs.credentialsEnvFile` | `http(s)://host[:port]` origin; non-empty path string | unset |

### `runners[]` entries

| Key | Type or range | Default |
|---|---|---|
| `name` | string matching `^[a-z0-9][a-z0-9-]{0,62}$`, unique | required |
| `transport` | `"push"` or `"pull"` | `"push"` |
| `ssh` | non-empty ssh host string, not starting with `-` | required unless `transport` is `"pull"` |
| `root`, `shell` | non-empty string | unset |
| `rebalanceTarget` | boolean | unset |
| `speedFactor` | number in (0, 4] | unset |
| `speedRatio` | number >= 1 | unset |
| `offline` | boolean | unset |
| `schedule` | `{ timezone, available: [...] }` | unset (always available) |

### `classes` keys

`mode` is `"off"`, `"shadow"` or `"active"`. `test.reserveCores` is a non-negative number. `sim.capCores`, `sim.maxTickets` and `sim.capMemoryBytes` are non-negative numbers. `shadow` and `active` need every number spelled out. An unknown key is refused. See [work classes](work-classes.md).

### Repo keys (`.lane-broker.json`)

| Key | Type or range | Default |
|---|---|---|
| `version` | integer | `1` |
| `lanes` | object of lane name to lane entry | `{ "default": { "weight": 2 } }`, merged under the declared lanes |
| `conflicts` | array of two-element arrays of lane names | `[]` |
| `undeclaredLanes` | `"allow"`, `"refuse"` or `{ "as": "<declared lane>" }` | `"refuse"` |
| `requires` | array of executable names or requirements such as `tool:node>=22`, `os:linux` | `[]` |
| `requiresTags` | array of tag names | `[]` |

### Lane keys (`lanes.<name>`)

| Key | Type or range | Default | Detail |
|---|---|---|---|
| `weight` | positive number, at least the minimum CPU grant when `cpuCores` is unset | required | [scheduling](scheduling.md) |
| `cpuCores`, `minCpuCores` | positive numbers from the minimum CPU grant to `1024`; `minCpuCores` <= the claim | `weight` | [CPU claims](cpu-claims.md) |
| `maxExecutionCpuCores` | positive integer | unset | [resources](runner-resources.md) |
| `memoryBytes` | positive number | `defaultMemoryBytesPerWeight` times the weight | [CPU claims](cpu-claims.md) |
| `localRefused` | boolean | `false` | [remote runners](remote-runners.md) |
| `localReason` | string | unset | [CLI](cli.md) |
| `pullLocalFallback` | boolean | unset | [pull transport](pull-transport.md) |
| `nice` | integer in [0, 19] | unset | [resources](runner-resources.md) |
| `noProgressTimeoutMs`, `silenceTimeoutMs` | non-negative integer, `0` disables | global value | [watchdogs](watchdogs-and-reaping.md) |
| `deadlineMs` | integer from 60000 to 7200000 | global value | [watchdogs](watchdogs-and-reaping.md) |
| `class` | `"test"` or `"sim"` | `"test"` | [work classes](work-classes.md) |
| `classEnforcement` | `"required"` | unset | [work classes](work-classes.md) |
| `priority` | `"high"`, `"medium"` or `"low"` | `"medium"` | [priority](priority.md) |
| `rightSize`, `aging`, `cache` | boolean | unset | [CPU claims](cpu-claims.md) |
| `exclusive` | boolean | `false` | [exclusive lanes](exclusive-lanes.md) |
| `exclusivePurpose` | `"upgrade"` or `"calibration"` | unset | [exclusive lanes](exclusive-lanes.md) |
| `exclusiveDeadlineMs` | integer from 60000 to 7200000 | unset | [exclusive lanes](exclusive-lanes.md) |
| `maxConcurrent` | integer >= 1 | unset | [scheduling](scheduling.md) |
| `remote` | boolean | `false` | [remote runners](remote-runners.md) |
| `remotePolicy` | `"remote-first"`, `"local-first"` or `"speed-aware"` | unset | [remote runners](remote-runners.md) |
| `localFirstWaitMs` | non-negative integer | global value | [remote runners](remote-runners.md) |
| `requires`, `requiresTags`, `avoidTags` | arrays as for repo keys; a tag may not be in both `requiresTags` and `avoidTags` | `[]` | [placement](runner-placement.md) |
| `remoteDeps` | non-empty array of `"."` or relative paths, no duplicates | unset | [dependencies](runner-dependencies.md) |
| `remoteSetup` | non-empty array of non-empty argv arrays | unset | [dependencies](runner-dependencies.md) |
| `remoteArtifacts` | non-empty array (at most 50) of relative paths or globs | unset | [remote run lifecycle](remote-run-lifecycle.md) |
| `remoteArtifactsOn` | `"success"` or `"always"` | unset | [remote run lifecycle](remote-run-lifecycle.md) |
| `remoteExclude` | array of exclusion patterns | unset | [dependencies](runner-dependencies.md) |
| `remoteDepsCache`, `remoteDepsCacheRootScriptsSafe`, `remoteDepsCacheKeyFilesCoverInstallScripts`, `remoteOmitEscapingSymlinks`, `prewarm` | boolean | unset | [dependencies](runner-dependencies.md) |
| `remoteDepsCacheKeyFiles` | non-empty array of relative paths; needs `remoteDepsCacheRootScriptsSafe: true` | unset | [dependencies](runner-dependencies.md) |
| `remoteExclusive` | refused (removed) | | [placement](runner-placement.md) |

### Agent keys (`~/.config/lane-agent/config.json`)

`lane agent` reads this file, the password file and the CA. Each must be a regular file (not a symlink), mode `0600`, owned by the running uid. An unknown key is refused. See [pull transport](pull-transport.md#pull-agent-client-core).

| Key | Type or range | Default |
|---|---|---|
| `laneQueueUrl` | one direct `postgres://` URL with a user, no password and no query (TLS is always verify-full) | required |
| `passwordFile`, `caFile` | path, relative to the config directory | `password`, `ca.pem` |
| `runnerName` | string of letters, digits, `.`, `_`, `-` | required |
| `rustfs.endpoint` | `http(s)://host[:port]` origin | required |
| `rustfs.region`, `rustfs.snapBucket`, `rustfs.outBucket` | non-empty string | `"us-east-1"`, `"lane-snap"`, `"lane-out"` |
| `rustfsEnvFile` | path, relative to the config directory | `rustfs.env` |
| `brokerHome`, `stateDir` | absolute path | `~/.config/lane-broker`, `~/.cache/lane-broker` |
| `metricsTextfileDir` | absolute path | unset |
| `schedule` | same shape as a runner's `schedule` | unset |
| `deny` | array of at most `32` entries: `repo:<owner>/<name>`, `lane:<owner>/<name>/<lane>` or a requirement | `[]` |
| `firstWork` | array of `{ name, leadMinutes, schedule }`: see [below](#firstwork) | `[]` |
| `stopClaimingBeforeCloseMs` | positive number | `1800000` |
| `pollMs` | number in (0, `15000`] | `15000` |
| `speedFactor` | number in (0, `4`] | `1` |
| `fetchBudgetMs` | positive number | `600000` |
| `maxRunMs` | positive number | `21600000` |

The agent also needs `remoteBlobCache: true` in the global config. `requireAcPower` moved to `deviceGates.power.requireAc` in the global config and is refused here.

#### `firstWork`

Windows in which this machine's own work runs. From `leadMinutes` before a window until it ends, the agent claims nothing, `lane agent` status shows `first-work (<name>)`, and a claimed job that has not started goes back to the queue.

```json
"firstWork": [{ "name": "pla", "leadMinutes": 30, "schedule": { "timezone": "America/Los_Angeles", "available": [{ "days": ["mon"], "from": "01:10", "to": "07:00" }] } }]
```

- `name`: letters, digits, `.`, `_`, `-`; unique in the list.
- `leadMinutes`: a whole number up to `720`, default `30`, at least `fetchBudgetMs` plus 5 minutes (`15` with the default budget).
- `schedule`: the shape of a runner's `schedule`.

On a clock-change day a hold covers every instant the window could mean: a `from` that the clock reads twice starts at its first reading, a `to` read twice ends at its second, a time the clock skips counts as the instant of the jump, and a window wholly inside the skipped hour holds nothing.

A started job is never stopped by a hold, so a job longer than the lead can overlap the window. A start already sent when the queue became unreachable can still go out after it returns.

An agent older than this key refuses to start on it: update the agent before adding the key, and remove the key before rolling the agent back.

### Environment variables

| Name | Read by | Meaning |
|---|---|---|
| `LANE_BROKER_HOME` | every command | Config directory. Default `~/.config/lane-broker`. |
| `LANE_BROKER_STATE` | every command | State root. Default `~/.cache/lane-broker`. |
| `LANE_BROKER_CONFIG_FROM` | `lane run` | `worktree` reads the repo config from the working tree instead of the default branch. |
| `LANE_BROKER_PRIORITY` | `lane run` | Priority tier; `--priority` beats it. |
| `LANE_BROKER_LOCAL`, `LANE_BROKER_LOCAL_REASON` | `lane run` | As `--local` and `--local-reason`. |
| `LANE_BROKER_LOCAL_EXECUTION` | admission, `lane doctor` | `refused` makes the host dispatch-only, like `localExecution: "refused"`. |
| `LANE_BROKER_NO_CACHE`, `LANE_BROKER_RETRY_REASON` | `lane run` | As `--no-cache` and `--retry`. |
| `LANE_BROKER_SCRUB_COMMAND_ENV` | `lane run` | Comma-separated variable names removed from a locally executed command's environment. |
| `LANE_BROKER_LEASE`, `LANE_BROKER_KEY`, `LANE_BROKER_REAP_TAG`, `LANE_BROKER_TICKET` | broker internals | Set by the broker on the supervisor and the command. `LANE_BROKER_LEASE` also marks a nested `lane run`. |
| `LANE_BROKER_EXECUTOR`, `LANE_BROKER_RUNNER`, `LANE_BROKER_RUNNER_SPEED_FACTOR`, `LANE_BROKER_CPU_CORES`, `LANE_BROKER_MEMORY_BYTES`, `LANE_BROKER_CLASS_ENFORCEMENT` | the command | See [lane environment](lane-environment.md) and [work classes](work-classes.md). |
| `LANE_BROKER_TMP_BASE` | `lane gc`, supervisor | Base of the per-lease `lb-*` temp dirs. Default `/var/tmp`. |
| `LANE_BROKER_BOOT_ID`, `LANE_BROKER_BOOT_TIME_MS`, `LANE_BROKER_KERNEL_BOOT_ID`, `LANE_BROKER_LOADAVG_FILE`, `LANE_BROKER_CPU_BUSY_FILE`, `LANE_BROKER_MEMORY_FILE` | state and admission | Test overrides of what the host reports. See [testing](../guides/testing.md). |
| `LANE_BROKER_TEST_STORE_DISK` | package store, `lane gc` | Test override of the store's disk, `<freeBytes>,<totalBytes>`. See [testing](../guides/testing.md). |
| `LANE_STORE_SECRET` | `lane-store serve` | HMAC secret for tokens. Required. |
| `LANE_STORE_REPLICA_TOKEN` | `lane-store serve --replicate-to` | Token (role `replica`) for the replica. Required with `--replicate-to`. |
| `LANE_STORE_ADMIN_TOKEN` | `lane-store compare` | Admin token. Required. |
| `BOSUN_NODE` | `lane doctor` | Node identity when `--node` is absent. |
| `BOSUN_DRAIN_ID`, `BOSUN_DRAIN_MODE`, `BOSUN_DRAIN_REASON`, `BOSUN_DRAIN_EXPIRES_AT` | `lane drain-hook` | The drain request bosun passes. |
| `BOSUN_TEXTFILE_DIR` | `lane agent` | Directory of the `lane-agent.prom` metrics file when `metricsTextfileDir` is unset. |
| `RUSTFS_ACCESS_KEY`, `RUSTFS_SECRET_KEY` | `ops/runner/lane-runner-admin.js` | Root credentials read from the RustFS env file. |

## Config

**Global** — `$LANE_BROKER_HOME/config.json` (default
`~/.config/lane-broker/config.json`):

```json
{
  "version": 1,
  "capacity": "auto",
  "schedulerMode": "active",
  "cpuAdmissionPercent": 75,
  "cpuReserveCores": 1,
  "preemptibleNiceMin": 1,
  "preemptibleShare": 0.8,
  "memoryReserveBytes": 2147483648,
  "defaultMemoryBytesPerWeight": 1073741824,
  "loadClose": 15,
  "loadOpen": 11,
  "loadOpenSamples": 3,
  "sampleMs": 5000,
  "resourceSkipLimit": 3,
  "resourceIdleOvershootCores": 1,
  "floorOvershootCores": 6,
  "admissionLoadGate": false,
  "laneNice": 10,
  "localExecution": "allowed",
  "localLanes": [],
  "priorityNice": { "high": 5 },
  "noProgressTimeoutMs": 0
}
```

`hostAliases` (default `{}`, PKG-439): `{"WinTop-WSL": "wintop"}` maps the spellings `--avoid-host`, `--runner` and `--target-host` accept to one runner id each (keys lower-case; values runner ids; no key may also be a value); see [Placement constraints](runner-placement.md#placement-constraints---class---avoid-host).

By default lane-broker detects the resources visible to its process and
actively reserves CPU and memory before starting a worker. On Linux this
includes cgroup v2 quota, CPU-set, and memory limits; WSL is treated as Linux.
On a cgroup host, available memory is `memory.max` minus `memory.current` less the
reclaimable `inactive_file` page cache from `memory.stat` (BRAIN-385), so cache is
available, not used; a capped unit no longer needs a raised `MemoryMax`/`MemoryHigh`
drop-in (the wintop workaround) to avoid stalling its own queue.
On macOS it uses the logical CPUs visible to Node; available memory is sampled
via `vm_stat` (free + inactive + speculative pages), because
`os.freemem()` counts only free pages and undercounts available memory by an
order of magnitude on macOS. `capacity: "auto"` derives the legacy weight cap
from the detected CPU budget. A numeric capacity remains supported as an
additional compatibility cap.

`lane remote-probe` reports `capacity.memoryAdmissibleBytes` (BRAIN-653): the most
memory a new ticket could ever be admitted with once the runner's own leases drain,
that is available memory plus the memory its leases observably hold, minus
`memoryReserveBytes`. The gap to the static budget is memory held by processes outside
the broker (for example a fleet worker). It is null when budgets are not enforced
(shadow mode); a runner that predates it omits it and the client falls back to the
static check. Placement treats a lane whose `memoryBytes` exceeds it as never-fits:
that runner is skipped, and when every runner is never-fits the existing
`neverPlaceable` refusal applies instead of a wait that cannot end. The figure is a
point-in-time reading, so a transient outside-memory spike can read as never-fits.

`cpuAdmissionPercent` and `cpuReserveCores` retain CPU headroom for interactive
work, except with `lanePull.budgetEnforce` true: then bosun's grant (or, with no
grant or no bosun, `lanePull.budgetFallback`) bounds the processors a claim offers,
and neither key limits processors, whether set in `config.json` or an overlay; the
CPU budget is this account's own cap (PKG-722). Otherwise both are measured against the whole machine's processors, not this account's
CPU quota or cpuset. The budget for ALL work on the machine, other users' included,
is the smaller of host cores minus `cpuReserveCores` and `cpuAdmissionPercent` of
host cores. The broker's own leases are also held to its own cap (the quota or
cpuset), so its static budget is the smallest of the three. Without a quota the two
core counts are equal. The admission log's `cores=` is the host count; `capCores=`
follows when the own cap differs. `memoryReserveBytes` is held back from worker reservations and current
available memory. Legacy lanes without explicit resource values reserve one
CPU core per weight unit and `defaultMemoryBytesPerWeight` bytes per weight
unit. Set `schedulerMode` to `"shadow"` to log resource decisions without
enforcing them.

`preemptibleNiceMin` (default `1`; `0` disables) and `preemptibleShare`
(default `0.8`, `0`-`1`): CPU spent by *lower-priority* processes does not stop
a lane from starting, because the kernel runs the lane ahead of them. A
process is preemptible only when its nice is STRICTLY GREATER than the nice the
candidate lane will run at (its ticket's `nice`, else this host's `laneNice`)
and at least `preemptibleNiceMin`; equal-nice load is a peer and counts in
full. Each is measured by identity over the same window as the host busy
sample: the sampler diffs every process's cumulative CPU time (Linux
`/proc/<pid>/stat` utime+stime, macOS `ps time=`) against the previous reading
keyed by pid plus start time, kept in the `cpu-sample.json` sidecar. A process
with no previous reading, or a reused pid, contributes 0. Processes in a held
lease's tree (process group, descendants, the BRAIN-419 recorded set) are never
preemptible whatever their nice; if a held lease's tree is not known yet or the
process table is unreadable, nothing is preemptible (fail closed). Admission
(the CPU gate's busy percent, `externalBusy`, and the projected-over-budget
check) uses `hostBusy - preemptibleShare * preemptibleBusy`, clamped to the
busy figure; the share is a safety floor, so at 0.8 a fifth of lower-priority
load still counts and a truly saturated host is never read as empty.
`lane status` shows `host CPU: <busy> busy cores, <n> preemptible` from the
last sample, and the admission log line carries `preemptibleBusy=` beside
`hostBusyCores=` and `externalBusy=` whenever it is non-zero. `LANE_BROKER_CPU_BUSY_FILE` accepts an
optional third and fourth field, `hostBusy,cores,preemptibleBusy,capCores`.

**Reading status: external CPU (BRAIN-463).** When `host CPU` is high but few slots
are used, `lane status` names the culprit instead of leaving you to trace `ps`:

```
external CPU: 12.00 busy cores outside any lease, top process trees:
  4.10 cores  pid 4821  node vitest.mjs  (tester, since 17:39, cwd /work/tree)
admission starved by external CPU for 3h12m
```

The list is the top 5 process trees outside every held lease, ranked by cores over
the last sample window. A tree is reported against its topmost ancestor that is
not init/launchd, a shell or a terminal (so `zsh -> xargs -> timeout -> node
--test` with four workers is one entry with the summed cores). Lease trees, lease
supervisors, the status process and kernel threads are excluded; if a held lease's
tree is not known yet the list is empty rather than guessed. Status uses the
per-process window in `cpu-sample.json` while it is fresh. When the window is missing
or stale, `lane status` takes two process scans about 250 ms apart to measure a
fresh window. Programmatic callers such as the remote probe use only a fresh
stored window by default. The CLI also runs one `ps` for the few pids shown. Each entry names the
program, its account and when it started (local time, with the date in front when
it is not today). The program is the executable as the system names it; on Linux,
when it is an interpreter (`node`, `python3`, `bash`, ...) the script right after
it is added by file name (`node vitest.mjs`). On macOS `ps` joins the arguments
with spaces, so it shows the interpreter alone. Command lines are never printed or
returned: they can hold keys. A pid whose process changed since the sample is not
described, and a part that cannot be read (another account's `/proc/<pid>/exe`) is
left out, never guessed; the row stays. `cwd` appears on Linux only
(`/proc/<pid>/cwd`); on macOS `lsof` costs seconds, so it is omitted.

`admission starved by external CPU for <duration>` appears while admission denials
are `projected-over-budget` and external busy is at least 25% of the CPU budget. The
start is kept in `external-starved.json`, refreshed by each such denial, cleared by
any admission or by a denial the lanes themselves explain, and ignored once it has
gone unrefreshed for `max(30s, 6 * sampleMs)`.

`lane status --json` gives every queued and running entry `remoteOwner`: the submitter's ticket id when this broker is a
runner holding a remote-exec ticket for someone else, otherwise `null`.

`lane status --json` carries `externalCpu: { busyCores, top: [{ pid, cores,
program?, user?, startedAt?, cwd? }], starvedSinceMs | null }` (`startedAt` is an
ISO time in UTC; `starvedSinceMs` is a duration in ms, like `noProgressSinceMs`). A
part that is not known is missing. `busyCores` stays before `top`: zirkbot's
`probe.sh` reads it, and `starvedSinceMs`, from the JSON text.

`settledDemandEnabled` (default `true`): once a lease is settled (admitted at
least `settledDemandSettleMs`, default 120000, ago, with a fresh observation
and at least two observations in the last `settledDemandWindowMs`, default
180000), admission charges `max(observedNow, clamp(recentPeak *
settledDemandHeadroom, booking * settledDemandFloorFraction, booking))`
(defaults 1.25 and 0.5) instead of its full booking, so a lane that books 4
cores but uses 1 stops starving the queue. Unsettled leases are charged as
before; `false` restores that for every lease. The admission log's
`leaseDemand=<id8>:<cores>(settled|cold|learned)` field shows the basis per held lease:

- `cold`: the lease is not settled yet, or has no fresh reading; it is charged its booking (or its history estimate), at
  least its last reading.
- `settled`: the settled charge above, from the lease's own recent peak.
- `learned`: only with `cpuLearning` `"on"`: the usual use of the lane on this machine, never under half the booking and
  never under the lease's own mean of the last `settledDemandWindowMs` (see [CPU claims](cpu-claims.md#learned-processor-count-pkg-735)).

When a run falls back, at the default settings: before 2 minutes, without a fresh reading, with fewer than 2 readings in
the window, and for every lease when `settledDemandEnabled` is `false`, it is `cold`. A sim, an exclusive run, a lane
with fewer than 5 counted runs, a history read 5 or more minutes old, and a lease that names neither its `lane` nor its
`configLane` (an ordinary lease written before this release; an ad-hoc lease of that time names its `configLane` and
learns) are counted as if `cpuLearning` were `"off"`: `settled` once settled.

`historyDemandRaise` (default `true`, BRAIN-454): history may also RAISE a charge. A workload whose p90 peak
exceeds its declared cores is charged `min(host CPU budget, p90)` (source `history:raised`), so an under-declared
lane stops looking cheap; the budget is the one the admission predicate compares against, so a raised charge is
never unadmittable. `false` restores lowering-only.

`historyDemandEnabled` (default `true`) and `historyDemandMinRuns` (default 5): a workload with at
least that many compatible runs in `history.jsonl` (the last 50, no older than 14 days) is charged its
history estimate instead of its declared cores, as an admission candidate and as the cold demand of a
just-admitted lease. A workload is (repo, lane, `cmdFingerprint`, granted cores). `cmdFingerprint` is
recorded on the ticket, lease and history row when the run starts: the sha256 of the JSON of the full
argv, each element with the run's OWN checkout root (git toplevel) rewritten to `<repo>` and its own
`TMPDIR` to `<tmp>`, and nothing else, so the same command from another worktree of the repo is one
workload while another repo's path, a test-file argument, a flag or a number never merges. History rows
written before 0.23.1 have no fingerprint and are ignored, so relief starts from new history. An ad-hoc lane
name may also match the runs of its declared `configLane`, with the same fingerprint. A run counts only if it
succeeded, ran on the local executor, and was granted exactly the candidate's declared cores (a 1-core run
says nothing about an 8-worker candidate). The estimate is the p90 of the per-run PEAK observed cores,
floored at 0.5 and capped at the declaration, so a bursty lane is charged its burst. There is no repo-wide
pool, and no compatible history means the declaration. The settled-demand allowance above is unchanged and
never capped by the estimate. The snapshot is built before the admission lock is taken (never under it),
carries the config it was built under, and is used only while it matches the locked config and is under 5
minutes old. The admission log shows `candidateEstimate=<n>(history:exact|history:configLane|declared)`, and
`lane status --json` gives each queued ticket `cpuEstimate: { cores, source }`. `false` charges
declarations only.

`admissionLoadGate` (default `false`): whether the load gate is allowed to
deny a start at all. With the default, the gate is still sampled and reported
every poll (`lane status` shows it, `[informational]` suffixed), but it never
blocks a start — not for an idle broker, not for one already holding
non-conflicting leases. Set `true` to make a closed gate hard-deny again
(pre-BRAIN-207 behaviour, including the BRAIN-197 idle exemption).

`deviceGates` (BRAIN-1088, optional; absent means only the default `memory` and `load` gates): worker-side limits on device state. While a gate is closed the pull
agent (`lane agent`) takes no new claim; running work continues, and `status.json` shows `claims: paused:thermal`, `paused:on-battery`
or `paused:battery-low`. Every gate and every threshold is optional, a gate needs at least one, and unknown keys are refused.
`thermal` takes `maxPressureLevel` (0-4; macOS `notifyutil -g com.apple.system.thermalpressurelevel`), `minCpuSpeedLimit` (1-100;
`pmset -g therm` `CPU_Speed_Limit`, Intel Macs only) and `maxTempC` (1-150; hottest `/sys/class/thermal/thermal_zone*/temp`, Linux
only); `power` takes `requireAc` (boolean) and `minBatteryPercent` (0-100, applied only while on battery, so a desktop-like Mac with
a dead battery on AC stays open). `openSamples` (positive integer; default 3 for `thermal`, 1 for `power`) is how many consecutive
clean samples reopen a closed gate; a violating sample closes it at once. The agent samples once per `pollMs` and re-reads
`deviceGates` from the broker config on each sample, so an edit reaches a running agent: it restarts the countdown without reopening
the gate, and an unreadable config keeps the last good thresholds (logged once per distinct error). **An unknown reading is never a
violation**: a sensor the platform lacks (Apple Silicon has no `CPU_Speed_Limit`, WSL has no thermal zones), a missing command, a
parse failure or a failed sample leaves an open gate open and shows as `unknown`. A closed gate holds on a sample with nothing to
judge by (no configured reading known; for `power`, AC state unknown): it neither reopens nor loses its countdown, so editing a
closed gate down to thresholds this platform cannot read holds it closed until a restart or until `deviceGates` is removed. Linux battery
and thermal reads skip unreadable entries and `scope: Device` batteries (a wireless mouse), so a missing file is never read as 0. `lane status` samples live and prints one `device gates:` line; the agent's `status.json` carries each gate's
`{closed, consecutiveOk, reading}` and its textfile metrics `lane_agent_device_gate_closed{gate="thermal|power|memory|load"}` (0/1, active
gates only; the raw gate state, so a closed `load` gate reads 1 even while an idle runner still claims).

**The `memory` gate (PKG-404) is on by default**; `"memory": false` turns it off (and clears local admission's stored state), and
`"memory": {}` or any subset of its keys keeps the defaults for the rest. It closes only on signs the host is paging now, never on how
much sits in swap or the compressor (BRAIN-273: occupancy outlives the pressure, so a recovered host would stay excluded):
`maxVmPressureLevel` (1-4, default 2, so only level 4 closes it; macOS `kern.memorystatus_vm_pressure_level`, 1 normal, 2 warn, 4 critical), `maxPsiSomeAvg10`
(0-100, default 10; Linux `/proc/pressure/memory` `some avg10`, the share of the last 10 s some task stalled on memory) and
`maxSwapMiBPerSec` (0.1-10000, default 10; swap traffic between two samples: macOS `vm_stat` Swapins plus Swapouts at the page size
its header states, Linux `/proc/vmstat` pswpin plus pswpout at the host's page size from `getconf PAGESIZE`, read once, and read only
where PSI is missing). A rate needs two samples that each carry a counter and a time, no more than 60 s apart: a failed read, a switch
from PSI to the fallback, a counter that went backwards (a reboot) or a longer gap gives that sample no rate and starts a new baseline,
so a fresh process judges its first sample by the other signals and a recovered counter is never read as one huge burst. An unknown
page size means no counter, never a guess. **Why 10 MiB/s** (VictoriaMetrics, the 7 days to 2026-11-23, 5-minute rate of
`macos_swap_in/out_bytes_total` on workbook-pro): p50 0.01, p95 4.85 and max 299 MiB/s; above 10 MiB/s 2.5% of the week and above
5 MiB/s 4.5%. That day's thrash (swap 22016/23552 MB, compressor 20757 MB, a train shard about 3x slow until it failed) averaged
14.5 MiB/s with a 54.5 MiB/s peak. The kernel level never left normal (max 1) on any host all week, even at 98% swap, so on macOS the
rate is the signal that actually fires; the kernel level stays as a backstop for critical (4) only. **Why the level default is 2, not 1** (BRAIN-1369, workbook-pro 2026-11-26): the kernel level sat at 2 (warn) for about 3 hours and, against the old default of 1, refused every new local lane while paging was nil (swap traffic about 0.05 MiB/s against the 10 MiB/s bound, 40-48% of system memory free, swap 6.8 of 8 GB occupied). On macOS the level behaves like occupancy, which this gate excludes; real paging is caught by the swap rate (and PSI on Linux). Set `maxVmPressureLevel: 1` on a host that wants warn to close it. `openSamples` defaults to 3. **Unknown never holds the gate closed for good:** after 3 consecutive samples with no
readable signal a closed memory gate reopens and reports `sensor-unavailable` (agent log line, `status.json` `sensor`, and
`lane_agent_device_gate_sensor_unavailable{gate="memory"}`); the other gates keep holding on unknown as described above. The pull agent
stops claiming while the gate is closed (`claims: paused:memory-pressure`) and publishes the readings as
`lane_agent_memory_pressure{signal="vm_pressure_level|psi_some_avg10|swap_mib_per_second"}`. Local admission keeps its own copy of the
same gate in `<state>/memory-gate.json`, sampled under the broker lock and reused for 5 s (which is also its rate window): in
`schedulerMode: "active"` a closed gate denies a start (`memory-pressure`, waiting label "the memory gate") while another lane holds a
lease, like the load gate, so a paging host runs one lane at a time rather than none, and a local-first lane goes to a runner instead.
`lane status` adds a `memory gate: CLOSED` line while it is closed, and its `device gates:` line shows the live rate against the stored
sample. macOS `critical` still denies every start, idle or not (`memory-critical`, BRAIN-207).

**The `load` gate (PKG-440) is on by default**; `"load": false` turns it off and `"load": {}` or any subset of its keys keeps the defaults
for the rest. Pull runners stop claiming while the host is genuinely overloaded (zirkbot reached load 29.6 on 12 logical cores with 4 lanes;
workbook-pro ran an 8-slot runner at load 23 on 12 cores and merge-train's suite took 2 h against a 36-minute median). **Load average alone
misleads** (Linux counts uninterruptible I/O waiters: zirkbot showed load 16 at 56% idle, workbook-pro load 35 at 0.5% idle), so the gate
closes only when BOTH signals hold: the 5-minute load average per logical core (`os.loadavg()[1] / os.cpus().length`) exceeds
`maxLoadPerCore` (0.1-100, default 1.2) AND the host's busy fraction is at least `minBusyFraction` (0.01-1, default 0.85), measured as busy delta over total delta across every logical CPU between two whole-host snapshots about 250 ms apart, uncapped by any cgroup limit. On Linux the snapshots are the aggregate `cpu` line of `/proc/stat` with iowait and steal counted as not busy (so an I/O-bound window reads low), elsewhere `os.cpus()`. A reading that is
unavailable never violates, and like `memory` a closed load gate reopens and reports `sensor-unavailable` after 3 samples missing a signal.
`openSamples` defaults to 3. **Idle exemption:** a runner with no non-terminal execution is never blocked by the load gate, so a runner
always keeps at least one lane ("nothing should ever hold the machine"; a held agent reserves nothing in the queue, and a ticket only this
runner may take would otherwise wait forever); `memory` still blocks when idle. **One claim per tick:** while the load per core is above
80% of `maxLoadPerCore` (the load average lags by about 3.5 minutes and cannot see this tick's own claims) a claim round takes at most one
ticket. The pull agent shows `claims: paused:load`, and `lane status` shows the gate with its readings even while open
(`load ok (load5/core 0.90/≤1.2, busy 50%/≥85%)`). **WSL caveat:** on WSL (wintop, skybox) the loadavg and CPU counters describe only the VM,
not the Windows host it shares, so the gate sees VM-local overload only. It is separate from `admissionLoadGate`, the local scheduler's
absolute 1-minute load gate, which never reaches the pull agent.

```json
"deviceGates": {
  "thermal": { "maxPressureLevel": 1, "minCpuSpeedLimit": 100, "maxTempC": 90, "openSamples": 3 },
  "power":   { "requireAc": true, "minBatteryPercent": 20, "openSamples": 1 },
  "memory":  { "maxVmPressureLevel": 2, "maxPsiSomeAvg10": 10, "maxSwapMiBPerSec": 10, "openSamples": 3 },
  "load":    { "maxLoadPerCore": 1.2, "minBusyFraction": 0.85, "openSamples": 3 }
}
```

`allocationShadow` (default `false`) and `simArmWindowMs` (default `300000`,
positive integer) — BRAIN-379 shadow mode. A lane may declare `"class": "test"`
(default) or `"sim"` in `.lane-broker.json`; an undeclared lane resolved via
`undeclaredLanes.as` inherits its template's class. With `allocationShadow` on,
every locked admission evaluation appends one `lane-broker-allocation-shadow`
line to `admission-decisions.log` (B, per-class used CPU, the 0.15·B test and
0.30·B sim soft locks, arm state, what class-aware allocation WOULD select, the
actual live outcome, per-candidate verdicts), and `lane status` gains an
`allocation` line/object. It never changes a live decision, skip counter or
reservation. The record is written after the broker lock is released, and only
for the head's poll or a poll that actually starts a ticket (to keep the log
small); every queued candidate's verdict (claim, effective and clamped claim,
reservation, and the existing guards that deny it) is in the head record's
`candidates=` list. A `sim` lane's CPU claim is bounded by the host's `classes.sim.capCores`, not
by a per-lane limit (only the general 1024-core bound applies). A sim whose
smallest possible grant (its `minCpuCores` floor, else its claim) exceeds a
host's `capCores` is reported `classCap=class-cap(shadow):cap-cores` and still
starts in `shadow`; in `active` it is denied `class-cap` and, because that never
changes, stays listed as such in `lane status` rather than waiting silently.
Live enforcement (ROG-2181): the guarantee is that a `sim`-class ticket never delays
a waiting test ticket, not a literal start order. Behind a head that is not class
`sim`, a sim starts only through BRAIN-355's safe backfill, which is available on
every path (not just after a conflict-blocked head's skips are exhausted, and it
counts no skip): it must not conflict with the head or anything held, and held
weight + the head's weight + its own must fit capacity. Admission reserves the
head's CPU and memory claim while it is evaluated. A sim is never admitted by the
conflict, capacity or resource skip walks (they step over it, so a later test
ticket still backfills), and `conflictSafeBackfill: false` therefore turns every
sim pass off. A sim reservation owner never overrides a test ticket ranked ahead
of it: its reservation stays dormant until no test ranks above it. Test tickets,
and a sim behind a sim head, behave as before. The shadow snapshot above is
unchanged. `maxConcurrent` stays a ceiling only: a pool lane with a high ceiling
(e.g. 20 `fleet` tickets) is bounded by CPU and memory admission.

The sim arm stamp (`lastSimDemandAt`) lives in `sim-arm.json` in the
state root; a missing or unreadable file means unarmed.

`laneNice` (default `10`, range `0`-`19`): every lane is spawned under `nice
-n <laneNice>` so a heavy test run doesn't starve interactive work on a
shared machine. `0` disables niceing (the bare command is spawned with no
wrapper). A lane's own `nice` in `.lane-broker.json` overrides this. Niceing
changes the launch-failure contract for a missing/non-executable command:
with `nice > 0`, `nice` itself execs and reports the failure, so the lane's
recorded exit is `127` (command not found) or `126` (found but not
executable) instead of the structured spawn-error result a bare (`nice: 0`)
spawn would have produced.

**Per repo** — `.lane-broker.json`, discovered by walking up from `cwd` to the
git worktree root (repo identity is the realpath of `git rev-parse
--git-common-dir`, so every worktree of a repo shares one identity and one
set of leases):

```json
{
  "version": 1,
  "lanes": {
    "default": { "weight": 2, "cpuCores": 2, "memoryBytes": 2147483648 },
    "sim":     { "weight": 2, "localRefused": true },
    "lint":    { "weight": 1, "nice": 15 },
    "e2e":     { "weight": 2 },
    "prepush": { "weight": 2 }
  },
  "conflicts": [["sim", "*"]]
}
```

`conflicts` is a list of `[laneA, laneB]` pairs; `*` means "every other lane
in this repo". Two lanes with the *same key* (same repo + lane name) always
conflict, regardless of `conflicts` — unless that lane declares
`maxConcurrent`. With no config file, there is a single `default` lane of
weight 2.

**Which copy of `.lane-broker.json` (BRAIN-713).** `lane run` reads the config from the repo's **default branch**, through the shared
git dir, not from the submitting worktree's checkout, so a merged lane change reaches every existing worktree at once. The first of
`refs/remotes/origin/HEAD`, `origin/main`, `origin/master`, `refs/heads/main`, `refs/heads/master` that exists wins (even if it lacks
the file); within it the nearest `.lane-broker.json` from `cwd` up to the worktree root is used. When the worktree's own copy is
absent or differs, `lane run` prints one stderr line, `lane run: using .lane-broker.json from <ref> (<blob 7>), not this worktree's
copy; set LANE_BROKER_CONFIG_FROM=worktree to test an uncommitted config`. `LANE_BROKER_CONFIG_FROM=worktree` (the only accepted
value besides unset; anything else exits `64`) reads the worktree's file instead. The history row records `configFrom`
(`default-branch` with `configBlob`, or `worktree-override`); a run on the worktree's own file (no git repo, or no default-branch
config) records neither. A runner (`lane remote-exec`) is unchanged: it reads its snapshot's own file, so a class tightened on main
reaches an old worktree's remote run only once that worktree rebases. The BRAIN-552 approval ([Unapproved CPU cap](cpu-claims.md#unapproved-cpu-cap-maxunapprovedcpucores)) follows the same source: a config
read from the default branch is approved against that text, otherwise against `git show HEAD:.lane-broker.json`. The result cache keys a run on that config too
(`configBlob`, or the override), so a merged lane change never reuses a verdict reached under the old one. A `.lane-broker.json`
committed as a symlink is not followed on the default branch (its blob is the link target): commit the file itself.

A top-level `"undeclaredLanes": "allow"` (default `"refuse"`, today's
behaviour) lets an undeclared `--lane` name through instead of refusing it:
it resolves exactly like the no-config-file case (default weight, never
remote-eligible, no `conflicts` entry of its own), except that a declared
lane's `["*", "other"]` conflict still reaches it. This exists so a repo can
declare and remote-enable one specific lane (e.g. `prepush`) while its
sessions keep using ad-hoc lane names for everything else.

`"undeclaredLanes": {"as": "<declared lane>"}` (BRAIN-325) is a second allow
form: an undeclared `--lane` name still keeps its own key and name (the
same-key exclusivity rule above is unaffected — two sessions using the same
ad-hoc name still conflict with each other), but instead of the no-config-file
default it inherits `weight`, `cpuCores`, `minCpuCores`, `memoryBytes`, `nice`, `remote`,
`requires`, `remoteDeps`, `remoteSetup`, `remoteOmitEscapingSymlinks`, `remoteExclude`, `remoteArtifacts` and `remoteArtifactsOn` from the named declared lane. It does NOT
inherit that lane's own named `conflicts` entries or its `maxConcurrent`
(stays `1`) — only the `*` wildcard universe still reaches it, same as plain
`"allow"`. The named lane must be declared and must not be `localRefused`.
This is for a repo where every ad-hoc per-ticket lane (e.g. `zirk812`) should
run at the same size and remote eligibility as one canonical template lane,
without an operator hand-declaring each one. That includes `default` (a bare
`lane run`) when the file does not declare `default` itself (BRAIN-448):
before 0.25.1 the built-in `default` always counted as declared, so it ran
local at weight 2 and ignored the template.

A lane's own `maxConcurrent` (integer >= 1, e.g. `"fleet": { "weight": 1,
"maxConcurrent": 4 }`) relaxes ONLY the same-key rule above: up to that many
same-key tickets may hold a lease at once, each counted individually against
`capacity` and CPU/memory admission (a ceiling is the most that MAY run, not
a reservation — resource admission can still allow fewer). It never relaxes
a declared `conflicts` entry, which stays absolute regardless of either
lane's `maxConcurrent`. Omit it (the default, `1`) for today's exact
behaviour — a lane never declaring it is unconditionally exclusive against
itself, exactly as before this field existed. This is the shape a worker
pool needs (N sim runs at once), not a test lane (which wants exactly one).

A lane's `aging` (boolean, default `true`, ROG-2181) set to `false` stops its
tickets accruing priority age: score and effective rank use the tier alone, so an
old low ticket on that lane can never tie a fresh medium or high one (without it,
aging lets a low ticket tie a fresh high after 3 x `priorityAgeMaxMs`, and the older
ticket wins the tie). An undeclared lane resolved via `undeclaredLanes.as`
inherits its template's `aging`. Use it for a long-running `class: "sim"` lane
that must always queue behind test lanes. Lanes that omit it age exactly as before.

A lane with `localRefused: true` (the `sim` lane by default, matching the
rouge fleet split) is refused on `lane run` unless `--allow-local-sim` is
passed — print a refusal message and exit `69` instead. The message points at
`ROUGE_FLEET_SUBMIT_DSN` (never its value) only for a `class: "sim"` lane.

`localWindow` (global config, default `null`; BRAIN-629) lets named `localRefused`
lanes run on this machine during a window, e.g. the Mac taking nightly
release-candidate e2e. A dispatch-only host (`localExecution: "refused"`, BRAIN-634)
ignores it: nothing runs locally there, window or not.

```json
"localWindow": {
  "schedule": { "timezone": "America/Los_Angeles", "available": [{ "days": ["mon", "tue", "wed", "thu", "fri", "sat", "sun"], "from": "01:00", "to": "06:00" }] },
  "lanes": ["train", "e2e"]
}
```

`schedule` has the same shape as a runner's `schedule`; `lanes` is a non-empty
list of lane names. While the window is open, a listed lane is no longer refused
locally and is placed like any remote-eligible lane that is not `localRefused`
(runner or this machine, whichever placement picks; the window does not force
local). It is evaluated at every placement attempt, so a ticket queued before the
window opens can run here once it opens, and none starts here after it closes. An
unlisted lane (rouge's `sim`) stays refused, and so does a listed lane outside the
window. The placement log line reads `running locally (localWindow 01:00-06:00)`.
`--allow-local-sim` still overrides per run.

A lane's own `nice` (integer `0`-`19`) overrides the global `laneNice` for
that lane only; omit it to use the global default.

`priorityNice` (default `{ "high": 5 }`; keys `high`/`medium`/`low`, values
`0`-`19`, anything else refused by name; `{}` gives every tier `laneNice`):
the nice a lane runs at, by the tier it was ADMITTED at (after the per-repo
high cap). Precedence: the lane's own `nice` > `priorityNice[tier]` >
`laneNice`. The nice a lease actually ran at is recorded as `nice` on the
lease and its history row. A remote-exec ticket resolves it on the runner,
from the runner's own `priorityNice` and the tier in the submitter's header.

A supervisor that is still waiting to start (queued behind capacity or a
closed load gate) re-reads the global config on every poll, so an edit to
`config.json` — e.g. raising `loadOpen` to reopen a stuck gate — takes effect
within one `sampleMs`, not only for supervisors started afterward. A missing
or invalid config file during a reload is ignored and the last known-good
config keeps being used; it never crashes or wedges a running supervisor.
