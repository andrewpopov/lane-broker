---
kind: guide
summary: Testing hooks, verifying an install and running this repo's own tests
---
# Testing lane-broker

## Testing hooks

- `LANE_BROKER_HOME` / `LANE_BROKER_STATE` — relocate config/state (used by
  the test suite to isolate runs).
- `LANE_BROKER_LOADAVG_FILE` — if set, `lane` reads the 1-minute load from the
  first line of this file instead of `os.loadavg()`, for deterministic gate
  tests.
- `LANE_BROKER_CPU_BUSY_FILE` — `hostBusy,cores[,preemptibleBusy[,capCores]]` (`capCores` defaults to `cores`) replaces every host CPU reading (PKG-498): admission's
  sample, the `cpuSample` sidecar it persists (which the supervisor's `localBlocked` and the runner probe's stored headroom
  read), and the probe's read-only measure. The read-only measure ignores `preemptibleBusy`. Unset, nothing changes.
- `LANE_BROKER_TEST_HOST_CORES` — the CPU core count `detectResourceCapacity()` reports instead of
  `os.availableParallelism()` and the cgroup's `cpu.max`/`cpuset` (BRAIN-860); a caller's explicit
  `parallelism` (a sampler's fixture CPU list) still wins. `npm test` sets it to
  the machine's core count, so the suite behaves the same inside a 1-core runner lane as on a bare host.
- `LANE_BROKER_TEST_HOST_MEMORY` — `<totalBytes>,<availableBytes>`: the memory `detectResourceCapacity()`
  reports instead of `os`, `vm_stat` and the cgroup's `memory.max` (PKG-471; source tag `test-memory`); a
  malformed value is ignored. `npm test` sets it to 64 GiB total / 48 GiB available, so admission
  tests do not depend on how much memory the runner has free.
- `LANE_BROKER_TEST_STORE_DISK` — `<freeBytes>,<totalBytes>`: the disk the package store reads (`readDisk`, PKG-816) instead
  of `statfs` on its volume. Both must be whole numbers of 0 or more, the total above 0 and the free part not larger than it;
  anything else reads as an unknown disk, which leaves `remoteDepsCacheMaxBytes` as the bound.
- `LANE_BROKER_TEST_MEMORY_PRESSURE` — `vmPressureLevel,psiSomeAvg10,swapBytes` (a blank field is unknown; `swapBytes` is the since-boot counter) replaces
  the memory gate's reading (PKG-404). `npm test` sets it to `,,`, so a busy test host's real paging never closes the gate mid-suite.
- `LANE_BROKER_BOOT_ID` — override the boot timestamp to simulate a clock correction.
- `LANE_BROKER_KERNEL_BOOT_ID` — override the kernel identity. Change both overrides for a simulated reboot.
- `LANE_BROKER_BOOT_TIME_MS` — override the host boot time (epoch ms; non-numeric means unknown). BRAIN-1013: a lock whose
  `owner.json` is empty or unparsable and was last written before this boot (a power cut; the file is now fsynced at acquire, but older
  locks are not) is reclaimed through the same tombstone CAS as a dead owner, keyed on that file's inode and mtime. Unknown boot time
  or a newer file keeps the old wait-and-time-out. `.lock-stage-*` leftovers of a dead pid, or from before boot, are removed on acquire.
- `LANE_BROKER_TEST_ROUNDS` — override the dead-owner-lock contention sweep's
  round count (default 4; the original suite ran 10) for a fuller sweep, e.g.
  `LANE_BROKER_TEST_ROUNDS=10 npm test`.
- `LANE_BROKER_TEST_LOCK_TIMEOUT_MS` — overrides `withLock`'s default 15s
  acquire deadline, so a test can force a lock-acquire timeout (BRAIN-345: a
  queued supervisor must treat one as contention and keep polling). Since BRAIN-730 the supervisor sets a process-wide lock
  contention policy (`setLockContentionPolicy` in `state.js`): every default-deadline acquisition that times out against a live
  holder logs `lane: lock-timeout: … still waiting, retrying`, backs off (jittered, up to 2 s) and tries again with a fresh
  deadline, so a supervisor never dies of contention. Only acquisition is retried, never the callback; an explicit `timeoutMs`
  still throws; an owner.json that stays unreadable for three consecutive deadlines still throws; a holder in the same process is never waited
  out (it may be an awaited nested acquisition), so that still throws at the deadline.
- `LANE_BROKER_TEST_SUPERVISOR_ERROR_AT` — a supervisor phase name (`remote`, `queued`, `running`, `finalize`);
  entering that phase throws a `TypeError`, to exercise the crash recorder (BRAIN-730).
- `LANE_BROKER_TEST_TRANSFER_MAX_BYTES` — lowers `lane remote-exec`'s decompressed and compressed transfer caps (BRAIN-642), so a gzip-bomb
  test never needs 2 GiB.
- `LANE_BROKER_TEST_PAUSE_AFTER_TICKET_ID` — if set, `lane remote-exec` pauses
  right after writing its ticket's `remote-id` file AND checking its own
  ticket-local `cancelled` marker (finding it not yet set), until the named
  file appears -- so a test can deterministically land `lane remote-cancel`
  inside the window that check cannot see: after `remote-id` is recorded but
  before the supervisor (not yet spawned) has enqueued or leased that same id
  with the local broker.
- `LANE_BROKER_TEST_WAIT_READY_FILE` — `lane wait` writes its pid to this file once its SIGINT and SIGTERM handlers are
  installed, so a test signals it only after it can forward the cancel (a fixed sleep raced Node's startup on a loaded runner).
- `LANE_BROKER_TEST_PAUSE_BEFORE_WAIT_ORPHAN` — if set, `lane wait` pauses,
  right after finding no result yet and an attempt record whose supervisor
  is dead, until the named file appears -- so a test can deterministically
  land a supervisor's publish-then-exit (result written, attempt removed)
  inside the exact gap between wait's own unlocked reads of result.json and
  the attempt's liveness, the race BRAIN-319 fixed (a completed run
  observed mid-publish must never be reported as ORPHANED-REMOTE).
- `LANE_BROKER_TEST_RECONCILE_INTERVAL_MS` — overrides the 30 s minimum gap between
  `lane wait`'s re-asks of a runner that still reports an ORPHANED-REMOTE ticket's
  job running (BRAIN-515), so a test can watch the re-ask without waiting 30 s.
- `LANE_BROKER_TEST_RESULT_POLL_MS` — overrides the 5 s first backoff between result fetches
  while a remote dispatch waits on a runner (`remote-client.js`); the doubling cap scales with it
  (6x, production 30 s), so a test can walk the whole backoff without waiting out 5 s, 10 s, ....
- `LANE_BROKER_TEST_CANCEL_GRACE_MS` — overrides the 10 s TERM-to-KILL grace shared by `lane cancel`
  (`cancel.js`), the supervisor's reap of its child group and descendants (`supervisor.js`), and the
  orphan reap's grace (`lease.js`), so a test of a TERM-ignoring or stopped process need not wait 10 s.
- `LANE_BROKER_TEST_NO_STATUS_RECONCILE=1` — `lane status` does not spawn the detached `lane
  reconcile` sweep it otherwise starts whenever it lists an ORPHANED-REMOTE row (BRAIN-515), so a
  status test does not fork sweeps.
- `LANE_BROKER_TEST_PAUSE_IN_RECONCILE_CLAIM=<dir>` — a `lane reconcile` sweep parks inside its
  claim, right after reading `reconcile-last-run` (under the broker lock), writing `<dir>/ready-<pid>`
  and waiting for `<dir>/go`, so a test can hold several concurrent sweeps at the claim and prove
  exactly one runs.
- `LANE_BROKER_TEST_HOLD_AT=queue-timeout` (with `LANE_BROKER_TEST_HOLD_READY` and `LANE_BROKER_TEST_HOLD_GO`) — a
  queued supervisor holds right after `tryStart` returns `reason: 'queue-timeout'`, before its own recheck of the
  durable cancel marker, so a test can land a `lane cancel` write inside the window between an expiry being recorded
  and the expiry being finalized (BRAIN-320 review fix B: a cancel that lands in that window must still win over the
  expiry). The READY file says the supervisor is there; a fixed sleep raced a loaded runner.
- `LANE_BROKER_TEST_HOLD_AT=pull-before-enqueue` (with `LANE_BROKER_TEST_HOLD_READY` and `LANE_BROKER_TEST_HOLD_GO`) — a pull step
  holds after the snapshot is prepared and before it sends (or replays) the enqueue, so a test can read the attempt the queue has not
  received yet, for example that `leaveRequested` is already on it (PKG-708).
- `LANE_BROKER_TEST_HOLD_AT=remote-exec-before-result` (with `LANE_BROKER_TEST_HOLD_READY` and `LANE_BROKER_TEST_HOLD_GO`) — `lane remote-exec`
  holds after its command has ended, before it reads the broker's result and any shutdown evidence (BRAIN-1035).
- `LANE_BROKER_TEST_PROC_DIR` — `ops/windows-shutdown-drain/lane-shutdown-drain.sh` looks for `lane agent` processes here instead of `/proc`, so a
  test never drains the runner it runs on.
- `LANE_BROKER_TEST_STDOUT_FILL_BYTES` — `lane drain --shutdown` writes that many bytes to stdout before its flush, so a test can
  block the pipe and prove the flush stays inside `--wait-ms`.
- `LANE_BROKER_TEST_HOLD_AT=local-finalize` (with `LANE_BROKER_TEST_HOLD_READY` and
  `LANE_BROKER_TEST_HOLD_GO`) — a local supervisor pauses after its child has ended and its
  output is drained, before writing the result, so a test can land a `lane cancel` in that
  window (BRAIN-364: it must not change the child's own outcome). `local-admitted` pauses after admission,
  before the spawn, to land a cancel there instead. `spawned` pauses right after the lease write that names the
  command's group, before the tree scan writes the lease again, so a test reads exactly that write (PKG-500).

## Verify locally

```bash
npm install
npm test
npm run lint
```

Run `npm run hooks` once after cloning to enable the pre-push gate.

The pre-push gate is lint only and takes no lane, so a push never queues. Tests run
on the PR: the train checks every open PR (`scripts/train-gate.sh`, see "What a pull
request and main run"), and `train pr add <pr>` merges it once that commit is
green; `train pr wait <pr>` reports the result. `npm run verify` is the full suite.

`npm run lint` is `node --check` — a syntax parser, not a full linter. It
catches parse errors only (no unused vars, no shadowing, no undefined
globals); the pre-push hook's real coverage is `npm test`.

Before committing, run `npm run verify`: lint, then the suite through `lane run`
when the broker is on PATH (falling back to a direct `npm test` otherwise). The
pre-push hook runs only `npm run verify:fast`, which is lint. A test can pass
standalone and still fail only under `lane run`, so `verify` goes through the
broker where the hook does not run the suite at all.

### Running the tests

`npm test` (`scripts/test-run.sh`) runs the files several at a time: one per core of the lane's CPU grant
(`LANE_BROKER_CPU_CORES`), at most 4, or `LANE_BROKER_TEST_CONCURRENCY`. The suite waits far more than
it computes, because its tests drive real processes (detached supervisors, process groups, signals, a
fake ssh transport) and wait on them: one serial run used 1,793 CPU-seconds in 2,428 s of wall time.
Four at a time ran the whole suite in 603 s on one machine where one at a time took about 1,800 s, but
on a busy 2-core PR runner four files took a shard from 389 s to 767 s and broke tests on timing, so the
default is one file per granted core. The
suite once starved itself when run in parallel; the timing races behind that (fixed sleeps standing in
for "the other process got there") have been replaced by ordering signals and release files. The
tmp-leak guard runs alone, after every other file has finished, because it checks what they left behind.
`scripts/test-run.sh` gives all files and the guard one list of temp dirs (`LANE_BROKER_TMP_MANIFEST`).
The 8×200 mutex hammer is in `tests/heavy/`.

Every test file runs under `node --test --test-timeout` (`scripts/test-run.sh`, 600 s, `LANE_BROKER_TEST_TIMEOUT_MS` to
override): a test or suite with no `timeout` of its own that is still running then fails by name, so a hang is one red
test and not a silent file until the train's 20-minute watchdog. 600 s is over three times the slowest suite without its
own timeout (186 s on the throttled zirkbot runner); a suite that needs longer sets its own `timeout`, as the scenario and
pull-dispatch suites do. `npm run test:heavy` does not go through `test-run.sh` and keeps its own per-suite timeouts.
Waits in tests are bounded by events (an idle agent, a sample taken) or by bounds far from the budget under test, never
by a sleep that assumes the host got somewhere: PR CI shards run on runners 3x slower than a dev machine.
Waits in a break-it test (a canary) keep their full limit, so a slow setup never counts as the expected failure. Only the
one wait where every canary of its scenario stops takes `proofMs(load, ms)` (`tests/helpers/mutant-module.js`): `ms` for
the real tree, at most 5 s times the machine's scale for a mutated one (PKG-778).
A wait where only some canaries of the scenario stop is a named stop: `proofMs(load, ms, '<text>')`, and the canary entry ends
with `{ stopsAt: '<text>' }`, so the wait is short for that canary alone and the others still get past it at the full limit
(PKG-777). That canary must fail with the wait's own message, and is red when it fails at another wait or the text names no wait.

The scale, perf and soak tests live in `tests/heavy/` and run with `npm run test:heavy`, not
`npm test`: claim latency at 60,000 queued jobs, the Postgres lock-order soak and the 8×200 mutex
hammer. They measure the host as much as the code, so PR CI leaves them out, and the merge train's
master verify runs them.

### What a pull request and main run

A pull request check asks merge-train's selector (`train-affected`, settings in `scripts/affected.json`) which tests the
change can affect. It gets the changed tests, the tests closest to the changed files and two guards
(`test-requirements-guard`, `zz-tmp-leak-guard`), up to about 100 seconds of tests. Part 1 runs them. The other 7 parts
have nothing to do and pass.

A line `affected: left to main: <file> (<seconds> s)` in the log names a test the time limit left out. The pull request
did not run it. Main will.

The selector answers `FULL <reason>` when it cannot bound the change, such as a lock file, a script or a shared test
helper. Then every part runs its share of the suite, as it also does with no change list. A selector that fails, or a list
without both guards, is an infra failure: the part ends with 1 and prints no `gate FAILED` line.
Any change under `sql/` or `bosun/` also answers `FULL`: code and tests build those paths from pieces
(`path.join(root, 'bosun', 'lane.yaml')`), which the selector does not follow. `aliases` maps a module named without its
folder (`realSrc('lease.js')`) to its file; a test fails when a name is missing there.

Main runs everything: each of 8 parts (`.train.json` `shards: 8`) runs its share of the suite, then its share of
`tests/heavy` one file at a time (`scripts/train-gate.sh heavy`). `.train.json` sets no `verifyMinIntervalSec`, so main
is checked at most once in four hours, on its newest commit. A failure can show there some hours after the merge. Fix it
forward. A red there opens the train's master-red incident, as any master verify does.

PR CI, the train's batches included, has 8 lanes (`.train.json` `prCi.shards: 8`) for the checks that run everything, sized for 7 to 8 minutes each on SkyBox (PKG-707). Run whole, the suite is about 100 minutes of serial test time, too long to ride on one lane (PKG-405). The suite waits far more than it computes (one full run used 1,793 CPU-seconds in 2,428 s of wall time), so each `pr` lane claims a fixed 2 cores (`minCpuCores` 2 and `rightSize: false`, PKG-472: an equal floor is dropped from the request, so history right-sizing would otherwise still shrink it to 1; a 1-core grant ran each shard's files serially, which stretched the wall-clock-sensitive tests past their windows). When the merge train sets `TRAIN_SHARD=i/N`, `scripts/train-gate.sh`
runs `scripts/test-shard.sh`, which lints and runs only the files `scripts/test-files.js` deals to shard `i`
(or, on a pull request with a selection, the selected files).
A shard re-runs its failed files once when there are at most 3 of them (`LANE_BROKER_RETRY_FAILED=1` in `scripts/test-run.sh`,
the same once-only retry a release candidate gets), and passes if they go green, printing `test-run: FLAKY` with the
files. PR CI has no flake retry of its own, so before this one timing flake in about 1,300 tests failed the whole check.
A requested file counts as failed unless the run reported it green, so a file that crashed while loading, left early or
exited red after its tests passed is retried by its own name, and a helper never is. A red leak guard is not retried. After a green retry the guard runs once
more, and the run fails if it is red. `npm test` never retries.
PR CI is batched (`prCi.batch: true`, `batchMaxSize: 4`, PKG-501): the train squashes up to 4 enrolled PRs onto the
current main tip, tests that tree, and pushes exactly what it tested. A verdict on a PR's own stale base never lands:
#339 went green on a base without the `@requires pg` gate and broke two canaries on main that nothing re-ran, because
the master tier runs only `tests/heavy`. No PR bumps the version: it adds a release-note fragment under `changes/` (see `changes/README.md`), and the train cuts the version, the CHANGELOG section and the `v<version>` tag when it lands the batch (`.train.json` `release`, merge-train 0.57.0, PKG-502). A PR
that edits a `gatePaths` file (`scripts/train-gate.sh`, `.lane-broker.json`) is not landable by the train and lands on
the operator path; every other PR runs under main's copy of them.
Given the train's re-run hint (`TRAIN_RERUN_FAILED=1`, `TRAIN_FAILED_FILES`) whose every line is an existing
top-level `tests/*.test.js`, it lints and runs only those files instead; any other list runs as without it (PKG-298).
A run of named files prints `train-ran-files: <path> ...`, green or red, which the train needs to trust a recheck. A run green only on its retry prints none (PKG-679).
It names only a file whose every test ran, with at least one test and no skipped, todo or cancelled test (`scripts/ran-files-reporter.js`). A file that exits early or fails as a whole is not named, and `NODE_OPTIONS` with a test filter names nothing. `zz-tmp-leak-guard` is never named, and a skip reported from a helper names nothing.
Files go longest first to the shard with the least time so far, weighted by `tests/durations.json` (seconds
per file, measured on a runner); a file missing from it counts as the median. Each shard runs its files through
`scripts/test-run.sh` as `npm test` does: several at a time, then `zz-tmp-leak-guard` alone.

A test file that needs a capability declares it in a leading `// @requires pg` comment (`requirementsOf` in `scripts/test-files.js` is the only reader; `tests/test-requirements-guard.test.js` holds the tag to the file's use: tagged if and only if the file reaches `tests/lane-db-harness.js` or `tests/helpers/pg-bin.js` through its imports, or starts `initdb`/`pg_ctl` itself, PKG-494; it also fails a requirement name with no probe). Names today: `pg`, and `openssl` (`tests/runner-admin.test.js` needs both). The `train` and `pr` lanes carry `requiresTags: ["pg"]` in `.lane-broker.json`. Pull dispatch sends such a ticket only to a runner whose queue principal carries the `pg` tag (`lane_dispatch.principals.tags`, matched by `ld_placeable`/`eligible()`); `runnerTags` in the runner's config is only the readiness probe of push dispatch. Routing applies when the submitter dispatches remotely: merge-train's controller is dispatch-only, so train runs always route, but a developer's local `lane run --lane pr` runs on the developer's machine and still skips the Postgres tests when it has none, since only `scripts/train-gate.sh` exports `LANE_TEST_REQUIRE_PG=1`. That script exports it on every tier, so a missing Postgres fails the test instead of skipping it, and first runs `scripts/check-requirements.js` on the shard's files: when one needs `pg` and `tests/helpers/pg-bin.js` finds no binaries it prints `train-gate.sh: INFRA missing requirement pg on <host>` and exits 78, with no `gate FAILED` line, which the train reads as infra, not red. Any other preflight exit (a crash, an unknown requirement name) prints `gate FAILED` and is red. `findBin` looks for `initdb`, `pg_ctl`, `postgres` and `psql` together in the Homebrew kegs (`/opt/homebrew/opt/postgresql@{17,16}/bin`, then `/usr/local/opt/...`), `/usr/lib/postgresql/{18,17,16}/bin`, then `/opt/homebrew/bin` and `/usr/local/bin`; `LANE_TEST_PG_BIN` pins one directory and nothing else is tried.
