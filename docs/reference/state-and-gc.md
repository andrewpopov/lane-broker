---
kind: reference
summary: The node runtime flags, the state directory and what lane gc collects
---
# State, node flags and garbage collection

## Node runtime flags

Every lane-broker node process (the CLI, the supervisor, spawned `lane` helpers) runs with
`--no-maglev --no-concurrent-sparkplug`. Node 24 can deadlock in `process.exit()` while a concurrent
Maglev or Sparkplug compile job is in flight, which left finished supervisors hung forever
([nodejs/node#64274](https://github.com/nodejs/node/issues/64274); fix in
[#66171](https://github.com/nodejs/node/pull/66171), not yet released). Self-spawned processes get the
flags in argv; `bin/lane.js` and `bin/lane-store.js` set them at startup with `v8.setFlagsFromString`
(`src/node-exit-safe.js`), so only node's own bootstrap code is not covered. A `--maglev`/`--no-maglev` (or
sparkplug equivalent) in `execArgv` or `NODE_OPTIONS` is respected.

A supervisor also starts with `--max-semi-space-size=1` (`src/supervisor-node-flags.js`), because one waits in memory for as long as
its lane is queued. A `--max-semi-space-size` in `NODE_OPTIONS` replaces it.

## State

`$LANE_BROKER_STATE` (default `~/.cache/lane-broker`): `leases/`, `queue/`,
`priority-hwm.json` (the priority clock's high-water mark), `remote-drain.json` (present only while `lane drain` is in effect; survives reboots, removed by `lane undrain`), `migrating` (present only while `lane migrate-scheduler` runs), `draining` (present only while `lane migrate-scheduler --when-idle` waits for the broker to go idle), `queue-quarantine/` (see [Migrating to the priority scheduler](priority.md#migrating-to-the-priority-scheduler)), `sched-v2.json` and `fairness-v2.json` (the priority scheduler fence and its per-ticket fairness records), `logs/` (per-run, capped at 50MB with a truncation notice), `results/` (both pruned, see Garbage collection),
`history.jsonl` (one line per completed run, plus one `dequeuedDeadSupervisor: true`
row `{id, key, error, supervisorPid, endedAt, executor}` (`error: "supervisor died while queued"`, so a history reader counts it as an error, not a failed run) when a queued ticket whose
supervisor died is dropped from the queue; it is written only once the queue
record is actually removed), and `PAUSE` (present while paused; see below). All writes are atomic (temp file + rename) and never follow
symlinks.

### The pause file

`PAUSE` is one line, and only `src/pause-file.js` reads or writes its form (PKG-756):

- `lane pause` writes `<reason> [until <ISO time>]` followed by one NUL byte, such as `upgrade [until 2026-12-29T01:00:00.000Z]` and a NUL. The NUL marks a timed pause: no command line can hold one, so no older `lane pause` could have written it. Once the time passes, the pause stops no test; the file stays until the next `lane pause` replaces it or `lane resume` removes it.
- Any other text is a pause with no end, until `lane resume`: a file from an older `lane pause` (even one that ends in `[until <time>]`), the pause of `lane migrate-scheduler --when-idle`, a file written by hand, and a timed file whose time is not exactly as `toISOString()` writes it.
- A file that cannot be read (a folder, a permission error) is a pause with no end, with the reason `unreadable pause file (<code>)`.

An older lane-broker pauses while the file exists and shows the whole line as the reason, so for it a timed pause lasts until `lane resume`, even after its end.

## Garbage collection

What a run leaves behind is collected; what a live one owns never is. Everything here is also available on demand as
`lane gc [--dry-run] [--max <n>] [--root <remoteRoot>]` (every sweep, unbounded unless `--max`, one JSON summary line;
`--dry-run` reports and removes nothing).

- **The agent's hourly sweep** (PKG-547). A pull agent runs `lane gc --root <its remoteRoot>` in a child process 60 s after
  it starts, then one hour after each sweep ended, with its own `LANE_BROKER_HOME` and `LANE_BROKER_STATE`. It sweeps
  while the agent drains, is outside its schedule or needs an upgrade. No claim, heartbeat or ping waits for it; two never
  overlap; a sweep is killed after 30 minutes. A failed sweep is one `sweep: <end of its stderr>` line in the agent's log,
  and the next one still comes. Stopping the agent sends the running sweep SIGTERM, which terminates its active
  removal process group. A later sweep retries the remaining trash. There is no flag, config key or timer unit for it.
- **`lane gc` works in batches** (without `--max`; `--max` is as before). It reads the ticket folder names once and sweeps
  them `remoteGcMaxExaminedPerRun` at a time, one broker lock hold per batch and 100 ms between, so every folder of that
  list is looked at exactly once and a claim's short lock wait is never held out for the whole sweep. A folder added
  meanwhile waits for the next sweep, and these batches neither read nor move `gc-cursor`. The lease tmp sweep takes the
  lock the same way, one batch at a time. Each batch waits for its removal (`chmod -R u+rwX`, then `rm -rf`, so read-only
  trees go too, at most 100 paths per `sh`) before the next. The counts are summed and printed with the logs and tmp
  sweeps as the same single JSON object, after all three. A failed removal exits 1 with no JSON summary and
  leaves `gc-last-run` at its previous value.
- **The package store** (PKG-816). After the tmp sweep, `lane gc` trims `<remoteRoot>/deps-cache` to its bound (the smallest
  of `remoteDepsCacheMaxBytes`, 20% of its disk and what leaves 5 GiB free; [dependencies](runner-dependencies.md)), drops the
  half-finished sets of dead processes, and deletes its `.trash-*`, earlier runs' included, so a machine that runs no tests
  still frees its disk. It decides under the broker lock and deletes after it, with the same removal as the other sweeps.
  The summary's `depsCache` is `{ "evicted": <n> }`; an absent root or store is `{ "evicted": 0 }` and is not created.
  With `--dry-run` or `--max` the store is not touched and `depsCache` is `{ "skipped": true }`: a trim can neither pretend
  nor stop half way. A store that is a link or lies outside the root, one that cannot be read, an entry that cannot be moved
  aside or a removal stopped by SIGTERM ends `lane gc` with 1, no summary and `gc-last-run` unchanged; what was moved aside
  keeps its `.trash-` name, and the next sweep deletes it.

- **Runner ticket GC** (global config `remoteTicketRetentionMs`, default 7 days; `remoteGcMaxTicketsPerRun`, default 10).
  Runs at the start of every `lane remote-exec` and from `lane gc`. A ticket's `work/` and tmp dir (recorded in its
  `tmp-dir` file) are removed once it has a terminal `result.json`, or once its `publisher.json` names a kernel boot id
  other than the current one (PKG-759: the test was killed by a restart and never wrote a result; a record without a boot
  id, from an older runner, waits for the retention); the ticket directory and its records stay. The pull agent's recovery of a
  run that was enqueued in an earlier boot writes no cancel marker (none would ever be cleared); a cancel the queue had
  asked for still writes one and holds the ticket. A tmp dir whose owner marker cannot be verified keeps its `tmp-dir`
  record when only `work/` is removed, so a later sweep retries. The whole ticket directory is removed once it is older
  than the retention. Either way only if all of these hold, checked under the broker lock: its `publisher.json` pid is
  dead, its broker ticket (`remote-id`) has no lease and no queue entry, no cancel/withdraw/expiry marker is pending for
  it, and its id has no tombstone. An outstanding record in the agent’s `executions/` also holds the ticket until
  settlement finishes. If the directory cannot be read, expired tickets stay. A marker stops holding a ticket once it is past the retention and finished: `result.json`
  published, or (PKG-547) its `publisher.json` names an earlier kernel boot, so no process of it is left (PKG-424: a
  supervisor that died never clears its markers); GC then removes the ticket's markers with the directory. A marker on a
  past-retention ticket with neither still holds it and is counted as `skippedMarker` (`skippedLive` counts publisher,
  lease, queue, agent and within-retention marker holds). So, on purpose: a run whose publisher died in this boot with no result
  and no marker goes at the retention; with a marker, at the retention after the next restart; a marked run of an earlier
  boot still inside the retention stays until it; an `lb-*` dir without a provable owner is never removed by this sweep.
  The recorded tmp dir is renamed to `lb-dead-*` before anything else of the ticket changes. If that rename fails, or the
  ticket is past the retention and its tmp dir cannot be verified because of a lookup error, the ticket stays whole
  (directory, `tmp-dir` record and markers), counted only as `tmpSkipped`, and a later sweep takes it. A sweep killed
  after the rename leaves an `lb-dead-*` dir, which the lease tmp sweep removes. A directory is first renamed into `<remoteRoot>/gc-trash` inside the lock and deleted
  afterwards (detached from `remote-exec`, so the submitter's ssh session never waits on it). `tickets/` and `gc-trash/` must
  be real directories inside the runner root (a symlink is refused, and only real directories inside `gc-trash` are ever
  deleted). At most `remoteGcMaxTicketsPerRun` directories are acted on and `remoteGcMaxExaminedPerRun` (default 50) even
  looked at per `remote-exec`, resuming from a persisted cursor (`gc-cursor`) so all are eventually visited.
- **Tombstones are never pruned.** A tombstone (BRAIN-436) is the only thing refusing an exec for an id that was cancelled
  before it arrived, and nothing bounds how late that exec can be (a suspended process or long-lived ssh session is not
  covered by `ConnectTimeout`). Expiring one would let it recreate and run a cancelled ticket. They are tiny files. GC also
  never touches a tombstoned id's ticket directory.
- **Logs and results** (`logRetentionMs`, default 14 days; `logGcMaxFilesPerRun`, default 5000). Only broker-generated names
  are pruned: `logs/<uuid>.log` and `results/<uuid>.json` older than the retention, whose uuid has no lease, queue entry or
  attempt record. A custom `lane run --log <path>` file is never touched, so no alias or new-user race exists. `logs/` and
  `results/` must be real directories inside the state root; otherwise that sweep is skipped with one
  `lane-broker-gc warning` line in the admission log. Runs from `lane gc` and, at most once a day (marker `gc-last-run`), at a
  supervisor's start, never on the admission path. A sweep that stops at its bound leaves the marker unclaimed so the next
  supervisor continues.
- **Tmp dirs.** `remote-exec` writes `.lane-broker-owner` (the ticket id) inside each ticket's tmp dir. GC deletes a recorded
  tmp dir only if it is a real `lb-*` directory directly under the tmp base (`LANE_BROKER_TMP_BASE`, default `/var/tmp`) carrying a marker naming that ticket; a legacy
  dir without a marker, or with another ticket's, is left and reported as `tmpSkipped`.
- **Lease tmp dirs** (BRAIN-937). A local run's supervisor retires its own `lb-*` dir at lease end; one left by a supervisor that
  was killed outright (SIGKILL, power loss) is collected by a sweep of the tmp base, run from `lane gc` and the daily GC, at most
  `logGcMaxFilesPerRun` per run, reported as `tmp` in the JSON line. The marker inside is JSON (`kind`, `root`, `id`, `pid`,
  `start`); a runner's plain-id marker is never judged here. A dir is removed only if it is a real `lb-*` directory directly under
  the base (never a symlink), its marker names this broker's state root, its id has no lease (an ORPHANED one counts), queue entry
  or attempt record (read strictly: an unreadable record aborts the sweep), its supervisor is dead (a failed probe counts as alive)
  and the marker is over an hour old. A dir whose marker the sweep may not look at (another user's, `EACCES`) is skipped
  and the sweep goes on to the dirs after it (PKG-759). The `tmpDir` on a lease is display only and never trusted. Removal is a rename to
  `lb-dead-*` inside the lock. Before the rename the broker writes a retirement marker naming its state root.
  The lease tmp sweep removes retired dirs over an hour old only if the marker matches and the directory belongs
  to the current user. It counts other retired candidates in `tmpSkippedLive`. `lane gc` waits for removal outside
  the lock. Supervisor cleanup stays detached. The supervisor retires its own dir even if the command deleted
  the lease marker. A lease marker naming another root or id prevents retirement.
- **Threat model.** Accidental configuration (a symlinked directory, a stale recorded path, a custom log path) and ordinary
  concurrency between broker processes. A same-uid adversary swapping directories for symlinks during a sweep is out of scope:
  they can already delete anything that uid owns.
- **Off the dispatch path.** `remote-exec` schedules ticket GC after it has read its header and created its ticket (a later
  event-loop turn), so dispatch latency never includes it; failures go to the broker log.
- **`admission-decisions.log`.** Each line starts with an ISO-8601 UTC timestamp. A `lane-broker-admission` line is written
  only when a candidate's (current decision:reason, new decision:reason) differs from the last one written for it (kept in
  `admission-last.json`; an admitted candidate is forgotten). The log rotates to `admission-decisions.log.1` at 10 MiB,
  replacing the previous `.1`. Readers that match a line by content (`candidate=...`) are unaffected by the prefix; one
  an unchanged decision is written again every 60 seconds (`ADMISSION_LOG_REFRESH_MS`, 60 s; polls are every 5 s, so dedup still
  cuts ~12x), so a waiting candidate's line in the tail is never more than 60 s stale.
