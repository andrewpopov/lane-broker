---
kind: reference
summary: Returning files from a remote run, the queue timeout and what happens when the ssh session drops
---
# Remote run lifecycle

### Returning files from a remote run

A gate that leaves a stamp for a later check (a lane stamp, a report) writes it on the runner, not in your worktree. List
those files and a remote run brings them back:

```json
"lanes": {
  "default": {
    "remote": true,
    "remoteArtifacts": ["artifacts/test-lane/default-latest.json", "reports/*.json"],
    "remoteArtifactsOn": "success"
  }
}
```

- `remoteArtifacts`: paths relative to the repo root, or simple globs (`*` within one path segment, `**` as a whole
  segment for any depth). At most 50, canonical, no `..`, no absolute paths, and each under a glob-free directory
  (`reports/*.json` is fine; `*.json`, `**/*.json` and a root-level file are config errors).
- `remoteArtifactsOn`: `success` (default, only when the command exits 0) or `always` (also when it fails; never for a
  cancelled, refused or unfinished run).
- Remote only. A local run, including a fallback, ignores both: the files are already in the worktree.

The runner, and the branch code it runs, are less trusted than the submitter, so the submitter is strict.

How it travels: after the command, and before the work dir is deleted, the runner copies the matches next to the
ticket's `result.json` (sha256 per file; nothing is created for zero files). The result carries only a summary. The
submitter then runs `lane remote-artifacts <ticketId>` over ssh (a framed stream, the same framing and reader as the
snapshot, protocol 1 exactly), checks every path, cap and sha256, and writes each file atomically at the same relative
path in your worktree, creating parent directories. On every exit path, success or not, it asks the runner to delete its
copies (`lane remote-artifacts-release`), and every `remote-exec` and `remote-probe` on a runner drops any older than
24 hours. What a runner prints to the submitter's ssh calls is captured only up to its last 64 KiB (1 MiB for the other
calls). The log gets `lane: remote artifacts: N file(s) returned: <names>`, and the history row records `remoteArtifacts`.

What it refuses, as a warning and never a change to the exit code or to the published result:

- Runner side: a protected path (below), a symlink, a directory or other special file, a path whose realpath is outside
  the work dir. Any of these refuses the whole set, as does a cap: 16 MiB per file, 64 MiB in total, 200 files (global
  config `remoteArtifactMaxFileBytes`, `remoteArtifactMaxTotalBytes`, `remoteArtifactMaxCount`; the runner and the
  submitter each apply their own). The walk stops at the count cap, and bytes are read through an `O_NOFOLLOW` fd limited
  to the cap, never trusting an earlier size.
- Submitter side: a path that is not canonical, not under the literal directory of a declared pattern it matches, or
  protected; a sha256 mismatch or an unknown stream version (the whole stream); a destination that is not a regular file
  or has ANY symlink ancestor directory; and any file git tracks, checked on the canonical spelling too. An artifact never
  overwrites tracked content, whether declared by glob or by exact path.
- Protected paths, wherever they appear: any segment equal to or starting with `.git` (so `.git` files in linked
  worktrees, `.github`, `.githooks`, `.gitmodules`), `.env*`, `.yarnrc*`, `.npmrc`, `.lane-broker.json`,
  `node_modules`, `package.json`, `package-lock.json`, `npm-shrinkwrap.json` and `*.lock`, compared case-insensitively.
- Writes go to a temp file in the destination directory; the ancestors and containment are re-checked, then the file is
  renamed into place. Residual race, out of scope: a process on the submitting machine that swaps a directory for a
  symlink between that re-check and the rename. The runner cannot touch that filesystem, and a local mutator can already
  write the worktree.
- A runner that does not advertise `artifacts/1` in `remote-probe` still runs the command; the submitter warns that
  nothing will be returned.

A warning shows in the log as `lane: warning: remote artifacts: ...` and in the history row as
`remoteArtifactsWarning`. The lane's success is about the command: a stamp that did not arrive shows up when whatever
reads it refuses.

### Queue timeout

`remoteQueueTimeoutMs` in the client machine's global config (unset by
default) bounds how long a remote ticket may wait in the runner's queue.
If the runner's broker has not started it by then, the runner expires it
(a ticket that has started always runs to completion) and the client runs
it locally instead. A user cancel still wins: exit `130`, no local run.

A ticket this machine can never run locally (a `localRefused` lane without `--allow-local-sim`, or a claim over the
local budget) carries no queue timeout: there is nothing to fall back to, so it never expires into a local run (BRAIN-509
still holds: no local fallback, ever). It is instead capped by `remoteRefusedMaxQueuedMs` (BRAIN-770, default 30 min, `0`
disables): the rebalance watcher moves it as usual when a runner has room, and once it has sat queued that long with no
runner to move it to, it is withdrawn from the runner and exits `76` (retryable, `waited N min on <runner>`). The refusal
needs the same proof as a move: only a `withdrawn` answer, or the runner's bound `unfinished/withdrawn` record, ends the ticket;
a lost reply stays `MOVE-INTERRUPTED` and keeps waiting, so it can never run twice. The cap counts the whole wait since the ticket was first queued on a runner (kept on the attempt, client clock; a move does not restart it). It is not a lack of capacity when moving is paused: a cooldown, or `remoteRebalanceMaxMoves: 0`, keeps the ticket waiting (logged); only a ticket that has used its moves is refused. The withdraw records `moving.kind: 'refuse'`, so a supervisor that dies after it is settled by reconcile (a bound `withdrawn` record gives the `76`; a started ticket is adopted; a ticket still queued is withdrawn again, and any answer but `withdrawn` keeps it held for the next pass). It lives inside the rebalance gate, so
`remoteRebalanceMinQueuedMs: 0` (no watcher) or a runner without `remote-withdraw/1` leaves the ticket waiting until it starts
(the latter is logged as `remote-refused`).

### When the ssh session drops mid-job

ssh keepalive (15 s x 4) ends a session after about a minute of silence
(network blip, laptop sleep), but the job on the runner keeps going. The
client then polls `lane remote-result` (5 s backoff, growing to 30 s) as
long as the runner reports the ticket `queued` or `running`, and uses the
result when it lands; it does not rerun the work locally. "Alive" means
the `remote-exec` process that will publish `result.json` is alive: it
records itself in the ticket's `publisher.json` (pid, start time and
kernel boot id; GC uses the boot id to free `work/` of a ticket killed
by a restart, see [state and GC](state-and-gc.md))
as soon as the ticket dir exists, and `queued` vs `running` is only a
label. The client gives up (and falls back to local) as soon as the
runner reports `gone` (no such ticket, a dead publisher, or a ticket from
a runner version that writes no `publisher.json`), or after `remoteResultWaitMs` in the
client's global config (default 3 hours); on that expiry it first sends a
bounded best-effort `remote-cancel`, so the runner's copy does not keep running
beside the local rerun, then fetches the result once more: a result that landed
during the cancel is used as the run's outcome (only a valid one: after an
unconfirmed cancel, a late record from another generation or an incomplete one keeps
the ticket failed as below). Otherwise the runner must have
CONFIRMED the cancel (`cancelConfirmed: true` in its reply; an older runner that
prints no reply is unconfirmed) before the ticket falls back to local. If it did
not, the remote job may still be running, so the ticket ends as a failure (exit
`1`) naming the runner and saying it was not re-run, never a second execution. A runner too old to report a
state gets the previous behaviour: three back-to-back fetches, then local.
A cancel during the wait still sends `remote-cancel` and exits `130`, as does one during the expiry cancel or the late fetch.
Stale never-started ticket directories on the runner are not garbage
collected. `remote-exec` ignores SIGHUP, so a dropped ssh
session does not stop it. If `remote-exec` is killed some other way, the
ticket reads `gone` and the client reruns locally.

For a remote run, the history row's `waitedMs` is the time before the command
started, never the run and never the time the result took to reach the client
(poll backoff, an ssh-drop recovery). The runner reports its own pre-start wait
as `queuedMs` in the result (a duration on its clock, so host clock skew cannot
matter) and the client adds the local part it measured itself (enqueue until the
snapshot was handed to the runner); `startedAt` is `createdAt + waitedMs`. A
result from a runner that predates `queuedMs` falls back to receipt time minus
enqueue minus `runMs`, which also counts the delivery delay as wait. The runner's
`queuedMs` starts when its `remote-exec` starts and ends when the command starts,
so a protocol-2 run's deps and setup time counts in `runMs` (as it always has),
not in the wait. Known underestimate: `remote-exec` sends the client no early
signal, so the ssh connect and the runner process's startup (seconds) are counted
as neither wait nor run. The history row also records the runner-measured `runMs`,
which `lane suggest` uses for a run's duration instead of `endedAt - startedAt`
(`endedAt` is when the result reached the client).
