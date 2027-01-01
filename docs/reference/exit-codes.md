---
kind: reference
summary: The exit codes lane run and the other lane and lane-store commands return, and what each means
---
# Exit codes

## Exit codes

| Code | Meaning |
|---|---|
| `0` | The command's own exit code (or a normal `0`). |
| the child's exit code | Passed straight through on completion. |
| `1` | The command errored, was signalled, or the supervisor died unexpectedly. |
| `2` | Bad CLI usage (missing command / argument). |
| `64` | Nested `lane run` would widen the inherited lease — refused; or an invalid `--priority` / `LANE_BROKER_PRIORITY` / lane `priority`; or an invalid tier given to `lane priority` without `--reason`; or an `--exclusive` lane nested under another lane; or `exclusiveHooks` in host or repo config (not supported yet); or a remote-eligible command naming a path that exists only on this machine (BRAIN-721); or `lane run --leave` without `--detach` or without `--dispatch-key` (nothing is submitted, PKG-708). |
| `69` | Local-sim lane refused (fleet-offload message); use `--allow-local-sim`. |
| `76` | A remote-only (`localRefused` + `remote`) lane found no runner able to take it right now (BRAIN-455). Also `lane run --tag/--runner/--target-host` when no online runner carries the tags (PKG-468), and a run with `--dispatch-key` or a placement (`--class`, `--avoid-host`) that the pull queue cannot take as asked (PKG-438, PKG-439). Only when the queue was reached and decided: if the queue was not reached the exit is `75`. Retryable, unlike `69`; `--allow-local-sim` runs it here. |
| `74` | `lane wait`: the attempt's supervisor is gone (ORPHANED post-fallback, or MOVE-INTERRUPTED) and no result will ever be produced; `lane cancel` it. |
| `75` | `--timeout` elapsed while still queued/running — **"waited, not failed."** Not a test failure; report it as such. Also a pull-only placement the queue could not be reached for (nothing was enqueued; retry is safe). Also `lane run` / `remote-exec` refused with "scheduler migration in progress" while `lane migrate-scheduler` runs, or "scheduler migration pending (draining)" while `--when-idle` waits. `lane priority` also exits `75` (nothing changed, retry) on a lock timeout, a migration in progress, or a ticket mid-rebind to a runner. `lane wait` also exits `75` for an ORPHANED-REMOTE attempt its runner could not settle (unreachable, unreadable global config): it may still settle. |
| `77` | BRAIN-769: a ticket that fell back from a remote attempt to a local run failed to prepare the tree (`remoteDeps` install or `remoteSetup`); the command never ran, or the tree stayed held by another run past `localTreeLockWaitMs` (global config, positive integer ms, default 6 h). Prints `lane: local-setup failed (<phase>) — infrastructure, not the command`. |
| `79` | BRAIN-700: refused to re-run byte-identical content that already failed ("Known-red refusal"); pass `--retry "<why>"`. |
| `80` | `lane priority` without `--reason` (with it: 1 refused or not confirmed, 2 usage): no such ticket, or it already finished (result, cancel, expire or withdraw marker). |
| `81` | `lane priority` without `--reason` (with it: 1): the ticket is in the wrong state: running, or queued on a runner / owned by a submitter (cancel and resubmit with `--priority`). |
| `82` | `lane result`: the id is a known job (queued, running, or settling) with no result yet. |
| `83` | `lane result`: no such job: the id is neither queued, leased, attempted nor resulted. |
| `84` | `lane result`: the result file or a live record for the id is malformed or unreadable; absence is not claimed. |
| `85` | `lane priority`: the queued ticket's supervisor is no longer alive. |
| `89` | `lane priority`: legacy scheduler (no valid fence or `fairness-v2.json`); priority reorders nothing until `lane migrate-scheduler`. |
| `124` | Killed by the no-progress watchdog (`reason: "no-progress"`) or the silence watchdog (`reason: "silence"`), see [Watchdogs and reaping](watchdogs-and-reaping.md). |
| `130` | Cancelled (SIGINT/SIGTERM) while still queued, before the lane ever started. |
| `70` | `lane-store serve`: another process took the store lock, so the store shut down (`src/store/cli.js`). |

## Other commands

- `lane-store compare` exits `2` on divergence or a lost object; any other `lane-store` error exits `1`.
- `lane doctor --dispatch-only` exits `1` when any check failed; `lane lease-check` exits `1` when the id is not a live lease on this host.
- `lane job check` and `lane job plan` exit `0` when the job is sound, `1` with one line per problem, and `64` for a missing or unreadable `.test-packages.json`, an unknown job, a checkout with no origin, a missing `--job` or another subcommand (PKG-713).
- `lane job status` exits `0` when every package passed on this commit, `1` when any is red, and `75` otherwise: a package live, cut, lost or not started, or a queue lookup that failed. It exits `64` for a checkout that is not clean or that changed while it was read, a job file or root `.lane-broker.json` that is not tracked as a regular file, any problem of the job file, an unknown job or a checkout with no origin (PKG-717).
- `lane job run` ends with the exit `status` would give for the packages it followed (`0`, `1` or `75`). Before anything is submitted it exits `64` for every reason `status` does, a lane without `"localRefused": true` and a package whose limit is above its lane's own limit, and `75` when the first queue read fails. During the submissions it exits `64` when the checkout changed or HEAD moved (an empty commit too), and a refused submission's own code (for example `64` for a key held by another login, `75` or `76` after three tries). `75` also when no read of a ticket succeeded for 10 minutes, and `130` on Ctrl-C, which cancels no ticket (PKG-718).
- `lane hold set`, `lane hold clear` and `lane hold list` exit `2` for a refusal (a usage error, a hold without an owner, a reason or an end, a hold with neither a limit nor `--deny`, `--deny` together with a limit option, a `--deny` entry that is not valid, a `--deny` hold that would make the deny holds in force name more than 32 different entries (PKG-748), an end too far away, a renewal with the same reason, an unknown name to clear) and `1` when the lock, the read of `holds.json` or `config.json`, or the write fails; nothing is changed in either case, except that after a failed write the change may be in force (`lane hold list` shows it) (PKG-746).
- `lane drain` exits `2` and writes nothing for a refusal: no reason (or one that is empty once control characters and spaces are removed), no `--expires`, an option without its value, an end that is not a valid future date, or one further away than the `longest` length of kind `machine` in the hold settings. It exits `1` when the marker write fails; the drain may then be in force (`lane hold list` shows it). `lane drain --shutdown` needs no reason or end (PKG-747).
- `lane pause` exits `2` and writes nothing for the same refusals as `lane drain`, and for `--owner` or `--keep`, which it does not take (PKG-756). A reason that is only `list`, `status`, `show`, `help`, `resume` or `clear` is refused by both. `lane pause` also exits `2`, writing nothing, when its end passed while it waited for the lock. A pause in force before a refusal stays as it was.
- `lane runner block-tests` exits `2` and reaches no queue without `--reason`, without `--for`, or for a length that is not finite, not more than 0 or over that same `longest` (PKG-747).
- `lane drain-hook --status` exits `75` while the drain is not finished, `1` on an error, `2` on usage.
- `lane node-setup` exits `0` when nothing is left to do, `1` for drift under `--check`/`--dry-run` or any `missing:` or `refused:` step, a refused `--budget-enforce` or `--budget-fallback` value among them (PKG-774: then the broker config is not written at all), and `2` for an invalid invocation (no mode, an unknown flag or a flag without its value) or a run as root.
- Every other command exits `0` on success, `1` on a runtime error and `2` on a usage error. See [the command index](cli.md#command-index).
