---
kind: reference
summary: Tier admission, priority tiers, ordered selection, migration, the high cap and re-tiering a queued ticket
---
# Priority

### A higher tier is admitted past lower-tier leases

Tiers set the kernel priority (`priorityNice`, see [Config](config.md)), so a `high` lane (default
nice 5, a human is waiting on it) runs ahead of `medium`/`low` leases (nice 10).
Admission trusts that: when it judges a candidate, a held lease is charged
`demand * (1 - preemptibleShare)` instead of in full if its recorded nice is
STRICTLY greater than the candidate's, at least `preemptibleNiceMin`, AND its
admitted tier ranks below the candidate's. The same two knobs as the process
discount (BRAIN-428) apply; there is no second share. A lease with no recorded
nice (written by an older broker) is charged in full, and so is any lease of an
equal or higher tier. Memory, weight capacity, conflicts, exclusive lanes, the
cooldown, pause and the load gate are unchanged. `preemptibleNiceMin: 0`
disables it, and `priorityNice: {}` leaves nothing to discount. The admission
log line carries `preemptibleLeaseCores=<n>` when the discount removed anything.
The kernel does the yielding: nothing is reniced or stopped after it starts.

### Priority (foundations)

Without the scheduler fence (next section) the scheduler is strictly FIFO: tiers
and the priority clock are recorded but reorder nothing, and `lane status` says so
(`priority: inactive (legacy scheduler; run lane migrate-scheduler)`). Each
queued ticket persists `priorityRequested`, `priorityAdmitted` (the requested tier,
unless the per-repo high cap demoted it, see below), `priorityDemoted`, `prioOriginAt` and
`schedVersion: 2`. The resolved tier is exported to the lane child (and to a
reentrant child) as `LANE_BROKER_PRIORITY`; a `remote-exec` ticket ignores the
runner shell's value and is `medium`.

The priority clock is `nowEff = max(wall clock, hwm)`, where `hwm` is a
persisted high-water mark (`priority-hwm.json` in the state root) advanced under
the broker lock on every locked evaluation and every enqueue. `lane run` takes
the lock briefly to stamp `prioOriginAt = nowEff`, so a wall-clock step backwards
freezes a ticket's age instead of reversing it, and a ticket created during the
rollback starts at zero age. `createdAt` and every deadline derived from it stay
on the wall clock. `lane status` reads the mark and never writes it, and shows
each queued ticket's tier plus its effective rank once it has aged a step.

Global config (all optional): `priorityAgingMs` (integer in `[60000, 3600000]`,
default `600000`: one tier of age per period), `priorityAgeMaxMs` (integer in
`[priorityAgingMs, 86400000]`, default `2 x priorityAgingMs`),
`priorityWeights` `{tier, age, fairshare}` (`tier` and `age` in `[0.01, 100]`,
`age >= tier`, `fairshare` exactly `0`; defaults `2/2/0`) and
`maxQueuedHighPerRepo` (non-negative integer, default `1`; `0` demotes every high).
`src/priority.js` holds the pure score (`min(ceiling, W_tier*tierFactor +
W_age*ageFactor)`, where the ceiling is `W_tier` for a high and `0.99 * W_tier` for a
non-high until it has waited 3 x `priorityAgeMaxMs`, the starvation horizon, default 60 min,
so a fresh high strictly outranks an aged medium/low until then; this is score order only,
since reservation promotion, backfill, unreadable-record barriers and the sim-after-test rule
can still start a non-high first) and `orderQueue`; see "Priority (ordered selection)" for where they are live.

### Priority (ordered selection)

Everything here runs only while a **valid** `sched-v2.json` (`{"version": 2,
"migratedAt": <ms>}`) is in the state root. Without one the scheduler is the
legacy FIFO over the three singleton skip files, unchanged. An unreadable,
malformed or wrong-version fence or `fairness-v2.json` also runs legacy mode and
logs `lane-broker-head-block event=scheduler-fence-invalid reason=...` (once per
process). `lane migrate-scheduler` (below) writes the fence.

- **One ordered view.** Each locked evaluation orders the queue once, with
  `nowEff = max(wall clock, hwm)`: `(score desc, seq asc)` within each run of
  readable records, never across an unreadable record. The active reservation
  owner, if any, is then moved to index 0 (never across an unreadable record,
  which suspends its reservation for that evaluation, nor while the owner is
  class-ineligible: `effectiveView` takes an `eligible(ticket)` filter that defaults
  to allow-all because BRAIN-379 allocation is shadow-only, and is to be wired to
  its enforcement when that goes live). Every selector (conflict,
  capacity and resource walks, BRAIN-365's conflict backfill, BRAIN-355's safe
  backfill) and the allocation shadow snapshot receive that one array, so
  "head" means index 0 of it. "Smallest fitting claim" ties go to the earlier
  ordered-view position. `lane status` runs the same pipeline read-only, shows
  `priority: active`, positions from that array and the promoted owner.
- **Per-ticket fairness.** `fairness-v2.json` maps ticket id to one record per
  blocking reason (`conflict`, `capacity`, `resource`), each
  `{reason, skipsCharged, ...}`: conflict adds `blockedSince`, `graceStartedAt`
  and `loggedPhase`; capacity adds `loggedPhase`; resource adds `reserved`,
  `reservationSeq`, `inScope`, `behindConflict`, `deniedAt`, `budget` and
  `externalBusy`. The skip budget applies to the current head using its own
  counter. A displaced ticket's counter pauses and its conflict grace keeps
  running from its own `graceStartedAt`. A record is deleted only when the ticket
  departs (starts, is cancelled, expires or is reaped; removal is noticed on the
  next evaluation, except while an unreadable queue record hides which ids
  left). The singleton files are never read or written behind the fence.
- **One active reservation.** A reservation record carries `reservationSeq`,
  drawn from the monotonic queue counter when the resource allowance is used
  up, never a timestamp. The lowest `reservationSeq` whose owner is queued and
  not behind an unreadable record is active and promoted; the others are
  dormant (kept with their counters, reserving nothing). A higher-priority
  arrival does not take it over. It is released when the owner starts or leaves
  the queue, or `resourceSkipLimit` is 0.
- **Backfill.** BRAIN-355 safe backfill stays poll-driven: whichever ticket
  polls and proves it cannot delay the effective head may start, an exception to
  priority order that makes no promise about other queued tickets.

### Migrating to the priority scheduler

Priority ordering stays off until `lane migrate-scheduler` writes the fence. The cutover is explicit, drained and
fail-closed, and it is **per broker**: it migrates the state root of the machine it runs on (`$LANE_BROKER_STATE`), so
the Mac and each runner are migrated separately, each in its own drained window. Upgrade the Mac and both runners
together, and migrate each (a mixed-version fleet is "no worse than today", see Scheduling).

Run **`lane migrate-scheduler --when-idle [--timeout <duration>]`** (default timeout 6h). It drains the broker, then
pauses, migrates and resumes in one step, and leaves nothing half-done on any outcome:

1. It writes a `draining` marker (atomically, under the lock). From then on every NEW intake refuses with exit 75 and
   "scheduler migration pending (draining)": `lane run` ticket creation, remote dispatch, attempt creation, `enqueue`
   and `remote-exec` on a runner. Tickets already in the queue and leases already running are NOT affected: the broker
   keeps admitting and finishing them, which is the point. A ticket created a moment before the marker but not yet
   queued is refused at its `enqueue` with the same exit 75 (retry it). `lane remote-probe` reports the runner as
   `draining` (and `paused`, for older submitters), so a submitter skips it the way it skips a paused runner, and
   `lane status` shows "draining for scheduler migration (pid N, since T)".
2. It polls every 5 seconds until the broker is quiescent (the same checks as the migration, below, minus "paused"),
   printing a line each time the counts change: `draining: queued 2, running 1, attempts 0, lane processes 4`.
3. At quiescence, in one hold of the lock, it pauses the broker, runs the migration unchanged (marker, checks,
   `fairness-v2.json`, the queue fence, the scheduler fence), resumes, and removes the `draining` marker, so nothing can
   slip in between. If the broker was already paused when it started, it stays paused at the end. A check that fails
   only because something became busy again (a stray `lane status` is a lane process) sends it back to waiting.
4. It exits 1, with the `draining` marker removed and the pause state exactly as it found it, on the timeout and on any
   refusal that cannot clear by waiting (an unreadable record, an unreadable process table, another migrator). Ctrl-C
   and SIGTERM do the same (exit 130 / 143). Already migrated: it exits 0 at once.

A broker that is paused while queued tickets exist never drains (a paused broker starts nothing); the command says so
and waits out its timeout, or until the pause's end, which it names. `lane resume` first, or let it drain unpaused. A
pause whose end has passed is no pause: `--when-idle` pauses over it with its own reason and removes that at the end.

**A SIGKILLed `--when-idle` leaves its `draining` marker behind.** The marker holds `{pid, startTime, startedAt}` (a drain
that cannot read its own start time refuses to start, so no marker can outlive a reused pid), so it is recognised as
stale (pid dead, or reused by a process with another start time) and then it refuses nothing. When the drain paused the
broker it also records `pausedByDrain: true` first and writes its own reason ("paused for scheduler migration (lane
migrate-scheduler --when-idle, pid N)") into PAUSE. Whoever clears a stale marker (the next `lane run`, under the
lock; a re-run of `--when-idle`, before or after the fence) resumes the broker only if the marker says the drain paused
it AND PAUSE still holds that exact reason: a pause an operator set is never lifted. `lane status` reports a stale marker.
(A kill in the sub-second migration window leaves the existing "crashed migrator" `migrating` marker too, below; intake
stays refused until a re-run finishes the job.)

**An unreadable or malformed `draining` file fails closed.** If the marker cannot be read or parsed it cannot be judged:
new intake refuses, the probe reports `draining`, `lane status` says so, no `lane` command deletes it, and
`--when-idle` will not start over it. If no `lane migrate-scheduler --when-idle` is running, remove it by hand
(`rm "$LANE_BROKER_STATE/draining"`, default `~/.cache/lane-broker/draining`).

**The manual path** is the same sequence, and its order matters: `lane pause` stops the broker admitting anything,
including tickets that are already queued, so a paused broker never empties its queue. Wait for idle FIRST, with the
broker unpaused (`lane status`: nothing queued, nothing running; a lease left by a crashed run counts until an
admission poll reaps it), and only then, with nothing new able to arrive, run it back to back:

1. `lane pause "scheduler migration" --expires 1h`, then at once `lane migrate-scheduler --dry-run` (reports every precondition as `ok:` or `refused:`,
   changes nothing). If anything slipped in, `lane resume` and wait again.
2. `lane migrate-scheduler`. A pause whose end has passed is no pause: the migration is refused and says the broker is not paused.
3. `lane resume`. The broker stays paused after a manual migrate, on purpose, until `lane resume` or the pause's end.

Without `--when-idle`, intake is not stopped while you wait, so under steady load the window may never come: use
`--when-idle`.

Under one hold of the broker lock the command writes a `migrating` marker, then checks (all of them, fail-closed):

- the broker is paused;
- the queue is empty;
- no lease is `RUNNING` or `ORPHANED`;
- no attempt record is left in `attempts/` (a supervisor still probing or dispatching a remote attempt is invisible
  to the queue);
- no live process runs lane-broker's `bin/lane.js`, `src/supervisor.js` or `src/remote-pipeline.js`, whatever its
  version. Every argv token of every process is examined (so `node --require x.js /old/bin/lane.js` is caught) and
  symlinks are resolved; a process that merely mentions one of those paths, an editor for instance, blocks it too.
  The check reads the machine's process table, so a lane process serving a different state root blocks it too.
  The migrator and its ancestors are excluded. It is a snapshot, taken once, so it is defence in depth: the queue
  fence below is what stops an old process that starts after it.

Lease, attempt and queue records are read strictly: an unreadable record refuses the migration instead of being
skipped. On any failure the marker is removed, the broker stays paused, and the command exits 1 naming every failed
check with its ids or pids. While the marker exists, `lane run`, remote dispatch, `enqueue`, attempt creation and
`remote-exec` on a runner all refuse with exit 75 and "scheduler migration in progress" (the `draining` marker refuses
the same entry points, with "scheduler migration pending (draining)").

If everything holds, it writes `fairness-v2.json` (`{"version": 2, "tickets": {}}`, all there is at a drained
point), then fences the queue (below), then writes `sched-v2.json` (the commit point), each fsynced along with its
directory, then renames the legacy
`conflict-skip-state.json`, `capacity-skip-state.json` and `resource-skip-state.json` to `*.migrated-<timestamp>`
and removes the marker. Re-running is safe: `fairness-v2.json` without a fence redoes the cutover, and a valid fence
prints "already migrated" and exits 0. A marker left by a crashed migrator is taken over by the next run.

**The queue fence.** Old code ignores `migrating` and the scheduler fence, so the migration also makes old code fail by
itself. It renames the (empty) `queue/` directory to `queue.legacy-<timestamp>/` and creates a regular FILE named
`queue` holding "lane-broker scheduler migrated to v2; upgrade lane-broker". New code keeps its queue in `queue-v2/`
(every queue read and write goes through `paths().queue`; `seq` stays shared). An old `lane run` then fails at its
first `mkdir queue`, and an old supervisor that was already past it fails at its first queue write (ENOTDIR). Old
`tryStart` starts only a ticket it finds in the queue, so no old process can be admitted. If a valid fence is found
together with a non-empty legacy `queue/` directory (a crash or manual tampering), new code refuses admission with an
error naming the directory rather than guessing.

A migrator that dies after the fence leaves its `migrating` marker behind. Re-running `lane migrate-scheduler` sees the
valid fence, removes the marker (fsyncing the directory) and reports "already migrated (recovered)".

Behind the fence, a queue record without `schedVersion` (only an escaped pre-migration process can write one) is
moved to `queue-quarantine/`, logged as `lane-broker-head-block event=legacy-record-after-fence`, and never
selected. Its supervisor finds its queue file gone and exits as cancelled. If the quarantine rename itself fails, the
record is still never selectable: it reads as an unreadable-record barrier for that evaluation and the failure is
logged as `action=quarantine-failed`. A valid fence over a missing or malformed `fairness-v2.json` (every field a
selector reads is type-checked) runs the legacy scheduler and logs `scheduler-fence-invalid`. Turning resource
backfill off (`resourceSkipLimit` 0, or shadow mode) releases every reservation latch; turning it back on makes a
ticket earn one again.

### The high cap, the remote hop and the audit

**The high cap.** At most `maxQueuedHighPerRepo` (default `1`) tickets of one repo can sit in the queue as `high`.
`enqueue` counts them under the same state-root lock that allocates the sequence number and writes the queue record
(so two racing `lane run`s cannot both see "none queued"), across lanes and worktrees. A queued high whose supervisor
is dead (pid plus start time, a read-only check) does not count; `enqueue` never reaps or otherwise changes other tickets.
A high at or over the cap is admitted as `medium`: the record keeps `priorityRequested: high` and gets
`priorityAdmitted: medium`, `priorityDemoted: true`, and `lane run` prints
`lane run: priority high demoted to medium (repo already has a queued high ticket)` to stderr. A demoted ticket does
not hold the slot. The cap is recorded in legacy mode too, but it only reorders anything behind the scheduler fence.

**Shards share a slot.** `lane run --group <id>` (1-128 characters of `A-Za-z0-9._:/-`, else exit `64`; BRAIN-894) marks a ticket
as one shard of a job. Queued highs of one repo that share a `group` occupy a single slot of the cap, so a high joining
a queued high of its own group stays high, while a different group, or no group, counts as its own slot as before. The
group rides in the remote header and a runner advertising `priority-group/1` applies it; an older runner ignores it and
caps the shard on its own. `lane status` prints `group=<id>` on the queue line.
The lane child sees the admitted tier in `LANE_BROKER_PRIORITY`.

**The cap is per broker.** Remote dispatch happens before the local enqueue, and every runner has its own broker and
its own cap. A repo can therefore hold one queued high on the Mac and one on each runner at the same time. That is
deliberate.

**Remote.** The submitter adds two fields to the `remote-exec` header: `priorityRequested` (the tier before any cap)
and `priorityAccruedMs` (`max(0, nowEff - prioOriginAt)` on the submitter's own priority clock, so it includes any
probing or waiting before dispatch; ssh and snapshot transfer time is not counted). No wall-clock timestamp crosses
the hop, so clock skew between hosts cannot change a ticket's age. The runner validates both (an unknown tier is
`medium`; a wait that is not an integer in `[0, 86400000]` is `0`), applies its own cap in its own `enqueue`, and
sets `prioOriginAt = runnerNowEff - priorityAccruedMs` on its own clock. It never touches `createdAt`, and it never
reads the runner shell's `LANE_BROKER_PRIORITY`. The probe advertises the capability `priority/1` next to
`elastic-claims/1`. A runner without it ignores the fields and its tickets are effectively `medium`; runner
selection does not change. If the remote attempt falls back to local, the local ticket keeps its own original
`prioOriginAt`: the time spent on the attempt counts once, through the local clock, and no remote age is added.

**Audit.** When a ticket is admitted, its lease records `priorityRequested`, `priorityAdmitted`, `priorityDemoted`,
`effectiveRankAtStart` and `scoreAtStart`, and its terminal `history.jsonl` row carries the same fields next to
`waitedMs`. Each `admission-decisions.log` decision line also ends with `headTier=`, `headRank=` and `headScore=`
(the queue head's tier, effective rank and score at that evaluation). Polls by a ticket that is not up are still not
logged. Tier and rank describe what the scheduler saw. They cannot show how much time a tier saved anyone, and
nothing here claims it: compare wait distributions by tier, and do not read a causal effect into them.

### Focus repos and `urgent` (pull queue)

The queue holds one focus list of `owner/name` repos, matched against the repo name a submitter stamps on its ticket,
as up to 40 ordered groups (migrations 021, 023 and 025). Two functions replace the whole list, both `lane_admin` only:

- `ld_set_focus_groups(groups jsonb, low_hold_s int DEFAULT 0, limits jsonb DEFAULT '[]')`, for example
  `[["a/b","c/d"],["e/f"]]`, first group first. At most 4000 entries, each at most once (any case), and only the last
  group may be empty. The definition in `sql/lane/functions-focus.sql` replaces migration 023's limit of 64. It works
  with one, two or three arguments; a call without `limits` sets none and clears the old ones.
- `ld_set_focus(text[])`: one group, no low hold and no limits. `'{}'` clears the list.

**Work keys.** An entry with no `/` is a work key: a ticket key such as `pkg-752`, or a fleet task id `t-<12 hex>`. A
submitter stamps `header.work` from the branch it submits on: `t-<12 hex>` for a fleet task branch
`fleet/task/t-<12 hex>-<attempt>`, where the attempt is a 12-hex id or a decimal number and may be missing (the pushed
branch `fleet/task/t-<12 hex>`), else the first ticket key in the branch name, in lower case. A detached HEAD, or a
branch with no key, stamps nothing. A test whose work key is in the list ranks by that entry; any other test ranks by
its repo, as before, so an unknown or unlisted key never makes a test wait longer. A false key such as `node-22` of
`fix/node-22` is harmless: nobody lists it.

`ld_focus()` reads it (submitters and admins): `repos`, `groups`, `low_hold_s`, `set_at`, `age_s`, `off`, `active`, and
`limits` and `running`, each with one item per group (PKG-753): the group's `{"target"?, "max"?}` or `null`, and the number
of its tests claimed or running now.
Setting it is refused while the installed `ld_claim` does not read it, and `ld_set_focus_groups` also refuses a list with a
work key while `ld_claim` ranks by repo alone (an older release's `functions.sql` applied over this one). Apply the function
files with `applyMigrations` ([runbook](../guides/lane-dispatch-db-runbook.md)): `functions.sql` needs
`functions-focus.sql`, and applied alone it makes every claim fail with an undefined function. Its
publisher sets it again every hour; a list not set for `cluster.focus_ttl_s` (6 h) counts as empty, and `ld_focus()`
then says `active: false`.

**Target and max (PKG-753).** `limits` is `[]` (none) or one item per group: `null`, or an object with `target` (0 or
more) and `max` (1 or more), whole numbers up to 100000, no other key. Anything else is refused with 22023 and changes
nothing. So one project cannot take every test place:

- **Which tests count.** A test with a listed work key counts for that key's group. A test with only a listed repo counts
  for the repo's group when that group has no work key. In a group that has work keys, a repo-only test ranks there but
  never counts and is never held: a test with no known project is never held by a max. **Running** is the tests that
  count, claimed or running, `urgent` ones too.
- **Max.** A waiting test of a group at its max is not claimed and holds no cores back; it can go when one stops
  counting. An expired lease alone frees no place: the reaper first requeues a claimed test whose lease ran out, and
  counts a running one as lost only after `lost_after` without a renewal
  ([runbook](../guides/lane-dispatch-db-runbook.md)). A max set below the running number stops nothing that runs, only new claims. Two agents claiming at
  the same moment cannot both take a group's last place: while some group has a max, claims take one lock for the count
  (`lane_focus_count`) and so run one after the other. With no max set they do not wait for each other.
- **Target.** Tests that count for a group below its target rank before all others except `urgent`; among them the group
  order holds. At the target the usual group order is back. In a group that has both work keys and
  repo-only tests, only the keyed ones get this rank: below the target a keyed low goes before a repo-only high of the
  same group, and a waiting keyed test can make a runner hold cores back from its own group's repo-only tests.
- **`urgent`.** Priority 9 passes a max and ranks first, with any number of groups, in the claim and in the hold for a
  waiting head.
- A lapsed or switched-off list has no limits. A change to the list waits for the claims in
  flight (`lane_focus_config`, shared in `ld_claim`, exclusive in the three setters), so every later claim reads it.
  `ld_claimable_count` knows no max and may count a test that is held.

**Off.** `ld_focus_off(true)` (`lane_admin`) clears the list and its limits and switches it off: both set functions then change nothing
and return `ld_focus()` with `off: true`, without an error. `ld_focus_off(false)` lets them set it again; it does not
bring the old list back.

- **Order.** A runner claims priority 9 first, then group 1, group 2 and so on; the usual queue order holds inside each
  group. Repos in no group come with the last group, so an empty last group stands for "everything else". With only one
  group, that group goes before every other repo. Running and claimed tests are never touched, and an empty list leaves
  the order as it was. While a list is in force, a test that has waited 3 h
  (`starve_horizon_s`; never one with `ages = false`) ranks with the first group and can be kept room for like one; the
  low-hold rule below still applies to a low inside that group.
- **Low hold.** While the list is in force with `low_hold_s` above 0, a waiting low test (priority 0-3) sorts after
  every other test of the same rank (its group, or the part of it that a target puts first) until it has waited that long, then takes its usual place. A ticket that does not age
  stays behind. A low test makes no runner hold cores back, at any age.
- **Reserve.** When the first ticket a runner could ever fit is priority 9 or in a group above the last and does not fit
  now, the runner holds back at once instead of after an hour, but only while it runs a claim of its own whose end can
  make room, and only against a lower group: tests of the same rank never hold each other back this way (for a
  group below its target see **Target**), and nothing holds back priority 9. A ticket the runner cannot run (tags, tools, repo, class, total size) holds nothing. With no list in
  force there is no immediate hold.
- **`urgent`.** `lane run --priority urgent` is priority 9 in the pull queue. It is for release tests and fixes that
  keep a live service up, nothing else. A caller checks for the `priority-urgent/1` capability first: an older
  lane-broker refuses the word. On the submitting host it ranks as `high`,
  outside the high cap, and uses `priorityNice.high` unless `priorityNice.urgent` is set.

### Moving one waiting test (pull queue)

`lane priority <id> urgent|high|medium|low --reason "<why>"` changes the queue priority (9, 7, 4 or 0) of one ticket that
waits in the pull queue; without `--reason` the command re-tiers this broker's local queue (next section). Only a `queued`
ticket with no cancel request moves (`ld_move_ticket`, migration 022, `lane_admin` only). Its age is kept. Every change is
logged in `lane_dispatch.ticket_moves` (ticket, time, from, to, reason, who); the same priority again changes and logs
nothing. The write goes over ssh to the database host, as for `lane runner block-tests`, and is refused unless
`laneQueueUrl` names that queue. The tier in the ticket's header is not rewritten, so the runner's nice and local tier
stay as submitted. Exit 0 done, 1 refused or not confirmed, 2 usage.

### Re-tiering a queued ticket

`lane priority <id> urgent|high|medium|low` changes the tier of a ticket that is still waiting in this broker's queue, without
a cancel and resubmit. It rewrites the queue record in place, under the same lock `enqueue` and admission use, and logs
`lane-broker-priority event=retier ticket=<id> repo=<repo> seq=<n> from=<req>/<adm> requested=<t> admitted=<t> demoted=<bool>`
to `admission-decisions.log`. It prints `lane priority: <id> <old> -> <new>` (or `already <tier>; nothing changed` with
exit 0 and no write when the tier would not change).

**What it keeps.** The record is rewritten at the same path, so the sequence number and filename, `prioOriginAt` (the
age it has earned, so an aged low moved to medium keeps that age), `createdAt`, `localSince` and `exclusive` are
untouched. The fairness counters and the reservation records are not touched either: a ticket keeps its earned count
and a held reservation across a re-tier. An exclusive ticket never ages, whatever tier it is moved to.

**The per-repo cap still applies.** The new tier goes through the same check as `lane run --priority`
(`maxQueuedHighPerRepo`, counted under the lock), except that the ticket itself is never counted against the cap. A
re-tier to `high` over the cap is recorded as `priorityRequested: high`, `priorityAdmitted: medium`,
`priorityDemoted: true`, and the command says so. Nothing cascades: moving one high down does not promote a ticket that
was demoted earlier, which has to be re-tiered again. Racing a `lane run --priority high` for the last slot admits exactly one.

**Audit.** A re-tiered record carries `priorityRetiered: true` and `priorityRetieredAt`; the lease and the terminal
`history.jsonl` row copy both. A ticket that was never re-tiered has neither key.

**Refusals.** It acts only on a ticket in the queue of a v2 (fenced) scheduler, and refuses, changing nothing, when the
ticket is running or has finished (result, cancel, expire or withdraw marker), is queued on a runner or owned by a
submitter, is mid-rebind, has a dead supervisor, or has a queue record from before the priority scheduler or one that
cannot be read. Exit codes are in the table below. **A remote ticket is refused (81): `lane cancel` it and resubmit with
`--priority`.** Do not re-tier on the runner: a rebalance re-dispatches from the submitter's tier and would silently undo it.
Forwarding a re-tier from the submitter to its runner was considered and declined (BRAIN-805): it needs an
ownership-aware runner verb the protocol does not have (`queue-retier/1` only covers a ticket queued on that host), and
the starvation that prompted it was a futile-head reservation bug, not a tier problem (the lane had already aged to the
top score). Cancel and resubmit loses the ticket's queue age and any reservation it earned.

**Rollout.** A waiting supervisor from an older version caches the tier it was submitted with and puts that tier in
the header of a later rebind or rebalance dispatch, so a ticket re-tiered while such a supervisor waits can still go to a
runner at its old tier. Current supervisors re-read the tier from the queue record at the moment they withdraw it.
Local admission always reads the record, so ordering here is correct either way. An older supervisor also removes a
cancelled ticket's queue file without the broker lock; a re-tier racing that can leave a record behind whose supervisor
is dead, which the next admission poll reaps.

Re-tiering reorders the queue; it is not a guarantee against starvation. A reservation owner is promoted by its reservation
order, but that promotion has eligibility, unreadable-record and sim-class exceptions (see the selection rules above), so
do not read "re-tier to high" as "it will start next".
