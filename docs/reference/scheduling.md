---
kind: reference
summary: "When a queued ticket starts: the admission conditions, caps, reservations and ordering"
---
# Scheduling

## Scheduling

One atomic transaction, under a short-held global mutex: a queued ticket
starts only when **all** of:
- it is the head of the global FIFO, or the head is blocked in one of the ways
  the **Fairness and backfill** section below allows a bounded skip past,
- a queued ticket whose supervisor has already died is dequeued first, so a
  crashed supervisor can never wedge every other ticket behind it forever,
- no `RUNNING` **or `ORPHANED`** lease conflicts with its key — an ORPHANED
  lease still represents real, possibly-running work, so it blocks exactly
  like a RUNNING one (it just can't be auto-reaped; see ORPHANED handling),
- running weight (RUNNING + ORPHANED) + its weight fits the explicit or
  automatically detected capacity,
- CPU reservations plus measured external load fit the configured CPU budget,
- memory reservations and estimated growth leave the configured memory reserve,
- the load gate is open, **or `admissionLoadGate` is `false` (the default)**,
- macOS memory pressure is not `critical`,
- the broker is not paused.

**Fairness and backfill.** The queue is FIFO, and a head that cannot start may
be overtaken only in three bounded ways (plus express admission, below), each with its own allowance and each
ending in strict FIFO for that head once spent:

- *Conflict* (`conflictSkipLimit`, default 3): a head blocked by a lane-key
  conflict is skipped for the first non-conflicting ticket. Once the allowance
  is used, backfill is refused for `headBlockGraceMs` (default 10 minutes) and
  then resumes, so a multi-hour lease cannot stall everyone behind it. Except
  (`conflictSafeBackfill`, default `true`; BRAIN-355) a ticket that cannot delay
  the head still starts during that refusal: it conflicts with the head in
  neither direction (`*` included) and fits weight capacity, projected CPU and
  memory together with the head's own claim reserved. It is not counted as a
  skip and is logged as `lane-broker-head-block event=safe-backfill`. `false`
  restores the plain refusal.
  Before the allowance is used (BRAIN-365), if the first non-conflicting ticket
  is denied `projected-over-budget` (memory fine) it records that denial's
  ambient load and budget in `resource-skip-state.json`, marked
  `behindConflict`; while that record stands, the next ticket chosen behind the
  head is the smallest-CPU-claim one that fits (an elastic ticket at its
  `minCpuCores` floor), with the head's claim and weight reserved, no conflict
  with the head in either direction, and an unreadable record stopping the walk.
  If none fits, the first non-conflicting ticket is evaluated again, refreshing
  the record. Such a start still counts as a skip.
- *Capacity* (same `conflictSkipLimit`, counted separately): a head that does
  not fit the weight capacity is skipped for a ticket that does. No time-based
  resume: refusal is self-terminating because running work drains.
- *Resource* (`resourceSkipLimit`, default 3; BRAIN-346, memory BRAIN-772): a head
  denied by `projected-over-budget` CPU or by memory (`memory-headroom` or
  `memory-reservations`, alone or jointly with the projection; not cooldown, a
  closed CPU gate, sample-unavailable, load gate or shadow mode) may be overtaken
  by up to `resourceSkipLimit` tickets. The head's own denial records the
  ambient load, budget and memory reading it was denied against
  (`resource-skip-state.json`); the backfill candidate is the smallest-CPU-claim
  ticket that fits the remaining headroom, whose memory also fits that latest
  snapshot, that does not conflict, and that would not make the head
  conflicted. The snapshot can be stale: an optimistic pick is denied by its own
  fresh admission and spends no allowance, a pessimistic one waits for the
  head's next poll. It still goes through the normal, unchanged admission. The head
  keeps being evaluated every poll and starts the moment it fits. When the
  allowance is used the head is **reserved**: nothing but the head is admitted,
  and that also stops *capacity* backfill past the same head. The reservation is
  not absolute: a floor-slot push gate can still start past a reserved head.
  Conflict-path backfill is unaffected. The head's count and reservation survive
  any other denial of the same head (closed CPU gate, unavailable sample); such a
  denial only pauses backfill until the head is next denied by the projection or
  memory.
  They are dropped only when the head starts, leaves the front of the queue, or
  the limit is 0 (behind the priority scheduler fence, see [Priority (ordered selection)](priority.md#priority-ordered-selection-brain-380-slice-2), the front moves for reasons unrelated to the owner, so they
  are dropped only when the ticket starts or leaves the queue, or the limit is 0). A backfill whose count cannot be written to disk is
  refused, never uncounted. `resourceSkipLimit: 0` restores strict FIFO for
  resource denials.

  *Futile heads* (BRAIN-418). A head that would still be denied with every lane
  lease drained (external load or memory alone rule it out, judged by the same
  predicates with the held leases' observed CPU and RSS handed back) holds no
  reservation and spends no allowance: backfill past it stays open, uncounted,
  while its latest verdict is fresh, and each futile verdict resets its count.
  With leases held that verdict is a *projection*, and on macOS (vm_stat
  available memory, RSS that under-counts what a lane tree frees) it can be
  wrong for hours. **An aged head is judged memory-futile only on a drained broker**
  (BRAIN-805): once a head has waited the starvation horizon (3 x
  `priorityAgeMaxMs`, default 60 min, the same bound as [Priority](priority.md#priority-foundations-brain-380-slice-1)), a
  memory denial while lanes are held is recorded as an ordinary resource denial, so it
  earns its reservation after `resourceSkipLimit` overtakes and the host drains
  for it. With nothing held the verdict is a direct observation: if the head
  still does not fit, it is futile again and backfill reopens until its next
  ordinary denial, so a head that cannot fit this host costs throughput in
  reserve-drain-retry cycles but cannot keep the runner from ever draining.
  This bounds ordinary backfill only; the floor-slot and queue-bypass
  exceptions above still apply, and it is not a start deadline. Moving a lane
  that fits nowhere on this host is the submitter's rebalance, not this rule.
  Seen on zirkbot 2026-11-03: a 6 GiB train lane was memory-futile on every poll
  for 399 minutes while smaller lanes backfilled one after another.
  A CPU verdict stays exact with lanes held, because every held lease's CPU must be
  observed before futility is judged, so an aged head that external CPU alone rules
  out is still futile (BRAIN-1266): on 2026-11-22 a 6-core head kept its reservation
  for about 6 hours with only a 0.5-core lane held and blocked everything behind it.

**Express admission** (BRAIN-551). A ticket expected to run under `expressMaxMs`
(default 30000) starts past a waiting head as soon as it fits *now*, so a
10-second check does not queue behind a 30-minute job. Expected run time is the
median (p50) of this machine's local history for the ticket's exact command
(`cmdFingerprint`), else for its `(repo, lane)`, with at least 3 runs; no
history means not express. The ticket still has to pass everything else:
its own conflicts and key serialization (`maxConcurrent`), weight capacity, the
CPU gate, projection and cooldown, and memory (queue bypass, below, lifts the CPU denials). An express start is not counted against any skip
allowance above, and a sim never uses it behind a test head. Two bounds keep the
head from starving:

- at most `expressPerMinute` (default 6) express starts per minute per host
  (`express-admissions.json`);
- once the head has waited `expressHeadMaxWaitMs` (default 15 minutes), an
  express ticket starts only if it provably cannot delay the head: BRAIN-355's
  test, with the head's claim reserved for CPU and memory. A futile head (BRAIN-418,
  below: external load alone rules it out) is not protected, since nothing the
  lanes do could start it; reserving its claim would only idle the host
  (BRAIN-578).

Each express start is logged in `admission-decisions.log` as
`lane-broker-express event=express-admit`, and `lane status` marks queued
express tickets `[express]` (JSON: `express: true`). The estimates are cached in
`express-estimates.json` for 5 minutes. `expressMaxMs: 0` turns it off.

**Queue bypass** (BRAIN-756). A ticket predicted to run under `queueBypassMaxMs` (default 60000) starts
without waiting on the CPU gate, the CPU projection or the admission cooldown, so a 10-second check does not sit
behind a closed gate for minutes. `queueBypassCap` (default 0 = off; set it per machine, runners stay off until their
history supports it) bounds how many such leases are held at once.

- **Prediction**: from this machine's local history, the median of the last 20 successful runs of the ticket's exact
  command (`cmdFingerprint`) when it has at least 3, else of its command family (its first 3 words, without env
  assignments, flags, paths or files, so `pnpm test src/a.test.js` and `pnpm test` share one; leading `env ...` and
  `sh|bash|zsh|dash -c|-lc '...'` wrappers are looked through, and a command with shell syntax (`&&`, `||`, `;`, `|`,
  `>`, `<`, `$(`, backtick), a bare wrapper or a shell on a script has no family, only its exact command), under
  `queueBypassMaxMs`, and at most 3 of the last 20 runs that started (any outcome: failed, cancelled and signalled
  count) over `queueBypassMaxMs`. The lane median is never used; no history means no bypass. The table is cached in
  `express-estimates.json` for 5 minutes.
- **What it lifts**: only a `cpu-gate-closed`, `cooldown` or `projected-over-budget` denial. It still needs the ticket's
  own conflicts and `maxConcurrent` to clear, weight capacity, memory, the load gate, no pause, and no exclusive ticket
  ahead; train, release and sim lanes never bypass. An unavailable CPU sample never lifts.
- **Cap**: the leases are counted from the held leases (`queueBypass` on the lease). A bypass is refused while
  `queueBypassCap` are inside their first `queueBypassMaxMs`, or while `queueBypassCap` have outlived it, so a burst of
  mispredictions cannot keep stacking after its slots free: at most `2 x queueBypassCap - 1` are held. Every bypass lease
  is charged to the CPU projection and memory like any other, from admission, and nothing is killed or flipped when
  one outlives the window; repeat offenders lose eligibility through the over-60 s count.
- **Fairness**: a bypass yields to a waiting real push gate that would take the floor slot, and, once the head has waited
  `expressHeadMaxWaitMs` (and is not futile), is refused when the head would start with the held bypass leases drained
  (the host's busy cores less what those leases use under the gate's own open/close threshold, and the CPU projection
  without them). External load that keeps the gate shut, or a head that does not fit even then, does not refuse.
  Bypass leases do not start the admission cooldown for ordinary tickets.
- **Bound**: an eligible ticket starts at its next poll while a slot is free and it is not refused above; otherwise it keeps
  its ordinary queue place. A bypass uses no express rate or skip allowance.
- **Why not**: with `queueBypassCap` above 0, a queued ticket that does not start records why it did not take the bypass as
  `bypassRefused` on its queue record, rewritten only when the reason changes (a failed write never delays a start), with
  one `admission-decisions.log` line per change: `lane-broker-bypass-refused candidate=<id> reason=<reason> previous=<reason|none>`.
  Prediction: `no-history`, `median-over-max`, `too-many-strikes`. Trial: `not-active`, `cap-full`, `exclusive`,
  `excluded-lane`, `sim`, `exclusive-ahead`, `conflict`, `capacity`, `elastic-floor`. Admission: `yields-push-gate`,
  `yields-aged-head`, `memory`, `reason-not-lifted`, `load-gate`, `paused`. The last reason is copied onto the lease and the
  history row (`bypassRefused`) unless the ticket started by bypass; a ticket removed before the rule is reached (not in the
  queue, cap-denied sim, push hold, exclusive denial, unreadable head) keeps its last reason.

**Placement.** When every usable runner has a queue and this machine cannot admit the ticket now (typically a ticket
queued ahead), a ticket that is locally eligible and would pass the bypass (the gates it does not lift, the cap and the
prediction above, ignoring queue position and the cooldown) runs locally instead of joining the runner's queue, logged as
`queue-bypass: predicted short, not queuing on <runner>(<n>)`. The probe is optimistic: it does not evaluate the fairness
yields, so a lost slot means an ordinary local queue wait. An idle runner, a rebind and a locally ineligible ticket are unchanged.

A bypass start is logged in `admission-decisions.log` as `current=start:queue-bypass` with `bypass=1`, plus a
`lane-broker-head-block event=queue-bypass` line (expected ms, source, in-window/cap, the lifted reason). The lease and the
terminal history row carry `queueBypass: { expectedMs, source }`, and `lane status` tags a held in-window one `[bypass]`.

**Priority yield past a reserved head** (BRAIN-630). A ticket whose admitted tier is strictly higher than a
head's with a *resource* reservation (not the capacity-blocked kind) may start past it when it fits now on its own
(the normal admission checks) and the weight-capacity half of BRAIN-355's proof holds. It is decided before express, so
an express-sized gate past a protected head yields instead of being denied against the head's claim. The head keeps its
reservation and place, and a yield is not a skip against it. Starvation bound: the first `resourceSkipLimit` yields per head
(`yields` in `resource-skip-state.json`) do not reserve the head's CPU claim, since a head that cannot fit until leases
drain would otherwise exclude every push gate however far it aged; each later yield must also fit with the head's claim
reserved, as a protected express start does, so a stream of gates cannot keep the head from starting. Starts also share the
`expressPerMinute` window. Same-tier and lower-tier tickets still wait behind the head.

**Bounded idle exemption** (`resourceIdleOvershootCores`, default 1; `0`
disables): ambient load can make a large lane unsatisfiable even with nothing
running (9 cores of budget, 5.4 busy, a 4-core head projects 9.4). When the
broker is fully idle (no RUNNING **or ORPHANED** lease) and the head's only
denial is `projected-over-budget` with memory admitting, the head starts if it
overshoots the budget by at most that many cores. It needs neither a record nor
a reservation, so a lone head benefits too. The two knobs are independent:
`resourceSkipLimit: 0` turns backfill and the reservation off but does **not**
disable the exemption; only `resourceIdleOvershootCores: 0` does. The check and the lease write share
one lock transaction, so two supervisors never both exempt. macOS memory
pressure `warn` or unknown does not block it, only `critical` does (as for every
start). It is logged as `current=start:resource-idle-exempt`.

**Floor slot (BRAIN-727, push gates only since BRAIN-740).** While load outside
the broker keeps a push gate from starting, it may take the floor slot: one
local stamped push gate (a ticket submitted under a real `git push`,
BRAIN-731; a hand-run `lane run --lane prepush` is not one) (not `remote: true`, not
forced `--local`; never `sim` or exclusive). The head may take it as well as a
ticket behind a blocked head: the earliest such ticket in selection order whose
lane load (held leases charged as usual, plus the ticket itself) is within
`floorOvershootCores` (default 6; `0` disables the floor slot) of the budget and
whose memory admits. External load, CPU outside any lease, does not count
against the floor (BRAIN-627): 9-11 cores of agent and app load alone filled the
budget and starved pushes for hours, while the floor exists for exactly that case.
Ordinary lanes and hand-run tests never use it. A head waiting on a conflict
does not disable it, and the floor start spends none of the head's conflict skip allowance. A closed CPU gate is judged by the projection
alone; a push held by BRAIN-731 is never chosen. At most one floor lease exists
at a time (`floor: true` on the lease; an orphaned one counts). It spends no
skip, express or yield allowance, and is logged `floor=1` with
`current=start:floor-slot` (the event also logs `laneOvershoot`, the lane-only
overshoot that authorised it). This is what keeps a push gate moving when the
Mac's own use leaves lanes no room.
