---
kind: reference
summary: Elastic CPU claims, right-sized requests and the unapproved CPU cap
---
# CPU claims

### Elastic CPU claims (`minCpuCores`)

A lane may declare `"minCpuCores": <n>` (a positive number, at most its
`cpuCores`, or its `weight` when `cpuCores` is unset; both `cpuCores` and
`minCpuCores` are capped at 1024; a config that violates this is refused by
name, including through an `undeclaredLanes` template). Without it, nothing below applies and every
decision is byte-for-byte what it was.

If the lane's full `cpuCores` does not fit but the CPU projection
(`projected-over-budget`, memory fine) is the ONLY thing denying it, admission
re-runs the complete predicate at each smaller INTEGER claim: from the largest
integer below `cpuCores` that also fits the CPU headroom the full-claim
evaluation measured, down to `ceil(minCpuCores)` (a fractional floor rounds up;
a grant is never fractional and never below the floor), over the same held leases, sample, gate and cooldown, and
admits at the first that passes. Nothing else is ever relaxed: a memory,
conflict, weight-capacity, load-gate, closed-CPU-gate, cooldown, pause or
unavailable-sample denial waits exactly as before, memory is always reserved at
the full declared `memoryBytes`, and `weight` always counts in full (a partial
grant frees no capacity slots; the conservative choice, since `weight` is the
exclusivity unit and not a CPU measure). If even `minCpuCores` does not fit, the
lane waits with the same `projected-over-budget` denial (and the existing
backfill, reservation and idle-exemption behaviour, which judge the full
claim). Active `schedulerMode` only; shadow never denies, so it never relaxes.

An elastic grant never exceeds this host's CPU budget (BRAIN-362). In active mode the
claim an elastic ticket is evaluated and charged at is capped at `floor(budget)`
(`capElasticClaim`), so every admission path that admits
the full claim (a cold sample, the idle exemption, a plain fit) grants at most that,
and the lease, history and the child's `LANE_BROKER_CPU_CORES` report it. The
lease keeps the declared `cpuCores` beside the grant. Because grants are whole
cores, `lane run` also refuses at once (exit 64, the usual budget message) an
elastic lane whose smallest grant, `ceil(minCpuCores)`, exceeds `floor(budget)`
(e.g. a floor of 3.2 on a 3.4-core budget), since it could never start. A
non-elastic claim over the budget is refused as before, never capped; a
non-elastic fractional claim is charged as-is and is unaffected. A budget that
shrinks after `lane run` accepted the ticket, below its floor or to under one
core, never caps the claim below `ceil(minCpuCores)` (or to zero): the ticket is
denied `elastic-below-floor` before any exemption (cold sample, idle overshoot)
could admit its full claim, and keeps waiting in case the budget grows back. As the
queue head it is recorded futile (BRAIN-418), so it holds no reservation and smaller
tickets backfill past it. The queue record keeps the declared claim; the cap is
applied where the scheduler and `lane status` read it, against the budget at that
moment, so a budget that grows back raises the grant too.

The lease records `grantedCpuCores` and keeps `resources.cpuCores` as the
declaration. Everything that charges a lease's CPU uses the grant: the CPU
projection (including settled demand, BRAIN-354), safe-backfill head
reservations (BRAIN-355), `lane status`, and `history.jsonl`
(`grantedCpuCores`, additive beside `resources`) and on the result
(`result.json`). The lease, status entry and `result.json` carry the grant only for lanes that declare
`minCpuCores`; since BRAIN-425 every history row records `grantedCpuCores` (the declaration for a non-elastic lane). The child gets the grant in
`LANE_BROKER_CPU_CORES`, so a test runner sizing its workers from it uses what
it was actually given. `lane status` marks a short grant on its RUNNING line
(`cpu=2/4 (elastic)`), and the admission log line gains `declaredCpu=` and an
`elastic-grant` event only when a grant was reduced.

Queue fairness: an elastic head is granted a partial claim when it reaches the
head (the point of the feature). Backfill never uses elasticity to get ahead:
resource-backfill selection still requires the candidate's FULL claim to fit
the head's denial headroom, a reserved head refuses every backfill candidate
regardless, and a safe backfill (BRAIN-355) is judged with the blocked head's
full claim already reserved, so a smaller grant cannot delay the head.

Remote: a runner applies the same admission (it is the same code). The submitter
sends `minCpuCores` in the exec header (only for an elastic lane), and the
runner's grant comes back as an additive `grantedCpuCores` on the remote result,
so the submitter's result and history record it too. `remote-probe` advertises
the `elastic-claims/1` capability and reports `reservedCpuCores` (grants, not
declarations). The client's static "never fits" runner check uses the floor only
for a runner that advertises `elastic-claims/1`; any other (older) runner is
judged on the FULL claim, since it would be dispatched the full claim and refuse
it terminally (exit 64) if its budget is smaller. Upgrade runners before relying
on elasticity.

Pull dispatch (BRAIN-1099, queue migration 009): the ticket carries the floor as
`tickets.min_cpu_cores` (only when it is below `cpuCores`). Until the ticket has
waited `lane_dispatch.cluster.elastic_floor_after_s` (default 600, 10 min; set it with
`UPDATE lane_dispatch.cluster SET elastic_floor_after_s = <seconds>`) `ld_claim`
needs its full `cpuCores`; after that it needs `ceil(min_cpu_cores)`, and a runner
whose free CPU is between the two claims it at the largest integer that fits
(`tickets.claimed_cpu_cores`, answered as the claim's `cpu_cores`). The agent passes
that grant to `lane remote-exec --claim-cpu-cores <k>`, which runs the ticket with
`cpuCores` k and the floor kept below it; the runner's own admission then decides the
final grant (it may shrink further, never below the floor), which is what the child
sees as `LANE_BROKER_CPU_CORES`. A full fit keeps the declared claim.

**Aged-head reservation on pull (BRAIN-1099).** `ld_claim` takes two optional
arguments, the CPU and memory this runner could offer once its own claims end
(its free figures plus what those claims hold, CPU capped at `cpuBudgetCores`;
outside load stays counted). A claimed simulation's cores are added back only
while a lease holds them (PKG-697); unleased, they were never taken off the free
figure. Under an enforced bosun grant, which charges every live claim, this
host's own figure is added back that way and then capped at the grant's free
CPU plus what the claims hold. An agent sends them only when `ld_register` answers
`head_reserve: true`, so a new agent keeps claiming from a queue still at schema 8.
The head is the top ticket this runner could ever fit (same eligibility and order
as the claim; a static test pins the two queries together). When it has waited
`age_horizon_s` (60 min), does not fit now, and the runner holds at least one
claim of its own, the answer is `{status: 'none', reserved_for: <id>}`: nothing
smaller is backfilled past it, and the freed cores go to the head. A head too big
for a runner on CPU or memory is passed over there, so a large head never wedges a
small runner and the next aged ticket that runner could fit is reserved instead. A
runner with nothing of its own running never holds (the head is futile there, as
BRAIN-418 judges a head on a drained host), so no runner is idled indefinitely.
The hold also needs room that can come free soon (PKG-745, queue migration 024). A
claim of this runner's whose run began `reserve_run_s` (cluster, 1,800 s) ago or
earlier, counted from `started_at` or else its claim, is old: it promises nothing.
The head must fit, on processors and memory, the larger of free plus the young
claims and capacity less the old claims (memory: the first alone when no memory
capacity is sent, and a head short of free memory is then already passed over when
the head is picked), and on weight the free weight plus the young claims' weight,
compared at 4 decimals.
Otherwise the runner takes the ticket that fits now, and the Postgres log gets
`reserve-soon: runner <host> does not wait for head <id>: no room soon for <what>`.
A head that has waited 12 times `reserve_run_s` (6 hours, from `created_at`) is
held for whatever runs, so small tests cannot take turns past it for ever; the
rule covers a focus-group hold too, and `reserve_run_s = 0` gives the old rule
back. Its test is `tests/lane-dispatch-reserve-soon.test.js`. An
agent at 0.105 or older sends no capacity and never holds back. `lane status` on the
runner names the ticket it is holding for ([lane status](cli.md#lane-status)).

**Weight-aware claims and requeue (BRAIN-1106, queue migration 010).** The capacity an
agent sends gains the broker's free weight and its per-ticket weight limit
(`max(1, min(maxLaneWeight, floor(capacity / 2)))`), sent only when `ld_register` answers
`claim_weight: true`. Free weight is the broker capacity less held leases, its queued
tickets and every execution whose lane has neither a lease nor a queue record yet
(fetching, or preparing the snapshot, git and deps), each charged at the limit. `ld_claim`
offers only a ticket whose `header.weight` (absent or not a number counts 0, capped at the
limit) fits, so a claim is made only for work the broker can start now. The aged head must fit
the weight now as well as cores and memory, or the answer is `reserved_for`, but only while
the weight can come free soon by the same rule (free weight plus the young claims' weight); its age is the
credited age (a ticket with `ages = false` never reserves) and it is picked in claim order,
so a fresh priority-9 ticket outranks an aged low one. A ticket whose
local supervisor died before the broker admitted it (`supervisor-died-while-queued`,
`neverStarted`) is requeued by `ld_finish` at most 3 times, with the release backoff and a
cleared token, so a late call of the old attempt is fenced; after that it finishes
`unfinished` with `requeuesExhausted: true`.

### Right-sized CPU requests (`rightSizeFromHistory`)

A lane's declared `cpuCores` is usually a ceiling, not what it uses (24 h of runs: the median run used about 68% of its
reserved cores), and a runner refuses work while the reservations, not the busy cores, fill its budget. So once a
(repo, lane) has **5 finished runs with `observedCpu`** in the last 14 days (most recent 50; a run counts once it has 3 heartbeat samples, so
short ad-hoc runs count), `lane run` requests

    target = ceil(p90 of per-run mean cores x 1.2), clamped to [minCpuCores or 1, declared cpuCores]

instead of the declaration. The request is what admission charges, what the lease and the history row record as
`grantedCpuCores`, what a remote runner is asked to reserve, and what the child sees in `LANE_BROKER_CPU_CORES`. Elastic grants
still apply below it, down to `minCpuCores`. A run granted less than it requested counts at its requested-equivalent
(`mean / granted x requested`), so a throttled run cannot talk the lane down further. With fewer than 5 samples nothing changes.

Never right-sized: an explicit `--cpu`, an `exclusive` lane, a lane with `rightSize: false`, and every lane when the global
`rightSizeFromHistory` is `false` (default `true`). Weight is untouched; memory is learned separately, below. Because the request follows the grant, a
lane whose workers size from `LANE_BROKER_CPU_CORES` can only drift down while its p90 mean stays under the request divided by 1.2;
set `rightSize: false` (or `--cpu`) on a lane that must keep its declared width.

`lane status` shows `cpu <declared>→<granted> (right-sized)` on a running lease; `--json` carries `declaredCpuCores`,
`grantedCpuCores` and `rightSized`. The history row records `requestedCpuCores` (what admission was asked for) and, only
when it differs from the declaration, `declaredCpuCores`. `lane suggest` reads `resources.cpuCores`, which is now the right-sized
request, so its `declared=` column shows that request once a lane is right-sized.

#### Learned memory (PKG-716)

The machine that runs a test sizes its memory reservation, when it starts the run, from what that lane used **on that
machine** before. Placement does not change: the queue, a runner's claim and admission all use the declared memory, so a
learned figure never makes the ticket itself wait or be refused.

    learned = 1.15 x the highest cgroup memory peak of the lane's last 50 passing local runs in 14 days, at least 512 MiB

It needs 5 such runs, each with 3 or more heartbeat readings. RSS never counts, so a machine with no cgroup peak (a Mac)
learns nothing. When the broker grants the run it writes the figure on the lease as `learnedMemoryBytes`; every reader of a
held lease's memory (`leaseResources`) then charges it. A smaller figure always applies. A larger one applies only up to the
room left after every running ticket and every other ticket in this machine's queue (also those held back for now), each at
its own memory, and never below the declared figure. A lane that, in the window, failed with a peak above its figure, or was
killed (SIGKILL, exit 137, its group reaped or `memory-killed`) without a cgroup peak, keeps at least the declared figure. The event `memory-learned`
in the admission log shows `declared`, `learned` and `granted`. The history row, `lane status` and the command's
`LANE_BROKER_MEMORY_BYTES` keep the declared figure, and a nested `lane run` is compared with the parent's declared memory.

Not learned: a sim, an exclusive run, a memory that is not the lane's own declared one (`--memory`, or a larger retry; a
`--memory` equal to the declaration counts as declared), a lane with `rightSize: false`, shadow mode, and every lane when
`rightSizeFromHistory` is `false` (also when it is turned off while the ticket waits). It reads the same history snapshot as
history-informed CPU, so it needs `historyDemandEnabled`, but re-reads its memory figures as soon as the history changes. Turn it off on a machine with `rightSizeFromHistory: false`, which
also stops CPU right-sizing. Nothing kills a run at its reservation, so the over-budget shadow (`src/over-budget.js`) may
note more runs above their reservation and still stops none.

After a memory kill (PKG-719). When a run in the window ended as `memory-killed` with a cgroup peak, later leases of the
lane on that machine hold at least 1.5 x that peak (the largest such figure), also before 5 passing runs are known. A raise
still stops at the room left; with no other learned figure the lane never goes below its declared memory. RSS never sets
this floor. Placement keeps the declared memory.

A waiting `lane run` whose run ends as `memory-killed` also runs the command once more, as a new ticket with its own
history row, with `--memory` set to at least 1.5 x the peak and at least one byte over the first reservation (so no machine
learns the retry down). A line before it says how much it asks for; a line after it says whether it passed, was killed
again or failed otherwise. There is never a third run, and no other failure (a plain failure, exit 137 alone, a lost run)
is retried. Both runs share one `--timeout`. If the time has already run out after the first run, there is no retry.
The second run supplies the exit code. If the caller's timeout expires while the second run is queued or running,
`lane run` returns 75 and the ticket may still be live. Use `lane wait` to follow it. Cancellation returns 130.

The retry is bounded by this machine's whole memory budget (total memory less `memoryReserveBytes`), even for a run
that may go to a runner. If 1.5 x the peak is above that budget, `lane run` reports why it skips the retry. An active
runner can reject a request above its own budget during preflight. A pull ticket that stays unclaimed can be withdrawn
when its configured [queue timeout](pull-transport.md) expires. No retry for `--detach`, `--id`, `--json`,
`--dispatch-key`, `--memory`, an exclusive run (the flag or the lane's `exclusive`), a sim, a nested run
(`LANE_BROKER_LEASE` set), a lane with `rightSize: false`, or when `rightSizeFromHistory` is `false`. A test that writes
outside its checkout may do so twice. A run whose main process was killed usually keeps no reason (see
[runner-resources.md](runner-resources.md)), so it is not retried.

A runner's capacity report (`claimCapacity`) counts what the leases that stay hold, not the declared memory of its own
claims, so a lowered or raised lease is offered right; with `lanePull.budgetEnforce` it is also capped at bosun's free
memory plus the declared memory of those claims, and at bosun's ceiling. A runner that cannot read that memory in time
claims nothing that round.

#### Learned processor count (PKG-735)

With `cpuLearning: "on"` (default `"off"`, live reload), a run that has settled is counted at what its lane **usually**
uses on this machine, not at its own short peaks:

    usual   = p90 of the mean cores of the lane's last 50 counted local runs in 14 days, from 5 such runs
    counted = max(min(booking, max(booking x max(0.5, settledDemandFloorFraction), usual)), own mean of the window)

A run counts toward `usual` when it completed, ran here and was granted all it requested, and has 3 or more readings;
runs that do not count are left out before the last 50 are taken. On a pull runner, "requested" is the ticket's size before
the queue's smaller grant, kept on the history row as `submittedCpuCores`. A pull row without that field (written by an
older version) may have been shrunk, so it is not counted, here or in history-informed CPU. A row with no `ranOn` record at all
(older still) cannot say whether it was a pull run, so it does not count toward `usual`. The figure is kept per repo and plain lane name, so
`Unit Tests` and `Unit_Tests` (one lane key) never share it; an ad-hoc lane uses the lane it inherits (`configLane`).
The own mean is over the kept readings (at most 64) of the last `settledDemandWindowMs`, so a busier run counts higher,
also above its booking.

The run is settled after the longer of 2 minutes and `settledDemandSettleMs`, with a fresh reading and 2 readings in
the window, and only while `settledDemandEnabled` is `true`. Sims, exclusive runs, lanes without a usual figure, a
history read 5 or more minutes old, and a lease naming neither `lane` nor `configLane` keep today's count. The half-booking
minimum is taken before the priority discount (`preemptibleShare`), which applies as before.

Only the count changes. The run's CPU limit and its grant stay as admitted, so no run is slowed by its own limit; the freed
count lets another run start beside it. A runner's `claimCapacity` adds back what admission charged each of its leased claims, not
their claimed cores, to the free figure before it is clamped to zero. Both come from one projection (one reading, one
time), so it offers no more than can become free. With no measurement, nothing is learned there and claimed cores are added back. It reads the same history snapshot as
history-informed CPU but does not need `historyDemandEnabled`. Turn it off with `cpuLearning: "off"` in `config.json` or
an overlay; running processes pick it up without a restart. The admission log marks such a lease `(learned)`.

### Unapproved CPU cap (`maxUnapprovedCpuCores`)

A request is **approved** at its declared `cpuCores` only when that lane is explicitly declared under `lanes` in the repo's
**committed** `.lane-broker.json` (`git show HEAD:.lane-broker.json` from the checkout root). Everything else is capped, client side, to
`max(committed cpuCores for that lane, maxUnapprovedCpuCores)`: an undeclared or ad-hoc lane (an `undeclaredLanes.as` template's size is not
approval for an ad-hoc name), `--cpu` above the committed declaration, a working-tree config that raises a lane above HEAD, and any run with no git
or no committed file. `maxUnapprovedCpuCores` is a global config key (positive number, default 4). The cap applies to `cpuCores`, and to
`minCpuCores` when it would exceed the capped claim, before right-sizing. Each cap writes one stderr line, for example
`lane run: cpu 9 -> 4 (lane "zirk812": lane "zirk812" is not declared in the committed .lane-broker.json; maxUnapprovedCpuCores 4)`.

An exclusive run is not capped (it claims the whole budget by design). A runner never re-caps: the cores in a `lane remote-exec` header were
already capped by the submitting client, and the runner's snapshot has no git.
