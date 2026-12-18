---
kind: reference
summary: "The lane report subcommands: cost, losses, phases and placement"
---
# Reports

### Gate-cost scorecard: `lane report cost` (BRAIN-529)

Per repo and window `[since, until)` (UTC, one frozen cutoff for history rows by `startedAt`, the
merge-train journal `~/.cache/merge-train/<repo>/journal.jsonl` and PRs): testing cost per landed PR by
spend class (`gate` = lane `prepush`; `train-batch`; `master-verify` = lane ids of journal `lane-start`
events whose `runId` starts `master-`; `ad-hoc` = the rest, plus TOTAL), reported as reserved core-min
(run x granted cores, else declared, else weight), measured CPU-seconds (rows that carry `cpuSeconds`),
wall-min and wait-min. A remote row's run time is `runMs` (`endedAt - startedAt` includes result
delivery). The PR denominator is the union of GitHub merged PRs, GitHub closed PRs labelled
`train-landed`, and journal `landed` events, with the reconciliation counts printed. Latency is first
journal `enqueue` (an eject keeps it; `remove`/`drop` resets it) to `landed`: p50/p90/max, unfinished PRs
listed apart. `--prs` takes `gh pr list --json number,mergedAt,closedAt,labels` output: run it with
`--state merged --search 'merged:>=<since>'` and again with `--state closed --label train-landed
--search 'closed:>=<since>'`, concatenate the arrays, and pass one file per repo (`repo=file,...`).

### Runner losses: `lane report losses` (BRAIN-350)

`lane report losses --since <iso> --until <iso> [--repo <a[,b]>] [--history <file>] [--json]` reads the history rows in
`[since, until)` (by `startedAt`; every repo unless `--repo`) and prints, per runner: settled-lost rows by `reason` with the
lane-hours spent before settling (`endedAt - startedAt`), re-dispatched rows by `redispatchReason` (one per runner in
`redispatchedFrom`), and local fallbacks by `localReason: fallback:<reason>`, plus a total line. Rows without these fields are ignored.

### Where a remote run spends its time: `lane report phases` (BRAIN-530)

`lane report phases --repo <a[,b]> --since <iso> --until <iso> [--history <file>] [--json]` reads the
`remotePhasesMs` of every remote history row in `[since, until)` (by `startedAt`) and prints, per runner,
the median and p90 of each phase (`uploadMs`, `queuedMs`, `snapshotMs`, `depsMs`, `setupMs`, `commandMs`,
`artifactsMs`, `artifactReturnMs`), the deps-cache outcome counts (`hit`/`miss`/`skip`, from the row's
`depsCache`), and the overhead share: (`snapshotMs` + `depsMs` + `setupMs`) / (that + `commandMs` +
`artifactsMs`), summed over the runner's rows. Use it to tell cold setup (high share, `miss` outcomes) from
a slow CPU (a large `commandMs` with a low share) from contention (a large `queuedMs`). A row from a
runner that predates a phase is left out of that phase's stats (an old runner's `setupMs` holds deps and setup,
so the share still counts it once); a row with no `remotePhasesMs` is not counted. `lane status` is unchanged.

### How accurate the finish model is: `lane report placement` (BRAIN-899)

`lane report placement --since <iso> [--until <iso>] [--history <file>] [--json]` (`--until` defaults to now) reads the
`placement` every scored remote dispatch records — the prediction of the FINAL dispatch of that attempt, so a rebind, a
rebalance move or a re-dispatch is measured against the runner it actually ended on — and joins it to what that same dispatch
saw: `remotePhasesMs.queuedMs` for the wait and `runMs` for the run. Per runner it prints the sample count, the median
predicted and actual wait and run, the median predicted/actual ratio, and how many predictions were over 2x or under 2x their
actual. The ratio pads both sides by 30 s, so a runner that admitted a ticket instantly is still measurable instead of dividing
by zero. A row whose `placement.runner` is not the runner that ran it, a local row, a row with no `placement`, a repeated id and
anything outside `[since, until)` (by `startedAt`) are not counted. A run that did not exit 0 is counted as `non-green` and left
out of the run stats — it says nothing about how long the command takes — but its wait still counts, because it waited however
it ended. A ratio consistently above 1 means the model is over-predicting that runner's wait (it loses placements it would have
won); below 1 means it is under-predicting (it wins placements that then queue).
