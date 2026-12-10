-- BRAIN-3410: a runner's cpu and memory budget is stored when it claims (ld_claim's p_capacity_cpu / p_capacity_mem), so placement and idle-stop can read it, and ld_claimable_count counts what fits it.
-- Nothing is backfilled: a runner that has not claimed with a capacity (an agent before BRAIN-1099) has a NULL budget, which ld_claimable_count treats as fitting.
-- No roles are touched, so a NOCREATEROLE migrator applies this.
ALTER TABLE lane_dispatch.runners
  ADD COLUMN budget_cpu real,
  ADD COLUMN budget_mem bigint,
  ADD COLUMN budget_at timestamptz;
