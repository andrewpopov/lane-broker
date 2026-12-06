-- BRAIN-2082: a runner reports which requirements it satisfied, which it could not and why, and its deny list (ld_report_facts); ld_claim and ld_needed_tools read deny.
-- Nothing is backfilled: a runner that has not reported (an agent before this slice) has no facts and an empty deny, which is today's behaviour exactly.
-- No roles are touched, so a NOCREATEROLE migrator applies this.
ALTER TABLE lane_dispatch.runners
  ADD COLUMN facts text[],
  ADD COLUMN unmet jsonb,
  ADD COLUMN deny text[] NOT NULL DEFAULT '{}',
  ADD COLUMN facts_at timestamptz;
