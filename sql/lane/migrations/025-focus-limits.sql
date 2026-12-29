-- PKG-753: a target and a maximum of running tests per focus group, one item per group ([] = none), and up to 40 groups.
-- Only the table: ld_focus, the setters and ld_claim's use of the limits are in sql/lane/functions-focus.sql and functions.sql.
ALTER TABLE lane_dispatch.cluster ADD COLUMN focus_limits jsonb NOT NULL DEFAULT '[]';
ALTER TABLE lane_dispatch.cluster DROP CONSTRAINT cluster_focus_group_count_check,
  ADD CONSTRAINT cluster_focus_group_count_check CHECK (focus_group_count BETWEEN 1 AND 40);
