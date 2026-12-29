-- PKG-753: a target and a maximum of running tests per focus group, and up to 40 groups. Only the table: every function is in the sql/lane function files.
-- focus_limits is [] (no limits) or one item per group, each null or {"target": n, "max": n}; ld_set_focus_groups checks the items, ld_claim reads them.
ALTER TABLE lane_dispatch.cluster ADD COLUMN focus_limits jsonb NOT NULL DEFAULT '[]' CHECK (jsonb_typeof(focus_limits) = 'array'),
  DROP CONSTRAINT cluster_focus_group_count_check, ADD CONSTRAINT cluster_focus_group_count_check CHECK (focus_group_count BETWEEN 1 AND 40);
