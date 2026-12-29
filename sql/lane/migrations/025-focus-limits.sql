-- PKG-753: a target and a maximum of running tests per focus group. focus_limits has one item per group, null or {"target"?, "max"?}; '[]' sets none.
-- Up to 40 groups: a group ranks below 40, or below 80 while it is under its target, so urgent's 100 stays first. Only the table: the functions are in the function files.
ALTER TABLE lane_dispatch.cluster ADD COLUMN focus_limits jsonb NOT NULL DEFAULT '[]',
  DROP CONSTRAINT cluster_focus_group_count_check, ADD CONSTRAINT cluster_focus_group_count_check CHECK (focus_group_count BETWEEN 1 AND 40);
