-- The two-argument ld_set_focus_groups of release v0.155.0 (sql/lane/functions-focus.sql before PKG-753), with its ownership and grant: what a revert of PKG-753
-- applies again. tests/lane-dispatch-focus.test.js runs the runbook's rollback with it.
CREATE OR REPLACE FUNCTION lane_dispatch.ld_set_focus_groups(p_groups jsonb, p_low_hold_s int DEFAULT 0) RETURNS jsonb
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, lane_dispatch, pg_temp AS $$
DECLARE v_count int; v_repos text[]; v_levels int[]; v_bad boolean;
BEGIN
  PERFORM lane_dispatch.ld_entry();
  IF (SELECT c.focus_off FROM lane_dispatch.cluster c WHERE c.id = 1) THEN RETURN lane_dispatch.ld_focus(); END IF;
  IF jsonb_typeof(p_groups) IS DISTINCT FROM 'array' THEN
    RAISE EXCEPTION 'the focus groups are a JSON array of 1 to 9 arrays of repo names' USING ERRCODE = '22023';
  END IF;
  v_count := jsonb_array_length(p_groups);
  IF v_count NOT BETWEEN 1 AND 9 OR EXISTS (SELECT 1 FROM jsonb_array_elements(p_groups) AS g(repos) WHERE jsonb_typeof(g.repos) <> 'array') THEN
    RAISE EXCEPTION 'the focus groups are a JSON array of 1 to 9 arrays of repo names' USING ERRCODE = '22023';
  END IF;
  IF EXISTS (SELECT 1 FROM jsonb_array_elements(p_groups) WITH ORDINALITY AS g(repos, level) WHERE g.level < v_count AND jsonb_array_length(g.repos) = 0) THEN
    RAISE EXCEPTION 'only the last focus group may be empty' USING ERRCODE = '22023';
  END IF;
  SELECT coalesce(array_agg(lower(r.repo #>> '{}') ORDER BY g.level, r.n), '{}'), coalesce(array_agg(g.level::int ORDER BY g.level, r.n), '{}'),
         coalesce(bool_or(jsonb_typeof(r.repo) <> 'string' OR (r.repo #>> '{}') !~ '\S' OR length(r.repo #>> '{}') > 200), false)
    INTO v_repos, v_levels, v_bad
    FROM jsonb_array_elements(p_groups) WITH ORDINALITY AS g(repos, level) CROSS JOIN LATERAL jsonb_array_elements(g.repos) WITH ORDINALITY AS r(repo, n);
  IF v_bad OR cardinality(v_repos) > 4000 THEN
    RAISE EXCEPTION 'the focus list is at most 4000 repo names or work keys of 1 to 200 characters' USING ERRCODE = '22023';
  END IF;
  IF cardinality(v_repos) <> (SELECT count(DISTINCT g.repo) FROM unnest(v_repos) AS g(repo)) THEN
    RAISE EXCEPTION 'a repo is in the focus list at most once' USING ERRCODE = '22023';
  END IF;
  IF p_low_hold_s IS NULL OR p_low_hold_s < 0 THEN
    RAISE EXCEPTION 'the low hold is 0 or more seconds' USING ERRCODE = '22023';
  END IF;
  -- an older ld_claim would ignore the groups
  IF EXISTS (SELECT 1 FROM pg_proc f WHERE f.pronamespace = 'lane_dispatch'::regnamespace AND f.proname = 'ld_claim' AND f.prosrc NOT LIKE '%focus_levels%') THEN
    RAISE EXCEPTION 'the installed ld_claim does not read focus_levels, so focus groups would do nothing: apply the sql/lane function files first (applyMigrations)' USING ERRCODE = '55000';
  END IF;
  -- an older release's functions.sql, applied over this file, reads the groups but ranks by repo alone
  IF EXISTS (SELECT 1 FROM unnest(v_repos) AS g(repo) WHERE strpos(g.repo, '/') = 0)
     AND EXISTS (SELECT 1 FROM pg_proc f WHERE f.pronamespace = 'lane_dispatch'::regnamespace AND f.proname = 'ld_claim' AND f.prosrc NOT LIKE '%focus_name(%') THEN
    RAISE EXCEPTION 'the installed ld_claim does not read work keys, so those entries would do nothing: apply the sql/lane function files first (applyMigrations)' USING ERRCODE = '55000';
  END IF;
  UPDATE lane_dispatch.cluster SET focus_repos = v_repos, focus_levels = v_levels, focus_group_count = v_count, focus_low_hold_s = p_low_hold_s, focus_set_at = lane_dispatch.now()
   WHERE id = 1 AND NOT focus_off;
  RETURN lane_dispatch.ld_focus();
END $$;
ALTER FUNCTION lane_dispatch.ld_set_focus_groups(jsonb, int) OWNER TO lane_definer;
REVOKE ALL ON FUNCTION lane_dispatch.ld_set_focus_groups(jsonb, int) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION lane_dispatch.ld_set_focus_groups(jsonb, int) TO lane_admin;
