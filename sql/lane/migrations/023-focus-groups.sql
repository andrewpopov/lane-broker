-- PKG-702: the focus list is up to nine ordered groups (focus_levels runs parallel to focus_repos, 1 = first), a waiting low may be held behind every non-low
-- of its group, and an admin can switch the list off. focus_group_count is kept because an empty last group is in no level: without it, two groups could not be told from two and an empty third.
ALTER TABLE lane_dispatch.cluster ADD COLUMN focus_levels int[] NOT NULL DEFAULT '{}', ADD COLUMN focus_group_count int NOT NULL DEFAULT 1 CHECK (focus_group_count BETWEEN 1 AND 9),
  ADD COLUMN focus_low_hold_s int NOT NULL DEFAULT 0 CHECK (focus_low_hold_s >= 0), ADD COLUMN focus_off boolean NOT NULL DEFAULT false;
UPDATE lane_dispatch.cluster SET focus_levels = array_fill(1, ARRAY[cardinality(focus_repos)]);

CREATE OR REPLACE FUNCTION lane_dispatch.ld_focus() RETURNS jsonb
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, lane_dispatch, pg_temp AS $$
BEGIN
  PERFORM lane_dispatch.ld_entry();
  RETURN (SELECT jsonb_build_object('repos', to_jsonb(c.focus_repos), 'set_at', c.focus_set_at,
                   'active', NOT c.focus_off AND cardinality(c.focus_repos) > 0 AND coalesce(c.focus_set_at > lane_dispatch.now() - make_interval(secs => c.focus_ttl_s), false),
                   'age_s', floor(extract(epoch FROM lane_dispatch.now() - c.focus_set_at))::bigint,
                   'groups', CASE WHEN cardinality(c.focus_repos) = 0 THEN '[]'::jsonb WHEN c.focus_group_count = 1 THEN jsonb_build_array(to_jsonb(c.focus_repos)) ELSE
                     (SELECT jsonb_agg(coalesce((SELECT jsonb_agg(c.focus_repos[i] ORDER BY i) FROM generate_subscripts(c.focus_repos, 1) AS i WHERE c.focus_levels[i] = level), '[]'::jsonb) ORDER BY level)
                        FROM generate_series(1, c.focus_group_count) AS level) END,
                   'low_hold_s', c.focus_low_hold_s, 'off', c.focus_off)
            FROM lane_dispatch.cluster c WHERE c.id = 1);
END $$;

-- Replaces the whole list with one group and no low hold; '{}' clears it. Changes nothing while the list is switched off.
CREATE OR REPLACE FUNCTION lane_dispatch.ld_set_focus(p_repos text[]) RETURNS jsonb
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, lane_dispatch, pg_temp AS $$
BEGIN
  PERFORM lane_dispatch.ld_entry();
  IF (SELECT c.focus_off FROM lane_dispatch.cluster c WHERE c.id = 1) THEN RETURN lane_dispatch.ld_focus(); END IF;
  IF p_repos IS NULL OR cardinality(p_repos) > 32 OR EXISTS (SELECT 1 FROM unnest(p_repos) AS g(repo) WHERE coalesce(g.repo !~ '\S', true) OR length(g.repo) > 200) THEN
    RAISE EXCEPTION 'the focus list is at most 32 repo names of 1 to 200 characters' USING ERRCODE = '22023';
  END IF;
  -- this migration commits before functions.sql is re-applied, and an older ld_claim would ignore the list
  IF EXISTS (SELECT 1 FROM pg_proc f WHERE f.pronamespace = 'lane_dispatch'::regnamespace AND f.proname = 'ld_claim' AND f.prosrc NOT LIKE '%focus_repos%') THEN
    RAISE EXCEPTION 'the installed ld_claim does not read focus_repos, so a focus list would do nothing: apply sql/lane/functions.sql first' USING ERRCODE = '55000';
  END IF;
  UPDATE lane_dispatch.cluster SET focus_repos = ARRAY(SELECT lower(g.repo) FROM unnest(p_repos) AS g(repo)), focus_levels = array_fill(1, ARRAY[cardinality(p_repos)]),
         focus_group_count = 1, focus_low_hold_s = 0, focus_set_at = lane_dispatch.now() WHERE id = 1 AND NOT focus_off;
  RETURN lane_dispatch.ld_focus();
END $$;

-- Replaces the whole list with ordered groups, [["a/b","c/d"],["e/f"]], first group first; only the last may be empty. Changes nothing while the list is switched off.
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
  IF v_bad OR cardinality(v_repos) > 64 THEN
    RAISE EXCEPTION 'the focus list is at most 64 repo names of 1 to 200 characters' USING ERRCODE = '22023';
  END IF;
  IF cardinality(v_repos) <> (SELECT count(DISTINCT g.repo) FROM unnest(v_repos) AS g(repo)) THEN
    RAISE EXCEPTION 'a repo is in the focus list at most once' USING ERRCODE = '22023';
  END IF;
  IF p_low_hold_s IS NULL OR p_low_hold_s < 0 THEN
    RAISE EXCEPTION 'the low hold is 0 or more seconds' USING ERRCODE = '22023';
  END IF;
  -- this migration commits before functions.sql is re-applied, and an older ld_claim would ignore the groups
  IF EXISTS (SELECT 1 FROM pg_proc f WHERE f.pronamespace = 'lane_dispatch'::regnamespace AND f.proname = 'ld_claim' AND f.prosrc NOT LIKE '%focus_levels%') THEN
    RAISE EXCEPTION 'the installed ld_claim does not read focus_levels, so focus groups would do nothing: apply sql/lane/functions.sql first' USING ERRCODE = '55000';
  END IF;
  UPDATE lane_dispatch.cluster SET focus_repos = v_repos, focus_levels = v_levels, focus_group_count = v_count, focus_low_hold_s = p_low_hold_s, focus_set_at = lane_dispatch.now()
   WHERE id = 1 AND NOT focus_off;
  RETURN lane_dispatch.ld_focus();
END $$;
REVOKE ALL ON FUNCTION lane_dispatch.ld_set_focus_groups(jsonb, int) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION lane_dispatch.ld_set_focus_groups(jsonb, int) TO lane_admin;

-- true clears the list and makes both set functions change nothing, so an hourly publisher cannot bring it back; false lets them set it again.
CREATE OR REPLACE FUNCTION lane_dispatch.ld_focus_off(p_off boolean) RETURNS jsonb
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, lane_dispatch, pg_temp AS $$
BEGIN
  PERFORM lane_dispatch.ld_entry();
  IF p_off IS NULL THEN
    RAISE EXCEPTION 'the focus switch is true or false' USING ERRCODE = '22023';
  END IF;
  UPDATE lane_dispatch.cluster SET focus_off = p_off WHERE id = 1;
  IF p_off THEN
    UPDATE lane_dispatch.cluster SET focus_repos = '{}', focus_levels = '{}', focus_group_count = 1, focus_low_hold_s = 0 WHERE id = 1;
  END IF;
  RETURN lane_dispatch.ld_focus();
END $$;
REVOKE ALL ON FUNCTION lane_dispatch.ld_focus_off(boolean) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION lane_dispatch.ld_focus_off(boolean) TO lane_admin;
