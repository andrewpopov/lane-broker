-- PKG-752: the focus list's functions, split out of functions.sql. src/lane-db.js applies this file right after functions.sql, in the same transaction,
-- on every install, so a definition here wins over the one in a migration. This file sets the ownership and grants of what it defines.

-- PKG-702: ld_claim's first order term: priority 9, then focus group 1, 2, ...; a repo in no group ranks 0. With more than one group the last one ranks 0 too
-- (it is "everyone else", and may be empty); a single group ranks 1. With an empty focus list it repeats what eff_score already does.
-- The three-argument form stays: an ld_claim already running while this file is applied still calls it.
CREATE OR REPLACE FUNCTION lane_dispatch.focus_rank(p_priority int, p_repo_name text, p_focus text[]) RETURNS int
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, lane_dispatch, pg_temp AS $$
BEGIN
  RETURN CASE WHEN p_priority >= 9 THEN 2 WHEN lower(p_repo_name) = ANY (p_focus) THEN 1 ELSE 0 END;
END $$;
CREATE OR REPLACE FUNCTION lane_dispatch.focus_rank(p_priority int, p_repo_name text, p_focus text[], p_levels int[], p_groups int) RETURNS int
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, lane_dispatch, pg_temp AS $$
BEGIN
  RETURN CASE WHEN p_priority >= 9 THEN 10
              WHEN p_groups = 1 THEN CASE WHEN lower(p_repo_name) = ANY (p_focus) THEN 1 ELSE 0 END
              ELSE coalesce(p_groups - p_levels[array_position(p_focus, lower(p_repo_name))], 0) END;
END $$;

-- PKG-752: the name a ticket is ranked by: its work key (header.work, a ticket key or a fleet task id) when the focus list names it, else its repo.
-- A list entry with no '/' is a work key; a work key with a '/' is never one, so a header cannot take a repo's place.
CREATE OR REPLACE FUNCTION lane_dispatch.focus_name(p_header jsonb, p_focus text[]) RETURNS text
LANGUAGE plpgsql IMMUTABLE SECURITY DEFINER SET search_path = pg_catalog, lane_dispatch, pg_temp AS $$
DECLARE v_work text := lower(p_header->>'work');
BEGIN
  RETURN CASE WHEN strpos(v_work, '/') = 0 AND v_work = ANY (p_focus) THEN v_work ELSE lane_dispatch.ticket_repo(p_header) END;
END $$;

-- BRAIN-5953: ld_claim's first order term. While a list is in force, a test whose credited wait has reached starve_horizon_s ranks with the first group.
CREATE OR REPLACE FUNCTION lane_dispatch.claim_rank(p_priority int, p_header jsonb, p_ages boolean, p_created_at timestamptz, p_now timestamptz, p_focus text[], p_levels int[], p_groups int) RETURNS int
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, lane_dispatch, pg_temp AS $$
DECLARE v_rank int := lane_dispatch.focus_rank(p_priority, lane_dispatch.focus_name(p_header, p_focus), p_focus, p_levels, p_groups);
BEGIN
  IF cardinality(p_focus) > 0 AND p_ages AND extract(epoch FROM p_now - p_created_at) >= lane_dispatch.starve_horizon_s() THEN
    RETURN greatest(v_rank, p_groups - 1, 1);
  END IF;
  RETURN v_rank;
END $$;

-- Replaces the whole list with ordered groups, [["a/b","c/d"],["e/f"]], first group first; only the last may be empty. Changes nothing while the list is switched off.
-- An entry is a repo name or a work key (PKG-752); 023 allowed 64 entries, this definition replaces it with 4000.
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
  -- an older release's functions.sql, applied over this file, reads the groups but may rank by repo alone
  IF EXISTS (SELECT 1 FROM unnest(v_repos) AS g(repo) WHERE strpos(g.repo, '/') = 0)
     AND EXISTS (SELECT 1 FROM pg_proc f WHERE f.pronamespace = 'lane_dispatch'::regnamespace AND f.proname = 'ld_claim' AND f.prosrc NOT LIKE '%claim_rank(%' AND f.prosrc NOT LIKE '%focus_name(%') THEN
    RAISE EXCEPTION 'the installed ld_claim does not read work keys, so those entries would do nothing: apply the sql/lane function files first (applyMigrations)' USING ERRCODE = '55000';
  END IF;
  UPDATE lane_dispatch.cluster SET focus_repos = v_repos, focus_levels = v_levels, focus_group_count = v_count, focus_low_hold_s = p_low_hold_s, focus_set_at = lane_dispatch.now()
   WHERE id = 1 AND NOT focus_off;
  RETURN lane_dispatch.ld_focus();
END $$;

-- Ownership and grants of this file's functions, as functions.sql's loop sets them for its own: owned by lane_definer, none executable by PUBLIC.
ALTER FUNCTION lane_dispatch.focus_rank(int, text, text[]) OWNER TO lane_definer;
ALTER FUNCTION lane_dispatch.focus_rank(int, text, text[], int[], int) OWNER TO lane_definer;
ALTER FUNCTION lane_dispatch.focus_name(jsonb, text[]) OWNER TO lane_definer;
ALTER FUNCTION lane_dispatch.claim_rank(int, jsonb, boolean, timestamptz, timestamptz, text[], int[], int) OWNER TO lane_definer;
ALTER FUNCTION lane_dispatch.ld_set_focus_groups(jsonb, int) OWNER TO lane_definer;
REVOKE ALL ON FUNCTION lane_dispatch.focus_rank(int, text, text[]), lane_dispatch.focus_rank(int, text, text[], int[], int), lane_dispatch.focus_name(jsonb, text[]),
  lane_dispatch.claim_rank(int, jsonb, boolean, timestamptz, timestamptz, text[], int[], int), lane_dispatch.ld_set_focus_groups(jsonb, int) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION lane_dispatch.ld_set_focus_groups(jsonb, int) TO lane_admin;
