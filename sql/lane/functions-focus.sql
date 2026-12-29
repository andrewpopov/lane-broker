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

-- Seconds a non-high must wait before it ties a high (PKG-643): until then a waiting high is claimed first. eff_score (functions.sql) and claim_rank share it.
CREATE OR REPLACE FUNCTION lane_dispatch.starve_horizon_s() RETURNS double precision
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, lane_dispatch, pg_temp AS $$
BEGIN
  RETURN 10800;
END $$;

-- BRAIN-5953: ld_claim's first order term. While a list is in force, a test whose credited wait has reached starve_horizon_s ranks with the first group.
-- The eight-argument form stays: an ld_claim already running while this file is applied still calls it.
CREATE OR REPLACE FUNCTION lane_dispatch.claim_rank(p_priority int, p_header jsonb, p_ages boolean, p_created_at timestamptz, p_now timestamptz, p_focus text[], p_levels int[], p_groups int) RETURNS int
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, lane_dispatch, pg_temp AS $$
DECLARE v_rank int := lane_dispatch.focus_rank(p_priority, lane_dispatch.focus_name(p_header, p_focus), p_focus, p_levels, p_groups);
BEGIN
  IF cardinality(p_focus) > 0 AND p_ages AND extract(epoch FROM p_now - p_created_at) >= lane_dispatch.starve_horizon_s() THEN
    RETURN greatest(v_rank, p_groups - 1, 1);
  END IF;
  RETURN v_rank;
END $$;

-- PKG-753: the same, with p_under the list entries whose group is below its target (focus_bounds). Such a test ranks before every other but urgent:
-- an ordinary rank is at most 39 (40 groups), a boosted one at most 79, and priority 9 is 100, so urgent is first with any number of groups.
CREATE OR REPLACE FUNCTION lane_dispatch.claim_rank(p_priority int, p_header jsonb, p_ages boolean, p_created_at timestamptz, p_now timestamptz, p_focus text[], p_levels int[], p_groups int, p_under text[]) RETURNS int
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, lane_dispatch, pg_temp AS $$
BEGIN
  RETURN CASE WHEN p_priority >= 9 THEN 100
              ELSE lane_dispatch.claim_rank(p_priority, p_header, p_ages, p_created_at, p_now, p_focus, p_levels, p_groups)
                   + CASE WHEN lane_dispatch.focus_in(p_header, p_focus, p_under) THEN 40 ELSE 0 END END;
END $$;

-- PKG-753: which tests count for a group. The entries returned, with their group: a group's work keys, or its repos when it has no work key.
-- So a test with a listed work key counts for that key's group, a test with only a listed repo counts for a group of repos, and a repo-only test of a group
-- that has work keys ranks there but never counts: a test with no known project is never held by a max.
CREATE OR REPLACE FUNCTION lane_dispatch.focus_counted(p_focus text[], p_levels int[]) RETURNS TABLE (o_name text, o_level int)
LANGUAGE plpgsql STABLE SECURITY DEFINER SET search_path = pg_catalog, lane_dispatch, pg_temp AS $$
BEGIN
  RETURN QUERY SELECT DISTINCT e.name, e.level
    FROM (SELECT x.name, x.level, bool_or(strpos(x.name, '/') = 0) OVER (PARTITION BY x.level) AS keyed
            FROM unnest(p_focus, p_levels) AS x(name, level) WHERE x.name IS NOT NULL AND x.level IS NOT NULL) e
   WHERE strpos(e.name, '/') = 0 OR NOT e.keyed;
END $$;

-- PKG-753: true when the test counts for one of p_names (entries from focus_counted). False at once for an empty set, so a list without limits costs nothing.
CREATE OR REPLACE FUNCTION lane_dispatch.focus_in(p_header jsonb, p_focus text[], p_names text[]) RETURNS boolean
LANGUAGE plpgsql IMMUTABLE SECURITY DEFINER SET search_path = pg_catalog, lane_dispatch, pg_temp AS $$
BEGIN
  RETURN cardinality(p_names) > 0 AND coalesce(lower(lane_dispatch.focus_name(p_header, p_focus)) = ANY (p_names), false);
END $$;

-- PKG-753: the running number of each group, 1..p_groups: tickets claimed or running that count for it, urgent ones too.
CREATE OR REPLACE FUNCTION lane_dispatch.focus_running(p_focus text[], p_levels int[], p_groups int) RETURNS int[]
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, lane_dispatch, pg_temp AS $$
BEGIN
  RETURN (SELECT array_agg(coalesce(n.n, 0) ORDER BY g.g) FROM generate_series(1, p_groups) AS g(g)
            LEFT JOIN (SELECT e.o_level, count(*)::int AS n FROM lane_dispatch.tickets t
                         JOIN lane_dispatch.focus_counted(p_focus, p_levels) e ON e.o_name = lower(lane_dispatch.focus_name(t.header, p_focus))
                        WHERE t.state IN ('claimed', 'running') GROUP BY e.o_level) n ON n.o_level = g.g);
END $$;

-- PKG-753: ld_claim's limits, from the list in force (p_limits is [] for a lapsed or switched-off one). o_full: the entries of groups at their max, whose
-- tests are not claimable unless urgent; o_under: those of groups below their target, which rank first after urgent. Two advisory locks, both held to the
-- end of the transaction: ld_claim takes lane_focus_config shared before any row lock and the setters take it exclusive, so a change waits for the claims
-- in flight and every later claim reads the new settings; and when some group has a max, this takes lane_focus_count exclusive, so two claims cannot both
-- take a group's last place. The running numbers are read by a statement after that lock (READ COMMITTED, ld_entry), so they include every claim
-- committed before it. With no max set, claims do not wait for each other.
CREATE OR REPLACE FUNCTION lane_dispatch.focus_bounds(p_focus text[], p_levels int[], p_groups int, p_limits jsonb, OUT o_full text[], OUT o_under text[])
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, lane_dispatch, pg_temp AS $$
DECLARE v_running int[];
BEGIN
  o_full := '{}'; o_under := '{}';
  IF NOT EXISTS (SELECT 1 FROM jsonb_array_elements(p_limits) AS l(v) WHERE l.v ? 'max' OR l.v ? 'target') THEN RETURN; END IF;
  IF EXISTS (SELECT 1 FROM jsonb_array_elements(p_limits) AS l(v) WHERE l.v ? 'max') THEN
    PERFORM pg_advisory_xact_lock(hashtext('lane_focus_count'));
  END IF;
  v_running := lane_dispatch.focus_running(p_focus, p_levels, p_groups);
  SELECT coalesce(array_agg(e.o_name) FILTER (WHERE v_running[e.o_level] >= (p_limits -> (e.o_level - 1) ->> 'max')::int), '{}'),
         coalesce(array_agg(e.o_name) FILTER (WHERE v_running[e.o_level] < (p_limits -> (e.o_level - 1) ->> 'target')::int), '{}')
    INTO o_full, o_under FROM lane_dispatch.focus_counted(p_focus, p_levels) e;
END $$;

-- The list as it stands. PKG-753: limits and running have one item per group: the group's {"target"?, "max"?} or null, and its running number.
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
                   'low_hold_s', c.focus_low_hold_s, 'off', c.focus_off,
                   'limits', CASE WHEN cardinality(c.focus_repos) = 0 THEN '[]'::jsonb ELSE
                     (SELECT jsonb_agg(coalesce(c.focus_limits -> (g - 1), 'null'::jsonb) ORDER BY g) FROM generate_series(1, c.focus_group_count) AS g) END,
                   'running', CASE WHEN cardinality(c.focus_repos) = 0 THEN '[]'::jsonb ELSE to_jsonb(lane_dispatch.focus_running(c.focus_repos, c.focus_levels, c.focus_group_count)) END)
            FROM lane_dispatch.cluster c WHERE c.id = 1);
END $$;

-- Replaces the whole list with one group, no low hold and no limits; '{}' clears it. Changes nothing while the list is switched off.
CREATE OR REPLACE FUNCTION lane_dispatch.ld_set_focus(p_repos text[]) RETURNS jsonb
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, lane_dispatch, pg_temp AS $$
BEGIN
  PERFORM lane_dispatch.ld_entry();
  PERFORM pg_advisory_xact_lock(hashtext('lane_focus_config'));
  IF (SELECT c.focus_off FROM lane_dispatch.cluster c WHERE c.id = 1) THEN RETURN lane_dispatch.ld_focus(); END IF;
  IF p_repos IS NULL OR cardinality(p_repos) > 32 OR EXISTS (SELECT 1 FROM unnest(p_repos) AS g(repo) WHERE coalesce(g.repo !~ '\S', true) OR length(g.repo) > 200) THEN
    RAISE EXCEPTION 'the focus list is at most 32 repo names of 1 to 200 characters' USING ERRCODE = '22023';
  END IF;
  -- an older ld_claim would ignore the list
  IF EXISTS (SELECT 1 FROM pg_proc f WHERE f.pronamespace = 'lane_dispatch'::regnamespace AND f.proname = 'ld_claim' AND f.prosrc NOT LIKE '%focus_repos%') THEN
    RAISE EXCEPTION 'the installed ld_claim does not read focus_repos, so a focus list would do nothing: apply sql/lane/functions.sql first' USING ERRCODE = '55000';
  END IF;
  UPDATE lane_dispatch.cluster SET focus_repos = ARRAY(SELECT lower(g.repo) FROM unnest(p_repos) AS g(repo)), focus_levels = array_fill(1, ARRAY[cardinality(p_repos)]),
         focus_group_count = 1, focus_low_hold_s = 0, focus_limits = '[]', focus_set_at = lane_dispatch.now() WHERE id = 1 AND NOT focus_off;
  RETURN lane_dispatch.ld_focus();
END $$;

-- Replaces the whole list with ordered groups, [["a/b","c/d"],["e/f"]], first group first; only the last may be empty. Changes nothing while the list is switched off.
-- An entry is a repo name or a work key (PKG-752); 023 allowed 64 entries, this definition replaces it with 4000.
-- PKG-753: up to 40 groups, and p_limits: [] (none) or one item per group, null or {"target"?, "max"?}, whole numbers, target 0 or more, max 1 or more.
-- A call with one or two arguments sets no limits. The two-argument form of 023 and PKG-752 is dropped: a two-argument call would fit both.
DROP FUNCTION IF EXISTS lane_dispatch.ld_set_focus_groups(jsonb, int);
CREATE OR REPLACE FUNCTION lane_dispatch.ld_set_focus_groups(p_groups jsonb, p_low_hold_s int DEFAULT 0, p_limits jsonb DEFAULT '[]') RETURNS jsonb
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, lane_dispatch, pg_temp AS $$
DECLARE v_count int; v_repos text[]; v_levels int[]; v_bad boolean; v_limits jsonb;
BEGIN
  PERFORM lane_dispatch.ld_entry();
  PERFORM pg_advisory_xact_lock(hashtext('lane_focus_config'));
  IF (SELECT c.focus_off FROM lane_dispatch.cluster c WHERE c.id = 1) THEN RETURN lane_dispatch.ld_focus(); END IF;
  IF jsonb_typeof(p_groups) IS DISTINCT FROM 'array' THEN
    RAISE EXCEPTION 'the focus groups are a JSON array of 1 to 40 arrays of repo names' USING ERRCODE = '22023';
  END IF;
  v_count := jsonb_array_length(p_groups);
  IF v_count NOT BETWEEN 1 AND 40 OR EXISTS (SELECT 1 FROM jsonb_array_elements(p_groups) AS g(repos) WHERE jsonb_typeof(g.repos) <> 'array') THEN
    RAISE EXCEPTION 'the focus groups are a JSON array of 1 to 40 arrays of repo names' USING ERRCODE = '22023';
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
  IF jsonb_typeof(p_limits) IS DISTINCT FROM 'array' OR jsonb_array_length(p_limits) NOT IN (0, v_count)
     OR EXISTS (SELECT 1 FROM jsonb_array_elements(p_limits) AS l(v) WHERE jsonb_typeof(l.v) NOT IN ('null', 'object'))
     OR EXISTS (SELECT 1 FROM jsonb_array_elements(p_limits) AS l(v) CROSS JOIN LATERAL jsonb_each(CASE WHEN jsonb_typeof(l.v) = 'object' THEN l.v ELSE '{}'::jsonb END) AS k(key, n)
                 WHERE CASE WHEN k.key NOT IN ('target', 'max') OR jsonb_typeof(k.n) <> 'number' THEN true
                            ELSE (k.n #>> '{}')::numeric <> trunc((k.n #>> '{}')::numeric) OR (k.n #>> '{}')::numeric NOT BETWEEN CASE k.key WHEN 'max' THEN 1 ELSE 0 END AND 100000 END) THEN
    RAISE EXCEPTION 'the focus limits are [] or one item per group, null or {"target", "max"}: whole numbers up to 100000, target 0 or more, max 1 or more' USING ERRCODE = '22023';
  END IF;
  v_limits := (SELECT coalesce(jsonb_agg(CASE WHEN jsonb_typeof(l.v) = 'object' THEN jsonb_strip_nulls(jsonb_build_object('target', (l.v->>'target')::numeric::int, 'max', (l.v->>'max')::numeric::int))
                                              ELSE 'null'::jsonb END ORDER BY l.n), '[]'::jsonb)
                 FROM jsonb_array_elements(p_limits) WITH ORDINALITY AS l(v, n));
  -- an older ld_claim would ignore the groups
  IF EXISTS (SELECT 1 FROM pg_proc f WHERE f.pronamespace = 'lane_dispatch'::regnamespace AND f.proname = 'ld_claim' AND f.prosrc NOT LIKE '%focus_levels%') THEN
    RAISE EXCEPTION 'the installed ld_claim does not read focus_levels, so focus groups would do nothing: apply the sql/lane function files first (applyMigrations)' USING ERRCODE = '55000';
  END IF;
  -- an older release's functions.sql, applied over this file, reads the groups but may rank by repo alone
  IF EXISTS (SELECT 1 FROM unnest(v_repos) AS g(repo) WHERE strpos(g.repo, '/') = 0)
     AND EXISTS (SELECT 1 FROM pg_proc f WHERE f.pronamespace = 'lane_dispatch'::regnamespace AND f.proname = 'ld_claim' AND f.prosrc NOT LIKE '%claim_rank(%' AND f.prosrc NOT LIKE '%focus_name(%') THEN
    RAISE EXCEPTION 'the installed ld_claim does not read work keys, so those entries would do nothing: apply the sql/lane function files first (applyMigrations)' USING ERRCODE = '55000';
  END IF;
  -- The previous ld_claim ignores limits and its rank of 10 for urgent is unsafe with larger lists.
  IF (v_count > 9 OR v_limits <> '[]'::jsonb)
     AND EXISTS (SELECT 1 FROM pg_proc f WHERE f.pronamespace = 'lane_dispatch'::regnamespace AND f.proname = 'ld_claim'
                   AND (f.prosrc NOT LIKE '%focus_limits%' OR f.prosrc NOT LIKE '%focus_bounds(%' OR f.prosrc !~ 'claim_rank\([^)]*, v_under\)')) THEN
    RAISE EXCEPTION 'the installed ld_claim does not support focus limits or more than nine groups: apply the sql/lane function files first (applyMigrations)' USING ERRCODE = '55000';
  END IF;
  UPDATE lane_dispatch.cluster SET focus_repos = v_repos, focus_levels = v_levels, focus_group_count = v_count, focus_low_hold_s = p_low_hold_s, focus_limits = v_limits,
         focus_set_at = lane_dispatch.now()
   WHERE id = 1 AND NOT focus_off;
  RETURN lane_dispatch.ld_focus();
END $$;

-- true clears the list and its limits and makes the set functions change nothing, so an hourly publisher cannot bring it back; false lets them set it again.
CREATE OR REPLACE FUNCTION lane_dispatch.ld_focus_off(p_off boolean) RETURNS jsonb
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, lane_dispatch, pg_temp AS $$
BEGIN
  PERFORM lane_dispatch.ld_entry();
  PERFORM pg_advisory_xact_lock(hashtext('lane_focus_config'));
  IF p_off IS NULL THEN
    RAISE EXCEPTION 'the focus switch is true or false' USING ERRCODE = '22023';
  END IF;
  UPDATE lane_dispatch.cluster SET focus_off = p_off WHERE id = 1;
  IF p_off THEN
    UPDATE lane_dispatch.cluster SET focus_repos = '{}', focus_levels = '{}', focus_group_count = 1, focus_low_hold_s = 0, focus_limits = '[]' WHERE id = 1;
  END IF;
  RETURN lane_dispatch.ld_focus();
END $$;

-- Ownership and grants of this file's functions, as functions.sql's loop sets them for its own: owned by lane_definer, none executable by PUBLIC.
ALTER FUNCTION lane_dispatch.focus_rank(int, text, text[]) OWNER TO lane_definer;
ALTER FUNCTION lane_dispatch.focus_rank(int, text, text[], int[], int) OWNER TO lane_definer;
ALTER FUNCTION lane_dispatch.focus_name(jsonb, text[]) OWNER TO lane_definer;
ALTER FUNCTION lane_dispatch.starve_horizon_s() OWNER TO lane_definer;
ALTER FUNCTION lane_dispatch.claim_rank(int, jsonb, boolean, timestamptz, timestamptz, text[], int[], int) OWNER TO lane_definer;
ALTER FUNCTION lane_dispatch.claim_rank(int, jsonb, boolean, timestamptz, timestamptz, text[], int[], int, text[]) OWNER TO lane_definer;
ALTER FUNCTION lane_dispatch.focus_counted(text[], int[]) OWNER TO lane_definer;
ALTER FUNCTION lane_dispatch.focus_in(jsonb, text[], text[]) OWNER TO lane_definer;
ALTER FUNCTION lane_dispatch.focus_running(text[], int[], int) OWNER TO lane_definer;
ALTER FUNCTION lane_dispatch.focus_bounds(text[], int[], int, jsonb) OWNER TO lane_definer;
ALTER FUNCTION lane_dispatch.ld_focus() OWNER TO lane_definer;
ALTER FUNCTION lane_dispatch.ld_set_focus(text[]) OWNER TO lane_definer;
ALTER FUNCTION lane_dispatch.ld_set_focus_groups(jsonb, int, jsonb) OWNER TO lane_definer;
ALTER FUNCTION lane_dispatch.ld_focus_off(boolean) OWNER TO lane_definer;
REVOKE ALL ON FUNCTION lane_dispatch.focus_rank(int, text, text[]), lane_dispatch.focus_rank(int, text, text[], int[], int), lane_dispatch.focus_name(jsonb, text[]),
  lane_dispatch.starve_horizon_s(), lane_dispatch.claim_rank(int, jsonb, boolean, timestamptz, timestamptz, text[], int[], int),
  lane_dispatch.claim_rank(int, jsonb, boolean, timestamptz, timestamptz, text[], int[], int, text[]), lane_dispatch.focus_counted(text[], int[]),
  lane_dispatch.focus_in(jsonb, text[], text[]), lane_dispatch.focus_running(text[], int[], int), lane_dispatch.focus_bounds(text[], int[], int, jsonb),
  lane_dispatch.ld_focus(), lane_dispatch.ld_set_focus(text[]), lane_dispatch.ld_set_focus_groups(jsonb, int, jsonb), lane_dispatch.ld_focus_off(boolean) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION lane_dispatch.ld_focus() TO lane_submit, lane_admin;
GRANT EXECUTE ON FUNCTION lane_dispatch.ld_set_focus(text[]), lane_dispatch.ld_focus_off(boolean) TO lane_admin;
GRANT EXECUTE ON FUNCTION lane_dispatch.ld_set_focus_groups(jsonb, int, jsonb) TO lane_admin;
