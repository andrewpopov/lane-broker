-- PKG-752: the focus list's functions, split out of functions.sql. src/lane-db.js applies this file right after functions.sql, in the same transaction,
-- on every install, so a definition here wins over the one in a migration. This file sets the ownership and grants of what it defines.
-- PKG-753: also the claim's size helpers (moved here so that functions.sql shrinks), the group limits, and the reader and setters of migrations 021 and 023.

-- A ticket's weight for the claim: its header weight (0 when absent or not a number), charged at most p_weight_limit, the most the runner's broker charges one ticket (BRAIN-1106).
CREATE OR REPLACE FUNCTION lane_dispatch.ticket_weight(p_header jsonb, p_weight_limit real) RETURNS numeric
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, lane_dispatch, pg_temp AS $$
BEGIN
  RETURN least(greatest(CASE WHEN jsonb_typeof(p_header->'weight') = 'number' THEN (p_header->>'weight')::numeric ELSE 0 END, 0), coalesce(p_weight_limit::numeric, 'Infinity'::numeric));
END $$;

-- A ticket's claim size: its floor once it has waited p_floor_after (elastic, BRAIN-1099), otherwise its full cpu_cores.
CREATE OR REPLACE FUNCTION lane_dispatch.claim_need(p_cpu_cores real, p_min_cpu_cores real, p_waited interval, p_floor_after interval) RETURNS real
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, lane_dispatch, pg_temp AS $$
BEGIN
  RETURN CASE WHEN p_min_cpu_cores IS NOT NULL AND p_waited >= p_floor_after THEN least(ceil(p_min_cpu_cores), p_cpu_cores) ELSE p_cpu_cores END;
END $$;

-- PKG-702: ld_claim's first order term: priority 9, then focus group 1, 2, ...; a repo in no group ranks 0. With more than one group the last one ranks 0 too
-- (it is "everyone else", and may be empty); a single group ranks 1. With an empty focus list it repeats what eff_score already does.
-- The three- and five-argument forms stay: an ld_claim already running while this file is applied still calls them.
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
-- PKG-753: the form ld_claim calls. A test of a group under its target ranks 40 higher; a group ranks at most 39 (40 groups), so at most 79, and priority 9 always first.
CREATE OR REPLACE FUNCTION lane_dispatch.focus_rank(p_priority int, p_repo_name text, p_focus text[], p_levels int[], p_groups int, p_is_under boolean) RETURNS int
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, lane_dispatch, pg_temp AS $$
BEGIN
  RETURN CASE WHEN p_priority >= 9 THEN 100 ELSE lane_dispatch.focus_rank(p_priority, p_repo_name, p_focus, p_levels, p_groups) + CASE WHEN p_is_under THEN 40 ELSE 0 END END;
END $$;

-- PKG-752: the name a ticket is ranked by: its work key (header.work, a ticket key or a fleet task id) when the focus list names it, else its repo.
-- A list entry with no '/' is a work key; a work key with a '/' is never one, so a header cannot take a repo's place.
CREATE OR REPLACE FUNCTION lane_dispatch.focus_name(p_header jsonb, p_focus text[]) RETURNS text
LANGUAGE plpgsql IMMUTABLE SECURITY DEFINER SET search_path = pg_catalog, lane_dispatch, pg_temp AS $$
DECLARE v_work text := lower(p_header->>'work');
BEGIN
  RETURN CASE WHEN strpos(v_work, '/') = 0 AND v_work = ANY (p_focus) THEN v_work ELSE lane_dispatch.ticket_repo(p_header) END;
END $$;

-- PKG-753: the group whose target and max a ticket counts for: the group of its listed work key; else the group of its listed repo, but only when that group
-- lists no work key (there a repo-only test ranks but never counts); else null. A test with no known project is never held by a max.
CREATE OR REPLACE FUNCTION lane_dispatch.focus_group(p_header jsonb, p_focus text[], p_levels int[]) RETURNS int
LANGUAGE plpgsql IMMUTABLE SECURITY DEFINER SET search_path = pg_catalog, lane_dispatch, pg_temp AS $$
DECLARE v_work text := lower(p_header->>'work'); v_level int;
BEGIN
  IF strpos(v_work, '/') = 0 AND v_work = ANY (p_focus) THEN RETURN p_levels[array_position(p_focus, v_work)]; END IF;
  v_level := p_levels[array_position(p_focus, lower(lane_dispatch.ticket_repo(p_header)))];
  IF v_level IS NULL OR EXISTS (SELECT 1 FROM generate_subscripts(p_focus, 1) AS i WHERE p_levels[i] = v_level AND strpos(p_focus[i], '/') = 0) THEN RETURN NULL; END IF;
  RETURN v_level;
END $$;

-- PKG-753: the claimed and running tickets that count for each group, urgent ones too, one number per group.
CREATE OR REPLACE FUNCTION lane_dispatch.focus_running(p_focus text[], p_levels int[], p_groups int) RETURNS int[]
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, lane_dispatch, pg_temp AS $$
BEGIN
  RETURN (SELECT array_agg(coalesce(n.n, 0) ORDER BY g.level) FROM generate_series(1, p_groups) AS g(level)
            LEFT JOIN (SELECT lane_dispatch.focus_group(t.header, p_focus, p_levels) AS level, count(*)::int AS n FROM lane_dispatch.tickets t
                        WHERE t.state IN ('claimed','running') GROUP BY 1) n ON n.level = g.level);
END $$;

-- PKG-753: for ld_claim, the groups at their max (o_full) and under their target (o_under). With a max set it first takes lane_focus_count, held until the claim
-- commits, and counts in a statement after it, so two claims cannot both see room for one. With no max set it takes no lock; with no limits, or no list in force, it counts nothing.
CREATE OR REPLACE FUNCTION lane_dispatch.focus_room(p_focus text[], p_levels int[], p_groups int, p_limits jsonb, OUT o_full int[], OUT o_under int[])
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, lane_dispatch, pg_temp AS $$
DECLARE v_running int[];
BEGIN
  o_full := '{}'; o_under := '{}';
  IF cardinality(p_focus) = 0 OR jsonb_array_length(p_limits) = 0 THEN RETURN; END IF;
  IF EXISTS (SELECT 1 FROM jsonb_array_elements(p_limits) AS l(v) WHERE l.v ? 'max') THEN
    PERFORM pg_advisory_xact_lock(hashtext('lane_focus_count'));
  END IF;
  v_running := lane_dispatch.focus_running(p_focus, p_levels, p_groups);
  SELECT coalesce(array_agg(g.level) FILTER (WHERE v_running[g.level] >= (p_limits->(g.level - 1)->>'max')::numeric), '{}'),
         coalesce(array_agg(g.level) FILTER (WHERE v_running[g.level] < (p_limits->(g.level - 1)->>'target')::numeric), '{}')
    INTO o_full, o_under FROM generate_series(1, p_groups) AS g(level);
END $$;

-- PKG-702 (migrations 021 and 023, defined here since PKG-753): the list, its groups and, one item per group, its limits and running numbers.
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
                   'limits', CASE WHEN cardinality(c.focus_repos) = 0 THEN '[]'::jsonb ELSE
                     (SELECT jsonb_agg(coalesce(c.focus_limits->(level - 1), 'null'::jsonb) ORDER BY level) FROM generate_series(1, c.focus_group_count) AS level) END,
                   'running', CASE WHEN cardinality(c.focus_repos) = 0 THEN '[]'::jsonb ELSE to_jsonb(lane_dispatch.focus_running(c.focus_repos, c.focus_levels, c.focus_group_count)) END,
                   'low_hold_s', c.focus_low_hold_s, 'off', c.focus_off)
            FROM lane_dispatch.cluster c WHERE c.id = 1);
END $$;

-- Replaces the whole list with one group, no low hold and no limits; '{}' clears it. Changes nothing while the list is switched off.
-- PKG-753: the three functions that change the list take lane_focus_config exclusive, so a change waits for the claims in flight and every later claim reads it.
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
-- An entry is a repo name or a work key (PKG-752), at most 4000. PKG-753: 1 to 40 groups, and p_limits, '[]' or one item per group: null or {"target"?, "max"?}
-- in whole numbers, target 0 or more, max 1 or more. A call with one or two arguments sets no limits. The two-argument form of 023 and PKG-752 is dropped,
-- or a two-argument call would fit both.
DROP FUNCTION IF EXISTS lane_dispatch.ld_set_focus_groups(jsonb, int);
CREATE OR REPLACE FUNCTION lane_dispatch.ld_set_focus_groups(p_groups jsonb, p_low_hold_s int DEFAULT 0, p_limits jsonb DEFAULT '[]') RETURNS jsonb
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, lane_dispatch, pg_temp AS $$
DECLARE v_count int; v_repos text[]; v_levels int[]; v_bad boolean; v_bad_limits boolean := false; v_item jsonb;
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
  IF p_limits IS NULL OR jsonb_typeof(p_limits) <> 'array' OR jsonb_array_length(p_limits) NOT IN (0, v_count) THEN
    v_bad_limits := true;
  ELSE
    FOR v_item IN SELECT l.v FROM jsonb_array_elements(p_limits) AS l(v) LOOP
      CONTINUE WHEN jsonb_typeof(v_item) = 'null';
      IF jsonb_typeof(v_item) <> 'object' THEN v_bad_limits := true; EXIT; END IF;
      IF EXISTS (SELECT 1 FROM jsonb_each(v_item) AS e(k, x) WHERE e.k NOT IN ('target', 'max') OR jsonb_typeof(e.x) <> 'number') THEN v_bad_limits := true; EXIT; END IF;
      IF coalesce((v_item->>'target')::numeric < 0 OR (v_item->>'target')::numeric % 1 <> 0, false) OR coalesce((v_item->>'max')::numeric < 1 OR (v_item->>'max')::numeric % 1 <> 0, false) THEN
        v_bad_limits := true; EXIT;
      END IF;
    END LOOP;
  END IF;
  IF v_bad_limits THEN
    RAISE EXCEPTION 'the focus limits are [] or one item per group, each null or {"target": 0 or more, "max": 1 or more} in whole numbers' USING ERRCODE = '22023';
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
  UPDATE lane_dispatch.cluster SET focus_repos = v_repos, focus_levels = v_levels, focus_group_count = v_count, focus_low_hold_s = p_low_hold_s,
         focus_limits = p_limits, focus_set_at = lane_dispatch.now()
   WHERE id = 1 AND NOT focus_off;
  RETURN lane_dispatch.ld_focus();
END $$;

-- true clears the list and its limits and makes both set functions change nothing, so an hourly publisher cannot bring it back; false lets them set it again.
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
ALTER FUNCTION lane_dispatch.ticket_weight(jsonb, real) OWNER TO lane_definer;
ALTER FUNCTION lane_dispatch.claim_need(real, real, interval, interval) OWNER TO lane_definer;
ALTER FUNCTION lane_dispatch.focus_rank(int, text, text[]) OWNER TO lane_definer;
ALTER FUNCTION lane_dispatch.focus_rank(int, text, text[], int[], int) OWNER TO lane_definer;
ALTER FUNCTION lane_dispatch.focus_rank(int, text, text[], int[], int, boolean) OWNER TO lane_definer;
ALTER FUNCTION lane_dispatch.focus_name(jsonb, text[]) OWNER TO lane_definer;
ALTER FUNCTION lane_dispatch.focus_group(jsonb, text[], int[]) OWNER TO lane_definer;
ALTER FUNCTION lane_dispatch.focus_running(text[], int[], int) OWNER TO lane_definer;
ALTER FUNCTION lane_dispatch.focus_room(text[], int[], int, jsonb) OWNER TO lane_definer;
ALTER FUNCTION lane_dispatch.ld_focus() OWNER TO lane_definer;
ALTER FUNCTION lane_dispatch.ld_set_focus(text[]) OWNER TO lane_definer;
ALTER FUNCTION lane_dispatch.ld_set_focus_groups(jsonb, int, jsonb) OWNER TO lane_definer;
ALTER FUNCTION lane_dispatch.ld_focus_off(boolean) OWNER TO lane_definer;
REVOKE ALL ON FUNCTION lane_dispatch.ticket_weight(jsonb, real), lane_dispatch.claim_need(real, real, interval, interval),
  lane_dispatch.focus_rank(int, text, text[]), lane_dispatch.focus_rank(int, text, text[], int[], int), lane_dispatch.focus_rank(int, text, text[], int[], int, boolean),
  lane_dispatch.focus_name(jsonb, text[]), lane_dispatch.focus_group(jsonb, text[], int[]), lane_dispatch.focus_running(text[], int[], int), lane_dispatch.focus_room(text[], int[], int, jsonb),
  lane_dispatch.ld_focus(), lane_dispatch.ld_set_focus(text[]), lane_dispatch.ld_set_focus_groups(jsonb, int, jsonb), lane_dispatch.ld_focus_off(boolean) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION lane_dispatch.ld_focus() TO lane_submit, lane_admin;
GRANT EXECUTE ON FUNCTION lane_dispatch.ld_set_focus(text[]), lane_dispatch.ld_focus_off(boolean) TO lane_admin;
GRANT EXECUTE ON FUNCTION lane_dispatch.ld_set_focus_groups(jsonb, int, jsonb) TO lane_admin;
