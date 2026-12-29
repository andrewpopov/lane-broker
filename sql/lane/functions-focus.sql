-- PKG-752: the focus list's functions, split out of functions.sql. src/lane-db.js applies this file right after functions.sql, in the same transaction,
-- on every install, so a definition here wins over the one in a migration. This file sets the ownership and grants of what it defines.
-- PKG-753: ld_focus, ld_set_focus and ld_focus_off moved here from migration 023, and ld_claim from functions.sql, which may only shrink.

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
-- PKG-753: the form ld_claim calls. A test of a group below its target ranks 40 above its group, so before every group; with at most 40 groups the highest
-- ordinary rank is 39 and the highest boosted one 79, so priority 9, at 100, is always first.
CREATE OR REPLACE FUNCTION lane_dispatch.focus_rank(p_priority int, p_repo_name text, p_focus text[], p_levels int[], p_groups int, p_is_under boolean) RETURNS int
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, lane_dispatch, pg_temp AS $$
BEGIN
  RETURN CASE WHEN p_priority >= 9 THEN 100
              ELSE lane_dispatch.focus_rank(p_priority, p_repo_name, p_focus, p_levels, p_groups) + CASE WHEN p_is_under THEN 40 ELSE 0 END END;
END $$;

-- PKG-752: the name a ticket is ranked by: its work key (header.work, a ticket key or a fleet task id) when the focus list names it, else its repo.
-- A list entry with no '/' is a work key; a work key with a '/' is never one, so a header cannot take a repo's place.
CREATE OR REPLACE FUNCTION lane_dispatch.focus_name(p_header jsonb, p_focus text[]) RETURNS text
LANGUAGE plpgsql IMMUTABLE SECURITY DEFINER SET search_path = pg_catalog, lane_dispatch, pg_temp AS $$
DECLARE v_work text := lower(p_header->>'work');
BEGIN
  RETURN CASE WHEN strpos(v_work, '/') = 0 AND v_work = ANY (p_focus) THEN v_work ELSE lane_dispatch.ticket_repo(p_header) END;
END $$;

-- PKG-753: the group a ticket counts for against its target and max: the group of its listed work key; else the group of its listed repo, when that group
-- lists no work key; else none. A repo-only test in a group of work keys ranks there (focus_name) but counts for nothing, so no max ever holds it.
CREATE OR REPLACE FUNCTION lane_dispatch.focus_group(p_header jsonb, p_focus text[], p_levels int[]) RETURNS int
LANGUAGE plpgsql IMMUTABLE SECURITY DEFINER SET search_path = pg_catalog, lane_dispatch, pg_temp AS $$
DECLARE v_work text := lower(p_header->>'work'); v_at int;
BEGIN
  IF strpos(v_work, '/') = 0 THEN v_at := array_position(p_focus, v_work); END IF;
  IF v_at IS NOT NULL THEN RETURN p_levels[v_at]; END IF;
  v_at := array_position(p_focus, lower(lane_dispatch.ticket_repo(p_header)));
  IF v_at IS NULL OR EXISTS (SELECT 1 FROM unnest(p_focus, p_levels) AS f(name, level) WHERE f.level = p_levels[v_at] AND strpos(f.name, '/') = 0) THEN RETURN NULL; END IF;
  RETURN p_levels[v_at];
END $$;

-- PKG-753: the claimed and running tests that count for each group, urgent ones too; one item per group, first group first.
CREATE OR REPLACE FUNCTION lane_dispatch.focus_running(p_focus text[], p_levels int[], p_groups int) RETURNS int[]
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, lane_dispatch, pg_temp AS $$
BEGIN
  RETURN (SELECT coalesce(array_agg(coalesce(n.running, 0) ORDER BY g.level), '{}')
            FROM generate_series(1, p_groups) AS g(level)
            LEFT JOIN (SELECT lane_dispatch.focus_group(t.header, p_focus, p_levels) AS level, count(*)::int AS running
                         FROM lane_dispatch.tickets t WHERE t.state IN ('claimed','running') GROUP BY 1) n ON n.level = g.level);
END $$;

-- PKG-753: for ld_claim, the groups at their max (o_full) and below their target (o_under). While some group has a max, every claim counts under one exclusive
-- lock held until its transaction ends, so two claims at the same moment cannot both take a group's last place. With no max set, claims do not wait for each other.
CREATE OR REPLACE FUNCTION lane_dispatch.focus_room(p_focus text[], p_levels int[], p_groups int, p_limits jsonb, OUT o_full int[], OUT o_under int[])
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, lane_dispatch, pg_temp AS $$
DECLARE v_running int[];
BEGIN
  o_full := '{}'; o_under := '{}';
  IF jsonb_array_length(p_limits) = 0 THEN RETURN; END IF;
  IF EXISTS (SELECT 1 FROM jsonb_array_elements(p_limits) AS l(item) WHERE l.item ? 'max') THEN
    PERFORM pg_advisory_xact_lock(hashtext('lane_focus_count'));
  END IF;
  -- a statement of its own after the lock: under READ COMMITTED it sees every claim committed before the lock was granted
  v_running := lane_dispatch.focus_running(p_focus, p_levels, p_groups);
  SELECT coalesce(array_agg(l.level::int) FILTER (WHERE (l.item->>'max')::numeric <= v_running[l.level::int]), '{}'),
         coalesce(array_agg(l.level::int) FILTER (WHERE (l.item->>'target')::numeric > v_running[l.level::int]), '{}')
    INTO o_full, o_under FROM jsonb_array_elements(p_limits) WITH ORDINALITY AS l(item, level);
END $$;

-- PKG-702: the focus list as it is stored. PKG-753 adds limits and running, one item per group: the group's {"target", "max"} or null, and its running tests.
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
                   'limits', (SELECT coalesce(jsonb_agg(c.focus_limits->(level - 1) ORDER BY level), '[]'::jsonb) FROM generate_series(1, g.n) AS level),
                   'running', to_jsonb(lane_dispatch.focus_running(c.focus_repos, c.focus_levels, g.n)))
            FROM lane_dispatch.cluster c CROSS JOIN LATERAL (SELECT CASE WHEN cardinality(c.focus_repos) = 0 THEN 0 ELSE c.focus_group_count END AS n) g WHERE c.id = 1);
END $$;

-- Replaces the whole list with ordered groups, [["a/b","c/d"],["e/f"]], first group first; only the last may be empty. Changes nothing while the list is switched off.
-- An entry is a repo name or a work key (PKG-752); 023 allowed 64 entries, this definition replaces it with 4000.
-- PKG-753: up to 40 groups, and p_limits: [] or one item per group, each null or {"target": n, "max": n} (whole numbers, target 0 or more, max 1 or more).
-- The two-argument form is dropped, not kept: a call with one or two arguments would fit both.
DROP FUNCTION IF EXISTS lane_dispatch.ld_set_focus_groups(jsonb, int);
CREATE OR REPLACE FUNCTION lane_dispatch.ld_set_focus_groups(p_groups jsonb, p_low_hold_s int DEFAULT 0, p_limits jsonb DEFAULT '[]') RETURNS jsonb
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, lane_dispatch, pg_temp AS $$
DECLARE v_count int; v_repos text[]; v_levels int[]; v_bad boolean;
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
  IF (jsonb_typeof(p_limits) IS DISTINCT FROM 'array' OR jsonb_array_length(p_limits) NOT IN (0, v_count)
      OR EXISTS (SELECT 1 FROM jsonb_array_elements(p_limits) AS l(item)
                  WHERE CASE jsonb_typeof(l.item) WHEN 'null' THEN false
                          WHEN 'object' THEN EXISTS (SELECT 1 FROM jsonb_each(l.item) AS e(k, v)
                                                      WHERE CASE WHEN e.k IN ('target', 'max') AND jsonb_typeof(e.v) = 'number'
                                                                 THEN (e.v #>> '{}')::numeric <> trunc((e.v #>> '{}')::numeric) OR (e.v #>> '{}')::numeric < CASE e.k WHEN 'max' THEN 1 ELSE 0 END
                                                                 ELSE true END)
                          ELSE true END)) THEN
    RAISE EXCEPTION 'the focus limits are [] or one item per group, each null or {"target": n, "max": n} in whole numbers, target 0 or more and max 1 or more' USING ERRCODE = '22023';
  END IF;
  -- an older ld_claim would ignore the groups
  IF EXISTS (SELECT 1 FROM pg_proc f WHERE f.pronamespace = 'lane_dispatch'::regnamespace AND f.proname = 'ld_claim' AND f.prosrc NOT LIKE '%focus_levels%') THEN
    RAISE EXCEPTION 'the installed ld_claim does not read focus_levels, so focus groups would do nothing: apply the sql/lane function files first (applyMigrations)' USING ERRCODE = '55000';
  END IF;
  -- an older release's function files, applied over this one, read the groups but rank by repo alone, or know no limits
  IF EXISTS (SELECT 1 FROM unnest(v_repos) AS g(repo) WHERE strpos(g.repo, '/') = 0)
     AND EXISTS (SELECT 1 FROM pg_proc f WHERE f.pronamespace = 'lane_dispatch'::regnamespace AND f.proname = 'ld_claim' AND f.prosrc NOT LIKE '%focus_name(%') THEN
    RAISE EXCEPTION 'the installed ld_claim does not read work keys, so those entries would do nothing: apply the sql/lane function files first (applyMigrations)' USING ERRCODE = '55000';
  END IF;
  IF jsonb_array_length(p_limits) > 0
     AND EXISTS (SELECT 1 FROM pg_proc f WHERE f.pronamespace = 'lane_dispatch'::regnamespace AND f.proname = 'ld_claim' AND f.prosrc NOT LIKE '%focus_limits%') THEN
    RAISE EXCEPTION 'the installed ld_claim does not read focus_limits, so the limits would do nothing: apply the sql/lane function files first (applyMigrations)' USING ERRCODE = '55000';
  END IF;
  UPDATE lane_dispatch.cluster SET focus_repos = v_repos, focus_levels = v_levels, focus_group_count = v_count, focus_low_hold_s = p_low_hold_s, focus_limits = p_limits,
         focus_set_at = lane_dispatch.now()
   WHERE id = 1 AND NOT focus_off;
  RETURN lane_dispatch.ld_focus();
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

-- p_capacity_cpu / p_capacity_mem: what this runner could offer once its own claims end (BRAIN-1099). A runner that sends them holds back: while the top
-- ticket it could ever fit has waited age_horizon_s and does not fit now, and the runner holds a claim whose end frees room, it claims nothing past it.
-- p_free_weight / p_weight_limit: the weight its broker can admit now and the most it charges one ticket (BRAIN-1106); the head must fit it too.
-- PKG-702: while a focus list is in force, a ticket at that top reserves at once against any of a lower focus_rank. A list not set again for focus_ttl_s counts as empty.
-- While it also has a low hold, a low (priority 0-3) that has not waited it out sorts after every non-low of its focus_rank, and no low but the one about to be claimed counts as the head, so none reserves.
-- p_has_tools: the ld_needed_tools names on the agent's PATH; a 4-argument claim (an agent older than BRAIN-1135) never takes a ticket that requires a tool.
-- PKG-753: a test of a group at its max is in neither query, so it is not claimed and holds nothing back; priority 9 passes a max. A test of a group below its
-- target ranks before every group. Lock order: lane_focus_config shared before any row lock (the three setters take it exclusive, so a change waits for the
-- claims in flight and every later claim reads it), then the principal row, then lane_focus_count in focus_room.
CREATE OR REPLACE FUNCTION lane_dispatch.ld_claim(p_req uuid, p_free_cpu real, p_free_mem bigint, p_held_keys text[] DEFAULT '{}', p_has_tools text[] DEFAULT '{}',
                                                  p_capacity_cpu real DEFAULT NULL, p_capacity_mem bigint DEFAULT NULL,
                                                  p_free_weight real DEFAULT NULL, p_weight_limit real DEFAULT NULL) RETURNS jsonb
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, lane_dispatch, pg_temp AS $$
DECLARE v_me record; v_out jsonb; v_now timestamptz; v_protocol int; v_held int; v_id uuid; v_epoch int; v_token uuid; v_avoid_grace interval; v_floor_after interval;
        v_head record; v_t record; v_grant real; v_deny text[]; v_drain_until timestamptz; v_focus text[]; v_levels int[]; v_groups int; v_low_hold interval;
        v_limits jsonb; v_full int[]; v_under int[];
BEGIN
  PERFORM lane_dispatch.ld_entry();
  PERFORM pg_advisory_xact_lock_shared(hashtext('lane_focus_config'));
  SELECT p.host, p.tags, p.allowed_repos, p.max_claims, p.repo_mode, p.platform INTO v_me FROM lane_dispatch.principals p WHERE p.login_role = session_user AND p.kind = 'agent' FOR UPDATE;
  IF NOT FOUND THEN
    RAISE EXCEPTION 'no agent principal for %', session_user USING ERRCODE = '42501';
  END IF;
  IF p_capacity_cpu IS NOT NULL OR p_capacity_mem IS NOT NULL THEN
    UPDATE lane_dispatch.runners SET budget_cpu = coalesce(p_capacity_cpu, budget_cpu), budget_mem = coalesce(p_capacity_mem, budget_mem), budget_at = lane_dispatch.now()
     WHERE host = v_me.host AND (budget_cpu IS DISTINCT FROM p_capacity_cpu OR budget_mem IS DISTINCT FROM p_capacity_mem);
  END IF;
  PERFORM lane_dispatch.runner_seen(v_me.host);
  v_out := lane_dispatch.claim_replay(p_req);
  IF v_out IS NOT NULL THEN RETURN v_out; END IF;
  SELECT r.protocol, r.deny, r.drain_until INTO v_protocol, v_deny, v_drain_until FROM lane_dispatch.runners r WHERE r.host = v_me.host;
  IF NOT FOUND OR v_protocol < lane_dispatch.protocol_min() THEN
    RETURN jsonb_build_object('status', 'upgrade', 'protocol_min', lane_dispatch.protocol_min());
  END IF;
  v_now := lane_dispatch.now();
  IF v_drain_until > v_now THEN RETURN jsonb_build_object('status', 'none', 'draining', true, 'drain_until', v_drain_until); END IF;
  SELECT make_interval(secs => c.avoid_grace_s), make_interval(secs => c.elastic_floor_after_s), CASE WHEN l.live THEN c.focus_repos ELSE '{}' END, c.focus_levels, c.focus_group_count, make_interval(secs => CASE WHEN l.live THEN c.focus_low_hold_s ELSE 0 END),
         CASE WHEN l.live THEN c.focus_limits ELSE '[]' END
    INTO v_avoid_grace, v_floor_after, v_focus, v_levels, v_groups, v_low_hold, v_limits
    FROM lane_dispatch.cluster c CROSS JOIN LATERAL (SELECT NOT c.focus_off AND cardinality(c.focus_repos) > 0 AND c.focus_set_at > v_now - make_interval(secs => c.focus_ttl_s) AS live) l WHERE c.id = 1;
  SELECT count(*) INTO v_held FROM lane_dispatch.tickets t WHERE t.host = v_me.host AND t.state IN ('claimed','running');
  IF v_held >= v_me.max_claims THEN RETURN jsonb_build_object('status', 'none'); END IF;
  SELECT r.o_full, r.o_under INTO v_full, v_under FROM lane_dispatch.focus_room(v_focus, v_levels, v_groups, v_limits) r;
  SELECT t.id, lane_dispatch.focus_rank(t.priority, lane_dispatch.focus_name(t.header, v_focus), v_focus, v_levels, v_groups, cardinality(v_under) > 0 AND lane_dispatch.focus_group(t.header, v_focus, v_levels) = ANY (v_under)) AS focus_rank, t.cpu_cores, lane_dispatch.claim_need(t.cpu_cores, t.min_cpu_cores, v_now - t.created_at, v_floor_after) AS need INTO v_t FROM lane_dispatch.tickets t
   WHERE t.state = 'queued' AND NOT t.cancel_requested AND t.min_protocol <= v_protocol AND t.not_before <= v_now
     AND lane_dispatch.eligible(t.requires_tags, lane_dispatch.ticket_repo(t.header), v_me.tags, v_me.allowed_repos, v_me.repo_mode)
     AND lane_dispatch.placeable_on(t.class_platform, t.avoid_hosts, v_me.host, v_me.platform)
     AND (NOT t.avoid_tags && v_me.tags OR v_now - t.created_at >= v_avoid_grace)
     AND lane_dispatch.claim_need(t.cpu_cores, t.min_cpu_cores, v_now - t.created_at, v_floor_after) <= p_free_cpu AND t.memory_bytes <= p_free_mem
     AND NOT (t.lane_key = ANY (coalesce(p_held_keys, '{}')))
     AND t.requires <@ coalesce(p_has_tools, '{}')
     AND NOT lane_dispatch.denied(v_deny, lane_dispatch.ticket_repo(t.header), t.lane, t.requires)
     AND (t.priority >= 9 OR cardinality(v_full) = 0 OR NOT coalesce(lane_dispatch.focus_group(t.header, v_focus, v_levels) = ANY (v_full), false))
     AND lane_dispatch.ticket_weight(t.header, p_weight_limit) <= coalesce(p_free_weight::numeric, 'Infinity'::numeric)
   ORDER BY lane_dispatch.focus_rank(t.priority, lane_dispatch.focus_name(t.header, v_focus), v_focus, v_levels, v_groups, cardinality(v_under) > 0 AND lane_dispatch.focus_group(t.header, v_focus, v_levels) = ANY (v_under)) DESC,
            (t.priority < 4 AND CASE WHEN t.ages THEN greatest(v_now - t.created_at, interval '0') ELSE interval '0' END < v_low_hold),
            lane_dispatch.eff_score(t.priority, t.ages, extract(epoch FROM v_now - t.created_at)) DESC,
            lane_dispatch.fifo_since(t.priority, t.ages, t.created_at, v_now) NULLS LAST,
            lane_dispatch.scarcity(t.requires_tags, lane_dispatch.ticket_repo(t.header), t.class_platform, t.avoid_hosts), t.created_at, t.id LIMIT 1 FOR UPDATE SKIP LOCKED;
  IF NOT FOUND THEN RETURN jsonb_build_object('status', 'none'); END IF;
  v_token := gen_random_uuid();
  IF p_capacity_cpu IS NOT NULL AND v_held > 0 THEN
    SELECT t.id, lane_dispatch.focus_rank(t.priority, lane_dispatch.focus_name(t.header, v_focus), v_focus, v_levels, v_groups, cardinality(v_under) > 0 AND lane_dispatch.focus_group(t.header, v_focus, v_levels) = ANY (v_under)) AS focus_rank, lane_dispatch.claim_need(t.cpu_cores, t.min_cpu_cores, v_now - t.created_at, v_floor_after) AS need, t.memory_bytes,
           lane_dispatch.ticket_weight(t.header, p_weight_limit) AS weight, CASE WHEN t.ages THEN v_now - t.created_at ELSE interval '0' END AS credited INTO v_head FROM lane_dispatch.tickets t
   WHERE t.state = 'queued' AND NOT t.cancel_requested AND t.min_protocol <= v_protocol AND t.not_before <= v_now
     AND lane_dispatch.eligible(t.requires_tags, lane_dispatch.ticket_repo(t.header), v_me.tags, v_me.allowed_repos, v_me.repo_mode)
     AND lane_dispatch.placeable_on(t.class_platform, t.avoid_hosts, v_me.host, v_me.platform)
     AND (NOT t.avoid_tags && v_me.tags OR v_now - t.created_at >= v_avoid_grace)
     AND lane_dispatch.claim_need(t.cpu_cores, t.min_cpu_cores, v_now - t.created_at, v_floor_after) <= p_capacity_cpu AND t.memory_bytes <= coalesce(p_capacity_mem, p_free_mem)
     AND (t.id = v_t.id OR t.priority >= 4 OR v_low_hold = interval '0')
     AND NOT (t.lane_key = ANY (coalesce(p_held_keys, '{}')))
     AND t.requires <@ coalesce(p_has_tools, '{}')
     AND NOT lane_dispatch.denied(v_deny, lane_dispatch.ticket_repo(t.header), t.lane, t.requires)
     AND (t.priority >= 9 OR cardinality(v_full) = 0 OR NOT coalesce(lane_dispatch.focus_group(t.header, v_focus, v_levels) = ANY (v_full), false))
   ORDER BY lane_dispatch.focus_rank(t.priority, lane_dispatch.focus_name(t.header, v_focus), v_focus, v_levels, v_groups, cardinality(v_under) > 0 AND lane_dispatch.focus_group(t.header, v_focus, v_levels) = ANY (v_under)) DESC,
            (t.priority < 4 AND CASE WHEN t.ages THEN greatest(v_now - t.created_at, interval '0') ELSE interval '0' END < v_low_hold),
            lane_dispatch.eff_score(t.priority, t.ages, extract(epoch FROM v_now - t.created_at)) DESC,
            lane_dispatch.fifo_since(t.priority, t.ages, t.created_at, v_now) NULLS LAST,
            lane_dispatch.scarcity(t.requires_tags, lane_dispatch.ticket_repo(t.header), t.class_platform, t.avoid_hosts), t.created_at, t.id LIMIT 1;
    IF FOUND AND (extract(epoch FROM v_head.credited) >= lane_dispatch.age_horizon_s() OR (cardinality(v_focus) > 0 AND v_head.focus_rank > v_t.focus_rank))
       AND NOT (v_head.need <= p_free_cpu AND v_head.memory_bytes <= p_free_mem AND v_head.weight <= coalesce(p_free_weight::numeric, 'Infinity'::numeric)) AND lane_dispatch.head_fits_soon(v_me.host, v_now, v_head.id, v_head.need, v_head.memory_bytes, v_head.weight, p_free_cpu, p_free_mem, p_capacity_cpu, p_capacity_mem, p_free_weight, p_weight_limit) THEN
      RETURN jsonb_build_object('status', 'none', 'reserved_for', v_head.id);
    END IF;
  END IF;
  v_id := v_t.id;
  v_grant := CASE WHEN v_t.cpu_cores <= p_free_cpu THEN v_t.cpu_cores ELSE greatest(v_t.need, floor(p_free_cpu)) END;
  UPDATE lane_dispatch.tickets SET state = 'claimed', epoch = epoch + 1, claim_token = v_token, host = v_me.host, status_changed_at = v_now, lease_until = v_now + interval '120 seconds',
         claimed_cpu_cores = v_grant
   WHERE id = v_id RETURNING epoch INTO v_epoch;
  INSERT INTO lane_dispatch.attempts (ticket, epoch, host, claim_token) VALUES (v_id, v_epoch, v_me.host, v_token);
  PERFORM lane_dispatch.notify_ticket(v_id, 'claimed', v_epoch, NULL);
  INSERT INTO lane_dispatch.claim_requests (login_role, req, ticket, epoch, claim_token) VALUES (session_user, p_req, v_id, v_epoch, v_token);
  RETURN lane_dispatch.claim_view(v_id, v_epoch, v_token);
END $$;

-- Ownership and grants of this file's functions, as functions.sql's loop sets them for its own: owned by lane_definer, none executable by PUBLIC.
ALTER FUNCTION lane_dispatch.focus_rank(int, text, text[]) OWNER TO lane_definer;
ALTER FUNCTION lane_dispatch.focus_rank(int, text, text[], int[], int) OWNER TO lane_definer;
ALTER FUNCTION lane_dispatch.focus_rank(int, text, text[], int[], int, boolean) OWNER TO lane_definer;
ALTER FUNCTION lane_dispatch.focus_name(jsonb, text[]) OWNER TO lane_definer;
ALTER FUNCTION lane_dispatch.focus_group(jsonb, text[], int[]) OWNER TO lane_definer;
ALTER FUNCTION lane_dispatch.focus_running(text[], int[], int) OWNER TO lane_definer;
ALTER FUNCTION lane_dispatch.focus_room(text[], int[], int, jsonb) OWNER TO lane_definer;
ALTER FUNCTION lane_dispatch.ld_focus() OWNER TO lane_definer;
ALTER FUNCTION lane_dispatch.ld_set_focus_groups(jsonb, int, jsonb) OWNER TO lane_definer;
ALTER FUNCTION lane_dispatch.ld_set_focus(text[]) OWNER TO lane_definer;
ALTER FUNCTION lane_dispatch.ld_focus_off(boolean) OWNER TO lane_definer;
ALTER FUNCTION lane_dispatch.ld_claim(uuid, real, bigint, text[], text[], real, bigint, real, real) OWNER TO lane_definer;
REVOKE ALL ON FUNCTION lane_dispatch.focus_rank(int, text, text[]), lane_dispatch.focus_rank(int, text, text[], int[], int), lane_dispatch.focus_rank(int, text, text[], int[], int, boolean),
  lane_dispatch.focus_name(jsonb, text[]), lane_dispatch.focus_group(jsonb, text[], int[]), lane_dispatch.focus_running(text[], int[], int), lane_dispatch.focus_room(text[], int[], int, jsonb),
  lane_dispatch.ld_focus(), lane_dispatch.ld_set_focus_groups(jsonb, int, jsonb), lane_dispatch.ld_set_focus(text[]), lane_dispatch.ld_focus_off(boolean),
  lane_dispatch.ld_claim(uuid, real, bigint, text[], text[], real, bigint, real, real) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION lane_dispatch.ld_focus() TO lane_submit, lane_admin;
GRANT EXECUTE ON FUNCTION lane_dispatch.ld_set_focus(text[]), lane_dispatch.ld_focus_off(boolean) TO lane_admin;
GRANT EXECUTE ON FUNCTION lane_dispatch.ld_set_focus_groups(jsonb, int, jsonb) TO lane_admin;
GRANT EXECUTE ON FUNCTION lane_dispatch.ld_claim(uuid, real, bigint, text[], text[], real, bigint, real, real) TO lane_agent;
