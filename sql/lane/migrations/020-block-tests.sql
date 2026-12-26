-- PKG-628: a block records who set it and why, and can last until lifted: drain_until 'infinity', which ld_claim's gate (functions.sql, unchanged) already reads as in the future.
ALTER TABLE lane_dispatch.runners ADD COLUMN drain_reason text, ADD COLUMN drain_by text, ADD COLUMN drained_at timestamptz;

-- Blocks a runner for p_for, or until lifted when p_for is NULL. Takes the same principals row lock ld_claim takes, so a claim and a block serialize.
CREATE OR REPLACE FUNCTION lane_dispatch.ld_set_drain(p_host text, p_for interval, p_reason text, p_by text) RETURNS jsonb
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, lane_dispatch, pg_temp AS $$
DECLARE v_now timestamptz; v_row jsonb;
BEGIN
  PERFORM lane_dispatch.ld_entry();
  IF p_for <= interval '0' THEN
    RAISE EXCEPTION 'a block lasts more than 0, not %', p_for USING ERRCODE = '22023';
  END IF;
  IF coalesce(p_reason !~ '\S', true) OR length(p_reason) > 200 THEN
    RAISE EXCEPTION 'a block needs a reason of 1 to 200 characters' USING ERRCODE = '22023';
  END IF;
  IF coalesce(p_by !~ '\S', true) THEN
    RAISE EXCEPTION 'a block needs the name of who sets it' USING ERRCODE = '22023';
  END IF;
  -- this migration commits before functions.sql is re-applied, and an older ld_claim would ignore the block
  IF EXISTS (SELECT 1 FROM pg_proc f WHERE f.pronamespace = 'lane_dispatch'::regnamespace AND f.proname = 'ld_claim' AND f.prosrc NOT LIKE '%drain_until%') THEN
    RAISE EXCEPTION 'the installed ld_claim does not read drain_until, so a block would do nothing: apply sql/lane/functions.sql first' USING ERRCODE = '55000';
  END IF;
  PERFORM 1 FROM lane_dispatch.principals p WHERE p.host = p_host AND p.kind = 'agent' FOR UPDATE;
  IF NOT FOUND THEN
    RAISE EXCEPTION 'no agent principal for host %', p_host USING ERRCODE = 'P0002';
  END IF;
  v_now := lane_dispatch.now();
  UPDATE lane_dispatch.runners r SET drain_until = coalesce(v_now + p_for, 'infinity'), drain_reason = p_reason, drain_by = p_by, drained_at = v_now WHERE r.host = p_host
    RETURNING jsonb_build_object('host', r.host, 'drain_until', r.drain_until, 'reason', r.drain_reason, 'by', r.drain_by, 'since', r.drained_at,
                                 'leases', (SELECT count(*)::int FROM lane_dispatch.tickets t WHERE t.host = r.host AND t.state IN ('claimed','running'))) INTO v_row;
  IF NOT FOUND THEN
    RAISE EXCEPTION 'runner % has an agent principal but has never registered (no runners row), so there is nothing to block; start its agent once, then block it', p_host USING ERRCODE = 'P0002';
  END IF;
  RETURN v_row;
END $$;
REVOKE ALL ON FUNCTION lane_dispatch.ld_set_drain(text, interval, text, text) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION lane_dispatch.ld_set_drain(text, interval, text, text) TO lane_admin;

CREATE OR REPLACE FUNCTION lane_dispatch.ld_clear_drain(p_host text) RETURNS jsonb
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, lane_dispatch, pg_temp AS $$
DECLARE v_row jsonb;
BEGIN
  PERFORM lane_dispatch.ld_entry();
  PERFORM 1 FROM lane_dispatch.principals p WHERE p.host = p_host AND p.kind = 'agent' FOR UPDATE;
  IF NOT FOUND THEN
    RAISE EXCEPTION 'no agent principal for host %', p_host USING ERRCODE = 'P0002';
  END IF;
  UPDATE lane_dispatch.runners r SET drain_until = NULL, drain_reason = NULL, drain_by = NULL, drained_at = NULL WHERE r.host = p_host
    RETURNING jsonb_build_object('host', r.host, 'drain_until', r.drain_until, 'reason', r.drain_reason, 'by', r.drain_by, 'since', r.drained_at) INTO v_row;
  IF NOT FOUND THEN
    RAISE EXCEPTION 'runner % has an agent principal but has never registered (no runners row), so there is no block to lift', p_host USING ERRCODE = 'P0002';
  END IF;
  RETURN v_row;
END $$;
REVOKE ALL ON FUNCTION lane_dispatch.ld_clear_drain(text) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION lane_dispatch.ld_clear_drain(text) TO lane_admin;

-- The form 019 released: NULL lifts the block, a duration blocks in the caller's login name.
CREATE OR REPLACE FUNCTION lane_dispatch.ld_set_drain(p_host text, p_for interval) RETURNS jsonb
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, lane_dispatch, pg_temp AS $$
BEGIN
  IF p_for IS NULL THEN RETURN lane_dispatch.ld_clear_drain(p_host); END IF;
  RETURN lane_dispatch.ld_set_drain(p_host, p_for, 'set without a reason', session_user::text);
END $$;
REVOKE ALL ON FUNCTION lane_dispatch.ld_set_drain(text, interval) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION lane_dispatch.ld_set_drain(text, interval) TO lane_admin;

CREATE OR REPLACE FUNCTION lane_dispatch.ld_runner_drains(p_host text DEFAULT NULL) RETURNS jsonb
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, lane_dispatch, pg_temp AS $$
DECLARE v_now timestamptz;
BEGIN
  PERFORM lane_dispatch.ld_entry();
  v_now := lane_dispatch.now();
  RETURN coalesce((SELECT jsonb_agg(jsonb_build_object('host', r.host, 'drain_until', r.drain_until, 'draining', coalesce(r.drain_until > v_now, false), 'last_seen', r.last_seen,
                                                       'reason', r.drain_reason, 'by', r.drain_by, 'since', r.drained_at,
                                                       'leases', (SELECT count(*)::int FROM lane_dispatch.tickets t WHERE t.host = r.host AND t.state IN ('claimed','running'))) ORDER BY r.host)
                     FROM lane_dispatch.runners r WHERE CASE WHEN p_host IS NULL THEN r.drain_until IS NOT NULL ELSE r.host = p_host END), '[]'::jsonb);
END $$;
