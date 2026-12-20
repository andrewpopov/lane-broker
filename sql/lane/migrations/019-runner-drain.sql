-- PKG-628: a per-runner stop-claiming switch. runners.drain_until is the instant until which ld_claim (functions.sql) hands the runner no new ticket; NULL or a past instant means not draining.
-- Complete in this one migration: an applied migration is never re-run, so the functions and their ACLs live here, and functions.sql only re-owns them. No roles are touched.
ALTER TABLE lane_dispatch.runners ADD COLUMN drain_until timestamptz;

-- Sets (p_for) or clears (NULL) a runner's drain. The expiry is lane_dispatch.now() + p_for, so it is on the DB clock. Takes the same principals row lock ld_claim takes, so a claim and a drain serialize.
CREATE OR REPLACE FUNCTION lane_dispatch.ld_set_drain(p_host text, p_for interval) RETURNS jsonb
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, lane_dispatch, pg_temp AS $$
DECLARE v_until timestamptz;
BEGIN
  PERFORM lane_dispatch.ld_entry();
  IF p_for IS NOT NULL AND (p_for <= interval '0' OR p_for > interval '24 hours') THEN
    RAISE EXCEPTION 'a drain lasts more than 0 and at most 24 hours, not %', p_for USING ERRCODE = '22023';
  END IF;
  PERFORM 1 FROM lane_dispatch.principals p WHERE p.host = p_host AND p.kind = 'agent' FOR UPDATE;
  IF NOT FOUND THEN
    RAISE EXCEPTION 'no agent principal for host %', p_host USING ERRCODE = 'P0002';
  END IF;
  UPDATE lane_dispatch.runners SET drain_until = lane_dispatch.now() + p_for WHERE host = p_host RETURNING drain_until INTO v_until;
  IF NOT FOUND THEN
    RAISE EXCEPTION 'runner % has an agent principal but has never registered (no runners row), so there is nothing to drain; start its agent once, then drain it', p_host USING ERRCODE = 'P0002';
  END IF;
  RETURN jsonb_build_object('host', p_host, 'drain_until', v_until);
END $$;
REVOKE ALL ON FUNCTION lane_dispatch.ld_set_drain(text, interval) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION lane_dispatch.ld_set_drain(text, interval) TO lane_admin;

-- One consistent snapshot of drain state and lease count: a jsonb array ordered by host. p_host NULL lists every runner that has a drain_until; p_host set gives that host's entry (drain_until null when none), or [] without a runners row.
CREATE OR REPLACE FUNCTION lane_dispatch.ld_runner_drains(p_host text DEFAULT NULL) RETURNS jsonb
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, lane_dispatch, pg_temp AS $$
DECLARE v_now timestamptz;
BEGIN
  PERFORM lane_dispatch.ld_entry();
  v_now := lane_dispatch.now();
  RETURN coalesce((SELECT jsonb_agg(jsonb_build_object('host', r.host, 'drain_until', r.drain_until, 'draining', coalesce(r.drain_until > v_now, false), 'last_seen', r.last_seen,
                                                       'leases', (SELECT count(*)::int FROM lane_dispatch.tickets t WHERE t.host = r.host AND t.state IN ('claimed','running'))) ORDER BY r.host)
                     FROM lane_dispatch.runners r WHERE CASE WHEN p_host IS NULL THEN r.drain_until IS NOT NULL ELSE r.host = p_host END), '[]'::jsonb);
END $$;
REVOKE ALL ON FUNCTION lane_dispatch.ld_runner_drains(text) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION lane_dispatch.ld_runner_drains(text) TO lane_submit, lane_admin;
