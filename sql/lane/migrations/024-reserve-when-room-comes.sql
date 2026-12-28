-- PKG-745: ld_claim keeps room for the head only while that room can come free soon. A claim of this runner's that began reserve_run_s ago or earlier is old: it
-- promises nothing, so its room counts only as capacity less the old claims. The head's room comes soon when it fits the larger of free + the young claims and
-- capacity - the old claims (processors, memory), and free weight + the young claims' weight (4 decimals: real::numeric keeps 6 digits). A head that has waited 12 * reserve_run_s is held for as before,
-- so small runs cannot starve it. reserve_run_s = 0 gives the old rule back. The function lives here because functions.sql may not grow; only ld_claim calls it.
ALTER TABLE lane_dispatch.cluster ADD COLUMN reserve_run_s int NOT NULL DEFAULT 1800 CHECK (reserve_run_s >= 0);

CREATE OR REPLACE FUNCTION lane_dispatch.head_fits_soon(p_host text, p_now timestamptz, p_head uuid, p_need real, p_mem bigint, p_weight numeric,
  p_free_cpu real, p_free_mem bigint, p_capacity_cpu real, p_capacity_mem bigint, p_free_weight real, p_weight_limit real) RETURNS boolean
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, lane_dispatch, pg_temp AS $$
DECLARE v_run_s int; v_created timestamptz; v_room record; v_short text;
BEGIN
  SELECT c.reserve_run_s INTO v_run_s FROM lane_dispatch.cluster c WHERE c.id = 1;
  SELECT t.created_at INTO v_created FROM lane_dispatch.tickets t WHERE t.id = p_head;
  IF v_run_s = 0 OR v_created <= p_now - make_interval(secs => 12.0 * v_run_s) THEN RETURN true; END IF;
  SELECT coalesce(sum(x.cpu) FILTER (WHERE NOT x.old), 0) AS young_cpu, coalesce(sum(x.cpu) FILTER (WHERE x.old), 0) AS old_cpu,
         coalesce(sum(x.mem) FILTER (WHERE NOT x.old), 0) AS young_mem, coalesce(sum(x.mem) FILTER (WHERE x.old), 0) AS old_mem,
         coalesce(sum(x.weight) FILTER (WHERE NOT x.old), 0) AS young_weight
    INTO v_room
    FROM (SELECT coalesce(t.claimed_cpu_cores, t.cpu_cores) AS cpu, t.memory_bytes AS mem, lane_dispatch.ticket_weight(t.header, p_weight_limit) AS weight,
                 coalesce(t.started_at, t.status_changed_at) <= p_now - make_interval(secs => v_run_s) AS old
            FROM lane_dispatch.tickets t WHERE t.host = p_host AND t.state IN ('claimed','running')) x;
  v_short := concat_ws(', ',
    CASE WHEN p_need > greatest(p_free_cpu + v_room.young_cpu, p_capacity_cpu - v_room.old_cpu) THEN 'processors' END,
    CASE WHEN p_mem > greatest(p_free_mem + v_room.young_mem, p_capacity_mem - v_room.old_mem) THEN 'memory' END,
    CASE WHEN round(p_weight, 4) > round(p_free_weight::numeric + v_room.young_weight, 4) THEN 'weight' END);
  IF v_short = '' THEN RETURN true; END IF;
  RAISE LOG 'reserve-soon: runner % does not wait for head %: no room soon for %', p_host, p_head, v_short;
  RETURN false;
END $$;
REVOKE ALL ON FUNCTION lane_dispatch.head_fits_soon(text, timestamptz, uuid, real, bigint, numeric, real, bigint, real, bigint, real, real) FROM PUBLIC;
