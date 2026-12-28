-- PKG-702: an admin moves one waiting test to another priority band; every move is logged. No foreign key: the log outlives a pruned ticket.
CREATE TABLE IF NOT EXISTS lane_dispatch.ticket_moves (
  ticket uuid NOT NULL,
  moved_at timestamptz NOT NULL,
  from_priority smallint NOT NULL,
  to_priority smallint NOT NULL,
  reason text NOT NULL,
  by text NOT NULL
);

-- Changes priority alone: created_at stays, so the ticket keeps its age and its place among equals.
CREATE OR REPLACE FUNCTION lane_dispatch.ld_move_ticket(p_id uuid, p_priority int, p_reason text, p_by text) RETURNS jsonb
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, lane_dispatch, pg_temp AS $$
DECLARE v_t record; v_moved boolean;
BEGIN
  PERFORM lane_dispatch.ld_entry();
  IF p_priority IS NULL OR p_priority NOT IN (0, 4, 7, 9) THEN
    RAISE EXCEPTION 'a ticket moves to priority 0, 4, 7 or 9, not %', coalesce(p_priority::text, 'NULL') USING ERRCODE = '22023';
  END IF;
  IF coalesce(p_reason !~ '\S', true) OR length(p_reason) > 200 THEN
    RAISE EXCEPTION 'a move needs a reason of 1 to 200 characters' USING ERRCODE = '22023';
  END IF;
  IF coalesce(p_by !~ '\S', true) THEN
    RAISE EXCEPTION 'a move needs the name of who makes it' USING ERRCODE = '22023';
  END IF;
  SELECT t.state, t.cancel_requested, t.priority, lane_dispatch.ticket_repo(t.header) AS repo, t.lane INTO v_t FROM lane_dispatch.tickets t WHERE t.id = p_id FOR UPDATE;
  IF NOT FOUND THEN
    RAISE EXCEPTION 'no ticket %', p_id USING ERRCODE = 'P0002';
  END IF;
  IF v_t.state <> 'queued' OR v_t.cancel_requested THEN
    -- Returned, not raised: raising would roll back a restore that ld_entry has just settled, and that restore may be why the ticket is no longer queued.
    RETURN jsonb_build_object('id', p_id, 'refused', format('ticket %s is %s, so it cannot move: only a queued ticket with no cancel request does', p_id,
      v_t.state || CASE WHEN v_t.cancel_requested THEN ' with a cancel requested' ELSE '' END));
  END IF;
  v_moved := v_t.priority <> p_priority;
  IF v_moved THEN
    UPDATE lane_dispatch.tickets SET priority = p_priority WHERE id = p_id;
    INSERT INTO lane_dispatch.ticket_moves (ticket, moved_at, from_priority, to_priority, reason, by) VALUES (p_id, lane_dispatch.now(), v_t.priority, p_priority, p_reason, p_by);
    PERFORM pg_notify('ld_work', '');
  END IF;
  RETURN jsonb_build_object('id', p_id, 'from', v_t.priority, 'to', p_priority, 'moved', v_moved, 'reason', p_reason, 'by', p_by, 'repo', v_t.repo, 'lane', v_t.lane);
END $$;
REVOKE ALL ON FUNCTION lane_dispatch.ld_move_ticket(uuid, int, text, text) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION lane_dispatch.ld_move_ticket(uuid, int, text, text) TO lane_admin;
