-- PKG-702: the focus list. A waiting test of a listed repo is claimed before other repos' tests (ld_claim, functions.sql); priority 9 stays first. Empty, the default, changes nothing.
-- Its publisher sets it again every hour; after focus_ttl_s without that it lapses, so a dead publisher cannot hold other projects back for good.
ALTER TABLE lane_dispatch.cluster ADD COLUMN focus_repos text[] NOT NULL DEFAULT '{}', ADD COLUMN focus_set_at timestamptz,
  ADD COLUMN focus_ttl_s int NOT NULL DEFAULT 21600 CHECK (focus_ttl_s > 0);

CREATE OR REPLACE FUNCTION lane_dispatch.ld_focus() RETURNS jsonb
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, lane_dispatch, pg_temp AS $$
BEGIN
  PERFORM lane_dispatch.ld_entry();
  RETURN (SELECT jsonb_build_object('repos', to_jsonb(c.focus_repos), 'set_at', c.focus_set_at, 'active', cardinality(c.focus_repos) > 0 AND coalesce(c.focus_set_at > lane_dispatch.now() - make_interval(secs => c.focus_ttl_s), false), 'age_s', floor(extract(epoch FROM lane_dispatch.now() - c.focus_set_at))::bigint)
            FROM lane_dispatch.cluster c WHERE c.id = 1);
END $$;
REVOKE ALL ON FUNCTION lane_dispatch.ld_focus() FROM PUBLIC;
GRANT EXECUTE ON FUNCTION lane_dispatch.ld_focus() TO lane_submit, lane_admin;

-- Replaces the whole list; '{}' clears it.
CREATE OR REPLACE FUNCTION lane_dispatch.ld_set_focus(p_repos text[]) RETURNS jsonb
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, lane_dispatch, pg_temp AS $$
BEGIN
  PERFORM lane_dispatch.ld_entry();
  IF p_repos IS NULL OR cardinality(p_repos) > 32 OR EXISTS (SELECT 1 FROM unnest(p_repos) AS g(repo) WHERE coalesce(g.repo !~ '\S', true) OR length(g.repo) > 200) THEN
    RAISE EXCEPTION 'the focus list is at most 32 repo names of 1 to 200 characters' USING ERRCODE = '22023';
  END IF;
  -- this migration commits before functions.sql is re-applied, and an older ld_claim would ignore the list
  IF EXISTS (SELECT 1 FROM pg_proc f WHERE f.pronamespace = 'lane_dispatch'::regnamespace AND f.proname = 'ld_claim' AND f.prosrc NOT LIKE '%focus_repos%') THEN
    RAISE EXCEPTION 'the installed ld_claim does not read focus_repos, so a focus list would do nothing: apply sql/lane/functions.sql first' USING ERRCODE = '55000';
  END IF;
  UPDATE lane_dispatch.cluster SET focus_repos = ARRAY(SELECT lower(g.repo) FROM unnest(p_repos) AS g(repo)), focus_set_at = lane_dispatch.now() WHERE id = 1;
  RETURN lane_dispatch.ld_focus();
END $$;
REVOKE ALL ON FUNCTION lane_dispatch.ld_set_focus(text[]) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION lane_dispatch.ld_set_focus(text[]) TO lane_admin;
