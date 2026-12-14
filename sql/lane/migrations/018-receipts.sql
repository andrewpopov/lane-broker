-- PKG-562: test receipts. A client that ran a lane at a commit publishes what it ran and its exit, so a later run of the same command at the same tree can show the result instead of re-running.
-- Rows are published through lane_dispatch.ld_publish_receipt and read through the view lane.receipt_v1 (both in ../functions.sql); ld_prune ages them out with the ticket rows.
-- No roles are touched, so a NOCREATEROLE migrator applies this.
CREATE TABLE lane_dispatch.receipts (
  id text PRIMARY KEY,
  repo_key text NOT NULL,
  lane text NOT NULL,
  head_sha text NOT NULL CHECK (head_sha ~ '^[0-9a-f]{40}$'),
  head_tree text CHECK (head_tree ~ '^[0-9a-f]{40}$'),
  tree_clean boolean NOT NULL,
  argv jsonb NOT NULL,
  cmd_fingerprint text NOT NULL,
  content_key text,
  exit integer NOT NULL,
  ran_on text NOT NULL,
  cached_from text,
  ran_at timestamptz NOT NULL,
  published_at timestamptz NOT NULL DEFAULT now(),
  published_by text NOT NULL
);
CREATE INDEX receipts_repo_head ON lane_dispatch.receipts (repo_key, head_sha);
-- ld_prune ages receipts out by published_at.
CREATE INDEX receipts_published_at ON lane_dispatch.receipts (published_at);
