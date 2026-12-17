import { test } from 'node:test';
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';

// BRAIN-1464: a pull ticket on a dead runner settles lost 30 min after its last heartbeat, not the SQL default of 2 h.
const script = readFileSync(new URL('../ops/pull/lane-dispatch-reap.sh', import.meta.url), 'utf8');
const runbook = readFileSync(new URL('../docs/guides/lane-dispatch-db-runbook.md', import.meta.url), 'utf8');
const reapSql = script.match(/-c "(BEGIN;[^"]*ld_reap\([^"]*COMMIT;)"/)?.[1];

test('the reap timer settles a silent running ticket lost after 30 minutes', () => {
  assert.ok(reapSql, 'lane-dispatch-reap.sh runs ld_reap in its own transaction');
  assert.match(reapSql, /ld_reap\(p_lost_after => interval '30 minutes'\)/);
});

test('the runbook quotes the reap transaction the timer actually runs', () => {
  assert.ok(runbook.includes(reapSql), 'docs/guides/lane-dispatch-db-runbook.md shows the same ld_reap call as the script');
});
