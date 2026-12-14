// @requires pg
import { describe, test, before, after, afterEach } from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import path from 'node:path';
import { randomUUID } from 'node:crypto';
import { applyMigrations, LANE_SQL_DIR } from '../src/lane-db.js';
import { PgCluster, pgSkipOption } from './lane-db-harness.js';
import { makeTmpDir } from './helpers/tmp.js';

/**
 * BRAIN-400 (review finding F2): the lane schema is versioned. sql/lane/migrations/NNN-*.sql are table migrations, each applied once in
 * its own transaction and recorded in lane.schema_version; sql/lane/functions.sql is CREATE OR REPLACE and re-applied after them on every
 * run. A lane schema the runner does not recognise (no version row, or a version it has no file for) is refused, never merged with
 * IF NOT EXISTS. The fixture directories are copies of the real one plus a test-only migration.
 */
const REAL_MIGRATIONS = fs.readdirSync(path.join(LANE_SQL_DIR, 'migrations')).filter((f) => /^\d+-.*\.sql$/.test(f)).sort();

describe('lane schema versioning', { skip: pgSkipOption, timeout: 120000 }, () => {
  let cluster;
  const tmp = [];
  before(() => { cluster = PgCluster.start(); });
  after(async () => { await cluster?.closeClients(); cluster?.stop(); for (const d of tmp) fs.rmSync(d, { recursive: true, force: true }); });
  afterEach(() => cluster.closeClients());

  async function emptyDb() {
    const admin = await cluster.admin();
    const name = `m_${randomUUID().replaceAll('-', '').slice(0, 12)}`;
    await admin.query(`CREATE DATABASE ${name}`);
    return cluster.client(name);
  }

  /** A copy of sql/lane with extra migrations, e.g. { '900-sample.sql': 'ALTER TABLE ...' }. */
  function fixtureDir(extra = {}) {
    const dir = makeTmpDir('lane-mig-');
    tmp.push(dir);
    fs.cpSync(LANE_SQL_DIR, dir, { recursive: true });
    for (const [name, sql] of Object.entries(extra)) fs.writeFileSync(path.join(dir, 'migrations', name), sql);
    return dir;
  }
  const versions = async (c) => (await c.query('SELECT version FROM lane.schema_version ORDER BY version')).rows.map((r) => r.version);

  test('a fresh database gets every migration in order, one version row each, then the functions', async () => {
    const c = await emptyDb();
    const r = await applyMigrations(c);
    assert.deepEqual(r.applied, REAL_MIGRATIONS);
    assert.equal(r.version, REAL_MIGRATIONS.length);
    assert.deepEqual(await versions(c), REAL_MIGRATIONS.map((_, i) => i + 1));
    assert.equal((await c.query("SELECT count(*)::int AS n FROM pg_proc WHERE proname = 'claim_next'")).rows[0].n, 1);
    assert.deepEqual((await c.query('SELECT wsjf_enabled, deadlines_enabled FROM lane.config')).rows, [{ wsjf_enabled: false, deadlines_enabled: false }]);   // off until the ETA gate passes
  });

  test('re-applying is a no-op for the tables: nothing re-runs, no new version row, data kept; the functions are re-applied', async () => {
    const c = await emptyDb();
    await applyMigrations(c);
    await c.query("INSERT INTO lane.hosts (host_id) VALUES ('keep')");
    await c.query("DROP FUNCTION lane.open_stage(uuid)");     // functions are re-created from the file on every run
    const r = await applyMigrations(c);
    assert.deepEqual(r.applied, []);
    assert.equal(r.version, REAL_MIGRATIONS.length);
    assert.equal((await versions(c)).length, REAL_MIGRATIONS.length);
    assert.equal((await c.query('SELECT count(*)::int AS n FROM lane.hosts')).rows[0].n, 1);
    assert.equal((await c.query("SELECT count(*)::int AS n FROM pg_proc WHERE proname = 'open_stage'")).rows[0].n, 1);
  });

  test('a v1 to v2 sample migration adds a column to a populated table, once, and the functions are re-applied after it', async () => {
    const c = await emptyDb();
    const next = REAL_MIGRATIONS.length + 1;
    await applyMigrations(c);
    await c.query("INSERT INTO lane.hosts (host_id) VALUES ('h-old')");
    const dir = fixtureDir({ [`${String(next).padStart(3, '0')}-sample.sql`]: "ALTER TABLE lane.hosts ADD COLUMN note text NOT NULL DEFAULT 'none';" });
    const r = await applyMigrations(c, { dir });
    assert.deepEqual(r.applied, [`${String(next).padStart(3, '0')}-sample.sql`]);
    assert.equal(r.version, next);
    assert.deepEqual((await c.query('SELECT host_id, note FROM lane.hosts')).rows, [{ host_id: 'h-old', note: 'none' }]);
    assert.deepEqual((await applyMigrations(c, { dir })).applied, []);
  });

  test('migration 007 adds avoid_tags and the grace to a v6 queue, and the re-signed enqueue functions leave no old overload behind', async () => {
    const c = await emptyDb();
    const dir = fixtureDir();
    for (const f of ['007-avoid-tags.sql', '008-requires.sql', '009-elastic-head-reserve.sql', '010-claim-weight.sql', '011-ticket-status.sql', '012-host-identity-tag.sql', '013-repo-authz.sql', '014-dispatch-key.sql', '015-placement-constraints.sql', '016-runner-facts.sql', '017-runner-budget.sql', '018-receipts.sql']) fs.rmSync(path.join(dir, 'migrations', f));
    await applyMigrations(c, { dir });
    const OLD_ARGS = 'uuid, text, text, text, jsonb, jsonb, jsonb, text[], real, bigint, int, int, boolean, text, real';
    await c.query(`CREATE FUNCTION lane_dispatch.ld_enqueue(${OLD_ARGS}) RETURNS int LANGUAGE sql AS 'SELECT 1'`);
    await c.query(`CREATE FUNCTION lane_dispatch.ld_enqueue_fenced(text, ${OLD_ARGS}) RETURNS int LANGUAGE sql AS 'SELECT 1'`);
    const columns = async () => (await c.query("SELECT table_name, column_name FROM information_schema.columns WHERE table_schema = 'lane_dispatch' AND column_name IN ('avoid_tags', 'avoid_grace_s') ORDER BY 1, 2")).rows;
    assert.deepEqual(await columns(), []);
    assert.deepEqual((await applyMigrations(c)).applied, ['007-avoid-tags.sql', '008-requires.sql', '009-elastic-head-reserve.sql', '010-claim-weight.sql', '011-ticket-status.sql', '012-host-identity-tag.sql', '013-repo-authz.sql', '014-dispatch-key.sql', '015-placement-constraints.sql', '016-runner-facts.sql', '017-runner-budget.sql', '018-receipts.sql']);
    assert.deepEqual(await columns(), [{ table_name: 'cluster', column_name: 'avoid_grace_s' }, { table_name: 'tickets', column_name: 'avoid_tags' }]);
    assert.equal((await c.query('SELECT avoid_grace_s FROM lane_dispatch.cluster')).rows[0].avoid_grace_s, 120);
    const args = async (name) => (await c.query("SELECT pronargs::int AS n FROM pg_proc WHERE proname = $1 AND pronamespace = 'lane_dispatch'::regnamespace", [name])).rows.map((r) => r.n);
    assert.deepEqual([await args('ld_enqueue'), await args('ld_enqueue_fenced'), await args('ld_claim')], [[21], [22], [9]]);
    assert.equal((await c.query("SELECT count(*)::int AS n FROM information_schema.columns WHERE table_schema = 'lane_dispatch' AND table_name = 'tickets' AND column_name = 'requires'")).rows[0].n, 1);
  });

  test('migration 009 adds the elastic floor, the grant and the floor wait to a v8 queue, and leaves no v8 enqueue or claim overload behind', async () => {
    const c = await emptyDb();
    const dir = fixtureDir();
    for (const f of ['009-elastic-head-reserve.sql', '010-claim-weight.sql', '011-ticket-status.sql', '012-host-identity-tag.sql', '013-repo-authz.sql', '014-dispatch-key.sql', '015-placement-constraints.sql', '016-runner-facts.sql', '017-runner-budget.sql', '018-receipts.sql']) fs.rmSync(path.join(dir, 'migrations', f));
    await applyMigrations(c, { dir });
    const V8_ARGS = 'uuid, text, text, text, jsonb, jsonb, jsonb, text[], real, bigint, int, int, boolean, text, real, text[], text[]';
    await c.query(`CREATE FUNCTION lane_dispatch.ld_enqueue(${V8_ARGS}) RETURNS int LANGUAGE sql AS 'SELECT 1'`);
    await c.query(`CREATE FUNCTION lane_dispatch.ld_enqueue_fenced(text, ${V8_ARGS}) RETURNS int LANGUAGE sql AS 'SELECT 1'`);
    await c.query("CREATE FUNCTION lane_dispatch.ld_claim(uuid, real, bigint, text[], text[]) RETURNS int LANGUAGE sql AS 'SELECT 1'");
    const columns = async () => (await c.query("SELECT table_name, column_name FROM information_schema.columns WHERE table_schema = 'lane_dispatch' AND column_name IN ('min_cpu_cores', 'claimed_cpu_cores', 'elastic_floor_after_s') ORDER BY 1, 2")).rows;
    assert.deepEqual(await columns(), []);
    assert.deepEqual((await applyMigrations(c)).applied, ['009-elastic-head-reserve.sql', '010-claim-weight.sql', '011-ticket-status.sql', '012-host-identity-tag.sql', '013-repo-authz.sql', '014-dispatch-key.sql', '015-placement-constraints.sql', '016-runner-facts.sql', '017-runner-budget.sql', '018-receipts.sql']);
    assert.deepEqual(await columns(), [{ table_name: 'cluster', column_name: 'elastic_floor_after_s' }, { table_name: 'tickets', column_name: 'claimed_cpu_cores' }, { table_name: 'tickets', column_name: 'min_cpu_cores' }]);
    assert.equal((await c.query('SELECT elastic_floor_after_s FROM lane_dispatch.cluster')).rows[0].elastic_floor_after_s, 600);
    const args = async (name) => (await c.query("SELECT pronargs::int AS n FROM pg_proc WHERE proname = $1 AND pronamespace = 'lane_dispatch'::regnamespace", [name])).rows.map((r) => r.n);
    assert.deepEqual([await args('ld_enqueue'), await args('ld_enqueue_fenced'), await args('ld_claim')], [[21], [22], [9]]);
  });

  test('migration 010 versions the weight-aware claim: a v9 queue gains the nine-argument ld_claim and keeps no seven-argument overload', async () => {
    const c = await emptyDb();
    const dir = fixtureDir();
    for (const f of ['010-claim-weight.sql', '011-ticket-status.sql', '012-host-identity-tag.sql', '013-repo-authz.sql', '014-dispatch-key.sql', '015-placement-constraints.sql', '016-runner-facts.sql', '017-runner-budget.sql', '018-receipts.sql']) fs.rmSync(path.join(dir, 'migrations', f));
    await applyMigrations(c, { dir });
    await c.query("CREATE FUNCTION lane_dispatch.ld_claim(uuid, real, bigint, text[], text[], real, bigint) RETURNS int LANGUAGE sql AS 'SELECT 1'");
    assert.deepEqual((await applyMigrations(c)).applied, ['010-claim-weight.sql', '011-ticket-status.sql', '012-host-identity-tag.sql', '013-repo-authz.sql', '014-dispatch-key.sql', '015-placement-constraints.sql', '016-runner-facts.sql', '017-runner-budget.sql', '018-receipts.sql']);
    const { rows } = await c.query("SELECT pronargs::int AS n FROM pg_proc WHERE proname = 'ld_claim' AND pronamespace = 'lane_dispatch'::regnamespace");
    assert.deepEqual(rows.map((r) => r.n), [9]);
  });

  test('migration 013 backfills every existing agent to open, a connection held across it keeps claiming under the new functions, and a principal added afterwards enforces', async () => {
    const c = await emptyDb();
    const dir = fixtureDir();
    for (const f of ['013-repo-authz.sql', '014-dispatch-key.sql', '015-placement-constraints.sql', '016-runner-facts.sql', '017-runner-budget.sql', '018-receipts.sql']) fs.rmSync(path.join(dir, 'migrations', f));
    fs.copyFileSync(new URL('./fixtures/lane-v12-functions.sql', import.meta.url), path.join(dir, 'functions.sql'));
    await applyMigrations(c, { dir });
    assert.deepEqual(await versions(c), Array.from({ length: 12 }, (_, i) => i + 1));
    const { rows: [{ db }] } = await c.query('SELECT current_database() AS db');
    await c.query("DO $do$ BEGIN IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'lane_mig_agent') THEN CREATE ROLE lane_mig_agent LOGIN IN ROLE lane_agent; END IF; END $do$");
    await c.query(`INSERT INTO lane_dispatch.principals (login_role, host, kind, tags, allowed_repos, max_claims) VALUES
      ('lane_mig_agent', 'mig1', 'agent', '{linux}', '{*}', 1), ('lane_mig_listed', 'mig2', 'agent', '{}', '{repoA}', 1), ('lane_mig_submit', NULL, 'submit', '{}', '{}', 1)`);
    await c.query(`INSERT INTO lane_dispatch.tickets (id, owner, repo_key, lane, lane_key, binding, header, snapshot, cpu_cores, memory_bytes, incarnation)
      VALUES ('00000000-0000-0000-0000-000000000001', 'lane_mig_submit', 'repoZ', 'test', 'lk1', '{}', '{"cmd": ["true"]}', '{}', 1, 1000, 0)`);
    const held = await cluster.client(db, 'lane_mig_agent');
    await held.query("SELECT lane_dispatch.ld_register('t', 1, NULL)");
    const claimOnce = async (free) => (await held.query('SELECT lane_dispatch.ld_claim(gen_random_uuid(), $1::real, 1e9::bigint, \'{}\'::text[]) AS v', [free])).rows[0].v;
    assert.deepEqual(await claimOnce(0.5), { status: 'none' }, 'the v12 claim sees the ticket does not fit, and its plan is now cached in this session');

    assert.deepEqual((await applyMigrations(c)).applied, ['013-repo-authz.sql', '014-dispatch-key.sql', '015-placement-constraints.sql', '016-runner-facts.sql', '017-runner-budget.sql', '018-receipts.sql']);
    const modes = async () => (await c.query('SELECT login_role, repo_mode FROM lane_dispatch.principals ORDER BY login_role')).rows;
    assert.deepEqual(await modes(), [{ login_role: 'lane_mig_agent', repo_mode: 'open' }, { login_role: 'lane_mig_listed', repo_mode: 'open' }, { login_role: 'lane_mig_submit', repo_mode: 'enforce' }]);
    assert.equal((await claimOnce(8)).id, '00000000-0000-0000-0000-000000000001', 'an open agent with * still claims a ticket no one named, on the connection opened before the upgrade');
    assert.equal((await c.query("SELECT state FROM lane_dispatch.tickets")).rows[0].state, 'claimed');

    await c.query("SELECT lane_dispatch.ld_set_principal('lane_mig_new', 'agent', 'mig3', '{}', '{}', 1)");
    assert.equal((await c.query("SELECT repo_mode FROM lane_dispatch.principals WHERE login_role = 'lane_mig_new'")).rows[0].repo_mode, 'enforce', 'a principal that did not exist at the upgrade starts default-deny');
    const { rows: indexes } = await c.query("SELECT indexname FROM pg_indexes WHERE schemaname = 'lane_dispatch' AND indexname = 'tickets_terminal_recent'");
    assert.deepEqual(indexes.map((r) => r.indexname), ['tickets_terminal_recent']);
  });

  test('migration 015 upgrades a queue running 014 with its real functions: the placement columns, one overload per arity, the views, and an old ticket still unconstrained', async () => {
    const c = await emptyDb();
    const dir = fixtureDir();
    for (const f of ['015-placement-constraints.sql', '016-runner-facts.sql', '017-runner-budget.sql', '018-receipts.sql']) fs.rmSync(path.join(dir, 'migrations', f));
    fs.copyFileSync(new URL('./fixtures/lane-v14-functions.sql', import.meta.url), path.join(dir, 'functions.sql'));
    assert.equal((await applyMigrations(c, { dir })).version, 14);
    const old = randomUUID();
    await c.query(`INSERT INTO lane_dispatch.tickets (id, owner, repo_key, lane, lane_key, binding, header, snapshot, cpu_cores, memory_bytes, incarnation)
                   VALUES ($1, 'lane_old_submit', 'repoA', 'test', 'lk', '{}', '{}', '{}', 1, 1000, 0)`, [old]);
    assert.deepEqual((await applyMigrations(c)).applied, ['015-placement-constraints.sql', '016-runner-facts.sql', '017-runner-budget.sql', '018-receipts.sql']);
    const args = async (name) => (await c.query("SELECT pronargs::int AS n FROM pg_proc WHERE proname = $1 AND pronamespace = 'lane_dispatch'::regnamespace ORDER BY 1", [name])).rows.map((r) => r.n);
    assert.deepEqual([await args('ld_enqueue'), await args('ld_enqueue_fenced'), await args('scarcity'), await args('ld_placeable'), await args('ld_placeable_detail'), await args('ld_ticket_by_key'), await args('ld_set_principal')], [[21], [22], [4, 5], [2, 3, 5], [2, 3, 5, 6], [1, 2], [6, 7]]);
    const view = (await c.query('SELECT lane_dispatch.ticket_view($1, $2) AS v', [old, 'lane_old_submit'])).rows[0].v;
    assert.deepEqual([view.capability_class, view.avoid_hosts, view.unplaceable], [null, [], 'no-runner']);
    assert.deepEqual((await c.query("SELECT column_name FROM information_schema.columns WHERE table_schema = 'lane' AND table_name = 'pull_tickets' AND column_name IN ('capability_class', 'avoid_hosts') ORDER BY 1")).rows.map((r) => r.column_name), ['avoid_hosts', 'capability_class']);
    assert.equal((await c.query("SELECT count(*)::int AS n FROM information_schema.columns WHERE table_schema = 'lane' AND table_name = 'pull_principals' AND column_name = 'platform'")).rows[0].n, 1);
    assert.deepEqual((await applyMigrations(c)).applied, [], 're-applying the functions keeps the wider views');
  });

  test('migration 016 adds the runner facts to a queue running 015: an existing runner keeps its row with no facts and an empty deny, and ld_report_facts exists once', async () => {
    const c = await emptyDb();
    const dir = fixtureDir();
    for (const f of ['016-runner-facts.sql', '017-runner-budget.sql', '018-receipts.sql']) fs.rmSync(path.join(dir, 'migrations', f));
    assert.equal((await applyMigrations(c, { dir })).version, 15);
    await c.query("INSERT INTO lane_dispatch.runners (host, version, protocol) VALUES ('old-runner', 'v', 1)");
    assert.deepEqual((await applyMigrations(c)).applied, ['016-runner-facts.sql', '017-runner-budget.sql', '018-receipts.sql']);
    assert.deepEqual((await c.query("SELECT facts, unmet, deny, facts_at FROM lane_dispatch.runners WHERE host = 'old-runner'")).rows, [{ facts: null, unmet: null, deny: [], facts_at: null }]);
    const count = async (name) => (await c.query("SELECT count(*)::int AS n FROM pg_proc WHERE proname = $1 AND pronamespace = 'lane_dispatch'::regnamespace", [name])).rows[0].n;
    assert.deepEqual([await count('ld_report_facts'), await count('denied'), await count('ld_claim')], [1, 1, 1]);
  });

  test('migration 017 adds a nullable runner budget to a queue running 016: an existing runner keeps its row with no budget, and ld_claimable_count exists once', async () => {
    const c = await emptyDb();
    const dir = fixtureDir();
    for (const f of ['017-runner-budget.sql', '018-receipts.sql']) fs.rmSync(path.join(dir, 'migrations', f));
    assert.equal((await applyMigrations(c, { dir })).version, 16);
    await c.query("INSERT INTO lane_dispatch.runners (host, version, protocol) VALUES ('old-runner', 'v', 1)");
    assert.deepEqual((await applyMigrations(c)).applied, ['017-runner-budget.sql', '018-receipts.sql']);
    assert.deepEqual((await c.query("SELECT budget_cpu, budget_mem, budget_at FROM lane_dispatch.runners WHERE host = 'old-runner'")).rows, [{ budget_cpu: null, budget_mem: null, budget_at: null }]);
    assert.equal((await c.query("SELECT count(*)::int AS n FROM pg_proc WHERE proname = 'ld_claimable_count' AND pronamespace = 'lane_dispatch'::regnamespace")).rows[0].n, 1);
  });

  test('a migration that fails rolls back whole: no partial change, no version row, and the error propagates', async () => {
    const c = await emptyDb();
    const next = REAL_MIGRATIONS.length + 1;
    await applyMigrations(c);
    const dir = fixtureDir({ [`${String(next).padStart(3, '0')}-bad.sql`]: 'ALTER TABLE lane.hosts ADD COLUMN half_done int; SELECT 1 / 0;' });
    await assert.rejects(applyMigrations(c, { dir }), /division by zero/);
    assert.equal((await c.query("SELECT count(*)::int AS n FROM information_schema.columns WHERE table_schema = 'lane' AND table_name = 'hosts' AND column_name = 'half_done'")).rows[0].n, 0);
    assert.deepEqual(await versions(c), REAL_MIGRATIONS.map((_, i) => i + 1));
  });

  test('a pre-versioning lane schema (tables, no version row) is refused and left untouched, not merged with IF NOT EXISTS', async () => {
    const c = await emptyDb();
    await c.query('CREATE SCHEMA lane; CREATE TABLE lane.jobs (id bigint PRIMARY KEY)');
    await assert.rejects(applyMigrations(c), /unversioned/);
    assert.deepEqual((await c.query("SELECT table_name FROM information_schema.tables WHERE table_schema = 'lane'")).rows, [{ table_name: 'jobs' }]);
  });

  test('a lane schema with an empty version table is refused too', async () => {
    const c = await emptyDb();
    await applyMigrations(c);
    await c.query('DELETE FROM lane.schema_version');
    await assert.rejects(applyMigrations(c), /unversioned|no version/);
  });

  test('a lane schema at a version this code has no file for (newer or unknown) is refused', async () => {
    const c = await emptyDb();
    await applyMigrations(c);
    await c.query('INSERT INTO lane.schema_version (version) VALUES (999)');
    await assert.rejects(applyMigrations(c), /unknown|newer/);
  });

  test('a lane schema holding only a standalone type (an enum, a domain, a domain over an array) is still unversioned and refused', async () => {
    for (const ddl of ["CREATE TYPE lane.claim_result AS ENUM ('legacy')", 'CREATE DOMAIN lane.pct AS int', 'CREATE DOMAIN lane.x AS integer[]']) {
      const c = await emptyDb();
      await c.query(`CREATE SCHEMA lane; ${ddl}`);
      await assert.rejects(applyMigrations(c), /unversioned/, ddl);
    }
  });

  test('migration 003 backfills the scheduling parents of principals that already existed', async () => {
    const c = await emptyDb();
    const dir = fixtureDir();
    for (const f of fs.readdirSync(path.join(dir, 'migrations')).filter((x) => /^(00[3-9]|01[0-8])-/.test(x))) fs.rmSync(path.join(dir, 'migrations', f));
    // functions.sql must not reference what 003 adds, so the pre-003 state is applied with the schema as of version 2.
    await applyMigrations(c, { dir });
    await c.query("INSERT INTO lane.principals (login_role, kind, allowed_accounts) VALUES ('old_submit', 'submit', '{a1,a2}')");
    assert.equal((await c.query('SELECT count(*)::int AS n FROM lane.sched_parents')).rows[0].n, 0);
    const r = await applyMigrations(c);
    assert.equal(r.applied.length, 16);                // 003 (the backfill), 004 to 018
    assert.deepEqual((await c.query('SELECT account, count(*)::int AS n FROM lane.sched_parents GROUP BY account ORDER BY account')).rows, [{ account: 'a1', n: 5 }, { account: 'a2', n: 5 }]);
  });

  test('migration 012 adds host:<host> to the tags of agent principals that already existed, keeping their own tags', async () => {
    const c = await emptyDb();
    const dir = fixtureDir();
    for (const f of ['012-host-identity-tag.sql', '013-repo-authz.sql', '014-dispatch-key.sql', '015-placement-constraints.sql', '016-runner-facts.sql', '017-runner-budget.sql', '018-receipts.sql']) fs.rmSync(path.join(dir, 'migrations', f));
    await applyMigrations(c, { dir });
    await c.query("INSERT INTO lane_dispatch.principals (login_role, host, kind, tags, allowed_repos) VALUES ('lane_agent_old', 'old', 'agent', '{linux,host:other}', '{*}'), ('lane_submit_old', NULL, 'submit', '{}', '{}')");
    await applyMigrations(c);
    const tags = async (host) => (await c.query('SELECT tags FROM lane_dispatch.principals WHERE host IS NOT DISTINCT FROM $1', [host])).rows[0].tags;
    assert.deepEqual(await tags('old'), ['linux', 'host:old']);
    assert.deepEqual(await tags(null), [], 'a submit principal is untouched');
  });
});
