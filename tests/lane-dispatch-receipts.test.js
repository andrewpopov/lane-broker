// @requires pg
import { describe, test, before, after, afterEach } from 'node:test';
import assert from 'node:assert/strict';
import { pgSkipOption } from './lane-db-harness.js';
import { startDispatchCluster, World, logins, call } from './lane-dispatch-fixture.js';

/** PKG-562 S1: the receipts table, its write function, the read view and train_reader's access to it. */

const SHA = 'a'.repeat(40);
const TREE = 'b'.repeat(40);
const TRAIN = 'lane_train_r';
const NO_PRINCIPAL = 'lane_submit_np';

const publish = (client, id, { sha = SHA, tree = TREE } = {}) =>
  call(client, 'ld_publish_receipt', id, 'repoA', 'test', sha, tree, true, JSON.stringify(['npm', 'test']), 'fp1', 'ck1', 0, 'host1', null, '2030-01-01T00:00:00Z');

const GUARDS = {
  'a submitter publishes a receipt, a repeat of the same id is a no-op, and the view shows the row with the caller as published_by': async (w) => {
    const s1 = await w.as(logins.s1);
    assert.equal(await publish(s1, 'run-1'), true);
    assert.equal(await publish(s1, 'run-1'), false);
    const { rows } = await (await w.su()).query('SELECT * FROM lane.receipt_v1');
    assert.equal(rows.length, 1);
    assert.deepEqual([rows[0].id, rows[0].head_sha, rows[0].exit, rows[0].published_by, rows[0].argv], ['run-1', SHA, 0, logins.s1, ['npm', 'test']]);
  },

  'a head_sha that is not 40 lowercase hex is rejected, and so is a head_tree that is not': async (w) => {
    const s1 = await w.as(logins.s1);
    for (const bad of ['abc', 'A'.repeat(40), 'g'.repeat(40), `${SHA}0`]) await assert.rejects(publish(s1, 'run-bad', { sha: bad }), (err) => err.code === '23514', `head_sha ${bad}`);
    await assert.rejects(publish(s1, 'run-bad', { tree: 'xyz' }), (err) => err.code === '23514');
    assert.equal(await publish(s1, 'run-null-tree', { tree: null }), true, 'a missing head_tree is allowed');
  },

  'only a registered submit principal publishes: an agent and the reader are refused by grant, a submit login with no principal row by the function': async (w) => {
    for (const login of [logins.a1, logins.reader]) await assert.rejects(publish(await w.as(login), 'run-x'), /permission denied/, login);
    await assert.rejects(publish(await w.as(NO_PRINCIPAL), 'run-x'), /no submit principal/);
  },

  'train_reader selects the view only: no write through the view or the table, no table read, no publish': async (w) => {
    await publish(await w.as(logins.s1), 'run-1');
    const t = await w.as(TRAIN);
    assert.equal((await t.query('SELECT id FROM lane.receipt_v1')).rowCount, 1);
    for (const sql of ["INSERT INTO lane.receipt_v1 (id) VALUES ('x')", "UPDATE lane.receipt_v1 SET exit = 1", 'DELETE FROM lane.receipt_v1',
      "INSERT INTO lane_dispatch.receipts (id) VALUES ('x')", 'UPDATE lane_dispatch.receipts SET exit = 1', 'DELETE FROM lane_dispatch.receipts', 'SELECT 1 FROM lane_dispatch.receipts']) {
      await assert.rejects(t.query(sql), /permission denied/, sql);
    }
    await assert.rejects(publish(t, 'run-2'), /permission denied/);
  },

  'lane_admin reads the view but cannot write through it': async (w) => {
    await publish(await w.as(logins.s1), 'run-1');
    const admin = await w.as(logins.admin);
    assert.equal((await admin.query('SELECT id FROM lane.receipt_v1')).rowCount, 1);
    await assert.rejects(admin.query('DELETE FROM lane.receipt_v1'), /permission denied/);
  },

  'ld_prune deletes receipts published over 45 days ago and keeps newer ones': async (w) => {
    const s1 = await w.as(logins.s1);
    await publish(s1, 'old');
    await publish(s1, 'mid');
    await publish(s1, 'fresh');
    await (await w.su()).query("UPDATE lane_dispatch.receipts SET published_at = now() - CASE id WHEN 'old' THEN interval '50 days' WHEN 'mid' THEN interval '10 days' ELSE interval '0' END");
    assert.equal(await call(await w.as(logins.admin), 'ld_prune', [], '7 days'), 0, 'it still reports tickets pruned');
    const ids = (await (await w.su()).query('SELECT id FROM lane_dispatch.receipts')).rows.map((r) => r.id);
    assert.deepEqual(ids.sort(), ['fresh', 'mid']);
  },
};

// Each canary removes one thing and the scenario that guards it must fail.
const CANARIES = [
  ['a head_sha that is not 40 lowercase hex is rejected, and so is a head_tree that is not', "CHECK (head_sha ~ '^[0-9a-f]{40}$')", ''],
  ['train_reader selects the view only: no write through the view or the table, no table read, no publish', 'GRANT SELECT ON lane.receipt_v1 TO train_reader;', 'GRANT ALL ON lane.receipt_v1 TO train_reader;'],
  ['lane_admin reads the view but cannot write through it', "'ticket_status_v1', 'receipt_v1'] LOOP", "'ticket_status_v1'] LOOP"],
  ['ld_prune deletes receipts published over 45 days ago and keeps newer ones', 'DELETE FROM lane_dispatch.receipts WHERE published_at', 'DELETE FROM lane_dispatch.receipts WHERE false AND published_at'],
  ['only a registered submit principal publishes: an agent and the reader are refused by grant, a submit login with no principal row by the function', "PERFORM lane_dispatch.me('submit');", ''],
];

describe('lane receipts: table, publish function, view and train_reader (PKG-562 S1)', { skip: pgSkipOption, timeout: 300000 }, () => {
  let cluster;
  before(async () => {
    cluster = await startDispatchCluster();
    const admin = await cluster.admin();
    await admin.query(`CREATE ROLE ${TRAIN} LOGIN IN ROLE train_reader`);
    await admin.query(`CREATE ROLE ${NO_PRINCIPAL} LOGIN IN ROLE lane_submit`);
  });
  after(async () => { await cluster?.closeClients(); cluster?.stop(); });
  afterEach(() => cluster.closeClients());

  for (const [name, scenario] of Object.entries(GUARDS)) {
    test(name, async () => scenario(await World.create(cluster)));
  }

  for (const [name, from, to] of CANARIES) {
    test(`canary: with the guard removed, "${name}" fails`, async (t) => {
      const world = await World.create(cluster, { mutate: [from, to] });
      let failure;
      await GUARDS[name](world).catch((err) => { failure = err; });
      assert.ok(failure, `"${name}" still passed with the guard removed, so it proves nothing`);
      t.diagnostic(`failed as expected: ${String(failure.message).split('\n')[0]}`);
    });
  }
});
