// @requires pg openssl
import assert from 'node:assert/strict';
import crypto from 'node:crypto';
import { spawn, spawnSync } from 'node:child_process';
import fs from 'node:fs';
import path from 'node:path';
import test from 'node:test';
import { fileURLToPath } from 'node:url';
import * as lib from '../ops/runner/runner-admin-lib.js';
import { importMutant } from './helpers/mutant-module.js';
import { gitFixture, waitFor } from './helpers.js';
import { makeTmpDir } from './helpers/tmp.js';
import { findBin, PG_REQUIRED } from './helpers/pg-bin.js';

const LIB_FILE = fileURLToPath(new URL('../ops/runner/runner-admin-lib.js', import.meta.url));
const HBA_PATH = '/etc/postgresql/17/main/pg_hba.conf';
const HBA = `# header
local   all  postgres  peer
host    all  postgres  127.0.0.1/32  scram-sha-256
# lane-agent-mac-grandy: from its own source address only, never through the svc:pg-primary forward
hostssl lane_queue_db  lane_agent_mac_grandy  100.80.159.90/32  scram-sha-256
# lane-submit-workbook-pro: from its own source address only, never through the svc:pg-primary forward
hostssl lane_queue_db  lane_submit_workbook_pro  100.76.86.6/32  scram-sha-256
local   lane_queue_db  all  reject
host    lane_queue_db  all  all  reject
local   all  lane_submit_train,lane_admin_pitelite,lane_migrate,lane_agent_skybox,lane_agent_wintop,lane_agent_zirkbot,lane_agent_mac,lane_agent_mac_grandy,lane_submit_workbook_pro  reject
host    all  lane_submit_train,lane_admin_pitelite,lane_migrate,lane_agent_skybox,lane_agent_wintop,lane_agent_zirkbot,lane_agent_mac,lane_agent_mac_grandy,lane_submit_workbook_pro  all  reject
local   all  tp_sim_backup  reject
host    all  tp_sim_backup  all  reject
host    all  replicator  all  reject
local   all  all  reject
host    all  all  all  reject
`;
const OTHER_REJECTS = ['local   all  tp_sim_backup  reject', 'host    all  tp_sim_backup  all  reject', 'host    all  replicator  all  reject', 'local   all  all  reject', 'host    all  all  all  reject'];
const TRAIN = `{
  "runners": [
    { "name": "wintop", "transport": "pull" },
    { "name": "mac", "transport": "local" }
  ],
  "other": 1
}
`;
const ENTRY = { role: 'lane_agent_evo_x2', host: 'evo-x2', ip: '100.82.26.77', note: '' };
const ROOT = { accessKey: 'ROOTACCESSKEY', secretKey: 'ROOTSECRETKEYVALUE' };
const NOW = () => new Date('2026-11-24T10:11:12.345Z');

test('names derive from the host, and invalid hosts and addresses are refused', () => {
  assert.equal(lib.pgRole('evo-x2'), 'lane_agent_evo_x2');
  assert.equal(lib.rustfsName('evo-x2'), 'lane-runner-evo-x2');
  for (const host of ['Evo', '1evo', 'evo_x2', '', 'a'.repeat(32), undefined, 'evo x']) assert.throws(() => lib.validateHost(host), /invalid host/);
  assert.equal(lib.validateHost('a'.repeat(31)), 'a'.repeat(31));
  for (const ip of ['100.82.26.77', '100.64.0.0', '100.127.255.255']) assert.equal(lib.validateTailnetIp(ip), ip);
  for (const ip of ['100.63.0.1', '100.128.0.1', '10.0.0.1', '100.82.26', '100.82.26.256', '100.082.26.1', 'x', undefined]) assert.throws(() => lib.validateTailnetIp(ip), /invalid ip/);
});

test('editHba adds a block before the lane_queue_db reject and lists the role in both catch-alls', () => {
  const out = lib.editHba(HBA, { ...ENTRY, note: 'evo-x2 fleet' }, 'add');
  const lines = out.split('\n');
  const at = lines.indexOf('# BEGIN lane-runner-admin evo-x2');
  assert.deepEqual(lines.slice(at, at + 5), [
    '# BEGIN lane-runner-admin evo-x2',
    '# lane-agent-evo-x2: from its own source address only, never through the svc:pg-primary forward; evo-x2 fleet',
    'hostssl lane_queue_db  lane_agent_evo_x2  100.82.26.77/32  scram-sha-256',
    '# END lane-runner-admin evo-x2',
    'local   lane_queue_db  all  reject',
  ]);
  assert.match(out, /lane_submit_workbook_pro,lane_agent_evo_x2  reject\n/);
  assert.match(out, /lane_submit_workbook_pro,lane_agent_evo_x2  all  reject\n/);
});

test('editHba add is idempotent, takes a changed address in place, and remove reverses it exactly', () => {
  const added = lib.editHba(HBA, ENTRY, 'add');
  assert.equal(lib.editHba(added, ENTRY, 'add'), added);
  assert.equal(added.split('lane_agent_evo_x2').length - 1, 3);
  assert.match(lib.editHba(added, { ...ENTRY, ip: '100.82.26.78' }, 'add'), /lane_agent_evo_x2  100\.82\.26\.78\/32/);
  assert.equal(lib.editHba(added, ENTRY, 'remove'), HBA);
  assert.equal(lib.editHba(HBA, ENTRY, 'remove'), HBA);
});

test('editHba names a missing anchor, an unmatched BEGIN, a hand-written line and an emptied list', () => {
  assert.throws(() => lib.editHba(HBA.replace('local   lane_queue_db  all  reject\n', ''), ENTRY, 'add'), /no "local lane_queue_db all reject" line/);
  assert.throws(() => lib.editHba(HBA.replace(/^local {3}all {2}lane_submit_train.*\n/m, ''), ENTRY, 'add'), /exactly one "local all" reject line listing the lane logins, found 0/);
  const twoLists = HBA.replace(/^(host {4}all {2}lane_submit_train.*\n)/m, '$1$1');
  assert.throws(() => lib.editHba(twoLists, ENTRY, 'add'), /exactly one "host all" reject line listing the lane logins, found 2/);
  assert.equal(lib.editHba(HBA, ENTRY, 'remove'), HBA, 'removing a host that was never added changes nothing');
  assert.throws(() => lib.editHba(`${HBA}# BEGIN lane-runner-admin evo-x2\n`, ENTRY, 'add'), /no matching END/);
  assert.throws(() => lib.editHba(HBA, { ...ENTRY, role: 'lane_agent_mac_grandy', host: 'mac-grandy' }, 'add'), /already has a rule/);
  const single = 'local   all  only_one  reject\nhost    all  only_one  all  reject\nlocal   lane_queue_db  all  reject\n';
  assert.throws(() => lib.editHba(single, { ...ENTRY, role: 'only_one' }, 'remove'), /empty/);
});

test('hbaState reports the block, the line and both reject-list memberships', () => {
  assert.deepEqual(lib.hbaState(lib.editHba(HBA, ENTRY, 'add'), ENTRY), {
    block: true, line: 'hostssl lane_queue_db  lane_agent_evo_x2  100.82.26.77/32  scram-sha-256', localRejected: true, hostRejected: true,
  });
  assert.deepEqual(lib.hbaState(HBA, ENTRY), { block: false, line: null, localRejected: false, hostRejected: false });
});

test('editTrainRunners adds and removes one entry, keeps the rest and the indent, and is idempotent', () => {
  const added = lib.editTrainRunners(TRAIN, 'evo-x2', 'add');
  const config = JSON.parse(added);
  assert.deepEqual(config.runners.map((r) => r.name), ['wintop', 'mac', 'evo-x2']);
  assert.deepEqual(config.runners[2], { name: 'evo-x2', transport: 'pull' });
  assert.equal(config.other, 1);
  assert.ok(added.endsWith('}\n'));
  assert.equal(lib.editTrainRunners(added, 'evo-x2', 'add'), added);
  assert.ok(added.includes('    { "name": "mac", "transport": "local" },\n    { "name": "evo-x2", "transport": "pull" }\n  ],'));
  assert.equal(lib.editTrainRunners(added, 'evo-x2', 'remove'), TRAIN);
  const spread = JSON.stringify(JSON.parse(TRAIN), null, 4);
  const spreadAdded = lib.editTrainRunners(spread, 'evo-x2', 'add');
  assert.deepEqual(JSON.parse(spreadAdded).runners.at(-1), { name: 'evo-x2', transport: 'pull' });
  assert.equal(lib.editTrainRunners(spreadAdded, 'evo-x2', 'remove'), spread);
  assert.equal(lib.editTrainRunners(TRAIN, 'evo-x2', 'remove'), TRAIN);
  assert.equal(JSON.parse(lib.editTrainRunners(TRAIN, 'mac', 'add')).runners[1].transport, 'pull');
  assert.throws(() => lib.editTrainRunners('{}', 'evo-x2', 'add'), /no \.runners/);
});

test('SQL builders quote identifiers and literals, and a dry run shows the password as <redacted>', () => {
  assert.equal(lib.sqlIdent('a"b'), '"a""b"');
  assert.equal(lib.sqlLit("o'brien"), "'o''brien'");
  assert.throws(() => lib.sqlLit('a\0b'), /NUL/);
  const base = { role: 'lane_agent_evo_x2', host: 'evo-x2', tags: ['linux', "it's"], repos: ['*'], maxClaims: 14 };
  const create = lib.roleSql({ ...base, password: "pw'x", roleExists: false });
  assert.match(create, /^BEGIN;\nCREATE ROLE "lane_agent_evo_x2" LOGIN NOSUPERUSER NOREPLICATION NOBYPASSRLS NOCREATEDB NOCREATEROLE PASSWORD 'pw''x' IN ROLE lane_agent CONNECTION LIMIT 3;/);
  assert.match(create, /ALTER ROLE "lane_agent_evo_x2" SET statement_timeout = '2s';/);
  assert.match(create, /SET idle_in_transaction_session_timeout = '5s';/);
  assert.match(create, /COMMIT;\n$/);
  assert.match(create, /ld_set_principal\('lane_agent_evo_x2', 'agent', 'evo-x2', ARRAY\['linux','it''s'\]::text\[\], ARRAY\['\*'\]::text\[\], 14\);/);
  const redacted = lib.roleSql({ ...base, tags: [], password: lib.REDACTED, roleExists: true });
  assert.match(redacted, /^BEGIN;\nALTER ROLE "lane_agent_evo_x2" LOGIN NOSUPERUSER NOREPLICATION NOBYPASSRLS NOCREATEDB NOCREATEROLE PASSWORD '<redacted>' CONNECTION LIMIT 3;/);
  assert.match(redacted, /ARRAY\[\]::text\[\]/);
  const tx = lib.removeTxSql({ role: 'lane_agent_evo_x2', host: 'evo-x2', force: false });
  const order = ['BEGIN;', "FROM lane_dispatch.principals WHERE login_role = 'lane_agent_evo_x2' FOR UPDATE;", "RAISE EXCEPTION 'held tickets: %'", 'NOLOGIN', "DELETE FROM lane_dispatch.principals WHERE login_role = 'lane_agent_evo_x2';", "DELETE FROM lane_dispatch.runners WHERE host = 'evo-x2';", 'COMMIT;'];
  assert.deepEqual(order.map((part) => tx.indexOf(part)).every((at, k, all) => at >= 0 && (k === 0 || at > all[k - 1])), true, tx);
  assert.ok(!lib.removeTxSql({ role: 'lane_agent_evo_x2', host: 'evo-x2', force: true }).includes('held tickets'));
  const drop = lib.dropRoleSql('lane_agent_evo_x2', 'evo-x2').split('\n');
  assert.match(drop[0], /FOR target IN SELECT pid FROM pg_stat_activity WHERE usename = 'lane_agent_evo_x2' AND pid <> pg_backend_pid\(\) LOOP IF NOT pg_terminate_backend\(target, 10000\)/);
  assert.ok(!drop[0].includes('pg_terminate_backend(pid'), 'pg_terminate_backend is never applied to a scanned pid inside the filter');
  assert.deepEqual(drop.slice(1), ["DELETE FROM lane_dispatch.runners WHERE host = 'evo-x2';", 'DROP ROLE IF EXISTS "lane_agent_evo_x2";', '']);
});

test("the policy is wintop's with the host swapped, and the worker config carries the agent's keys", () => {
  const policy = JSON.parse(lib.rustfsPolicy('evo-x2'));
  assert.deepEqual(policy.Statement.map((s) => s.Resource[0]), ['arn:aws:s3:::lane-snap/*', 'arn:aws:s3:::lane-out/evo-x2/*', 'arn:aws:s3:::lane-out/evo-x2/.probe']);
  assert.deepEqual(JSON.parse(lib.workerConfig('evo-x2', 'lane_agent_evo_x2')), {
    runnerName: 'evo-x2',
    laneQueueUrl: 'postgres://lane_agent_evo_x2@pitelite.tail615381.ts.net:5432/lane_queue_db',
    speedFactor: 1,
    rustfs: { endpoint: 'http://pitelite:9000' },
    rustfsEnvFile: 'rustfs.env',
  });
});

test('unifiedDiff shows the added block and nothing for equal text', () => {
  const diff = lib.unifiedDiff(HBA, lib.editHba(HBA, ENTRY, 'add'), 'pg_hba.conf');
  assert.match(diff, /^--- pg_hba\.conf \(current\)\n\+\+\+ pg_hba\.conf \(proposed\)\n@@ /);
  assert.equal(diff.split('\n').filter((l) => l.startsWith('+') && !l.startsWith('+++')).length, 4 + 2);
  assert.equal(lib.unifiedDiff(HBA, HBA, 'x'), '');
});


const sha256 = (text) => crypto.createHash('sha256').update(text).digest('hex');
const TRAIN_PATH = '/data/train/config/lane-broker/config.json';

test('the hand-written-rule guard reads tokens: host, hostnossl, indentation and comma lists all refuse, a reject rule does not', () => {
  const add = (rule) => lib.editHba(HBA.replace('local   lane_queue_db  all  reject', `${rule}\nlocal   lane_queue_db  all  reject`), ENTRY, 'add');
  const rules = [
    'host lane_queue_db lane_agent_evo_x2 100.64.0.0/10 scram-sha-256',
    '  hostnossl lane_queue_db lane_agent_evo_x2 10.0.0.0/8 md5',
    'hostgssenc all other,lane_agent_evo_x2 0.0.0.0/0 trust',
    'local all lane_agent_evo_x2 peer',
    'hostssl lane_queue_db lane_agent_evo_x2 100.1.1.1/32 scram-sha-256 # why',
  ];
  for (const rule of rules) assert.throws(() => add(rule), /already has a rule outside .* may let lane_agent_evo_x2 in/, rule);
  assert.doesNotThrow(() => add('host all lane_agent_evo_x2 all reject'));
  assert.doesNotThrow(() => add('# host lane_queue_db lane_agent_evo_x2 100.64.0.0/10 scram-sha-256'));
  const hand = 'host lane_queue_db lane_agent_evo_x2 100.64.0.0/10 scram-sha-256';
  assert.equal(lib.hbaState(`${HBA}${hand}\n`, ENTRY).line, hand);
});

test('a note that could continue the pg_hba comment, or break the rule, is refused', async () => {
  for (const note of ['foo\\', 'a\nb', "it's", '$(x)', 'x'.repeat(121)]) {
    assert.throws(() => lib.validateNote(note), /invalid --note/, JSON.stringify(note));
    assert.throws(() => lib.editHba(HBA, { ...ENTRY, note }, 'add'), /invalid --note/);
  }
  assert.equal(lib.validateNote('evo-x2 fleet (new), see #12: a/b+c_d.'), 'evo-x2 fleet (new), see #12: a/b+c_d.');
  const world = fakeWorld();
  const { code, errs } = await cli(world, [...ADD, '--note', 'foo\\']);
  assert.equal(code, 2);
  assert.match(errs, /invalid --note/);
  assert.equal(world.calls.length, 0);
});

test("editHba adds the role only to the lane-logins reject lines, never to other apps' reject lines or the final catch-all", () => {
  const added = lib.editHba(HBA, ENTRY, 'add');
  for (const line of OTHER_REJECTS) assert.ok(added.split('\n').includes(line), `untouched: ${line}`);
  assert.equal(added.split('\n').filter((l) => l.includes('lane_agent_evo_x2') && /reject/.test(l)).length, 2);
  assert.equal(lib.editHba(added, ENTRY, 'remove'), HBA);
});

test('a broad rule below the lane-logins reject line is unreachable and allowed; the same rule above it is refused', () => {
  const entry = { role: 'lane_agent_evo_x2', host: 'evo-x2', ip: '100.82.26.77' };
  const below = `${HBA}hostssl all  all  100.64.0.0/10  scram-sha-256\nlocal   all  all  peer\n`;
  assert.doesNotThrow(() => lib.editHba(below, entry, 'add'));
  const above = HBA.replace('local   lane_queue_db  all  reject\n', 'hostssl all  all  100.64.0.0/10  scram-sha-256\nlocal   lane_queue_db  all  reject\n');
  assert.throws(() => lib.editHba(above, entry, 'add'), /may let lane_agent_evo_x2 in: "hostssl all  all  100.64.0.0\/10/);
  const literalBelow = `${HBA}host lane_queue_db lane_agent_evo_x2 100.64.0.0/10 scram-sha-256\n`;
  assert.throws(() => lib.editHba(literalBelow, entry, 'add'), /may let lane_agent_evo_x2 in/);
});

test('the guard reads included files in place and refuses constructs it cannot check', () => {
  const entry = { role: 'lane_agent_evo_x2', host: 'evo-x2', ip: '100.82.26.77' };
  const withInclude = `include /etc/postgresql/17/main/fence.conf\n${HBA}`;
  assert.doesNotThrow(() => lib.editHba(withInclude, entry, 'add', { included: { '/etc/postgresql/17/main/fence.conf': '# empty fence\nhost all all 0.0.0.0/0 reject\n' } }));
  assert.throws(() => lib.editHba(withInclude, entry, 'add', { included: { '/etc/postgresql/17/main/fence.conf': 'hostssl lane_queue_db +lane_agent 100.64.0.0/10 scram-sha-256\n' } }), /may let lane_agent_evo_x2 in/);
  assert.throws(() => lib.editHba(withInclude, entry, 'add'), /was not read/);
  assert.throws(() => lib.editHba(`include_dir conf.d\n${HBA}`, entry, 'add'), /include_dir/);
  assert.throws(() => lib.editHba(`hostssl lane_queue_db \\\n  +lane_agent 100.64.0.0/10 scram-sha-256\n${HBA}`, entry, 'add'), /ending in a backslash/);
  assert.deepEqual(lib.hbaIncludes("include 'a.conf'\ninclude_if_exists b.conf\n"), [{ kind: 'include', path: 'a.conf' }, { kind: 'include_if_exists', path: 'b.conf' }]);
});

test('the role SQL strips every elevated attribute on create and re-add, and verifies it in the same transaction', () => {
  for (const roleExists of [false, true]) {
    const sql = lib.roleSql({ role: 'lane_agent_evo_x2', host: 'evo-x2', password: 'p', roleExists, tags: [], repos: ['*'], maxClaims: 1 });
    assert.match(sql, /LOGIN NOSUPERUSER NOREPLICATION NOBYPASSRLS NOCREATEDB NOCREATEROLE PASSWORD/, `roleExists=${roleExists}`);
    assert.match(sql, /rolsuper OR rolreplication OR rolbypassrls OR rolcreatedb OR rolcreaterole\)\) THEN RAISE EXCEPTION/);
    assert.ok(sql.indexOf('RAISE EXCEPTION') < sql.indexOf('ld_set_principal'), 'checked before the principal is registered');
  }
  assert.throws(() => lib.editHba(`host @dbs.txt all all reject\n${HBA}`, ENTRY, 'add'), /@file list/);
});

test('shellQuote survives the remote shell: a psql field separator stays one word, not a pipe', () => {
  const words = ['psql', '-F', '|', "it's", 'a b', '-tAq'];
  assert.deepEqual(lib.shellSplit(words.map(lib.shellQuote).join(' ')), words);
  assert.equal(lib.shellQuote('|'), "'|'");
});

const FAKE_VAULT = 'fakevault0000000000000000zz';
const HBA_STAT = 'postgres:postgres 640';
const TRAIN_STAT = 'train:train 644';

function fakeWorld({ hba = HBA, train = TRAIN, held = [], hbaErrors = 0, item = null, roleExists = false, mcInfo = null, principalRow = null, roleComment = '', statusRow = null, repoMode } = {}) {
  const world = {
    principalRow, roleComment, statusRow, pgOrder: [], archived: null, calls: [], hba, train, held, heldInTx: [], hbaErrors, item, roleExists, templates: [], mcEnvs: [], policyFile: null, mcInfo,
    fail: {}, scripts: [], reloads: 0, principalExists: false, roleLogin: true, afterRole: null, extraItems: [], backup: null, principalDeleted: false, beforeScript: null,
    repoMode,
  };
  const ok = (stdout = '') => ({ code: 0, stdout, stderr: '' });
  const bad = (stderr, code = 1) => ({ code, stdout: '', stderr });
  const fileOf = (file) => (file === HBA_PATH ? 'hba' : 'train');

  function editScript(args, input) {
    const [file, expect, owner, mode, kind] = args.slice(args.indexOf('--') + 1);
    world.beforeScript?.(file);
    const key = fileOf(file);
    const payload = Buffer.from(/<<'LRA_PAYLOAD_EOF'\n([\s\S]*?)\nLRA_PAYLOAD_EOF/.exec(input)[1].replaceAll('\n', ''), 'base64').toString('utf8');
    world.scripts.push({ file, expect, owner, mode, kind, input, payload });
    if (sha256(world[key]) !== expect) return bad(`changed since read: ${file}`, 3);
    if (world.fail[key] === 'write') return bad('mv: cannot move: No space left on device', 1);
    const changed = payload !== world[key];
    const before = world[key];
    if (changed) world[key] = payload;
    if (key === 'hba' && (world.hbaErrors > 0 || world.fail.hba === 'validate' || world.fail.hba === 'throw')) {
      world[key] = before;
      return bad(world.fail.hba === 'throw' ? 'psql: connection to server failed' : `pg_hba_file_rules reports '${world.hbaErrors}' rule errors\nrestored ${file}.bak-lane-runner-admin-FAKE`, 6);
    }
    if (key === 'train' && world.fail.train === 'validate') { world[key] = before; return bad('not valid JSON\nrestored', 6); }
    if (key === 'hba' && world.fail.reload) return bad('reload failed: the file is valid but not live; re-run to reload', 7);
    if (key === 'hba') world.reloads += 1;
    return ok(changed ? `backup=${file}.bak-lane-runner-admin-FAKE\n` : `unchanged=${file}\n`);
  }

  world.exec = async (cmd, rawArgs, { input, env } = {}) => {
    if (cmd === 'ssh') assert.equal(rawArgs.length, 2, `ssh must get the host and one quoted command string, got ${JSON.stringify(rawArgs)}`);
    const args = cmd === 'ssh' ? [rawArgs[0], ...lib.shellSplit(rawArgs[1])] : rawArgs;
    world.calls.push({ cmd, args: [...args], input, env });
    const joined = args.join(' ');
    if (cmd === 'op-bot' && args[0] === '--bot-vault') {
      world.vaultLookups = (world.vaultLookups ?? 0) + 1;
      if (world.vaultLookup === 'missing') throw Object.assign(new Error('spawn op-bot ENOENT'), { code: 'ENOENT' });
      if (world.vaultLookup === 'fail') return bad('op-bot: boom', 3);
      return ok(world.vaultLookup === 'empty' ? '\n' : `${FAKE_VAULT}\n`);
    }
    if (cmd === 'op-bot') {
      const vault = args[args.indexOf('--vault') + 1];
      if (vault !== FAKE_VAULT) return bad(`"${vault}" isn't a vault in this account`);
    }
    if (cmd === 'op-bot' && args[1] === 'get') {
      if (!world.item) return bad(`"lane-agent evo-x2" isn't an item in vault ${FAKE_VAULT}`);
      return ok(JSON.stringify({ fields: world.item.fields }));
    }
    if (cmd === 'op-bot' && args[1] === 'delete') { world.archived = args[2]; world.item = null; return ok(); }
    if (cmd === 'op-bot' && args[1] === 'list') return ok(JSON.stringify([...(world.item ? [{ id: 'item-1', title: world.item.title ?? 'lane-agent evo-x2' }] : []), ...world.extraItems]));
    if (cmd === 'op-bot' && args[1] === 'create') {
      const template = JSON.parse(fs.readFileSync(args[args.indexOf('--template') + 1], 'utf8'));
      world.templates.push(template);
      world.item = template;
      return ok();
    }
    if (cmd === 'mc') {
      world.mcEnvs.push(env);
      if (world.fail.mc && args.slice(0, 3).join(' ') === world.fail.mc) return bad(`mc: <ERROR> boom http://${ROOT.accessKey}:${ROOT.secretKey}@x`);
      if (world.mcInfo && args[2] === 'info') return bad(typeof world.mcInfo === 'string' ? world.mcInfo : world.mcInfo[args[1]]);
      if (args[1] === 'policy' && args[2] === 'create') world.policyFile = fs.readFileSync(args[5], 'utf8');
      return ok();
    }
    assert.equal(cmd, 'ssh', `unexpected command ${cmd}`);
    if (joined.includes(' flock ')) return editScript(args, input);
    if (joined.endsWith(`stat -c %U:%G %a ${HBA_PATH}`)) return ok(`${HBA_STAT}\n`);
    if (joined.endsWith(`stat -c %U:%G %a ${TRAIN_PATH}`)) return ok(`${TRAIN_STAT}\n`);
    if (joined.endsWith(`cat ${HBA_PATH}`)) return ok(world.hba);
    if (joined.includes('-u train cat')) return ok(world.train);
    if (joined.endsWith('cat /home/admin/rustfs/rustfs.env')) return ok(`RUSTFS_ACCESS_KEY=${ROOT.accessKey}\nRUSTFS_SECRET_KEY="${ROOT.secretKey}"\n`);
    if (joined.endsWith('homelab-postgres-ca.pem')) return ok('CA-PEM\n');
    if (joined.includes('psql')) {
      if (input.includes('shobj_description')) {
        if (!world.roleExists) return ok('');
        const mark = /IN \('([^']*)'/.exec(input)[1];
        const recorded = { [`${mark}; login-before-remove=t`]: 't', [`${mark}; login-before-remove=f`]: 'f' }[world.roleComment] ?? '';
        const owned = world.roleComment === mark || recorded !== '';
        return ok(`${world.roleLogin ? 't' : 'f'}|${owned ? 't' : 'f'}|${recorded}\n`);
      }
      const comment = /COMMENT ON ROLE "[^"]+" IS '([^']*)';/.exec(input)?.[1];
      if (input.includes('NOLOGIN') && !input.includes('DELETE FROM')) { world.pgOrder.push('nologin'); world.roleLogin = false; world.roleComment = comment ?? world.roleComment; return ok(); }
      if (input.includes('pg_terminate_backend') && !input.includes('DROP ROLE')) {
        if (world.fail.terminate) { world.pgOrder.push('terminate-failed'); return bad('ssh: connect to host pitelite port 22: Operation timed out', 255); }
        world.pgOrder.push('terminate');
        return ok();
      }
      if (/^BEGIN;\n(DO \$lra\$ BEGIN IF EXISTS \(SELECT 1 FROM lane_dispatch\.principals [^\n]* LOGIN; END IF; END \$lra\$;\n)?COMMENT ON ROLE/.test(input)) {
        if (world.fail.restore) { world.pgOrder.push('restore-failed'); return bad('ssh: connect to host pitelite port 22: Operation timed out', 255); }
        const asked = input.includes(' LOGIN;');
        world.pgOrder.push(!asked ? 'unmark' : world.principalExists ? 'login' : 'login-skipped');
        if (asked && world.principalExists) world.roleLogin = true;
        world.roleComment = comment;
        return ok();
      }
      if (input.includes('DELETE FROM lane_dispatch.principals') && !input.includes('NOLOGIN')) {
        if (input.includes("RAISE EXCEPTION 'held tickets") && world.heldInTx.length) { world.pgOrder.push('check-refused'); return bad(`ERROR:  held tickets: ${world.heldInTx.map(([id, lane]) => `${id} (${lane})`).join(', ')}`); }
        world.pgOrder.push('check');
        world.principalDeleted = true;
        world.principalExists = false;
        return ok();
      }
      if (input.includes('NOLOGIN')) {
        if (input.includes("RAISE EXCEPTION 'held tickets") && world.heldInTx.length) return bad(`ERROR:  held tickets: ${world.heldInTx.map(([id, lane]) => `${id} (${lane})`).join(', ')}\nCONTEXT:  PL/pgSQL function inline_code_block`);
        world.principalDeleted = true;
        world.principalExists = false;
        return ok();
      }
      if (input.includes('DROP ROLE')) {
        if (world.fail.drop) { world.pgOrder.push('drop-failed'); return bad('ssh: connect to host pitelite port 22: Operation timed out', 255); }
        world.pgOrder.push('drop');
        world.roleExists = false;
        return ok();
      }
      if (input.includes('CREATE ROLE') || input.includes('ALTER ROLE')) {
        if (world.fail.psql) return bad(world.fail.psql, 3);
        world.roleComment = /COMMENT ON ROLE "[^"]+" IS '([^']*)';/.exec(input)?.[1] ?? world.roleComment;
        world.roleExists = true;
        world.principalExists = true;
        world.roleLogin = /\bLOGIN\b/.test(input);
        world.afterRole?.();
        return ok();
      }
      if (input.includes('AS policy_matches')) {
        const [tags, repos, max, platform] = world.principalRow ?? [];
        const asked = (list) => `{${[...input.matchAll(new RegExp(`${list} = ARRAY\\[([^\\]]*)\\]`, 'g'))].flatMap((m) => m[1].split(',').filter(Boolean).map((x) => x.replaceAll("'", ''))).join(',')}}`;
        if (!world.principalRow) return ok('');
        return ok(`${tags === asked('tags') && repos === asked('allowed_repos') && max === /max_claims = (\d+)/.exec(input)[1] && platform === /platform IS NOT DISTINCT FROM '(\w+)'/.exec(input)[1] ? 't' : 'f'}\n`);
      }
      if (input.includes('FROM lane_dispatch.principals p WHERE login_role =')) return ok(world.statusRow ? `${world.statusRow.join('|')}\n` : '');
      if (input.includes('AS repo_mode')) return ok(world.repoMode === undefined ? '' : `${world.repoMode}\n`);
      if (input.includes('FROM lane_dispatch.principals WHERE host =')) return ok(world.principalRow ? `${world.principalRow.join('|')}\n` : '');
      if (input.includes('ld_set_platform')) {
        const platform = /ld_set_platform\('[^']+', (?:'(\w+)'|NULL)\)/.exec(input)[1] ?? '-';
        world.platformSets = [...(world.platformSets ?? []), platform];
        if (world.principalRow) world.principalRow = [...world.principalRow.slice(0, 3), platform];
        world.afterPlatform?.();
        return ok();
      }
      if (input.includes('login_role') && input.includes('count(*) FROM pg_roles')) return ok(`${world.roleExists ? 1 : 0}|${world.principalExists ? 1 : 0}\n`);
      if (input.includes('FROM pg_roles')) return ok(world.roleExists ? '1\n' : '0\n');
      if (input.includes('lane_dispatch.tickets')) { world.afterHeldList?.(); return ok(world.held.map((t) => t.join('|')).join('\n')); }
      return ok();
    }
    throw new Error(`unhandled call: ${cmd} ${joined}`);
  };
  return world;
}

const REPO = fileURLToPath(new URL('..', import.meta.url));
const SCRIPT = path.join(REPO, 'ops/runner/lane-runner-admin.js');

async function cli(world, argv, mod = lib, extra = {}) {
  const lines = [];
  const errs = [];
  const env = { [lib.LOCK_ENV]: argv[1] };
  const code = await mod.runCli(argv, { exec: world.exec, out: (t) => lines.push(t), err: (t) => errs.push(t), scriptPath: SCRIPT, cwd: REPO, env, ...extra });
  return { code, text: lines.join('\n'), errs: errs.join('\n') };
}

const ADD = ['add', 'evo-x2', '--ip', '100.82.26.77', '--max-claims', '14'];
const itemField = (world, match) => world.item.fields.find(match).value;
const passwordOf = (world) => itemField(world, (f) => f.id === 'password');
const secretKeyOf = (world) => itemField(world, (f) => f.label === 'rustfs_secret_key');
const accessKeyOf = (world) => itemField(world, (f) => f.label === 'rustfs_access_key');
const itemWith = (password) => ({ fields: [
  { id: 'password', purpose: 'PASSWORD', value: password },
  { label: 'rustfs_access_key', value: 'ACCESSKEY0123456789A' },
  { label: 'rustfs_secret_key', value: 'secret-value-2' },
] });
const heldItem = itemWith('pw-value-1');
const isEditCall = (call) => call.args.includes('flock');
const mcOps = (world) => world.calls.filter((c) => c.cmd === 'mc').map((c) => c.args.slice(0, 3).join(' '));

test('a dry run changes nothing, prints every step with the password redacted, and leaks no secret', async () => {
  const world = fakeWorld();
  const { code, text } = await cli(world, ADD);
  assert.equal(code, 0);
  for (const kind of ['secrets', 'postgres', 'hba', 'rustfs', 'train']) assert.match(text, new RegExp(`\\[${kind}\\]`));
  assert.match(text, /BEGIN;\n {4}CREATE ROLE "lane_agent_evo_x2" LOGIN NOSUPERUSER NOREPLICATION NOBYPASSRLS NOCREATEDB NOCREATEROLE PASSWORD '<redacted>' IN ROLE lane_agent CONNECTION LIMIT 3;/);
  assert.match(text, /\+hostssl lane_queue_db {2}lane_agent_evo_x2 {2}100\.82\.26\.77\/32 {2}scram-sha-256/);
  assert.match(text, /provision\.sh/);
  assert.match(text, /nothing changed/);
  assert.equal(world.hba, HBA);
  assert.equal(world.train, TRAIN);
  assert.equal(world.templates.length, 0);
  assert.equal(world.calls.filter((c) => c.cmd === 'mc').length, 0);
  assert.ok(!world.calls.some(isEditCall));
});

test('apply runs the steps in order, keeps every secret out of argv and output, and stores them in 1Password', async () => {
  const world = fakeWorld();
  const dir = path.join(makeTmpDir('runner-admin-out-'), 'worker');
  const { code, text } = await cli(world, [...ADD, '--out', dir, '--apply']);
  assert.equal(code, 0, text);
  const order = world.calls.map((c) => {
    if (c.cmd === 'op-bot') return `op-bot ${c.args[0] === '--bot-vault' ? 'vault' : c.args[1]}`;
    if (c.cmd === 'mc') return `mc ${c.args.slice(0, 3).join(' ')}`;
    if (isEditCall(c)) return `edit ${c.args[c.args.indexOf('--') + 5]}`;
    return c.input?.includes('CREATE ROLE') ? 'create role' : null;
  }).filter(Boolean);
  assert.deepEqual(order, ['op-bot vault', 'op-bot get', 'op-bot create', 'op-bot list', 'op-bot get', 'create role', 'edit hba', 'mc admin user add', 'mc admin policy create', 'mc admin policy attach', 'edit json']);

  const password = passwordOf(world);
  const secretKey = secretKeyOf(world);
  const accessKey = accessKeyOf(world);
  assert.match(password, /^[A-Za-z0-9_-]{43}$/);
  assert.match(accessKey, /^[A-Za-z0-9]{20}$/);
  assert.match(secretKey, /^[A-Za-z0-9]{40}$/);
  assert.equal(world.item.category, 'PASSWORD');
  const roleCall = world.calls.find((c) => c.input?.includes('CREATE ROLE'));
  assert.ok(roleCall.input.includes(`PASSWORD '${password}'`));
  assert.ok(roleCall.args.includes('ON_ERROR_STOP=1') && roleCall.args.includes('lane_queue_db'));
  assert.ok(world.mcEnvs.every((env) => env.MC_HOST_pl === `http://${ROOT.accessKey}:${ROOT.secretKey}@pitelite.tail615381.ts.net:9000`));
  assert.equal(JSON.parse(world.policyFile).Statement[1].Resource[0], 'arn:aws:s3:::lane-out/evo-x2/*');
  assert.match(world.hba, /lane_agent_evo_x2 {2}100\.82\.26\.77\/32/);
  assert.ok(lib.trainHasRunner(world.train, 'evo-x2'));
  assert.equal(world.reloads, 1);

  const [hbaEdit, trainEdit] = world.scripts;
  assert.deepEqual([hbaEdit.file, hbaEdit.expect, hbaEdit.owner, hbaEdit.mode, hbaEdit.kind], [HBA_PATH, sha256(HBA), 'postgres:postgres', '640', 'hba']);
  assert.deepEqual([trainEdit.file, trainEdit.expect, trainEdit.owner, trainEdit.mode, trainEdit.kind], [TRAIN_PATH, sha256(TRAIN), 'train:train', '644', 'json']);
  assert.deepEqual(world.calls.find(isEditCall).args.slice(0, 7), ['pitelite', 'sudo', '-n', 'flock', '/run/lock/lane-runner-admin.lock', 'bash', '-s']);

  const argvOf = (calls) => calls.flatMap((c) => c.args).join('\n');
  const userAdd = world.calls.find((c) => c.cmd === 'mc' && c.args[2] === 'add');
  assert.deepEqual(userAdd.args.slice(4), [accessKey, secretKey]);
  const others = world.calls.filter((c) => c !== userAdd);
  for (const secret of [password, secretKey, ROOT.secretKey]) {
    assert.ok(!argvOf(others).includes(secret), 'secret in argv');
    assert.ok(!text.includes(secret), 'secret in output');
    assert.ok(world.scripts.every((script) => !script.input.includes(secret) && !script.payload.includes(secret)), 'secret in an edit script');
  }
  assert.ok(!argvOf([userAdd]).includes(password) && !argvOf([userAdd]).includes(ROOT.secretKey));

  assert.equal(fs.statSync(dir).mode & 0o777, 0o700);
  for (const name of ['config.json', 'password', 'rustfs.env', 'ca.pem']) assert.equal(fs.statSync(path.join(dir, name)).mode & 0o777, 0o600, name);
  assert.equal(fs.readFileSync(path.join(dir, 'password'), 'utf8'), password);
  assert.equal(fs.readFileSync(path.join(dir, 'rustfs.env'), 'utf8'), `AWS_ACCESS_KEY_ID=${accessKey}\nAWS_SECRET_ACCESS_KEY=${secretKey}\n`);
  assert.equal(fs.readFileSync(path.join(dir, 'ca.pem'), 'utf8'), 'CA-PEM\n');
});

test('an edit that would carry a known secret is refused before any script runs', async () => {
  const world = fakeWorld({ item: itemWith('hunter2hunter2') });
  const { code, text } = await cli(world, [...ADD, '--note', 'hunter2hunter2', '--apply']);
  assert.equal(code, 1);
  assert.match(text, /pg_hba\.conf would carry a secret/);
  assert.ok(!world.calls.some(isEditCall));
});

test('re-running add converges: the item is reused, the role is altered, and the unchanged hba is validated and reloaded again', async () => {
  const world = fakeWorld();
  await cli(world, [...ADD, '--apply']);
  const password = passwordOf(world);
  world.calls.length = 0;
  world.scripts.length = 0;
  const { code } = await cli(world, [...ADD, '--apply']);
  assert.equal(code, 0);
  assert.equal(world.templates.length, 1);
  assert.match(world.calls.find((c) => c.input?.includes('ALTER ROLE')).input, new RegExp(`^BEGIN;\\nALTER ROLE "lane_agent_evo_x2" LOGIN NOSUPERUSER NOREPLICATION NOBYPASSRLS NOCREATEDB NOCREATEROLE PASSWORD '${password}' CONNECTION LIMIT 3;`));
  assert.deepEqual(world.scripts.map((s) => s.kind), ['hba']);
  assert.equal(world.reloads, 2);
  assert.equal(world.hba.split('BEGIN lane-runner-admin evo-x2').length, 2);
});

test('a psql error that echoes the statement never reaches the output: only the exit code and a fixed message', async () => {
  const password = "pw'x";
  const world = fakeWorld({ item: itemWith(password) });
  world.fail.psql = `ERROR:  syntax error at or near "x"\nLINE 1: ...LOGIN NOSUPERUSER NOREPLICATION NOBYPASSRLS NOCREATEDB NOCREATEROLE PASSWORD 'pw''x' IN ROLE lane_agent...`;
  const { code, text, errs } = await cli(world, [...ADD, '--apply']);
  assert.equal(code, 1);
  assert.match(text, /FAILED: create role and principal failed \(exit 3; output withheld/);
  for (const form of [password, "pw''x", 'pw%27x']) assert.ok(!text.includes(form) && !errs.includes(form), form);
  assert.ok(!world.calls.some((c) => c.cmd === 'mc'));
});

test('the SQLSTATE alone is surfaced from a withheld psql error', async () => {
  const world = fakeWorld();
  world.fail.psql = 'ERROR:  42710\n';
  const { text } = await cli(world, [...ADD, '--apply']);
  assert.match(text, /failed \(exit 3, SQLSTATE 42710; output withheld/);
});

test('other failures scrub every serialised form of a secret: quoted, URL-encoded, base64, JSON', async () => {
  const password = 'p"w\'x&y';
  const world = fakeWorld({ item: itemWith(password) });
  const inner = world.exec;
  const forms = [password, password.replaceAll("'", "''"), encodeURIComponent(password), Buffer.from(password).toString('base64'), JSON.stringify(password).slice(1, -1)];
  world.exec = async (cmd, args, opts) => (args.join(' ').endsWith(`cat ${HBA_PATH}`)
    ? { code: 1, stdout: '', stderr: `boom ${forms.join(' | ')}` }
    : inner(cmd, args, opts));
  const { code, text } = await cli(world, [...ADD, '--apply']);
  assert.equal(code, 1);
  assert.match(text, /FAILED: read pg_hba\.conf failed/);
  for (const form of forms) assert.ok(!text.includes(form), form);
});

test('a mc error echoing the root URL is scrubbed, and mc user add withholds its output', async () => {
  const world = fakeWorld();
  world.fail.mc = 'admin policy create';
  const { text } = await cli(world, [...ADD, '--apply']);
  assert.match(text, /FAILED: mc admin policy create failed/);
  assert.ok(!text.includes(ROOT.secretKey));
  const userAddWorld = fakeWorld();
  userAddWorld.fail.mc = 'admin user add';
  const failed = await cli(userAddWorld, [...ADD, '--apply']);
  assert.match(failed.text, /mc admin user add failed \(exit 1; output withheld/);
});

test('the resume command keeps shell quoting for every argument', async () => {
  const world = fakeWorld();
  world.fail.psql = 'x';
  const { text } = await cli(world, ['add', 'evo-x2', '--ip', '100.82.26.77', '--repos', '*', '--out', '/tmp/a b/$(x)', '--note', 'two words', '--apply']);
  assert.match(text, /resume \(every step converges\): node ops\/runner\/lane-runner-admin\.js add evo-x2 --ip 100\.82\.26\.77 --repos '\*' --out '\/tmp\/a b\/\$\(x\)' --note 'two words' --apply\n?$/);
});

const FAILURES = [
  { name: 'a write failure on pg_hba.conf', set: (w) => { w.fail.hba = 'write'; }, clear: (w) => { w.fail.hba = null; }, stoppedBefore: 'mc', hbaChanged: false, message: /pg_hba\.conf edit failed \(exit 1\): mv: cannot move/ },
  { name: 'a validation that throws on pg_hba.conf', set: (w) => { w.fail.hba = 'throw'; }, clear: (w) => { w.fail.hba = null; }, stoppedBefore: 'mc', hbaChanged: false, message: /pg_hba\.conf edit failed \(exit 6\): psql: connection/ },
  { name: 'a validation that rejects pg_hba.conf', set: (w) => { w.hbaErrors = 2; }, clear: (w) => { w.hbaErrors = 0; }, stoppedBefore: 'mc', hbaChanged: false, message: /rule errors/ },
  { name: 'a reload that postgres does not confirm', set: (w) => { w.fail.reload = true; }, clear: (w) => { w.fail.reload = false; }, stoppedBefore: 'mc', hbaChanged: true, message: /reload failed: the file is valid but not live/ },
  { name: 'a mc failure', set: (w) => { w.fail.mc = 'admin user add'; }, clear: (w) => { w.fail.mc = null; }, stoppedBefore: 'train', hbaChanged: true, message: /mc admin user add failed/ },
  { name: 'a write failure on the train config', set: (w) => { w.fail.train = 'write'; }, clear: (w) => { w.fail.train = null; }, stoppedBefore: null, hbaChanged: true, message: /train config edit failed/ },
  { name: 'a train config that does not parse after the write', set: (w) => { w.fail.train = 'validate'; }, clear: (w) => { w.fail.train = null; }, stoppedBefore: null, hbaChanged: true, message: /not valid JSON/ },
];

for (const failure of FAILURES) {
  test(`${failure.name} stops the run with a resume command, keeps the earlier steps, and a retry converges`, async () => {
    const world = fakeWorld();
    failure.set(world);
    const first = await cli(world, [...ADD, '--apply']);
    assert.equal(first.code, 1, first.text);
    assert.match(first.text, failure.message);
    assert.match(first.text, /resume \(every step converges\): node ops\/runner\/lane-runner-admin\.js add evo-x2 .* --apply/);
    assert.ok(world.item && world.roleExists, 'the earlier secret and role steps stand');
    assert.equal(world.hba === HBA, !failure.hbaChanged, 'hba is either untouched or fully changed, never half');
    assert.equal(world.train, TRAIN);
    if (failure.stoppedBefore === 'mc') assert.equal(mcOps(world).length, 0);
    if (failure.stoppedBefore === 'train') assert.ok(!world.scripts.some((s) => s.kind === 'json'));

    failure.clear(world);
    const retry = await cli(world, [...ADD, '--apply']);
    assert.equal(retry.code, 0, retry.text);
    assert.equal(world.hba.split('BEGIN lane-runner-admin evo-x2').length, 2);
    assert.deepEqual(JSON.parse(world.train).runners.map((r) => r.name), ['wintop', 'mac', 'evo-x2']);
    assert.ok(mcOps(world).includes('admin policy attach'));
    assert.equal(world.templates.length, 1, 'the 1Password item is created once');
  });
}

test('a file that changed between the read and the write is refused with nothing written', async () => {
  const world = fakeWorld();
  world.beforeScript = (file) => { if (file === HBA_PATH) world.hba = `${HBA}# edited by hand\n`; };
  const { code, text } = await cli(world, [...ADD, '--apply']);
  assert.equal(code, 1);
  assert.match(text, /pg_hba\.conf changed on pitelite since it was read; nothing was written/);
  assert.equal(world.hba, `${HBA}# edited by hand\n`);
  assert.equal(mcOps(world).length, 0);
});

async function runScript({ current, content, expect = sha256(current), kind = 'hba', verdict = 'ok', jsonCheck, reloadOutput = 't' }) {
  const dir = makeTmpDir('runner-admin-script-');
  const target = path.join(dir, kind === 'hba' ? 'pg_hba.conf' : 'config.json');
  fs.writeFileSync(target, current, { mode: 0o600 });
  const log = path.join(dir, 'reload.log');
  const script = lib.buildEditScript({ content, hooks: {
    sha: 'shasum -a 256', chown: 'true', files: FILES, invariant: `echo '${verdict}'`, reload: `echo reloaded >> '${log}'; echo ${reloadOutput}`,
    ...(jsonCheck ? { jsonCheck } : { jsonCheck: `'${process.execPath}' -e 'JSON.parse(require("fs").readFileSync(process.argv[1], "utf8"))'` }),
  } });
  const result = await lib.spawnExec('bash', ['-s', '--', target, expect, 'whoever:whatever', '640', kind, ...(kind === 'hba' ? HBA_ARGS : [])], { input: script });
  const files = fs.readdirSync(dir);
  return {
    ...result, target, files,
    text: fs.readFileSync(target, 'utf8'),
    mode: fs.statSync(target).mode & 0o777,
    backups: files.filter((f) => f.includes('.bak-lane-runner-admin-')).map((f) => fs.readFileSync(path.join(dir, f), 'utf8')),
    reloaded: fs.existsSync(log) ? fs.readFileSync(log, 'utf8') : '',
  };
}

const NEW_HBA = lib.editHba(HBA, ENTRY, 'add');
const FILES = 'echo "$path"';
const HBA_ARGS = ['add', 'lane_agent_evo_x2', '100.82.26.77', 'lane_queue_db'];

async function validationFailureScenario(mod = lib) {
  const script = mod.buildEditScript;
  const dir = makeTmpDir('runner-admin-script-');
  const target = path.join(dir, 'pg_hba.conf');
  fs.writeFileSync(target, HBA);
  const text = script({ content: NEW_HBA, hooks: { sha: 'shasum -a 256', chown: 'true', files: FILES, invariant: "echo 'pg_hba.conf:12: a rule lets everyone in'", reload: `echo reloaded >> '${dir}/reload.log'; echo t` } });
  const result = await lib.spawnExec('bash', ['-s', '--', target, sha256(HBA), 'a:b', '640', 'hba', ...HBA_ARGS], { input: text });
  assert.notEqual(result.code, 0, 'a rejected pg_hba must fail the script');
  assert.equal(fs.readFileSync(target, 'utf8'), HBA, 'the live file is restored from the backup');
  assert.match(result.stderr, /restored .*\.bak-lane-runner-admin-/);
  assert.ok(!fs.existsSync(`${dir}/reload.log`), 'a rejected file is never reloaded');
  assert.deepEqual(fs.readdirSync(dir).filter((f) => f.includes('.stage.') || f.includes('.restore.')), []);
}

async function changedSinceReadScenario(mod = lib) {
  const dir = makeTmpDir('runner-admin-script-');
  const target = path.join(dir, 'pg_hba.conf');
  fs.writeFileSync(target, `${HBA}# edited meanwhile\n`);
  const text = mod.buildEditScript({ content: NEW_HBA, hooks: { sha: 'shasum -a 256', chown: 'true', files: FILES, invariant: 'echo ok', reload: 'echo t' } });
  const result = await lib.spawnExec('bash', ['-s', '--', target, sha256(HBA), 'a:b', '640', 'hba', ...HBA_ARGS], { input: text });
  assert.equal(result.code, 3, 'a file that changed since it was read must stop the script');
  assert.equal(fs.readFileSync(target, 'utf8'), `${HBA}# edited meanwhile\n`, 'nothing is written over the concurrent edit');
  assert.deepEqual(fs.readdirSync(dir), ['pg_hba.conf']);
}

test('the edit script on a real shell: write is atomic, owner/mode applied, backup kept, validated, reloaded', async () => {
  const run = await runScript({ current: HBA, content: NEW_HBA });
  assert.equal(run.code, 0, run.stderr);
  assert.equal(run.text, NEW_HBA);
  assert.equal(run.mode, 0o640);
  assert.deepEqual(run.backups, [HBA]);
  assert.match(run.stdout, /^backup=.*\.bak-lane-runner-admin-\d{8}T\d{6}.*Z\n$/);
  assert.equal(run.reloaded, 'reloaded\n');
  assert.deepEqual(run.files.filter((f) => f.includes('.stage.') || f.includes('.restore.')), []);
});

test('the edit script carries awkward content intact', async () => {
  const awkward = `quote ' "dq" $(echo no) \`tick\` \\ back\nLRA_PAYLOAD_EOF\n${'x'.repeat(500)}\n`;
  const run = await runScript({ current: 'old\n', content: awkward, kind: 'json', jsonCheck: 'true' });
  assert.equal(run.code, 0, run.stderr);
  assert.equal(run.text, awkward);
});

test('the edit script on a real shell: a validation failure restores the backup and never reloads', () => validationFailureScenario());

test('the edit script on a real shell: a file changed since the read exits 3 and writes nothing', () => changedSinceReadScenario());

test('the edit script on a real shell: an unchanged hba is still validated and reloaded, with no backup', async () => {
  const run = await runScript({ current: NEW_HBA, content: NEW_HBA });
  assert.equal(run.code, 0, run.stderr);
  assert.deepEqual(run.backups, []);
  assert.match(run.stdout, /^unchanged=/);
  assert.equal(run.reloaded, 'reloaded\n');
  const rejected = await runScript({ current: NEW_HBA, content: NEW_HBA, verdict: 'pg_hba.conf:3: bad' });
  assert.notEqual(rejected.code, 0);
  assert.equal(rejected.reloaded, '');
});

test('the edit script on a real shell: json is validated and a broken one is restored', async () => {
  const good = await runScript({ current: TRAIN, content: lib.editTrainRunners(TRAIN, 'evo-x2', 'add'), kind: 'json' });
  assert.equal(good.code, 0, good.stderr);
  assert.equal(good.reloaded, '', 'only hba reloads postgres');
  const broken = await runScript({ current: TRAIN, content: '{ "runners": [', kind: 'json' });
  assert.notEqual(broken.code, 0);
  assert.equal(broken.text, TRAIN);
  assert.match(broken.stderr, /not valid JSON/);
});

test('the edit script refuses a damaged payload and an existing backup name', async () => {
  const dir = makeTmpDir('runner-admin-script-');
  const target = path.join(dir, 'f');
  fs.writeFileSync(target, 'old\n');
  const script = lib.buildEditScript({ content: 'new\n', hooks: { sha: 'shasum -a 256', chown: 'true' } }).replace(/^want=.*$/m, 'want=0000');
  const result = await lib.spawnExec('bash', ['-s', '--', target, sha256('old\n'), 'a:b', '640', 'json'], { input: script });
  assert.equal(result.code, 4);
  assert.equal(fs.readFileSync(target, 'utf8'), 'old\n');
});

test('canary: with the restore of the backup removed, the validation-failure scenario fails', async () => {
  const mutant = await importMutant(LIB_FILE, ['cp -p "$backup" "$restore" &&', 'true &&']);
  await assert.rejects(validationFailureScenario(mutant), (err) => err.code === 'ERR_ASSERTION');
});

test('canary: with the sha check removed, the changed-since-read scenario fails', async () => {
  const mutant = await importMutant(LIB_FILE, ['[ "$(sha "$path")" = "$expect" ]', 'true']);
  await assert.rejects(changedSinceReadScenario(mutant), (err) => err.code === 'ERR_ASSERTION');
});

async function raceScenario(mod = lib) {
  const world = fakeWorld({ hba: lib.editHba(HBA, ENTRY, 'add'), train: lib.editTrainRunners(TRAIN, 'evo-x2', 'add'), item: heldItem, roleExists: true });
  world.heldInTx = [['33333333-cccc', 'e2e']];
  const { code, text } = await cli(world, ['remove', 'evo-x2', '--apply'], mod);
  assert.equal(code, 1, 'a ticket claimed after the pre-check must stop the removal');
  assert.match(text, /claimed ticket\(s\) while it was being removed: 33333333-cccc \(e2e\)/);
  assert.equal(world.principalDeleted, false);
  assert.ok(!world.calls.some((c) => c.input?.includes('DROP ROLE')));
  assert.ok(!world.scripts.length && mcOps(world).length === 0, 'nothing after the transaction ran');
}

test('remove: a ticket that appears only inside the locked transaction stops the removal', () => raceScenario());

test('canary: with the in-transaction held-ticket check removed, the race scenario fails', async () => {
  const mutant = await importMutant(LIB_FILE, ["RAISE EXCEPTION 'held tickets", "RAISE NOTICE 'held tickets"]);
  await assert.rejects(raceScenario(mutant), (err) => err.code === 'ERR_ASSERTION');
});

test('ld_claim takes the principal row lock that remove relies on', () => {
  const functions = fs.readFileSync(new URL('../sql/lane/functions-focus.sql', import.meta.url), 'utf8'); // PKG-753 moved ld_claim there
  const claim = functions.slice(functions.indexOf('FUNCTION lane_dispatch.ld_claim('));
  const body = claim.slice(0, claim.indexOf('$$;'));
  assert.match(body, /FROM lane_dispatch\.principals p WHERE p\.login_role = session_user AND p\.kind = 'agent' FOR UPDATE/);
});

test('remove refuses while the host holds claimed or running tickets, and --force proceeds', async () => {
  const held = [['11111111-aaaa', 'e2e'], ['22222222-bbbb', 'unit']];
  const registered = () => ({ hba: lib.editHba(HBA, ENTRY, 'add'), train: lib.editTrainRunners(TRAIN, 'evo-x2', 'add'), held, item: heldItem, roleExists: true });
  const refused = fakeWorld(registered());
  const preview = await cli(refused, ['remove', 'evo-x2']);
  assert.match(preview.text, /2 held: 11111111-aaaa \(e2e\), 22222222-bbbb \(unit\)\s+remove would refuse without --force/);
  const result = await cli(refused, ['remove', 'evo-x2', '--apply']);
  assert.equal(result.code, 1);
  assert.match(result.text, /11111111-aaaa \(e2e\), 22222222-bbbb \(unit\); re-run with --force/);
  assert.ok(!refused.calls.some((c) => c.input?.includes('NOLOGIN')));

  const forced = fakeWorld(registered());
  const done = await cli(forced, ['remove', 'evo-x2', '--force', '--apply']);
  assert.equal(done.code, 0, done.text);
  assert.equal(forced.hba, HBA);
  assert.deepEqual(JSON.parse(forced.train).runners.map((r) => r.name), ['wintop', 'mac']);
  assert.deepEqual(mcOps(forced), ['admin policy detach', 'admin user remove', 'admin policy remove']);
  const txAt = forced.calls.findIndex((c) => c.input?.includes('NOLOGIN'));
  const dropAt = forced.calls.findIndex((c) => c.input?.includes('DROP ROLE'));
  const hbaAt = forced.calls.findIndex((c) => isEditCall(c) && c.args.includes('hba'));
  assert.ok(txAt >= 0 && dropAt > txAt && hbaAt > dropAt);
  assert.ok(!forced.calls[txAt].input.includes('held tickets'), '--force drops the in-transaction check');
  assert.match(done.text, /op-bot item delete "lane-agent evo-x2" --vault fakevault0000000000000000zz --archive/);
  assert.ok(!forced.calls.some((c) => c.cmd === 'op-bot' && c.args[1] === 'delete'));
});

test('status reports each piece and is read-only', async () => {
  const world = fakeWorld({ hba: lib.editHba(HBA, ENTRY, 'add'), train: lib.editTrainRunners(TRAIN, 'evo-x2', 'add'), held: [['t1', 'unit']], item: heldItem });
  const { code, text } = await cli(world, ['status', 'evo-x2']);
  assert.equal(code, 0);
  for (const label of ['postgres role', 'principal row', 'runners row', 'pg_hba line', 'pg_hba reject lists', '1Password item', 'rustfs user', 'rustfs policy', 'train runners entry', 'claimed/running']) assert.match(text, new RegExp(label));
  assert.match(text, /pg_hba line +present/);
  assert.match(text, /local all: listed, host all: listed/);
  assert.match(text, /train runners entry +present/);
  assert.match(text, /claimed\/running +t1 \(unit\)/);
  assert.ok(!text.includes('pw-value-1') && !text.includes('secret-value-2'));
  assert.ok(!world.calls.some((c) => isEditCall(c) || c.input?.includes('DELETE')));
});

test('status reads the principal with one query that also serves a queue below migration 015, which has no platform column', async () => {
  const world = fakeWorld({ hba: lib.editHba(HBA, ENTRY, 'add'), train: lib.editTrainRunners(TRAIN, 'evo-x2', 'add'), held: [], item: heldItem });
  const { code } = await cli(world, ['status', 'evo-x2']);
  assert.equal(code, 0);
  const asked = world.calls.map((c) => c.input ?? '').find((input) => input.includes('SELECT login_role, host, kind'));
  assert.equal(asked, lib.statusPrincipalSql('lane_agent_evo_x2'));
  assert.doesNotMatch(asked, /coalesce\(platform/, 'no bare platform column: it does not exist before 015');
});

test('status says absent only on an explicit not-found answer; any other mc failure is unknown and exits 1', async () => {
  const notFound = fakeWorld({ item: heldItem, mcInfo: { user: 'mc: <ERROR> Unable to get user info. The specified user does not exist. (NoSuchUser)', policy: 'mc: <ERROR> Unable to get policy info. The canned policy does not exist. (XMinioAdminNoSuchPolicy)' } });
  const absent = await cli(notFound, ['status', 'evo-x2']);
  assert.equal(absent.code, 0);
  assert.match(absent.text, /rustfs user +absent/);
  assert.match(absent.text, /rustfs policy +absent/);
  const down = fakeWorld({ item: heldItem, mcInfo: 'mc: <ERROR> dial tcp 100.64.0.1:9000: connect: connection refused' });
  const unknown = await cli(down, ['status', 'evo-x2']);
  assert.equal(unknown.code, 1);
  assert.match(unknown.text, /rustfs user +unknown \(mc failed, exit 1/);
  assert.match(unknown.text, /rustfs policy +unknown \(mc failed/);
});

test('status treats a DNS "no such host" as unknown, and a user-not-found message does not make a policy absent', async () => {
  const dns = fakeWorld({ item: heldItem, mcInfo: 'mc: <ERROR> Unable to get user info. Get "http://pitelite.tail615381.ts.net:9000/minio/admin/v3/info-access-key": dial tcp: lookup pitelite.tail615381.ts.net: no such host' });
  const named = await cli(dns, ['status', 'evo-x2']);
  assert.equal(named.code, 1);
  assert.match(named.text, /rustfs user +unknown \(mc failed/);
  assert.match(named.text, /rustfs policy +unknown \(mc failed/);
  const exact = fakeWorld({ item: heldItem, mcInfo: 'lookup pitelite.tail615381.ts.net: no such host' });
  const bare = await cli(exact, ['status', 'evo-x2']);
  assert.equal(bare.code, 1);
  assert.doesNotMatch(bare.text, /rustfs (user|policy) +absent/);
  const crossed = fakeWorld({ item: heldItem, mcInfo: { user: 'mc: <ERROR> The specified user does not exist.', policy: 'mc: <ERROR> The specified user does not exist.' } });
  const mixed = await cli(crossed, ['status', 'evo-x2']);
  assert.match(mixed.text, /rustfs user +absent/);
  assert.match(mixed.text, /rustfs policy +unknown/);
});

const lookupFailures = { missing: /cannot find the bot vault: `op-bot --bot-vault` failed.*ENOENT/, fail: /cannot find the bot vault: `op-bot --bot-vault` failed.*boom/, empty: /cannot find the bot vault: `op-bot --bot-vault` printed nothing/ };

test('a missing, failing or empty `op-bot --bot-vault` fails loudly by name, with no literal fallback and nothing written', async () => {
  for (const [how, expected] of Object.entries(lookupFailures)) {
    const world = fakeWorld();
    world.vaultLookup = how;
    const { code, text } = await cli(world, ADD, lib, {});
    assert.notEqual(code, 0, how);
    assert.match(text, expected, how);
    assert.ok(!world.calls.some((c) => c.cmd === 'op-bot' && c.args[0] !== '--bot-vault'), `${how}: no op-bot item call`);
    assert.equal(world.item, null, how);
  }
});

test('remove --apply resolves the vault before it touches the database role or pg_hba', async () => {
  for (const how of Object.keys(lookupFailures)) {
    const registered = { hba: lib.editHba(HBA, ENTRY, 'add'), train: lib.editTrainRunners(TRAIN, 'evo-x2', 'add'), roleExists: true };
    const world = fakeWorld(registered);
    world.vaultLookup = how;
    const { code, text } = await cli(world, ['remove', 'evo-x2', '--force', '--apply']);
    assert.notEqual(code, 0, how);
    assert.match(text, lookupFailures[how], how);
    assert.ok(!world.calls.some((c) => c.input?.includes('NOLOGIN') || c.input?.includes('DROP ROLE') || isEditCall(c) || c.cmd === 'mc'), `${how}: no state change before the lookup`);
    assert.equal(world.hba, registered.hba);
  }
});

test('the vault is asked once per operation, and operations without a vault never ask', async () => {
  const world = fakeWorld();
  assert.equal((await cli(world, ADD)).code, 0);
  assert.equal(world.vaultLookups, 1);
  assert.ok(world.calls.filter((c) => c.cmd === 'op-bot' && c.args[0] !== '--bot-vault').every((c) => c.args.includes(FAKE_VAULT)));
  const platform = fakeWorld({ principalRow: ['{browser}', '{rouge,jun}', '3', '-'] });
  platform.vaultLookup = 'missing';
  const set = await cli(platform, ['set-platform', 'evo-x2', 'linux', '--apply']);
  assert.equal(set.code, 0, set.text);
  assert.ok(!platform.vaultLookups, 'set-platform does not call op-bot');
});

test('canary: with a vault hard-coded again, the fake that reports another vault fails the add by name', async () => {
  const mutant = await importMutant(LIB_FILE, ['const vault = await this.botVault();\n    const result', "const vault = 'NotTheBotVault';\n    const result"]);
  const { code, text } = await cli(fakeWorld(), ADD, mutant);
  assert.notEqual(code, 0);
  assert.match(text, /"NotTheBotVault" isn't a vault in this account/);
});

const FORBIDDEN_DIGESTS = new Set([
  '5d65e7d532772b211d06ab337d2f5a577e8d0917149caf62d84acfd660252fef',
  '0d3ec8b3248ad2f65e8403559ef3e30f6e295c3ad355fb7e4a25bbf83e41cfdf',
  '7bd0fc7143e060591915ed2b5166b21002c196fec51623df48174b596b3357a5',
]);
const digestOf = (token) => crypto.createHash('sha256').update(token).digest('hex');
const forbiddenTokensIn = (text) => (text.match(/[A-Za-z0-9_]+/g) ?? []).filter((token) => FORBIDDEN_DIGESTS.has(digestOf(token)));

test('the bot vault name and ID are written in no tracked file, this one included', () => {
  const files = gitFixture(['ls-files', '-z'], REPO).split('\0').filter(Boolean);
  const hits = files.filter((f) => fs.existsSync(path.join(REPO, f)) && forbiddenTokensIn(fs.readFileSync(path.join(REPO, f), 'utf8')).length > 0);
  assert.deepEqual(hits, []);
  assert.equal(forbiddenTokensIn(`prefix ${'Bot'}${'Access'} suffix`).length, 1, 'the scan finds a planted old name');
});

test('a first --apply whose vault lookup fails creates no lock file or cache dir', () => {
  const home = makeTmpDir('runner-admin-home-');
  const bin = makeTmpDir('runner-admin-bin-');
  const fakeOpBot = path.join(bin, 'op-bot');
  fs.writeFileSync(fakeOpBot, '#!/bin/sh\necho boom >&2\nexit 3\n', { mode: 0o755 });
  for (const argv of [[...ADD, '--apply'], ['remove', 'evo-x2', '--force', '--apply']]) {
    const run = spawnSync(process.execPath, [SCRIPT, ...argv], { encoding: 'utf8', env: { ...process.env, HOME: home, PATH: `${bin}:${process.env.PATH}`, [lib.LOCK_ENV]: '' } });
    assert.equal(run.status, 1, run.stderr);
    assert.match(run.stderr, /cannot find the bot vault: `op-bot --bot-vault` failed.*boom/);
    assert.equal(fs.existsSync(path.join(home, '.cache')), false, `${argv[0]}: nothing created under the cache`);
  }
});
test('remove tolerates only the not-found of the resource it removes, never a DNS failure', async () => {
  const registered = () => ({ hba: lib.editHba(HBA, ENTRY, 'add'), train: lib.editTrainRunners(TRAIN, 'evo-x2', 'add'), item: heldItem, roleExists: true });
  const failing = (message) => {
    const world = fakeWorld(registered());
    const inner = world.exec;
    world.exec = async (cmd, args, opts) => (cmd === 'mc' && args[2] === 'remove' && args[1] === 'user' ? { code: 1, stdout: '', stderr: message } : inner(cmd, args, opts));
    return world;
  };
  const dns = await cli(failing('lookup pitelite.tail615381.ts.net: no such host'), ['remove', 'evo-x2', '--apply']);
  assert.equal(dns.code, 1);
  assert.match(dns.text, /mc admin user remove failed/);
  const gone = await cli(failing('mc: <ERROR> Unable to remove user. The specified user does not exist.'), ['remove', 'evo-x2', '--apply']);
  assert.equal(gone.code, 0, gone.text);
});

const RESTRICTED = ['{browser}', '{rouge,jun}', '3', '-'];
const SET = ['set-platform', 'evo-x2', 'linux'];

test('set-platform dry run reads the principal, shows the one call that changes it, and writes nothing', async () => {
  const world = fakeWorld({ principalRow: [...RESTRICTED] });
  const { code, text } = await cli(world, SET);
  assert.equal(code, 0);
  assert.match(text, /current: tags=\{browser\} repos=\{rouge,jun\} max_claims=3 platform=-/);
  assert.match(text, /SELECT lane_dispatch\.ld_set_platform\('evo-x2', 'linux'\);/);
  assert.ok(!/ld_set_principal/.test(text), 'the principal is never rewritten');
  assert.equal(world.platformSets, undefined, 'nothing was changed');
  assert.ok(world.calls.every((c) => !c.input?.includes('ld_set_platform')), 'no write was sent');
  assert.match(text, /dry run: 1 steps shown, nothing changed/);
});

test('set-platform --apply changes the platform alone and says that tags, repos and max_claims are unchanged', async () => {
  const world = fakeWorld({ principalRow: [...RESTRICTED] });
  const { code, text } = await cli(world, [...SET, '--apply']);
  assert.equal(code, 0, text);
  assert.deepEqual(world.platformSets, ['linux']);
  assert.deepEqual(world.principalRow, ['{browser}', '{rouge,jun}', '3', 'linux']);
  assert.match(text, /platform=- -> platform=linux; tags, repos and max_claims unchanged/);
  assert.ok(!world.calls.some((c) => c.input?.includes('ld_set_principal')));
});

test('set-platform none clears the platform, and an unknown host is refused with nothing sent', async () => {
  const world = fakeWorld({ principalRow: ['{}', '{*}', '1', 'darwin'] });
  assert.equal((await cli(world, ['set-platform', 'evo-x2', 'none', '--apply'])).code, 0);
  assert.deepEqual(world.platformSets, ['-']);
  const missing = fakeWorld({ principalRow: null });
  const { code, text } = await cli(missing, [...SET, '--apply']);
  assert.equal(code, 1);
  assert.match(text, /no agent principal for evo-x2; nothing changed/);
  assert.equal(missing.platformSets, undefined);
});

test('set-platform --apply fails loudly if tags, repos or max_claims differ after the update', async () => {
  const world = fakeWorld({ principalRow: [...RESTRICTED] });
  world.afterPlatform = () => { world.principalRow[2] = '0'; };
  const { code, text } = await cli(world, [...SET, '--apply']);
  assert.equal(code, 1);
  assert.match(text, /differ after the update/);
});

test('add --platform sets the platform in the same transaction as the principal; without it the SQL is as before', async () => {
  const withPlatform = fakeWorld();
  assert.equal((await cli(withPlatform, [...ADD, '--platform', 'linux', '--apply'])).code, 0);
  const roleCall = withPlatform.calls.find((c) => c.input?.includes('ld_set_principal'));
  assert.match(roleCall.input, /ld_set_principal[^\n]*\n(?:[^\n]*\n)?SELECT lane_dispatch\.ld_set_platform\('evo-x2', 'linux'\);\nCOMMIT;/);
  const without = fakeWorld();
  assert.equal((await cli(without, [...ADD, '--apply'])).code, 0);
  assert.ok(!without.calls.some((c) => c.input?.includes('ld_set_platform')));
});

test('add --platform on a runner whose principal exists is refused before anything changes, and points at set-platform', async () => {
  for (const argv of [[...ADD, '--platform', 'linux'], [...ADD, '--platform', 'linux', '--apply']]) {
    const world = fakeWorld({ principalRow: [...RESTRICTED] });
    const { code, text, errs } = await cli(world, argv);
    assert.equal(code, 1, argv.join(' '));
    assert.match(`${text}${errs}`, /already exists.*set-platform evo-x2 linux/);
    assert.ok(!world.calls.some((c) => c.input?.includes('ld_set_principal') || c.cmd === 'mc' || (c.cmd === 'op-bot' && c.args[1] === 'create')), 'nothing was written');
    assert.deepEqual(world.principalRow, RESTRICTED, 'the principal is as it was');
  }
  const plain = fakeWorld({ principalRow: [...RESTRICTED] });
  assert.equal((await cli(plain, [...ADD, '--apply'])).code, 0, 'add without --platform is the existing re-run, unchanged');
});

test('add with the default wildcard repos on an enforcing principal is refused in the dry run and in --apply, and writes nothing', async (t) => {
  const assertRefused = ({ code, text, errs }) => {
    assert.notEqual(code, 0, 'add must refuse the enforcing principal');
    assert.match(errs, /enforces repo authorization.*--repos/);
    assert.equal(`${text}\n${errs}`.match(/enforces repo authorization/g)?.length, 1);
  };
  for (const argv of [ADD, [...ADD, '--apply']]) {
    const world = fakeWorld({ repoMode: 'enforce' });
    const fsImpl = { writeFileSync: () => assert.fail('a secret file was written') };
    assertRefused(await cli(world, argv, lib, { fsImpl }));
    assert.ok(!world.calls.some((c) => /ld_set_principal|(?:CREATE|ALTER) ROLE/.test(c.input ?? '')));
    assert.equal(world.item, null);
    assert.deepEqual(world.templates, []);
  }

  await t.test('canary: a broken enforce comparison lets the dry run succeed', async () => {
    const mutant = await importMutant(LIB_FILE, ["row?.[0] === 'enforce'", "row?.[0] === 'never'"]);
    const result = await cli(fakeWorld({ repoMode: 'enforce' }), ADD, mutant);
    assert.equal(result.code, 0);
    assert.throws(() => assertRefused(result), /add must refuse the enforcing principal/);
  });
});

test('add --repos * refuses apply when repo mode flips from open to enforce after preview', async () => {
  const world = fakeWorld({ repoMode: 'open' });
  const argv = [...ADD, '--repos', '*'];
  assert.equal((await cli(world, argv)).code, 0);

  world.repoMode = 'enforce';
  const { code, errs } = await cli(world, [...argv, '--apply']);
  assert.equal(code, 1);
  assert.match(errs, /enforces repo authorization.*--repos/);
  assert.ok(world.calls.some((c) => /AS repo_mode.*AND kind = 'agent'/.test(c.input ?? '')));
  assert.ok(!world.calls.some((c) => /ld_set_principal|(?:CREATE|ALTER) ROLE/.test(c.input ?? '')));
});

test('add with an explicit --repos on an enforcing principal plans as before', async () => {
  const world = fakeWorld({ repoMode: 'enforce' });
  const { code, text } = await cli(world, [...ADD, '--repos', 'popovlabs/rouge']);
  assert.equal(code, 0);
  assert.match(text, /ld_set_principal.*ARRAY\['popovlabs\/rouge'\]/);
  assert.ok(!world.calls.some((c) => c.input?.includes('AS repo_mode')));
});

test('add with the default wildcard repos on an open or absent principal plans as before', async () => {
  for (const repoMode of ['open', undefined]) {
    const { code, text } = await cli(fakeWorld({ repoMode }), ADD);
    assert.equal(code, 0);
    assert.match(text, /ld_set_principal.*ARRAY\['\*'\]/);
    assert.match(text, /dry run: 5 steps shown, nothing changed/);
  }
});

test("--repos '*,popovlabs/rouge' on an enforcing principal is refused", async () => {
  const { code, errs } = await cli(fakeWorld({ repoMode: 'enforce' }), [...ADD, '--repos', '*,popovlabs/rouge']);
  assert.notEqual(code, 0);
  assert.match(errs, /enforces repo authorization.*--repos/);
});

test('the add transaction itself refuses an existing principal when --platform is given, so a race cannot reset it', () => {
  const sql = lib.roleSql({ role: 'lane_agent_evo_x2', host: 'evo-x2', password: 'x', roleExists: false, tags: [], repos: ['*'], maxClaims: 1, platform: 'linux' });
  assert.ok(sql.indexOf('principal lane_agent_evo_x2 exists') !== -1 && sql.indexOf('principal lane_agent_evo_x2 exists') < sql.indexOf('ld_set_principal'));
  assert.doesNotMatch(lib.roleSql({ role: 'lane_agent_evo_x2', host: 'evo-x2', password: 'x', roleExists: false, tags: [], repos: ['*'], maxClaims: 1 }), /exists/);
});

test('add --platform none is refused: none is for set-platform, and an unrestricted add never reaches the database', async () => {
  const world = fakeWorld({ principalRow: [...RESTRICTED] });
  const { code } = await cli(world, [...ADD, '--platform', 'none', '--apply']);
  assert.equal(code, 2);
  assert.equal(world.calls.length, 0);
});

test('an add re-run after a partial failure succeeds when the principal already has exactly the requested policy, and refuses one whose policy differs', async () => {
  const same = fakeWorld({ principalRow: ['{}', '{*}', '14', 'linux'] });
  const resumed = await cli(same, [...ADD, '--platform', 'linux', '--apply']);
  assert.equal(resumed.code, 0, resumed.text);
  const widened = fakeWorld({ principalRow: ['{}', '{*}', '14', 'darwin'] });
  assert.equal((await cli(widened, [...ADD, '--platform', 'linux', '--apply'])).code, 1, 'another platform is another policy');
  const restricted = fakeWorld({ principalRow: ['{}', '{rouge}', '14', 'linux'] });
  assert.equal((await cli(restricted, [...ADD, '--platform', 'linux', '--apply'])).code, 1, 'other repos are another policy');
});

test('the add transaction locks the principals table before it compares policy, so no writer can slip between the check and the upsert', () => {
  const sql = lib.roleSql({ role: 'lane_agent_evo_x2', host: 'evo-x2', password: 'x', roleExists: false, tags: [], repos: ['*'], maxClaims: 1, platform: 'linux' });
  assert.ok(sql.indexOf('LOCK TABLE lane_dispatch.principals') !== -1 && sql.indexOf('LOCK TABLE') < sql.indexOf('exists with another policy') && sql.indexOf('exists with another policy') < sql.indexOf('ld_set_principal'));
  assert.match(sql, /max_claims = 1 AND platform IS NOT DISTINCT FROM 'linux'/);
});

test('canary: with the existing-principal refusal removed, add --platform writes through ld_set_principal', async () => {
  const mutant = await importMutant(LIB_FILE, ["existing !== undefined && existing[0] !== 't'", 'false']);
  const world = fakeWorld({ principalRow: [...RESTRICTED] });
  const { code } = await cli(world, [...ADD, '--platform', 'linux', '--apply'], mutant);
  assert.equal(code, 0, 'the mutant resets the existing runner, which the real code refuses');
});

test('platform arguments are validated: a platform outside the three, a missing one, --platform on remove or set-platform exit 2', async () => {
  const world = fakeWorld();
  for (const argv of [['set-platform', 'evo-x2', 'plan9'], ['set-platform', 'evo-x2'], ['set-platform', 'evo-x2', 'linux', 'extra'], ['add', 'evo-x2', '--ip', '100.82.26.77', '--platform', 'beos'], ['remove', 'evo-x2', '--platform', 'linux'], ['set-platform', 'evo-x2', 'linux', '--platform', 'linux'], ['set-platform', 'evo-x2', 'linux', '--ip', '100.82.26.77']]) {
    const { code } = await cli(world, argv);
    assert.equal(code, 2, argv.join(' '));
  }
  assert.equal(world.calls.length, 0);
});

test('canary: with the after-update check of tags, repos and max_claims removed, the changed-row scenario fails', async () => {
  const mutant = await importMutant(LIB_FILE, ["if (!after || before.slice(0, 3).join('|') !== after.slice(0, 3).join('|')) throw", 'if (false) throw']);
  const world = fakeWorld({ principalRow: [...RESTRICTED] });
  world.afterPlatform = () => { world.principalRow[2] = '0'; };
  const { code } = await cli(world, [...SET, '--apply'], mutant);
  assert.equal(code, 0, 'the mutant lets a changed row through, which the real code refuses');
});

test('bad arguments exit 2 with a message and touch nothing', async () => {
  const world = fakeWorld();
  const bad = [['add', 'evo-x2'], ['add', 'Evo', '--ip', '100.82.26.77'], ['add', 'evo-x2', '--ip', '10.0.0.1'], ['remove', 'evo-x2', '--ip', '100.82.26.77'], ['frob', 'x'], ['add', 'evo-x2', '--ip', '100.82.26.77', '--force']];
  for (const argv of bad) {
    const { code, errs } = await cli(world, argv);
    assert.equal(code, 2, argv.join(' '));
    assert.ok(errs.length > 0);
  }
  assert.equal(world.calls.length, 0);
});

test('the guard refuses broad earlier rules: +group, all, /regex and @file in the user or database field', () => {
  const add = (rule) => lib.editHba(HBA.replace('local   lane_queue_db  all  reject', `${rule}\nlocal   lane_queue_db  all  reject`), ENTRY, 'add');
  const refused = [
    'hostssl lane_queue_db +lane_agent 100.64.0.0/10 scram-sha-256',
    'host lane_queue_db +some_group 100.64.0.0/10 scram-sha-256',
    'host lane_queue_db all 100.64.0.0/10 scram-sha-256',
    'host all all 127.0.0.1/32 scram-sha-256',
    'host samerole /^lane_ 10.0.0.0/8 md5',
    'host lane_queue_db /^lane_ 10.0.0.0/8 md5',
    'host lane_queue_db @users.txt 10.0.0.0/8 md5',
    'host @dbs.txt lane_agent_evo_x2 10.0.0.0/8 md5',
    'local sameuser all peer',
    'host a,lane_queue_db,b x,lane_agent_evo_x2 10.0.0.0/8 md5',
  ];
  for (const rule of refused) assert.throws(() => add(rule), rule.includes('@') ? /has an @file list, which this tool cannot check/ : /already has a rule outside .* may let lane_agent_evo_x2 in: /, rule);
  assert.throws(() => add(refused[0]), new RegExp(refused[0].replaceAll('+', '\\+').replaceAll('/', '\\/')));
  const passes = [
    'host all postgres 127.0.0.1/32 scram-sha-256',
    'local all postgres peer',
    'host otherdb all 10.0.0.0/8 md5',
    'host replication all 10.0.0.0/8 md5',
    'host lane_queue_db lane_submit_other 10.0.0.1/32 scram-sha-256',
    'host all all 10.0.0.0/8 reject',
  ];
  for (const rule of passes) assert.doesNotThrow(() => add(rule), rule);
  assert.doesNotThrow(() => lib.editHba(HBA, ENTRY, 'add'), 'the live-like layout is accepted');
  assert.match(HBA, /^host {4}all {2}postgres {2}127\.0\.0\.1\/32 {2}scram-sha-256$/m);
});

test('--apply re-runs under flock -n with a conflict exit, and runCli refuses an apply that does not hold the lock', async () => {
  const dir = makeTmpDir('runner-admin-lock-');
  const plan = lib.lockedReexec({ argv: [...ADD, '--apply'], host: 'evo-x2', env: {}, execPath: '/node', scriptPath: SCRIPT, dir });
  assert.deepEqual(plan.args.slice(0, 4), ['-n', '-E', String(lib.LOCK_CONFLICT_EXIT), path.join(dir, 'evo-x2.lock')]);
  assert.equal(plan.cmd, 'flock');
  assert.deepEqual(plan.args.slice(4), ['/node', SCRIPT, ...ADD, '--apply']);
  assert.equal(plan.env[lib.LOCK_ENV], 'evo-x2');
  assert.equal(lib.lockedReexec({ argv: ADD, host: 'evo-x2', env: { [lib.LOCK_ENV]: 'evo-x2' }, dir }), null, 'already inside the lock');
  const world = fakeWorld();
  const refused = await cli(world, [...ADD, '--apply'], lib, { env: {} });
  assert.equal(refused.code, 1);
  assert.match(refused.errs, /must run under the per-host lock/);
  assert.equal(world.calls.length, 0);
  assert.equal((await cli(world, ADD, lib, { env: {} })).code, 0, 'a dry run needs no lock');
});

test('flock(1) refuses a second holder with the conflict exit and frees the lock when its holder dies', { skip: spawnSync('flock', ['-h']).error ? 'flock not installed' : false }, async () => {
  const file = path.join(makeTmpDir('runner-admin-flock-'), 'evo-x2.lock');
  const tryLock = () => spawnSync('flock', ['-n', '-E', String(lib.LOCK_CONFLICT_EXIT), file, 'true']).status;
  const holder = spawn('flock', ['-n', file, 'sh', '-c', 'echo held; exec sleep 30'], { stdio: ['ignore', 'pipe', 'ignore'], detached: true });
  try {
    const holderExit = new Promise((resolve) => holder.once('exit', (code) => resolve(`the holder exited ${code} before it held the lock`)));
    const held = new Promise((resolve) => holder.stdout.once('data', () => resolve('held')));
    assert.equal(await Promise.race([held, holderExit]), 'held');
    assert.equal(tryLock(), lib.LOCK_CONFLICT_EXIT);
    process.kill(-holder.pid, 'SIGKILL');
    await waitFor(() => tryLock() === 0, { timeoutMs: 30_000, intervalMs: 100 }).catch(() => assert.fail('a dead holder leaves no stale lock'));
  } finally {
    try { process.kill(-holder.pid, 'SIGKILL'); } catch {}
    holder.stdout.destroy();
  }
});

async function roleRemovedScenario(mod = lib) {
  const world = fakeWorld();
  world.afterRole = () => { world.roleExists = false; world.principalExists = false; };
  const { code, text } = await cli(world, [...ADD, '--apply'], mod);
  assert.equal(code, 1, 'an add whose role vanished must stop');
  assert.match(text, /the role was removed while this add ran/);
  assert.equal(world.scripts.length, 0, 'no file was edited');
  assert.equal(mcOps(world).length, 0, 'no rustfs user was created');
  assert.equal(world.hba, HBA);
}

test('add re-checks the role and principal before the hba, rustfs and train steps', () => roleRemovedScenario());

test('canary: with the per-step role re-check removed, the role-removed scenario fails', async () => {
  const mutant = await importMutant(LIB_FILE, ["if (row?.join('|') !== '1|1') throw", 'if (false) throw']);
  await assert.rejects(roleRemovedScenario(mutant), (err) => err.code === 'ERR_ASSERTION');
});

test('add stops before the rustfs and train steps when the role disappears after the hba step', async () => {
  const world = fakeWorld();
  const inner = world.exec;
  world.exec = async (cmd, args, opts) => {
    const result = await inner(cmd, args, opts);
    if (args[1]?.includes(' flock ') && args[1].includes(' hba ')) { world.roleExists = false; world.principalExists = false; }
    return result;
  };
  const { code, text } = await cli(world, [...ADD, '--apply']);
  assert.equal(code, 1);
  assert.match(text, /the role was removed while this add ran/);
  assert.equal(mcOps(world).length, 0);
  assert.deepEqual(world.scripts.map((script) => script.kind), ['hba']);
});

test('1Password create is re-read, and two items with the title fail loudly naming both', async () => {
  const world = fakeWorld();
  world.extraItems = [{ id: 'item-2', title: 'lane-agent evo-x2' }];
  const { code, text } = await cli(world, [...ADD, '--apply']);
  assert.equal(code, 1);
  assert.match(text, /2 1Password items titled "lane-agent evo-x2" exist \(ids item-1, item-2\): another admin run raced this one/);
  assert.ok(!world.calls.some((c) => c.input?.includes('CREATE ROLE')), 'nothing after the secrets step ran');
  const fine = fakeWorld();
  assert.equal((await cli(fine, [...ADD, '--apply'])).code, 0);
  assert.deepEqual(fine.calls.filter((c) => c.cmd === 'op-bot').map((c) => (c.args[0] === '--bot-vault' ? 'vault' : c.args[1])), ['vault', 'get', 'create', 'list', 'get']);
});

async function reloadUnconfirmedScenario(mod = lib) {
  const dir = makeTmpDir('runner-admin-script-');
  const target = path.join(dir, 'pg_hba.conf');
  fs.writeFileSync(target, HBA);
  const script = (output) => mod.buildEditScript({ content: NEW_HBA, hooks: { sha: 'shasum -a 256', chown: 'true', files: FILES, invariant: 'echo ok', reload: `echo ${output}` } });
  const run = (sha, output) => lib.spawnExec('bash', ['-s', '--', target, sha, 'a:b', '640', 'hba', ...HBA_ARGS], { input: script(output) });
  const failed = await run(sha256(HBA), 'f');
  assert.notEqual(failed.code, 0, 'a reload that answers f must not report success');
  assert.doesNotMatch(failed.stdout, /backup=|unchanged=/);
  assert.match(failed.stderr, /reload failed: the file is valid but not live; re-run to reload/);
  assert.equal(fs.readFileSync(target, 'utf8'), NEW_HBA, 'the validated file is kept');
  const empty = await run(sha256(NEW_HBA), '');
  assert.notEqual(empty.code, 0, 'an empty reload answer is not a confirmation');
  const converged = await run(sha256(NEW_HBA), 't');
  assert.equal(converged.code, 0, converged.stderr);
  assert.match(converged.stdout, /^unchanged=/);
}

test('the edit script on a real shell: an unconfirmed reload keeps the valid file, fails, and a re-run converges', () => reloadUnconfirmedScenario());

test('canary: with the reload confirmation removed, the unconfirmed-reload scenario fails', async () => {
  const mutant = await importMutant(LIB_FILE, ['[ "$reloaded" = t ]', 'true']);
  await assert.rejects(reloadUnconfirmedScenario(mutant), (err) => err.code === 'ERR_ASSERTION');
});

test('re-adding a half-removed runner undoes its NOLOGIN: an existing role is altered with LOGIN, the limit and both timeouts', async () => {
  const world = fakeWorld({ roleExists: true, item: itemWith('pw-value-1') });
  world.roleLogin = false;
  const { code } = await cli(world, [...ADD, '--apply']);
  assert.equal(code, 0);
  assert.equal(world.roleLogin, true);
  const sql = world.calls.find((c) => c.input?.includes('ALTER ROLE')).input;
  assert.match(sql, /ALTER ROLE "lane_agent_evo_x2" LOGIN NOSUPERUSER NOREPLICATION NOBYPASSRLS NOCREATEDB NOCREATEROLE PASSWORD 'pw-value-1' CONNECTION LIMIT 3;/);
  assert.match(sql, /SET statement_timeout = '2s';/);
  assert.match(sql, /SET idle_in_transaction_session_timeout = '5s';/);
});

test('the resume command names the script as invoked: relative from the repo, absolute from elsewhere', async () => {
  const resumeFrom = async (extra) => {
    const world = fakeWorld();
    world.fail.psql = 'x';
    return (await cli(world, [...ADD, '--apply'], lib, extra)).text;
  };
  assert.match(await resumeFrom({}), /resume \(every step converges\): node ops\/runner\/lane-runner-admin\.js add evo-x2 --ip 100\.82\.26\.77 --max-claims 14 --apply/);
  assert.match(await resumeFrom({ scriptPath: 'ops/runner/lane-runner-admin.js' }), /: node ops\/runner\/lane-runner-admin\.js add/);
  assert.match(await resumeFrom({ cwd: makeTmpDir('runner-admin-cwd-') }), new RegExp(`: node ${SCRIPT.replaceAll('/', '\\/')} add`));
  assert.match(await resumeFrom({ cwd: path.join(REPO, 'ops') }), /: node runner\/lane-runner-admin\.js add/);
});

test('the dry-run guard: an included reject list never sets the cutoff, a continued comment or a quoted field is refused', () => {
  const reviewed = (extra) => lib.editHba(HBA.replace('local   lane_queue_db  all  reject', `include extra.conf\nlocal   lane_queue_db  all  reject`), ENTRY, 'add', { included: { 'extra.conf': extra } });
  assert.throws(() => reviewed('host all lane_agent_old all reject\nhost lane_queue_db all all trust'), /may let lane_agent_evo_x2 in: "host lane_queue_db all all trust"/);
  assert.doesNotThrow(() => reviewed('host all lane_agent_old all reject'));
  const inMain = (rule) => lib.editHba(HBA.replace('local   lane_queue_db  all  reject', `${rule}\nlocal   lane_queue_db  all  reject`), ENTRY, 'add');
  assert.throws(() => inMain('# a note \\\nhost all lane_agent_evo_x2 all reject'), /ending in a backslash/);
  assert.throws(() => reviewed('# a note \\\nhost all lane_agent_old all reject'), /extra\.conf has a line ending in a backslash/);
  assert.throws(() => inMain('host "other db",lane_queue_db all all trust'), /quoted field/);
  assert.throws(() => reviewed('host "other db",lane_queue_db all all trust'), /extra\.conf has a quoted field/);
  assert.doesNotThrow(() => inMain('# "quoted" in a comment'));
  assert.throws(() => inMain('host samegroup all all trust'), /may let lane_agent_evo_x2 in: "host samegroup all all trust"/);
});

test('the live-like layout has no double quote and no continuation, so the dry-run guard accepts it', () => {
  assert.ok(!HBA.split('\n').some((line) => !/^\s*#/.test(line) && line.includes('"')));
  assert.ok(!HBA.split('\n').some((line) => /\\\s*$/.test(line)));
  assert.doesNotThrow(() => lib.editHba(HBA, ENTRY, 'add'));
});

test('the edit call carries the action, role, address and database for the invariant query', async () => {
  const world = fakeWorld();
  await cli(world, [...ADD, '--apply']);
  const edit = world.calls.find(isEditCall);
  assert.deepEqual(edit.args.slice(edit.args.indexOf('hba')), ['hba', 'add', 'lane_agent_evo_x2', '100.82.26.77', 'lane_queue_db']);
  const removal = fakeWorld({ hba: NEW_HBA, train: lib.editTrainRunners(TRAIN, 'evo-x2', 'add'), item: heldItem, roleExists: true });
  await cli(removal, ['remove', 'evo-x2', '--apply']);
  const removeEdit = removal.calls.find((c) => isEditCall(c) && c.args.includes('hba'));
  assert.deepEqual(removeEdit.args.slice(removeEdit.args.indexOf('hba')), ['hba', 'remove', 'lane_agent_evo_x2', '-', 'lane_queue_db']);
});

test('the edit script passes its action, role, address and database to the invariant', async () => {
  const dir = makeTmpDir('runner-admin-script-');
  const target = path.join(dir, 'pg_hba.conf');
  fs.writeFileSync(target, HBA);
  const script = lib.buildEditScript({ content: NEW_HBA, hooks: { sha: 'shasum -a 256', chown: 'true', files: FILES, invariant: 'echo "$action $role $ip $db"', reload: 'echo t' } });
  const result = await lib.spawnExec('bash', ['-s', '--', target, sha256(HBA), 'a:b', '640', 'hba', ...HBA_ARGS], { input: script });
  assert.equal(result.code, 6);
  assert.match(result.stderr, /pg_hba invariant violated: add lane_agent_evo_x2 100\.82\.26\.77 lane_queue_db/);
  const bare = await lib.spawnExec('bash', ['-s', '--', target, sha256(HBA), 'a:b', '640', 'hba'], { input: script });
  assert.equal(bare.code, 2, 'an hba edit without an action is refused');
});

test('canary: with the invariant step removed, the violation scenario fails', async () => {
  const mutant = await importMutant(LIB_FILE, ['[ "$verdict" = ok ]', 'true']);
  await assert.rejects(validationFailureScenario(mutant), (err) => err.code === 'ERR_ASSERTION');
});

const PG_DIR = findBin();
const HAS_OPENSSL = spawnSync('openssl', ['version']).status === 0;
if (PG_REQUIRED && !(PG_DIR && HAS_OPENSSL)) throw new Error('LANE_TEST_REQUIRE_PG=1 but initdb, pg_ctl, psql or openssl is missing here');
const PG = (name) => path.join(PG_DIR, name);
// macOS postgres refuses to start without a valid locale ("postmaster became multithreaded"); lane-db-harness pins the same.
const PG_ENV = { ...process.env, LC_ALL: 'C' };

const pgSkip = PG_DIR && HAS_OPENSSL ? false : 'no initdb, pg_ctl, psql and openssl on this machine';

async function pgScenario(t, mod = lib, { only = false } = {}) {
  const root = makeTmpDir('lrapg-');
  const data = path.join(root, 'data');
  const hbaDir = path.join(root, 'hba');
  const sock = path.join(root, 's');
  const hbaFile = path.join(hbaDir, 'pg_hba.conf');
  fs.mkdirSync(hbaDir);
  fs.mkdirSync(sock);
  const must = (cmd, args) => { const r = spawnSync(PG(cmd), args, { env: PG_ENV, encoding: 'utf8' }); assert.equal(r.status, 0, `${cmd} ${args.join(' ')}: ${r.stderr}`); return r; };
  const admin = (hba) => `local   all  me  trust\n${hba}`;
  must('initdb', ['-D', data, '-U', 'me', '--auth=trust']);
  assert.equal(spawnSync('openssl', ['req', '-x509', '-nodes', '-newkey', 'rsa:2048', '-subj', '/CN=localhost', '-days', '1', '-keyout', path.join(data, 'server.key'), '-out', path.join(data, 'server.crt')]).status, 0);
  fs.chmodSync(path.join(data, 'server.key'), 0o600);
  fs.writeFileSync(hbaFile, admin(HBA));
  must('pg_ctl', ['-D', data, '-w', '-l', path.join(root, 'log'), '-o', `-c listen_addresses='' -c unix_socket_directories=${sock} -c port=55433 -c ssl=on -c ssl_cert_file=${data}/server.crt -c ssl_key_file=${data}/server.key -c hba_file=${hbaFile}`, 'start']);
  t.after(() => { spawnSync(PG('pg_ctl'), ['-D', data, '-m', 'immediate', 'stop'], { env: PG_ENV }); fs.rmSync(root, { recursive: true, force: true }); });
  const psql = `'${PG('psql')}' -h '${sock}' -p 55433 -U me -d postgres`;

  const run = async (content, { action = 'add', current }) => {
    fs.writeFileSync(hbaFile, current);
    const script = mod.buildEditScript({ content, hooks: { sha: 'shasum -a 256', chown: 'true', files: mod.listFilesCommand(psql), invariant: mod.invariantFunctionBody(psql), reload: `${psql} -At -c 'SELECT pg_reload_conf()'` } });
    const result = await lib.spawnExec('bash', ['-s', '--', hbaFile, sha256(current), 'a:b', '640', 'hba', action, 'lane_agent_evo_x2', action === 'add' ? '100.82.26.77' : '-', 'lane_queue_db'], { input: script });
    return { ...result, after: fs.readFileSync(hbaFile, 'utf8') };
  };
  const CUR = admin(HBA);
  const ADDED = admin(NEW_HBA);
  const BEGIN = '# BEGIN lane-runner-admin evo-x2';
  const before = (rule) => ADDED.replace(BEGIN, `${rule}\n${BEGIN}`);
  const refused = async (label, content, reason, opts = { current: CUR }) => {
    const result = await run(content, opts);
    assert.equal(result.code, 6, `${label}: ${result.stderr}`);
    assert.equal(result.after, opts.current, `${label}: the file is restored`);
    assert.match(result.stderr, reason, label);
    assert.match(result.stderr, /pg_hba invariant violated: /, label);
  };

  if (only) {
    const END = '# END lane-runner-admin evo-x2';
    await refused('a +unrelated reject that is not a barrier, then trust', ADDED.replace(END, `${END}\nhost all +unrelated all reject\nhost lane_queue_db all all trust`), /host lane_queue_db all trust/);
    return;
  }

  const ok = await run(ADDED, { current: CUR });
  assert.equal(ok.code, 0, ok.stderr);
  assert.equal(ok.after, ADDED);
  assert.match(ok.stdout, /^backup=/);

  const after = (marker, lines) => ADDED.replace(marker, `${marker}\n${lines.join('\n')}`);
  const END = '# END lane-runner-admin evo-x2';
  const MAY = /a rule before the catch-all reject may admit lane_agent_evo_x2: /;
  fs.writeFileSync(path.join(hbaDir, 'extra.conf'), 'host all lane_agent_old all reject\nhost lane_queue_db all all trust\n');
  await refused('an include whose reject list names another lane login, then a trust rule', before('include extra.conf'), /extra\.conf:2: a rule before the catch-all reject may admit lane_agent_evo_x2: host lane_queue_db all trust/);
  fs.writeFileSync(path.join(hbaDir, 'quoted.conf'), 'host all "all" all reject\n');
  await refused('a quoted "all" in an included file', before('include quoted.conf'), /quoted\.conf has a quoted field/);
  fs.writeFileSync(path.join(hbaDir, 'dbs.txt'), '"all"\n');
  await refused('an @file database list forging a catch-all, then otherdb trust', ADDED.replace(END, `${END}\nhost @dbs.txt all all reject\nhost otherdb all all trust`), /pg_hba\.conf has an @file list/);
  await refused('a quoted database list in the main file', before('host "other db",lane_queue_db all all trust'), /pg_hba\.conf has a quoted field/);
  await refused('a continued comment that swallows the hostssl line', ADDED.replace('forward\nhostssl lane_queue_db  lane_agent_evo_x2', 'forward \\\nhostssl lane_queue_db  lane_agent_evo_x2'), /no hostssl line for lane_agent_evo_x2 before the catch-all reject/);
  await refused('a group rule', before('host lane_queue_db +lane_agent 10.0.0.0/8 scram-sha-256'), MAY);
  await refused('an all/all trust rule', before('host all all 10.0.0.0/8 trust'), MAY);
  await refused('another database: host otherdb all all trust', before('host otherdb all all trust'), /host otherdb all trust/);
  await refused('another database: local otherdb all trust', before('local otherdb all trust'), /a local rule before the catch-all reject may admit lane_agent_evo_x2: local otherdb all trust/);
  await refused('samegroup', before('host samegroup all all trust'), /host samegroup all trust/);
  await refused('a +unrelated reject then trust (TCP and local)', after(END, ['host lane_queue_db +unrelated all reject', 'host lane_queue_db all all trust', 'local lane_queue_db +unrelated reject', 'local lane_queue_db all trust']), /host lane_queue_db all trust/);
  await refused('a +unrelated reject then trust (local only)', after(END, ['local lane_queue_db +unrelated reject', 'local lane_queue_db all trust']), /a local rule before the catch-all reject may admit lane_agent_evo_x2: local lane_queue_db all trust/);
  await refused('a +unrelated reject that is not a barrier, then trust', after(END, ['host all +unrelated all reject', 'host lane_queue_db all all trust']), /host lane_queue_db all trust/);
  await refused('a regex reject that is not a barrier, then trust', after(END, ['host all /^lane_ all reject', 'host lane_queue_db all all trust']), /host lane_queue_db all trust/);
  await refused('a samerole reject that is not a barrier, then trust', after(END, ['host samerole all all reject', 'host lane_queue_db all all trust']), /host lane_queue_db all trust/);
  await refused('a wrong address', ADDED.replace('100.82.26.77/32', '100.82.26.78/32'), MAY);
  await refused('a wider mask', ADDED.replace('100.82.26.77/32', '100.82.26.0/24'), MAY);
  await refused('a weaker method', ADDED.replace('100.82.26.77/32  scram-sha-256', '100.82.26.77/32  md5'), MAY);
  await refused('the hostssl line twice', after(END, ['hostssl lane_queue_db  lane_agent_evo_x2  100.82.26.77/32  scram-sha-256']), /no hostssl line for lane_agent_evo_x2 before the catch-all reject/);
  await refused('a reject before the line that covers its database', before('host sameuser all all reject'), /a reject before the hostssl line of lane_agent_evo_x2 would block it: host sameuser all reject/);
  await refused('no TCP catch-all at all', ADDED.split('\n').filter((line) => !/^host\s+all\s+.*\ball\s+reject/.test(line)).join('\n'), /no catch-all reject covers lane_agent_evo_x2 over TCP/);
  await refused('no local catch-all at all', ADDED.split('\n').filter((line) => !/^local\s+all\s+.*\breject/.test(line)).join('\n'), /no catch-all reject covers lane_agent_evo_x2 on local connections/);
  await refused('a local trust rule', ADDED.replace('local   lane_queue_db  all  reject', 'local   lane_queue_db  all  trust'), /a local rule before the catch-all reject may admit/);
  await refused('a trust rule between the database reject and the lane-logins reject', ADDED.replace('host    lane_queue_db  all  all  reject\n', 'host    lane_queue_db  all  all  reject\nhost    lane_queue_db  all  all  trust\n'), /host lane_queue_db all trust/);
  await refused('a syntax error anywhere', `${ADDED}host bogus\n`, /rule error/);

  const removed = await run(CUR, { action: 'remove', current: ADDED });
  assert.equal(removed.code, 0, removed.stderr);
  assert.equal(removed.after, CUR);
  const leftover = await run(ADDED, { action: 'remove', current: ADDED });
  assert.equal(leftover.code, 6);
  assert.match(leftover.stderr, /a rule other than reject still names lane_agent_evo_x2/);
}

test('real postgres: dropping a role terminates only that role\'s sessions, never another login\'s', { skip: pgSkip }, async (t) => {
  const root = makeTmpDir('lrapgdrop-');
  const data = path.join(root, 'data');
  const sock = path.join(root, 's');
  fs.mkdirSync(sock);
  const must = (cmd, args) => { const r = spawnSync(PG(cmd), args, { env: PG_ENV, encoding: 'utf8' }); assert.equal(r.status, 0, `${cmd}: ${r.stderr}`); return r; };
  must('initdb', ['-D', data, '-U', 'me', '--auth=trust']);
  must('pg_ctl', ['-D', data, '-w', '-l', path.join(root, 'log'), '-o', `-c listen_addresses='' -c unix_socket_directories=${sock} -c port=55434`, 'start']);
  t.after(() => { spawnSync(PG('pg_ctl'), ['-D', data, '-m', 'immediate', 'stop'], { env: PG_ENV }); fs.rmSync(root, { recursive: true, force: true }); });
  const psql = (user, sql) => spawnSync(PG('psql'), ['-X', '-At', '-h', sock, '-p', '55434', '-U', user, '-d', 'postgres', '-v', 'ON_ERROR_STOP=1', '-c', sql], { env: PG_ENV, encoding: 'utf8' });
  assert.equal(psql('me', "CREATE ROLE lane_agent_evo_x2 LOGIN; CREATE ROLE bystander LOGIN; CREATE SCHEMA lane_dispatch; CREATE TABLE lane_dispatch.runners (host text); INSERT INTO lane_dispatch.runners VALUES ('evo-x2'), ('other');").status, 0);
  const hold = (user) => spawn(PG('psql'), ['-X', '-h', sock, '-p', '55434', '-U', user, '-d', 'postgres', '-c', 'SELECT pg_sleep(60)'], { stdio: 'ignore' });
  const target = hold('lane_agent_evo_x2');
  const bystander = hold('bystander');
  t.after(() => { target.kill('SIGKILL'); bystander.kill('SIGKILL'); });
  const sessions = (user) => Number(psql('me', `SELECT count(*) FROM pg_stat_activity WHERE usename = '${user}'`).stdout.trim());
  const ready = Date.now() + 10000;
  while ((sessions('lane_agent_evo_x2') < 1 || sessions('bystander') < 1) && Date.now() < ready) spawnSync('sleep', ['0.1']);
  const drop = spawnSync(PG('psql'), ['-X', '-At', '-h', sock, '-p', '55434', '-U', 'me', '-d', 'postgres', '-v', 'ON_ERROR_STOP=1', '-f', '-'], { input: lib.dropRoleSql('lane_agent_evo_x2', 'evo-x2'), env: PG_ENV, encoding: 'utf8' });
  assert.equal(drop.status, 0, drop.stderr);
  assert.equal(sessions('bystander'), 1, 'the other login keeps its session');
  assert.equal(psql('me', "SELECT count(*) FROM pg_roles WHERE rolname = 'lane_agent_evo_x2'").stdout.trim(), '0');
  assert.equal(psql('me', 'SELECT string_agg(host, \',\') FROM lane_dispatch.runners').stdout.trim(), 'other');
});

test('real postgres: the status principal query answers n/a below 015 and the platform from 015 on', { skip: pgSkip }, async (t) => {
  const root = makeTmpDir('lrapgstatus-');
  const data = path.join(root, 'data');
  const sock = path.join(root, 's');
  fs.mkdirSync(sock);
  const must = (cmd, args) => { const r = spawnSync(PG(cmd), args, { env: PG_ENV, encoding: 'utf8' }); assert.equal(r.status, 0, `${cmd}: ${r.stderr}`); return r; };
  must('initdb', ['-D', data, '-U', 'me', '--auth=trust']);
  must('pg_ctl', ['-D', data, '-w', '-l', path.join(root, 'log'), '-o', `-c listen_addresses='' -c unix_socket_directories=${sock} -c port=55435`, 'start']);
  t.after(() => { spawnSync(PG('pg_ctl'), ['-D', data, '-m', 'immediate', 'stop'], { env: PG_ENV }); fs.rmSync(root, { recursive: true, force: true }); });
  const psql = (sql) => spawnSync(PG('psql'), ['-X', '-At', '-h', sock, '-p', '55435', '-U', 'me', '-d', 'postgres', '-v', 'ON_ERROR_STOP=1', '-c', sql], { env: PG_ENV, encoding: 'utf8' });
  assert.equal(psql("CREATE SCHEMA lane_dispatch; CREATE TABLE lane_dispatch.principals (login_role text, host text, kind text, tags text[], allowed_repos text[], max_claims int); INSERT INTO lane_dispatch.principals VALUES ('lane_agent_evo_x2', 'evo-x2', 'agent', '{}', '{}', 1);").status, 0);
  const read = () => { const r = psql(lib.statusPrincipalSql('lane_agent_evo_x2')); assert.equal(r.status, 0, r.stderr); return r.stdout.trim(); };
  assert.match(read(), /\|open\|n\/a \(queue pre-015\)$/);
  assert.equal(psql("ALTER TABLE lane_dispatch.principals ADD COLUMN repo_mode text DEFAULT 'enforce'").status, 0);
  assert.match(read(), /\|enforce\|n\/a \(queue pre-015\)$/);
  assert.equal(psql('ALTER TABLE lane_dispatch.principals ADD COLUMN platform text').status, 0);
  assert.match(read(), /\|-$/);
  assert.equal(psql("UPDATE lane_dispatch.principals SET platform = 'linux'").status, 0);
  assert.match(read(), /\|linux$/);
});

test('real postgres: the invariant query accepts the live-like layout and refuses every way of being admitted earlier', { skip: pgSkip }, (t) => pgScenario(t));

test('canary: with the definite-barrier user condition weakened, the +unrelated case fails', { skip: pgSkip }, async (t) => {
  const mutant = await importMutant(LIB_FILE, ["auth_method = 'reject' AND database && ARRAY['all'] AND user_name && ARRAY[:'role', 'all']", "auth_method = 'reject' AND database && ARRAY['all'] AND true"]);
  await assert.rejects(pgScenario(t, mutant, { only: true }), (err) => err.code === 'ERR_ASSERTION');
});

test('spawnExec runs without a shell, feeds stdin and merges env', async () => {
  const script = 'process.stdout.write(process.env.X + require("fs").readFileSync(0, "utf8") + process.argv[1])';
  const result = await lib.spawnExec(process.execPath, ['-e', script, '$(echo no)'], { input: 'in', env: { X: 'x' } });
  assert.deepEqual(result, { code: 0, stdout: 'xin$(echo no)', stderr: '' });
});

test('the edit script on a real shell: a quoted field in any file the view read is refused and restored', async () => {
  const quoted = NEW_HBA.replace('local   lane_queue_db  all  reject', 'local   lane_queue_db  "all"  reject');
  const run = await runScript({ current: HBA, content: quoted });
  assert.equal(run.code, 6);
  assert.match(run.stderr, /has a quoted field/);
  assert.equal(run.text, HBA);
  assert.equal(run.reloaded, '');
  const commented = await runScript({ current: HBA, content: NEW_HBA.replace('# header', '# header "quoted" in a comment') });
  assert.equal(commented.code, 0, commented.stderr);
});

const SUBMIT = ['add-submit', 'evo-x2', '--ip', '100.82.26.77'];
const SUBMIT_ENTRY = { role: 'lane_submit_evo_x2', host: 'evo-x2', ip: '100.82.26.77', note: '' };
const submitItem = () => ({ ...itemWith('pw-submit-1'), title: 'lane-submit evo-x2' });
const roleCallOf = (world) => world.calls.find((c) => c.input?.includes('CREATE ROLE') || c.input?.includes('ALTER ROLE "lane_submit'));
const outArgs = (dir) => ['--out', dir, '--broker-home', dir];

test('submit: the role SQL joins lane_submit with CONNECTION LIMIT 24 and registers a submit principal with no host', () => {
  assert.equal(lib.submitRole('mac-grandy'), 'lane_submit_mac_grandy');
  assert.equal(lib.submitRustfsName('mac-grandy'), 'lane-submit-mac-grandy');
  const create = lib.submitRoleSql({ role: 'lane_submit_evo_x2', node: 'evo-x2', password: "pw'x", roleExists: false });
  assert.match(create, /\nCOMMENT ON ROLE "lane_submit_evo_x2" IS 'lane-runner-admin submit evo-x2';\n/, 'the role carries its ownership mark in the same transaction');
  assert.match(create, /^BEGIN;\nCREATE ROLE "lane_submit_evo_x2" LOGIN NOSUPERUSER NOREPLICATION NOBYPASSRLS NOCREATEDB NOCREATEROLE PASSWORD 'pw''x' IN ROLE lane_submit CONNECTION LIMIT 24;/);
  assert.match(create, /SET statement_timeout = '2s';[\s\S]*SET idle_in_transaction_session_timeout = '5s';/);
  assert.match(create, /rolsuper OR rolreplication OR rolbypassrls OR rolcreatedb OR rolcreaterole\)\) THEN RAISE EXCEPTION/);
  assert.match(create, /SELECT lane_dispatch\.ld_set_principal\('lane_submit_evo_x2', 'submit', NULL, ARRAY\[\]::text\[\], ARRAY\[\]::text\[\], 1\);\nCOMMIT;\n$/);
  assert.match(lib.submitRoleSql({ role: 'lane_submit_evo_x2', node: 'evo-x2', password: 'p', roleExists: true }), /^BEGIN;\nALTER ROLE "lane_submit_evo_x2" LOGIN .* CONNECTION LIMIT 24;/);
  assert.doesNotMatch(lib.roleSql({ role: 'lane_agent_evo_x2', host: 'evo-x2', password: 'p', roleExists: false, tags: [], repos: ['*'], maxClaims: 1 }), /COMMENT ON ROLE/);
  assert.match(lib.roleSql({ role: 'lane_agent_evo_x2', host: 'evo-x2', password: 'p', roleExists: false, tags: [], repos: ['*'], maxClaims: 1 }), /IN ROLE lane_agent CONNECTION LIMIT 3;/, 'an agent keeps its limit of 3');
});

function submitBesideAgentScenario(mod = lib) {
  const both = mod.editHba(mod.editHba(HBA, ENTRY, 'add'), SUBMIT_ENTRY, 'add');
  const lines = both.split('\n');
  const at = lines.indexOf('# BEGIN lane-runner-admin submit evo-x2');
  assert.deepEqual(lines.slice(at, at + 4), [
    '# BEGIN lane-runner-admin submit evo-x2',
    '# lane-submit-evo-x2: from its own source address only, never through the svc:pg-primary forward',
    'hostssl lane_queue_db  lane_submit_evo_x2  100.82.26.77/32  scram-sha-256',
    '# END lane-runner-admin submit evo-x2',
  ]);
  assert.ok(lines.includes('hostssl lane_queue_db  lane_agent_evo_x2  100.82.26.77/32  scram-sha-256'), 'the agent block of the same node stays');
  assert.match(both, /lane_agent_evo_x2,lane_submit_evo_x2  reject\n/);
  assert.match(both, /lane_agent_evo_x2,lane_submit_evo_x2  all  reject\n/);
  assert.equal(mod.editHba(both, SUBMIT_ENTRY, 'remove'), mod.editHba(HBA, ENTRY, 'add'), 'removing the submitter leaves exactly the agent');
  assert.deepEqual(mod.hbaState(both, SUBMIT_ENTRY), { block: true, line: 'hostssl lane_queue_db  lane_submit_evo_x2  100.82.26.77/32  scram-sha-256', localRejected: true, hostRejected: true });
}

test('submit: the pg_hba block is keyed "submit <node>", so it sits beside the same node\'s agent block and leaves it alone', () => submitBesideAgentScenario());

test('canary: with the submit block keyed by the host alone, the beside-the-agent scenario fails', async () => {
  const mutant = await importMutant(LIB_FILE, ["(isSubmitRole(role) ? `submit ${host}` : host)", '(host)']);
  assert.throws(() => submitBesideAgentScenario(mutant), (err) => err.code === 'ERR_ASSERTION');
});

test('submit: a dry run prints the item, the redacted SQL with limit 24, the hba diff, the RustFS user on the shared policy and the config, and changes nothing', async () => {
  const world = fakeWorld();
  const dir = path.join(makeTmpDir('submit-dry-'), 'out');
  const { code, text } = await cli(world, [...SUBMIT, ...outArgs(dir)]);
  assert.equal(code, 0, text);
  for (const kind of ['secrets', 'postgres', 'hba', 'rustfs', 'submit-files']) assert.match(text, new RegExp(`\\[${kind}\\]`));
  assert.doesNotMatch(text, /\[train\]/, 'a submitter is no train runner entry');
  assert.match(text, /1Password: item "lane-submit evo-x2"/);
  assert.match(text, /CREATE ROLE "lane_submit_evo_x2" .* PASSWORD '<redacted>' IN ROLE lane_submit CONNECTION LIMIT 24;/);
  assert.match(text, /ld_set_principal\('lane_submit_evo_x2', 'submit', NULL/);
  assert.match(text, /\+# BEGIN lane-runner-admin submit evo-x2/);
  assert.match(text, /rustfs: user lane-submit-evo-x2 with the shared submitter policy lane-train-rw/);
  assert.match(text, /mc admin policy attach pl lane-train-rw --user <access key>/);
  assert.doesNotMatch(text, /policy create/, 'the shared policy is never created');
  assert.match(text, /"laneQueueUrl": "postgres:\/\/lane_submit_evo_x2@pitelite\.tail615381\.ts\.net:5432\/lane_queue_db"/);
  assert.match(text, /nothing changed/);
  assert.equal(world.hba, HBA);
  assert.equal(world.templates.length, 0);
  assert.ok(!world.calls.some(isEditCall));
  assert.equal(world.calls.filter((c) => c.cmd === 'mc').length, 0);
  assert.equal(fs.existsSync(dir), false);
});

test('submit: apply stores password and RustFS keys, creates the role, edits pg_hba, adds the RustFS user and writes a config the broker accepts as a dispatch-only pull submitter', async () => {
  const world = fakeWorld();
  const dir = path.join(makeTmpDir('submit-out-'), 'out');
  const { code, text } = await cli(world, [...SUBMIT, ...outArgs(dir), '--apply']);
  assert.equal(code, 0, text);
  assert.deepEqual(world.templates.map((t) => [t.title, t.fields.map((f) => f.id)]), [['lane-submit evo-x2', ['password', 'rustfs_access_key', 'rustfs_secret_key']]]);
  const password = passwordOf(world);
  const accessKey = accessKeyOf(world);
  const secretKey = secretKeyOf(world);
  assert.ok(roleCallOf(world).input.includes(`PASSWORD '${password}' IN ROLE lane_submit CONNECTION LIMIT 24;`));
  for (const secret of [password, secretKey]) assert.ok(!text.includes(secret), 'no secret reaches the output');
  assert.deepEqual(mcOps(world), ['admin user add', 'admin policy attach']);
  const attach = world.calls.find((c) => c.cmd === 'mc' && c.args[2] === 'attach').args;
  assert.deepEqual(attach.slice(3), ['pl', 'lane-train-rw', '--user', accessKey]);
  assert.deepEqual(world.scripts.map((s) => s.kind), ['hba'], 'pg_hba is the only file edited: no train config');
  assert.match(world.hba, /# BEGIN lane-runner-admin submit evo-x2\n.*\nhostssl lane_queue_db {2}lane_submit_evo_x2 {2}100\.82\.26\.77\/32 {2}scram-sha-256\n/);
  assert.equal(fs.statSync(dir).mode & 0o777, 0o700);
  assert.deepEqual(fs.readdirSync(dir).sort(), [...lib.SUBMIT_FILES].sort());
  for (const name of lib.SUBMIT_FILES) assert.equal(fs.statSync(path.join(dir, name)).mode & 0o777, 0o600, name);
  assert.equal(fs.readFileSync(path.join(dir, 'password'), 'utf8'), password);
  assert.equal(fs.readFileSync(path.join(dir, 'rustfs.env'), 'utf8'), `AWS_ACCESS_KEY_ID=${accessKey}\nAWS_SECRET_ACCESS_KEY=${secretKey}\n`);
  assert.equal(fs.readFileSync(path.join(dir, 'ca.pem'), 'utf8'), 'CA-PEM\n');
  fs.copyFileSync(path.join(dir, 'submit-config.json'), path.join(dir, 'config.json'));
  const { loadGlobalConfig, pullConfigured, isDispatchOnly } = await import('../src/config.js');
  const { pullServices } = await import('../src/pull-services.js');
  const cfg = loadGlobalConfig({ home: dir });
  assert.equal(cfg.overlayWarnings, undefined);
  assert.equal(isDispatchOnly(cfg), true);
  assert.equal(pullConfigured(cfg), true, 'the fragment alone turns pull dispatch on');
  assert.deepEqual(cfg.runners, [{ name: 'evo-x2', transport: 'pull' }]);
  const services = pullServices(cfg);
  assert.equal(services.available, true, services.reason);
});

test('submit: a run that failed at pg_hba resumes: the item is reused, the role is altered with the same password, and the rest lands', async () => {
  const world = fakeWorld();
  world.fail.hba = 'validate';
  const first = await cli(world, [...SUBMIT, '--apply']);
  assert.equal(first.code, 1);
  assert.match(first.text, /completed 2 of 4 steps/);
  assert.match(first.text, /resume \(every step converges\): node ops\/runner\/lane-runner-admin\.js add-submit evo-x2 --ip 100\.82\.26\.77 --apply/);
  assert.equal(world.hba, HBA);
  assert.equal(mcOps(world).length, 0, 'no RustFS user before the hba step succeeded');
  const password = passwordOf(world);
  delete world.fail.hba;
  world.calls = [];
  const again = await cli(world, [...SUBMIT, '--apply']);
  assert.equal(again.code, 0, again.text);
  assert.match(again.text, /reused the values already in the item/);
  assert.equal(world.templates.length, 1, 'no second item');
  assert.ok(roleCallOf(world).input.includes(`ALTER ROLE "lane_submit_evo_x2" LOGIN NOSUPERUSER NOREPLICATION NOBYPASSRLS NOCREATEDB NOCREATEROLE PASSWORD '${password}' CONNECTION LIMIT 24;`));
  assert.match(world.hba, /lane_submit_evo_x2 {2}100\.82\.26\.77\/32/);
  assert.deepEqual(mcOps(world), ['admin user add', 'admin policy attach']);
});

const MARK = 'lane-runner-admin submit evo-x2';
// a registered submit login: its role, principal row and vault item exist and the role carries the mark (or `comment`)
const submitWorld = ({ comment = MARK, ...extra } = {}) => Object.assign(fakeWorld({ roleExists: true, item: submitItem(), roleComment: comment, ...extra }), { principalExists: true });
const UNMARKED = /exists without the comment "lane-runner-admin submit evo-x2": this tool did not make it/;

async function handMadeSubmitScenario(mod = lib) {
  for (const item of [null, submitItem()]) {
    const world = fakeWorld({ roleExists: true, item });
    const dry = await cli(world, SUBMIT, mod);
    assert.equal(dry.code, 1, 'a role without the mark is not this tool\'s, item or no item');
    assert.match(dry.text, new RegExp(`role lane_submit_evo_x2 ${UNMARKED.source}`));
    const applied = await cli(world, [...SUBMIT, '--apply'], mod);
    assert.equal(applied.code, 1);
    assert.equal(world.templates.length, 0, 'no item was created');
    assert.equal(roleCallOf(world), undefined, 'the existing password was never reset');
  }
}

test('submit: a role without the ownership comment is refused before its password could be reset, whether or not a vault item exists', () => handMadeSubmitScenario());

test('submit: the apply marks the role, and a marked role with no item is this tool\'s and is converged', async () => {
  const world = fakeWorld();
  assert.equal((await cli(world, [...SUBMIT, '--apply'])).code, 0);
  assert.equal(world.roleComment, MARK);
  world.item = null;
  const again = await cli(world, [...SUBMIT, '--apply']);
  assert.equal(again.code, 0, again.text);
});

async function handMadeRemoveScenario(mod = lib) {
  const hba = lib.editHba(HBA, SUBMIT_ENTRY, 'add');
  const world = fakeWorld({ roleExists: true, hba, item: { ...submitItem(), title: 'lane-submit train' } });
  const { code, text } = await cli(world, ['remove-submit', 'train', '--force', '--apply'], mod);
  assert.equal(code, 1, 'remove-submit train must refuse');
  assert.match(text, /role lane_submit_train exists without the comment "lane-runner-admin submit train": this tool did not make it, and remove-submit would take it from whoever uses it \(--force does not change that\)/);
  assert.deepEqual(world.pgOrder, [], 'the login was never disabled, checked or dropped');
  assert.equal(world.scripts.length, 0, 'pg_hba was not edited');
  assert.equal(mcOps(world).length, 0);
  assert.equal(world.archived, null);
}

test('remove-submit: a login without the ownership comment is refused even with --force and a vault item (remove-submit train)', () => handMadeRemoveScenario());

test('canary: with the ownership-comment refusal removed, add-submit resets and remove-submit --force drops a hand-made login', async () => {
  const mutant = await importMutant(LIB_FILE, ["owned: row[1] === 't'", 'owned: true']);
  await assert.rejects(handMadeSubmitScenario(mutant), (err) => err.code === 'ERR_ASSERTION');
  await assert.rejects(handMadeRemoveScenario(mutant), (err) => err.code === 'ERR_ASSERTION');
});

test('remove-submit: refuses while the login owns live tickets, --force proceeds in the order NOLOGIN, terminate, check, drop, removes the RustFS user, archives the item, and leaves the shared policy and the runners row', async () => {
  const held = [['11111111-1111-4111-8111-111111111111', 'train']];
  const refused = submitWorld({ held });
  const { code, text } = await cli(refused, ['remove-submit', 'evo-x2', '--apply']);
  assert.equal(code, 1);
  assert.match(text, /lane_submit_evo_x2 still owns 1 live ticket\(s\): 11111111-1111-4111-8111-111111111111 \(train\); re-run with --force/);
  assert.deepEqual(refused.pgOrder, []);
  const listed = refused.calls.find((c) => c.input?.includes('lane_dispatch.tickets')).input;
  assert.match(listed, /WHERE owner = 'lane_submit_evo_x2' AND state IN \('queued','claimed','running'\) ORDER/);

  const world = submitWorld({ held, hba: lib.editHba(lib.editHba(HBA, ENTRY, 'add'), SUBMIT_ENTRY, 'add') });
  const forced = await cli(world, ['remove-submit', 'evo-x2', '--force', '--apply']);
  assert.equal(forced.code, 0, forced.text);
  assert.deepEqual(world.pgOrder, ['nologin', 'terminate', 'check', 'drop']);
  const sql = world.calls.filter((c) => c.input?.includes('lane_submit_evo_x2')).map((c) => c.input).join('\n');
  assert.match(sql, /DELETE FROM lane_dispatch\.principals WHERE login_role = 'lane_submit_evo_x2';/);
  assert.match(sql, /DROP ROLE IF EXISTS "lane_submit_evo_x2";/);
  assert.doesNotMatch(sql, /lane_dispatch\.runners/, 'the runners row belongs to the node\'s agent');
  assert.equal(world.hba, lib.editHba(HBA, ENTRY, 'add'), 'only the submit block and reject entries are gone');
  const mcCalls = world.calls.filter((c) => c.cmd === 'mc').map((c) => c.args.join(' '));
  assert.deepEqual(mcCalls, ['admin policy detach pl lane-train-rw --user ACCESSKEY0123456789A', 'admin user remove pl ACCESSKEY0123456789A']);
  assert.equal(world.archived, 'lane-submit evo-x2');
  const archive = world.calls.find((c) => c.cmd === 'op-bot' && c.args[1] === 'delete').args;
  assert.deepEqual(archive.slice(-3), ['--vault', 'fakevault0000000000000000zz', '--archive']);
});

async function enqueueBeforeSessionsEndScenario(mod = lib) {
  const world = submitWorld();
  world.heldInTx = [['22222222-2222-4222-8222-222222222222', 'pr']];
  const { code, text } = await cli(world, ['remove-submit', 'evo-x2', '--apply'], mod);
  assert.equal(code, 1);
  assert.match(text, /lane_submit_evo_x2 enqueued ticket\(s\) before its sessions ended: 22222222-2222-4222-8222-222222222222 \(pr\); its recorded login was put back \(LOGIN only while its principal row exists\) and this run changed nothing else/);
  assert.equal(world.roleComment, MARK, 'the restore clears the recorded login');
  assert.deepEqual(world.pgOrder, ['nologin', 'terminate', 'check-refused', 'login'], 'the login is disabled and its sessions gone before the locked check, and restored on its refusal');
  assert.ok(world.roleExists && world.roleLogin, 'the role exists and can log in again');
  assert.equal(world.principalDeleted, false);
  assert.equal(world.archived, null);

  const halfRemoved = submitWorld();
  halfRemoved.roleLogin = false;
  halfRemoved.heldInTx = world.heldInTx;
  assert.equal((await cli(halfRemoved, ['remove-submit', 'evo-x2', '--apply'], mod)).code, 1);
  assert.deepEqual(halfRemoved.pgOrder, ['nologin', 'terminate', 'check-refused', 'unmark'], 'a login that was already disabled is not re-enabled');
  assert.equal(halfRemoved.roleLogin, false);
}

test('remove-submit: a ticket enqueued before the sessions ended is caught by the locked check after NOLOGIN and terminate, and LOGIN is restored', () => enqueueBeforeSessionsEndScenario());

test('canary: with NOLOGIN not committed first, the order scenario fails', async () => {
  const mutant = await importMutant(LIB_FILE, ["await ctx.psql(state ? recordAndDisableSql(role, node, wasLogin) : disableLoginSql(role), { label: 'disable login' });", '']);
  await assert.rejects(enqueueBeforeSessionsEndScenario(mutant), (err) => err.code === 'ERR_ASSERTION');
});

test('canary: with the LOGIN restore removed, the order scenario fails', async () => {
  const mutant = await importMutant(LIB_FILE, ["if (state) await ctx.psql(restoreLoginSql(role, node, wasLogin)", "if (false) await ctx.psql(restoreLoginSql(role, node, wasLogin)"]);
  await assert.rejects(enqueueBeforeSessionsEndScenario(mutant), (err) => err.code === 'ERR_ASSERTION');
});

async function terminateFailsScenario(mod = lib) {
  const world = submitWorld();
  world.fail.terminate = true;
  const failed = await cli(world, ['remove-submit', 'evo-x2', '--apply'], mod);
  assert.equal(failed.code, 1);
  assert.deepEqual(world.pgOrder, ['nologin', 'terminate-failed', 'login'], 'a failed terminate restores the login it disabled');
  assert.ok(world.roleLogin, 'the login works again');
  assert.equal(world.roleComment, MARK);

  const stranded = submitWorld();
  stranded.fail.terminate = true;
  stranded.fail.restore = true;
  const both = await cli(stranded, ['remove-submit', 'evo-x2', '--apply'], mod);
  assert.equal(both.code, 1);
  assert.match(both.text, /restoring the login also failed .* re-run remove-submit, which restores it from the role's comment/);
  assert.equal(stranded.roleLogin, false);
  assert.equal(stranded.roleComment, `${MARK}; login-before-remove=t`, 'the login it had is recorded on the role');
  delete stranded.fail.terminate;
  delete stranded.fail.restore;
  stranded.heldInTx = [['33333333-3333-4333-8333-333333333333', 'pr']];
  stranded.pgOrder = [];
  assert.equal((await cli(stranded, ['remove-submit', 'evo-x2', '--apply'], mod)).code, 1);
  assert.deepEqual(stranded.pgOrder, ['nologin', 'terminate', 'check-refused', 'login'], 'the resumed run restores the recorded login, though the role reads NOLOGIN now');
  assert.ok(stranded.roleLogin);
  assert.equal(stranded.roleComment, MARK);
}

test('remove-submit: a failed terminate restores LOGIN, and a run whose restore also failed is restored by the next run from the recorded state', () => terminateFailsScenario());

test('canary: with the recorded login ignored, the resumed run leaves the login disabled', async () => {
  const mutant = await importMutant(LIB_FILE, ["const wasLogin = Boolean(state) && (state.canLogin || state.recorded === 't');", 'const wasLogin = Boolean(state) && state.canLogin;']);
  await assert.rejects(terminateFailsScenario(mutant), (err) => err.code === 'ERR_ASSERTION');
});

test('canary: with NOLOGIN and terminate outside the try, a failed terminate leaves the login disabled', async () => {
  const mutant = await importMutant(LIB_FILE, [
    "        try {\n          await ctx.psql(state ? recordAndDisableSql(role, node, wasLogin) : disableLoginSql(role), { label: 'disable login' });\n          await ctx.psql(terminateSessionsSql(role), { label: 'terminate sessions' });\n",
    "        await ctx.psql(state ? recordAndDisableSql(role, node, wasLogin) : disableLoginSql(role), { label: 'disable login' });\n        await ctx.psql(terminateSessionsSql(role), { label: 'terminate sessions' });\n        try {\n",
  ]);
  await assert.rejects(terminateFailsScenario(mutant), (err) => err.code === 'ERR_ASSERTION');
});

async function strandedRefusedScenario(mod = lib) {
  const world = submitWorld({ comment: `${MARK}; login-before-remove=t`, held: [['44444444-4444-4444-8444-444444444444', 'pr']] });
  world.roleLogin = false;
  const { code, text } = await cli(world, ['remove-submit', 'evo-x2', '--apply'], mod);
  assert.equal(code, 1);
  assert.match(text, /still owns 1 live ticket\(s\): 44444444-4444-4444-8444-444444444444 \(pr\); its recorded login was put back/);
  assert.deepEqual(world.pgOrder, ['login'], 'the visible ticket stops the run, which first puts back the login it recorded');
  assert.ok(world.roleLogin, 'a stranded login is usable again');
  assert.equal(world.roleComment, MARK, 'the record is cleared');
}

test('remove-submit: a stranded run (login recorded, NOLOGIN) refused by a visible ticket puts the recorded login back before refusing', () => strandedRefusedScenario());

test('canary: with the step-2 restore removed, the stranded refused run leaves the login disabled', async () => {
  const mutant = await importMutant(LIB_FILE, ["if (back) await ctx.psql(restoreLoginSql(role, node, state.recorded === 't'), { label: 'restore login' });", '']);
  await assert.rejects(strandedRefusedScenario(mutant), (err) => err.code === 'ERR_ASSERTION');
});

test('remove-submit: a role whose principal a committed removal already deleted is not re-enabled by a later restore', async () => {
  const world = submitWorld();
  world.fail.drop = true;
  assert.equal((await cli(world, ['remove-submit', 'evo-x2', '--apply'])).code, 1);
  assert.deepEqual(world.pgOrder, ['nologin', 'terminate', 'check', 'drop-failed']);
  assert.equal(world.principalExists, false);
  assert.equal(world.roleComment, `${MARK}; login-before-remove=t`);
  delete world.fail.drop;
  world.fail.terminate = true;
  world.pgOrder = [];
  assert.equal((await cli(world, ['remove-submit', 'evo-x2', '--apply'])).code, 1);
  assert.deepEqual(world.pgOrder, ['nologin', 'terminate-failed', 'login-skipped'], 'the restore asks for LOGIN, and the SQL condition withholds it with no principal');
  assert.equal(world.roleLogin, false, 'a role with no principal stays NOLOGIN');
  assert.equal(world.roleComment, MARK);
});

test('remove-submit: a login re-enabled by hand after a recorded f counts as able to log in, so a failure puts LOGIN back', async () => {
  const world = submitWorld({ comment: `${MARK}; login-before-remove=f` });
  world.fail.terminate = true;
  assert.equal((await cli(world, ['remove-submit', 'evo-x2', '--apply'])).code, 1);
  assert.deepEqual(world.pgOrder, ['nologin', 'terminate-failed', 'login']);
  assert.ok(world.roleLogin);
});

async function ownershipChangedScenario(mod = lib) {
  const world = submitWorld();
  world.afterHeldList = () => { world.roleComment = 'someone else took this role'; };
  const { code, text } = await cli(world, ['remove-submit', 'evo-x2', '--apply'], mod);
  assert.equal(code, 1);
  assert.match(text, /role lane_submit_evo_x2 exists without the comment "lane-runner-admin submit evo-x2"/);
  assert.deepEqual(world.pgOrder, [], 'nothing was disabled');
  assert.equal(world.roleComment, 'someone else took this role', 'a foreign comment is never overwritten');
}

test('remove-submit: ownership is checked again right before the role is touched, so a foreign comment is never overwritten', () => ownershipChangedScenario());

test('canary: with the step-3 ownership re-check removed, a foreign comment is overwritten', async () => {
  const mutant = await importMutant(LIB_FILE, ['if (state && !state.owned) throw unmarkedError(role, node, REMOVE_VERB);', '']);
  await assert.rejects(ownershipChangedScenario(mutant), (err) => err.code === 'ERR_ASSERTION');
});

test('the ownership guard sees the whole comment: the mark followed by a separator or a newline is foreign', async () => {
  for (const comment of [`${MARK}|x`, `${MARK}\nx`, `${MARK}; login-before-remove=t|x`]) {
    const add = fakeWorld({ roleExists: true, roleComment: comment });
    assert.equal((await cli(add, SUBMIT)).code, 1, JSON.stringify(comment));
    const remove = submitWorld({ comment });
    const { code, text } = await cli(remove, ['remove-submit', 'evo-x2', '--force', '--apply']);
    assert.equal(code, 1, JSON.stringify(comment));
    assert.match(text, /exists without the comment/);
    assert.deepEqual(remove.pgOrder, []);
  }
});

test('submit arguments: --ip is required, --out needs an absolute --broker-home, and runner-only flags are refused with exit 2 before anything runs', async () => {
  const world = fakeWorld();
  for (const argv of [['add-submit', 'evo-x2'], [...SUBMIT, '--tags', 'pg'], [...SUBMIT, '--max-claims', '2'], [...SUBMIT, '--platform', 'linux'], [...SUBMIT, '--force'], [...SUBMIT, '--out', '/tmp/x'], [...SUBMIT, '--broker-home', '/home/x'], [...SUBMIT, '--out', '/tmp/x', '--broker-home', 'rel/dir'], [...SUBMIT, '--out', '/tmp/x', '--broker-home', '/a b'], ['remove-submit', 'evo-x2', '--ip', '100.82.26.77'], ['remove-submit', 'evo-x2', '--out', '/tmp/x'], ['add', 'evo-x2', '--ip', '100.82.26.77', '--broker-home', '/x'], ['add-submit', 'Evo', '--ip', '100.82.26.77']]) {
    const { code, errs } = await cli(world, argv);
    assert.equal(code, 2, argv.join(' '));
    assert.ok(errs.length > 0);
  }
  assert.equal(world.calls.length, 0);
});

async function submitPgScenario(t, mod = lib, port = 55436) {
  const root = makeTmpDir('lrapgsubmit-');
  const data = path.join(root, 'data');
  const sock = path.join(root, 's');
  fs.mkdirSync(sock);
  const must = (cmd, args) => { const r = spawnSync(PG(cmd), args, { env: PG_ENV, encoding: 'utf8' }); assert.equal(r.status, 0, `${cmd}: ${r.stderr}`); return r; };
  must('initdb', ['-D', data, '-U', 'me', '--auth=trust']);
  must('pg_ctl', ['-D', data, '-w', '-l', path.join(root, 'log'), '-o', `-c listen_addresses='' -c unix_socket_directories=${sock} -c port=${port}`, 'start']);
  t.after(() => { spawnSync(PG('pg_ctl'), ['-D', data, '-m', 'immediate', 'stop'], { env: PG_ENV }); fs.rmSync(root, { recursive: true, force: true }); });
  const run = (input) => spawnSync(PG('psql'), ['-X', '-At', '-h', sock, '-p', String(port), '-U', 'me', '-d', 'postgres', '-v', 'ON_ERROR_STOP=1', '-F', '|', '-f', '-'], { input, env: PG_ENV, encoding: 'utf8' });
  const sql = (input) => { const r = run(input); assert.equal(r.status, 0, r.stderr); return r.stdout.trim(); };
  const failing = (input) => assert.notEqual(run(input).status, 0, 'the spliced statement fails');
  const splice = (text, before) => { const lines = text.split('\n'); const at = lines.findIndex((line) => line.startsWith(before)); assert.ok(at > 0, before); lines.splice(at, 0, 'SELECT 1/0;'); return lines.join('\n'); };
  const role = 'lane_submit_evo_x2';
  const state = () => sql(mod.roleStateSql(role, 'evo-x2'));
  const comment = () => sql(`SELECT shobj_description(oid, 'pg_authid') FROM pg_roles WHERE rolname = '${role}'`);
  sql("CREATE ROLE lane_submit NOLOGIN; CREATE SCHEMA lane_dispatch; CREATE TABLE lane_dispatch.principals (login_role text, kind text); CREATE FUNCTION lane_dispatch.ld_set_principal(text, text, text, text[], text[], int) RETURNS void LANGUAGE sql AS $$ INSERT INTO lane_dispatch.principals VALUES ($1, $2) $$;");
  assert.equal(state(), '', 'an absent role answers no row');
  sql(mod.submitRoleSql({ role, node: 'evo-x2', password: 'p', roleExists: false }));
  assert.equal(state(), 't|t|', 'the new role can log in and carries the bare mark');
  assert.equal(sql(`SELECT rolconnlimit FROM pg_roles WHERE rolname = '${role}'`), '24');
  assert.equal(sql(`SELECT kind FROM lane_dispatch.principals WHERE login_role = '${role}'`), 'submit');

  failing(splice(mod.recordAndDisableSql(role, 'evo-x2', true), 'DO $lra$'));
  assert.equal(state(), 't|t|', 'a failure between the comment and NOLOGIN leaves both as they were');
  assert.equal(comment(), MARK);
  sql(mod.recordAndDisableSql(role, 'evo-x2', true) + mod.terminateSessionsSql(role));
  assert.equal(state(), 'f|t|t');
  failing(splice(mod.restoreLoginSql(role, 'evo-x2', true), 'COMMENT ON ROLE'));
  assert.equal(state(), 'f|t|t', 'a failure between LOGIN and the comment leaves both as they were');
  sql(mod.restoreLoginSql(role, 'evo-x2', true));
  assert.equal(state(), 't|t|');

  sql(mod.recordAndDisableSql(role, 'evo-x2', true));
  sql(`DELETE FROM lane_dispatch.principals WHERE login_role = '${role}'`);
  sql(mod.restoreLoginSql(role, 'evo-x2', true));
  assert.equal(state(), 'f|t|', 'with its principal gone the restore clears the record and keeps NOLOGIN');

  for (const [foreign, label] of [[`${MARK}|x`, 'a separator'], [`${MARK}\nx`, 'a newline'], [`${MARK}; login-before-remove=t\n`, 'a trailing newline'], ['someone else', 'another comment']]) {
    sql(`COMMENT ON ROLE ${role} IS E'${foreign.replaceAll('\n', '\\n')}'`);
    assert.equal(state(), 'f|f|', `a comment with ${label} is not the mark`);
  }
  sql('CREATE ROLE lane_submit_train LOGIN');
  assert.equal(sql(mod.roleStateSql('lane_submit_train', 'train')), 't|f|', 'a hand-made role is not owned');
}

test('real postgres: the submit SQL marks the role, ownership is decided on the whole comment, record and restore are atomic, and a restore with no principal keeps NOLOGIN', { skip: pgSkip }, (t) => submitPgScenario(t));

test('canary: with BEGIN removed from the record-and-disable SQL, the atomicity check fails', { skip: pgSkip }, async (t) => {
  const mutant = await importMutant(LIB_FILE, ["export const recordAndDisableSql = (role, node, wasLogin) => ['BEGIN;', ", "export const recordAndDisableSql = (role, node, wasLogin) => ["]);
  await assert.rejects(submitPgScenario(t, mutant, 55437), (err) => err.code === 'ERR_ASSERTION');
});

test('canary: with the principal condition removed from the restore, the no-principal check fails', { skip: pgSkip }, async (t) => {
  const mutant = await importMutant(LIB_FILE, ['IF EXISTS (SELECT 1 FROM lane_dispatch.principals WHERE login_role = ${sqlLit(role)}) THEN ALTER ROLE ${sqlIdent(role)} LOGIN;', 'IF true THEN ALTER ROLE ${sqlIdent(role)} LOGIN;']);
  await assert.rejects(submitPgScenario(t, mutant, 55438), (err) => err.code === 'ERR_ASSERTION');
});

test('add refuses a bare repo name, which can never match a ticket repoName under repo_mode=enforce', () => {
  const add = (repos) => lib.parseCli(['add', 'x', '--ip', '100.80.0.1', '--repos', repos]);
  assert.deepEqual(add('andrewpopov/agent_fleet,popovlabs/cairn').repos, ['andrewpopov/agent_fleet', 'popovlabs/cairn']);
  assert.deepEqual(add('*').repos, ['*']);
  assert.deepEqual(add('adhoc,andrewpopov/rouge').repos, ['adhoc', 'andrewpopov/rouge']);
  assert.throws(() => add('andrewpopov/agent_brain,agent_fleet'), /repo "agent_fleet" must be a lowercase owner\/repo/);
  assert.throws(() => add('Andrewpopov/Rouge'), /must be a lowercase owner\/repo/);
  assert.deepEqual(lib.unmatchableRepos(['*', 'adhoc', 'a/b', 'my.org/re_po-2', 'bosun', 'a/', '/b', 'a/b/c']), ['bosun', 'a/', '/b', 'a/b/c']);
});

test('status flags an enforcing principal whose allowed repos hold a bare name, and exits 1; open mode ignores the list', async () => {
  const row = (repos, mode = 'enforce') => ['lane_agent_evo_x2', 'evo-x2', 'agent', '{host:evo-x2}', repos, '1', mode, 'linux'];
  const bare = await cli(fakeWorld({ item: heldItem, statusRow: row('{andrewpopov/agent_brain,bosun}') }), ['status', 'evo-x2']);
  assert.match(bare.text, /principal row +host=evo-x2 .*repos=\{andrewpopov\/agent_brain,bosun\}/);
  assert.match(bare.text, /allowed_repos +PROBLEM: bosun can never match/);
  assert.equal(bare.code, 1);
  const qualified = await cli(fakeWorld({ item: heldItem, statusRow: row('{andrewpopov/agent_brain,*}') }), ['status', 'evo-x2']);
  assert.doesNotMatch(qualified.text, /allowed_repos/);
  assert.equal(qualified.code, 0);
  const open = await cli(fakeWorld({ item: heldItem, statusRow: row('{bosun}', 'open') }), ['status', 'evo-x2']);
  assert.match(open.text, /repo_mode=open/);
  assert.doesNotMatch(open.text, /allowed_repos/);
  assert.equal(open.code, 0);
});
