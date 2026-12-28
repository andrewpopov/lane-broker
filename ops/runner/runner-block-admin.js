import os from 'node:os';
import { parse as parsePgConnectionString } from 'pg-connection-string';
import { DB_HOST, DB_NAME, TAILNET_DB, spawnExec, sqlLit } from './runner-admin-lib.js';

export const QUEUE_PSQL = `sudo -n -u postgres psql -d ${DB_NAME} -X -tAq -v ON_ERROR_STOP=1`;

export const operator = () => `${os.userInfo().username}@${os.hostname()}`;

/** The write path is fixed, while dispatch and `lane runner status` follow the config: a block written to any other queue would block nothing. */
function assertSameQueue(queueUrl) {
  const target = `${DB_NAME} on ${DB_HOST}`;
  if (queueUrl === undefined) throw new Error(`refusing to write ${target}: no laneQueueUrl is configured`);
  const { host, port, database } = parsePgConnectionString(queueUrl);
  if (database !== DB_NAME || ![DB_HOST, TAILNET_DB].includes(host?.toLowerCase()) || ![undefined, null, '', '5432'].includes(port)) {
    throw new Error(`refusing to write ${target}: the configured laneQueueUrl is ${database} on ${host}${port ? ` port ${port}` : ''}`);
  }
}

async function queueRow({ exec = spawnExec, queueUrl }, call) {
  assertSameQueue(queueUrl);
  const { code, stdout, stderr } = await exec('ssh', [DB_HOST, QUEUE_PSQL], { input: `SELECT lane_dispatch.${call};\n` });
  if (code !== 0) throw new Error(`psql on ${DB_HOST} failed (exit ${code}): ${(stderr || stdout).trim()}`);
  try {
    return JSON.parse(stdout);
  } catch {
    throw new Error(`the queue returned no row (${JSON.stringify(stdout.trim())})`);
  }
}

const unconfirmed = (host, row) => new Error(`the queue did not confirm the change for ${host}; it returned ${JSON.stringify(row)}`);

export async function blockRunner({ host, reason, by, forMs }, deps = {}) {
  const span = forMs === null ? 'NULL' : `${sqlLit(`${forMs / 1000} seconds`)}::interval`;
  const row = await queueRow(deps, `ld_set_drain(${sqlLit(host)}, ${span}, ${sqlLit(reason)}, ${sqlLit(by)})`);
  const lasts = typeof row?.drain_until === 'string' && (row.drain_until === 'infinity') === (forMs === null);
  if (row?.host !== host || row.reason !== reason || row.by !== by || !lasts) throw unconfirmed(host, row);
  return row;
}

export async function allowRunner(host, deps = {}) {
  const row = await queueRow(deps, `ld_clear_drain(${sqlLit(host)})`);
  if (row?.host !== host || row.drain_until !== null) throw unconfirmed(host, row);
  return row;
}

export async function moveTicket({ id, priority, reason, by }, deps = {}) {
  const row = await queueRow(deps, `ld_move_ticket(${sqlLit(id)}, ${priority}, ${sqlLit(reason)}, ${sqlLit(by)})`);
  if (row?.id === id && typeof row.refused === 'string') throw new Error(row.refused);
  const changed = typeof row?.moved === 'boolean' && Number.isInteger(row.from) && row.moved === (row.from !== row.to);
  if (row?.id !== id || row.to !== priority || row.reason !== reason || row.by !== by || !changed) {
    throw new Error(`the queue did not confirm the move of ${id}; it returned ${JSON.stringify(row)}`);
  }
  return row;
}
