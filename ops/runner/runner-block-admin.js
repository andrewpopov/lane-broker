import os from 'node:os';
import { DB_HOST, DB_NAME, spawnExec, sqlLit } from './runner-admin-lib.js';

export { validateHost } from './runner-admin-lib.js';

export const QUEUE_PSQL = `sudo -n -u postgres psql -d ${DB_NAME} -X -tAq -v ON_ERROR_STOP=1`;

export const operator = () => `${os.userInfo().username}@${os.hostname()}`;

async function queueRow(exec, call) {
  const { code, stdout, stderr } = await exec('ssh', [DB_HOST, QUEUE_PSQL], { input: `SELECT lane_dispatch.${call};\n` });
  if (code !== 0) throw new Error(`psql on ${DB_HOST} failed (exit ${code}): ${(stderr || stdout).trim()}`);
  try {
    return JSON.parse(stdout);
  } catch {
    throw new Error(`the queue returned no row (${JSON.stringify(stdout.trim())})`);
  }
}

const unconfirmed = (host, row) => new Error(`the queue did not confirm the change for ${host}; it returned ${JSON.stringify(row)}`);

export async function blockRunner({ host, reason, by, forMs }, { exec = spawnExec } = {}) {
  const span = forMs === null ? 'NULL' : `${sqlLit(`${forMs / 1000} seconds`)}::interval`;
  const row = await queueRow(exec, `ld_set_drain(${sqlLit(host)}, ${span}, ${sqlLit(reason)}, ${sqlLit(by)})`);
  const lasts = typeof row?.drain_until === 'string' && (row.drain_until === 'infinity') === (forMs === null);
  if (row?.host !== host || row.reason !== reason || row.by !== by || !lasts) throw unconfirmed(host, row);
  return row;
}

export async function allowRunner(host, { exec = spawnExec } = {}) {
  const row = await queueRow(exec, `ld_clear_drain(${sqlLit(host)})`);
  if (row?.host !== host || row.drain_until !== null) throw unconfirmed(host, row);
  return row;
}
