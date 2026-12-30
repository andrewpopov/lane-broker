import fs from 'node:fs';
import path from 'node:path';
import { proofMs, realSrc } from './mutant-module.js';
import { SLEEP, happens } from '../agent-run-harness.js';
import { paths, readJsonSafe } from '../../src/state.js';

/** The ceiling for a wait on a precondition (the lane is running, a ticket is claimed): event-driven, so a generous figure costs nothing when it passes and keeps a slow runner from failing a test before its subject starts. */
export const PRECONDITION_MS = 60_000;

/** Budget for the outcome a scenario is about: generous for the real tree, short for a canary, whose guard is broken and which is expected to fail. */
export const wait = (load) => (load === realSrc ? PRECONDITION_MS : 3_500);

/**
 * The agent's clock: real time plus whatever a test has skipped. A wall-clock limit is armed by advancing it once the lane is
 * observed running, so the limit's size never races the time a slow runner takes to start the command.
 */
export function skewClock() {
  let skew = 0;
  return { now: () => Date.now() + skew, advance: (ms) => { skew += ms; } };
}

/** The first lease in the broker state dir `state`, or null. */
export const leaseIn = (state) => {
  const dir = paths(state).leases;
  const name = fs.existsSync(dir) ? fs.readdirSync(dir).find((n) => n.endsWith('.json')) : undefined;
  return name ? readJsonSafe(path.join(dir, name)) : null;
};

export const leaseOf = (rw) => leaseIn(rw.ctx.state);

export const groupAlive = (pgid) => { try { process.kill(-pgid, 0); return true; } catch { return false; } };

/**
 * A ticket claimed and its lane running, with a child lease in the configured state dir. The start keeps its full limit wherever the lane
 * took its lease (`leaseDirs`: the configured state dir, and any other a scenario expects a broken guard to use); only the lease's place is
 * the named stop `the lane is running` (PKG-777), so a slow start is never taken for a lane in the wrong dir.
 */
export async function runningLane(w, rw, load, { code = SLEEP, leaseDirs = [rw.ctx.state], ...agentOptions } = {}) {
  const ticket = await rw.submit({ code });
  const agent = await rw.agent({ load, ...agentOptions });
  const row = await rw.claimed(ticket);
  const execId = rw.execId(row);
  const running = () => agent.core.table.get(execId)?.subphase === 'RUNNING';
  await happens('the lane started and took a child lease', () => running() && leaseDirs.some((dir) => leaseIn(dir)?.childPgid), PRECONDITION_MS);
  await happens('the lane is running', () => running() && leaseOf(rw)?.childPgid, proofMs(load, PRECONDITION_MS, 'the lane is running'));
  return { ticket, agent, row, execId, lease: leaseOf(rw) };
}
