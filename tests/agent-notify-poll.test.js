// @requires pg
import assert from 'node:assert/strict';
import fs from 'node:fs';
import pg from 'pg';
import { waitFor, scenarioSuite } from './agent-run-harness.js';
import { scaledMs } from './helpers.js';
import { proofMs, realSrc } from './helpers/mutant-module.js';
import { agentPaths } from '../src/agent/store.js';

/** The agent has finished its first claim round (its status file is written after it) and, unless `listening: false`, holds its LISTEN: a ticket submitted now arrives while the loop waits, not into a round still in flight on a slow host. */
const idle = (rw, agent, { listening = true } = {}) => waitFor(() => fs.existsSync(agentPaths(rw.root).status) && (!listening || agent.core.ld.listening), { timeoutMs: 60_000, intervalMs: 20 });

const POLL_BOUND_MS = 15_000;
const FALLBACK_MARGIN_MS = 20_000;

const claimedWithin = (agent, ms) => waitFor(() => agent.core.table.all().length === 1, { timeoutMs: ms, intervalMs: 20 }).then(() => true, () => false);

/**
 * Unscaled on purpose: the claim must land strictly before the poll fallback's next round (due `pollMs` after the agent's last claim round began, less a margin for a slow round), so only a NOTIFY can have made it.
 * A canary, whose NOTIFY wake is removed, gives up after a scaled 5 s if that comes first.
 */
async function claimedBeforeFallback(agent, pollMs, load) {
  const lastRoundAt = Math.max(...agent.timesOf('ld_claim'));
  const boundary = lastRoundAt + pollMs - FALLBACK_MARGIN_MS;
  const deadline = load === realSrc ? boundary : Math.min(boundary, Date.now() + scaledMs(5_000));
  while (Date.now() < deadline) {
    if (agent.core.table.all().length === 1) return true;
    await new Promise((resolve) => setTimeout(resolve, 20));
  }
  return false;
}

const noListen = async (config) => {
  const client = new pg.Client(config);
  client.on('error', () => {});
  await client.connect();
  const query = client.query.bind(client);
  client.query = (sql, ...rest) => (String(sql).startsWith('LISTEN') ? Promise.resolve({ rows: [] }) : query(sql, ...rest));
  return client;
};

const scenarios = {
  'a NOTIFY wakes the claim loop: the ticket is claimed long before the poll fallback, a minute away': async (w, rw, load) => {
    const agent = await rw.agent({ load, config: { pollMs: 60_000 } });
    await idle(rw, agent);
    await rw.submit();
    assert.equal(await claimedBeforeFallback(agent, 60_000, load), true, 'claimed by the NOTIFY, before the poll fallback could have');
  },

  'with LISTEN disabled the poll fallback claims on the next poll': async (w, rw, load) => {
    const agent = await rw.agent({ load, config: { pollMs: 400 }, coreOptions: { connect: noListen } });
    await idle(rw, agent, { listening: false });
    await rw.submit();
    assert.equal(await claimedWithin(agent, proofMs(load, POLL_BOUND_MS)), true, 'claimed by the poll');
  },
};

const RUN = 'agent/run.js';
const canaries = [
  ['a NOTIFY wakes the claim loop: the ticket is claimed long before the poll fallback, a minute away', RUN, ['driver?.poke(event.channel); waker.poke();', '']],
  ['with LISTEN disabled the poll fallback claims on the next poll', RUN, ['await waker.wait(Math.max(0, Math.min(pollAt, lastSignOfLife() + config.pollMs) - now()));', 'await waker.wait(1e9);']],
];

scenarioSuite('agent claim wakeups on a disposable Postgres', { scenarios, canaries });
