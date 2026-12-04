// @requires pg
import assert from 'node:assert/strict';
import fs from 'node:fs';
import pg from 'pg';
import { waitFor, scenarioSuite } from './agent-run-harness.js';
import { agentPaths } from '../src/agent/store.js';

/** The agent has finished its first claim round (its status file is written after it) and, unless `listening: false`, holds its LISTEN: a ticket submitted now arrives while the loop waits, not into a round still in flight on a slow host. */
const idle = (rw, agent, { listening = true } = {}) => waitFor(() => fs.existsSync(agentPaths(rw.root).status) && (!listening || agent.core.ld.listening), { timeoutMs: 60_000, intervalMs: 20 });

// Both bounds only have to tell the wake-up from "never": far below the minute the NOTIFY test's poll fallback is away, far above any slow host's claim.
const NOTIFY_BOUND_MS = 15_000;
const POLL_BOUND_MS = 15_000;

const claimedWithin = (agent, ms) => waitFor(() => agent.core.table.all().length === 1, { timeoutMs: ms, intervalMs: 20 }).then(() => true, () => false);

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
    assert.equal(await claimedWithin(agent, NOTIFY_BOUND_MS), true, 'claimed by the NOTIFY');
  },

  'with LISTEN disabled the poll fallback claims on the next poll': async (w, rw, load) => {
    const agent = await rw.agent({ load, config: { pollMs: 400 }, coreOptions: { connect: noListen } });
    await idle(rw, agent, { listening: false });
    await rw.submit();
    assert.equal(await claimedWithin(agent, POLL_BOUND_MS), true, 'claimed by the poll');
  },
};

const RUN = 'agent/run.js';
const canaries = [
  ['a NOTIFY wakes the claim loop: the ticket is claimed long before the poll fallback, a minute away', RUN, ['driver?.poke(event.channel); waker.poke();', '']],
  ['with LISTEN disabled the poll fallback claims on the next poll', RUN, ['await waker.wait(Math.max(0, Math.min(pollAt, lastSignOfLife() + config.pollMs) - now()));', 'await waker.wait(1e9);']],
];

scenarioSuite('agent claim wakeups on a disposable Postgres', { scenarios, canaries });
