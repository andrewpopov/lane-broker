import { parseArgs } from 'node:util';
import { loadGlobalConfigOrError } from './config.js';
import { isPriorityTier, PRIORITY_TIERS, pullQueuePriority } from './priority.js';
import { canonicalTicketId, isUuid } from './state.js';

const REASON_MAX = 200;

// loaded on demand, as in runner-block.js: a tree of bin and src alone must still load bin/lane.js
const adminModule = () => import('../ops/runner/runner-block-admin.js');

function parseMoveArgs(args) {
  const { values, positionals } = parseArgs({ args, options: { reason: { type: 'string' } }, allowPositionals: true });
  if (positionals.length !== 2) throw new Error(`usage: lane priority <id> ${PRIORITY_TIERS.join('|')} --reason "<why>"`);
  const [rawId, tier] = positionals;
  if (!isUuid(rawId)) throw new Error(`"${rawId}" is not a pull queue ticket id (a UUID)`);
  if (!isPriorityTier(tier)) throw new Error(`invalid tier "${tier}": expected ${PRIORITY_TIERS.join('|')}`);
  const reason = values.reason ?? '';
  if (!/\S/.test(reason) || [...reason].length > REASON_MAX || /\p{Cc}/u.test(reason)) throw new Error(`--reason "<why>" is one line of 1 to ${REASON_MAX} characters`);
  return { id: canonicalTicketId(rawId), priority: pullQueuePriority(tier), reason };
}

/** `lane priority <id> <tier> --reason "<why>"`: moves a waiting test in the pull queue; success is printed only for the row the queue returned. */
export async function moveTicketCommand(args, { exec, config } = {}) {
  let parsed;
  try {
    parsed = parseMoveArgs(args);
  } catch (err) {
    process.stderr.write(`lane priority: ${err.message}\n`);
    return { exitCode: 2 };
  }
  try {
    const { moveTicket, operator } = await adminModule();
    const loaded = config === undefined ? loadGlobalConfigOrError() : { config };
    if (loaded.error) throw new Error(`global config unreadable: ${loaded.error}`);
    const row = await moveTicket({ ...parsed, by: operator() }, { exec, queueUrl: loaded.config.laneQueueUrl });
    const change = row.moved ? `queue priority ${row.from} -> ${row.to} by ${row.by} (${row.reason})` : `already queue priority ${row.to}; nothing changed`;
    process.stdout.write(`lane priority: ${row.id} (${row.repo} ${row.lane}) ${change}\n`);
    return { exitCode: 0 };
  } catch (err) {
    process.stderr.write(`lane priority: ${err.message}\n`);
    return { exitCode: 1 };
  }
}
