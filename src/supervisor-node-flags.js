import { childExitSafeFlags } from './node-exit-safe.js';

// PKG-668: one supervisor lives for a lane's whole queue wait, and V8's default young generation (up to 16 MB per semi-space) is
// most of what an idle one holds. 1 MB is enough for a queue poll.
const MEMORY_FLAG = '--max-semi-space-size';

const choosesSemiSpace = (nodeOptions) => nodeOptions.split(/\s+/).some((arg) => arg.split('=')[0].replaceAll('_', '-') === MEMORY_FLAG);

/** The node flags every supervisor starts with; an operator's own semi-space choice in NODE_OPTIONS wins. */
export const supervisorNodeFlags = (nodeOptions = process.env.NODE_OPTIONS ?? '') => [
  ...childExitSafeFlags(),
  ...(choosesSemiSpace(nodeOptions) ? [] : [`${MEMORY_FLAG}=1`]),
];
