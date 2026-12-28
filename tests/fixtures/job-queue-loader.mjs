// Preloaded with `node --import` (PKG-717 tests): in this process `src/pull-services.js` becomes a stand-in whose queue answers
// `ticketByKey` from the JSON object of rows (dispatch key -> row) in JOB_QUEUE_ROWS_FILE. Every other queue or store method throws.
// The rest of the real module is re-exported unchanged. No test hook goes into `src/`.
import { register } from 'node:module';
import { isMainThread } from 'node:worker_threads';

const TARGET = '/src/pull-services.js';

const standIn = (url) => `
export * from ${JSON.stringify(`${url}?real`)};
import fs from 'node:fs';
const queue = new Proxy({}, {
  get: (_, name) => {
    if (name === 'then') return undefined;
    if (name === 'ticketByKey') return async (key) => JSON.parse(fs.readFileSync(process.env.JOB_QUEUE_ROWS_FILE, 'utf8'))[key] ?? null;
    return async () => { throw new Error('stand-in queue: ' + String(name) + ' must not be called'); };
  },
});
export function pullServices() {
  return { available: true, queue, s3: queue };
}
`;

export async function load(url, context, nextLoad) {
  if (url.startsWith('file:') && url.endsWith(TARGET)) return { format: 'module', shortCircuit: true, source: standIn(url) };
  return nextLoad(url, context);
}

if (isMainThread) register(import.meta.url);
