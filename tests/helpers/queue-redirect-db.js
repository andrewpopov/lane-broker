import fs from 'node:fs';
import * as real from '../../src/lane-db.js?real';

export * from '../../src/lane-db.js?real';

/**
 * The real `connect` aimed at the harness database (`LANE_TEST_QUEUE_CONN`, a pg config as JSON). A connection counts in
 * `LANE_TEST_QUEUE_CALLS` and any statement naming a function in `LANE_TEST_QUEUE_FAIL` (comma separated) fails, so a test sees
 * what the queue was asked and can make one call unreachable. Each injected failure is appended, by function name, to `LANE_TEST_QUEUE_FAILED`.
 * `LANE_TEST_QUEUE_FAIL_IN` limits the failure to the process whose script ends with it.
 * With `LANE_TEST_QUEUE_FAIL_GATE` set, a call fails only once that file exists.
 * PKG-797: while the file `LANE_TEST_QUEUE_HOLD` names exists, a supervisor's `ld_get` waits before it is sent; each held read appends to `<file>.entered`.
 */
export async function connect(config) {
  if (process.env.LANE_TEST_QUEUE_CALLS) fs.appendFileSync(process.env.LANE_TEST_QUEUE_CALLS, `connect ${Date.now()}\n`);
  const client = await real.connect({ ...JSON.parse(process.env.LANE_TEST_QUEUE_CONN), connectionTimeoutMillis: config.connectionTimeoutMillis, query_timeout: config.query_timeout });
  const failing = (process.env.LANE_TEST_QUEUE_FAIL ?? '').split(',').filter(Boolean);
  if (!(process.argv[1] ?? '').endsWith(process.env.LANE_TEST_QUEUE_FAIL_IN ?? '')) failing.length = 0;
  const query = client.query.bind(client);
  client.query = (sql, ...rest) => {
    const text = typeof sql === 'string' ? sql : sql?.text;
    const hold = process.env.LANE_TEST_QUEUE_HOLD;
    if (hold && typeof text === 'string' && text.includes('ld_get') && (process.argv[1] ?? '').includes('supervisor.js') && fs.existsSync(hold)) {
      fs.appendFileSync(`${hold}.entered`, `${Date.now()}\n`);
      return (async () => {
        while (fs.existsSync(hold)) await new Promise((resolve) => setTimeout(resolve, 20));
        return query(sql, ...rest);
      })();
    }
    const stalled = typeof text === 'string' && process.env.LANE_TEST_QUEUE_STALL && text.includes(process.env.LANE_TEST_QUEUE_STALL);
    if (stalled && process.env.LANE_TEST_QUEUE_FAILED) fs.appendFileSync(process.env.LANE_TEST_QUEUE_FAILED, `stalled ${sql?.query_timeout ?? 'unlimited'}\n`);
    if (stalled) return query(typeof sql === 'string' ? 'SELECT pg_sleep(60)' : { text: 'SELECT pg_sleep(60)', query_timeout: sql.query_timeout });
    const injected = typeof text === 'string' ? failing.find((name) => text.includes(name)) : undefined;
    const gate = process.env.LANE_TEST_QUEUE_FAIL_GATE;
    if (injected === undefined || (gate && !fs.existsSync(gate))) return query(sql, ...rest);
    if (process.env.LANE_TEST_QUEUE_FAILED) fs.appendFileSync(process.env.LANE_TEST_QUEUE_FAILED, `${injected}\n`);
    const code = process.env.LANE_TEST_QUEUE_FAIL_CODE;
    return Promise.reject(Object.assign(new Error(`injected failure of ${failing.join(',')}`), code ? { code, severity: 'ERROR' } : {}));
  };
  return client;
}
