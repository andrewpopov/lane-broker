import { parseArgs } from 'node:util';
import { isSocketQueueUrl, loadGlobalConfigOrError } from './config.js';
import { HOST_ID_RE } from './placement.js';
import { createQueueClient, QUEUE_PROBE } from './queue-client.js';
import { parseDuration } from './run.js';
import { clock } from './runner-unreachable.js';
import { machineLengthProblem, machinePauseSettings, notCheckedLine } from './hold-settings.js';

const REASON_MAX = 200;

// loaded on demand: `lane runner status` reads this module, and a tree of bin and src alone must still load it
const adminModule = () => import('../ops/runner/runner-block-admin.js');

const stamp = (iso) => `${new Date(iso).toLocaleDateString('sv-SE')} ${clock(Date.parse(iso))}`;
const untilText = (drainUntil) => (drainUntil === 'infinity' ? 'until lifted' : `until ${stamp(drainUntil)}`);

const quoted = (arg) => (/^[\w./:@=+-]+$/.test(arg) ? arg : JSON.stringify(arg));

function parseBlockArgs(sub, args, settings) {
  const options = sub === 'block-tests' ? { reason: { type: 'string' }, for: { type: 'string' } } : {};
  const { values, positionals } = parseArgs({ args, options, allowPositionals: true });
  if (positionals.length !== 1) throw new Error(`${sub} takes one host`);
  const [host] = positionals;
  if (!HOST_ID_RE.test(host)) throw new Error(`"${host}" is not a runner id (${HOST_ID_RE})`);
  if (sub === 'allow-tests') return { host };
  const reason = values.reason ?? '';
  if (!/\S/.test(reason) || [...reason].length > REASON_MAX || /\p{Cc}/u.test(reason)) throw new Error(`${sub} needs --reason "<why>": one line of 1 to ${REASON_MAX} characters`);
  // PKG-747: every block has an end; `forMs` stays a length, which the queue adds to its own time
  const example = (length) => `lane runner ${sub} ${[host, '--reason', reason, '--for', length].map(quoted).join(' ')}`;
  if (values.for === undefined) throw new Error(`${sub} needs --for <duration>: every block has an end${settings.default ? `; for example ${example(settings.default)}` : ''}`);
  const forMs = parseDuration(values.for);
  if (!Number.isFinite(forMs) || !(forMs > 0)) throw new Error('--for must be a finite length of more than 0');
  const tooLong = machineLengthProblem(forMs, settings, example);
  if (tooLong) throw new Error(tooLong);
  return { host, reason, forMs };
}

/** `lane runner block-tests|allow-tests`: a `usage` result is the caller's exit 2; success is printed only for a state the queue returned. */
export async function runnerBlockCommand(sub, args, { exec, config, env = process.env } = {}) {
  const { allowRunner, blockRunner, operator } = await adminModule();
  const settings = sub === 'block-tests' ? machinePauseSettings(env) : null;
  let parsed;
  try {
    parsed = parseBlockArgs(sub, args, settings);
  } catch (err) {
    return { usage: err.message };
  }
  try {
    const loaded = config === undefined ? loadGlobalConfigOrError() : { config };
    if (loaded.error) throw new Error(`global config unreadable: ${loaded.error}`);
    const deps = { exec, queueUrl: loaded.config.laneQueueUrl };
    if (sub === 'allow-tests') {
      await allowRunner(parsed.host, deps);
      process.stdout.write(`runner ${parsed.host}: tests allowed; it takes new lanes again\n`);
    } else {
      const row = await blockRunner({ ...parsed, by: operator() }, deps);
      process.stdout.write(`runner ${row.host}: new tests blocked ${untilText(row.drain_until)} by ${row.by} (${row.reason}); running tests that will finish: ${row.leases}\n`);
      if (notCheckedLine(settings)) process.stdout.write(`lane runner ${sub}: ${notCheckedLine(settings)}\n`);
    }
    return { exitCode: 0 };
  } catch (err) {
    process.stderr.write(`lane runner ${sub}: ${err.message}\n`);
    return { exitCode: 1 };
  }
}

/** The BLOCKED block of `lane runner status`; empty without a configured queue, and a failed read costs one stderr line. */
export async function blockedRunnersLines(config, { createClient = createQueueClient } = {}) {
  const { laneQueueUrl: url, lanePull: { passwordFile, caFile } = {} } = config;
  if (url === undefined || (!isSocketQueueUrl(url) && (passwordFile === undefined || caFile === undefined))) return [];
  try {
    const drains = await createClient({ url, passwordFile, caFile }).runnerDrains({ ...QUEUE_PROBE, attempts: 2 });
    const blocked = drains.filter((d) => d.draining);
    if (blocked.length === 0) return [];
    return ['BLOCKED (no new tests):', ...blocked.map((d) => `  ${d.host}  by ${d.by ?? 'unknown'}  since ${d.since ? stamp(d.since) : 'unknown'}  ${untilText(d.drain_until)}  why: ${d.reason ?? 'not recorded'}`)];
  } catch (err) {
    process.stderr.write(`lane runner: blocked runners unknown: ${err.message.replace(/\s+/g, ' ')}\n`);
    return [];
  }
}
