import path from 'node:path';
import { brokerHome, loadEffectiveGlobalConfig, ConfigError } from './config.js';
import { CONFIG_OVERLAY_DIR, isEndTime, loadOverlayLayers } from './config-overlays.js';
import { pauseEndIso, readPause } from './pause-file.js';
import { atomicWriteFile, paths, stateHome, withLock, readDrainMarkers, HUMAN_DRAIN_OWNER } from './state.js';
import { askAtOf } from './drain-end.js';
import { holdKinds, holdSettingsFile, parseLength } from './hold-settings.js';
import { HOLD_NAME_RE, holdInForce, holdProblem, holdSource, holdsFile, readHolds } from './hold-store.js';
import { MAX_DENY_ENTRIES } from './agent/facts.js';

/** PKG-746: `lane hold set|clear|list`. Exit 2 is a refusal, 1 a failed lock, read or write; neither changes anything. PKG-748: `set --deny` refuses tests. */

const LIMIT_OPTIONS = { '--memory-reserve': 'memoryReserveBytes', '--cpu-reserve': 'cpuReserveCores', '--cpu-percent': 'cpuAdmissionPercent' };
const SET_VALUED = [...Object.keys(LIMIT_OPTIONS), '--deny', '--owner', '--reason', '--for', '--until', '--ticket'];
const DECIMAL_RE = /^\d+(\.\d+)?$/;

function parseArgs(args, valued, flags) {
  const opts = {};
  const words = [];
  for (let i = 0; i < args.length; i += 1) {
    const arg = args[i];
    if (flags.includes(arg)) {
      opts[arg] = true;
    } else if (valued.includes(arg)) {
      const value = args[i + 1];
      if (value === undefined || value.startsWith('--')) return { error: `${arg} needs a value` };
      if (Object.hasOwn(opts, arg)) return { error: `${arg} is given twice` };
      opts[arg] = value;
      i += 1;
    } else if (arg.startsWith('-')) {
      return { error: `unknown option "${arg}"` };
    } else {
      words.push(arg);
    }
  }
  return { opts, words };
}

const quoted = (arg) => (/^[\w./:@=+-]+$/.test(arg) ? arg : JSON.stringify(arg));

/** The checked hold that `args` ask for, or `{error}`. */
function holdFromArgs(args, { now, kinds, settingsFile }) {
  const parsed = parseArgs(args, SET_VALUED, ['--keep']);
  if (parsed.error) return parsed;
  const { opts, words } = parsed;
  if (words.length === 0) return { error: 'missing <name>' };
  if (words.length > 1) return { error: `unexpected argument "${words[1]}" (quote a reason of several words)` };
  const [name] = words;
  if (!HOLD_NAME_RE.test(name)) return { error: `bad name "${name}": lowercase letters, digits, ".", "_" or "-", starting with a letter or digit` };
  const limits = {};
  for (const [option, key] of Object.entries(LIMIT_OPTIONS)) {
    if (opts[option] === undefined) continue;
    if (!DECIMAL_RE.test(opts[option])) return { error: `${option} needs a plain decimal number (got ${JSON.stringify(opts[option])})` };
    limits[key] = Number(opts[option]);
  }
  let deny = null;
  if (opts['--deny'] !== undefined) {
    if (Object.keys(limits).length > 0) return { error: '--deny refuses tests and takes no limit option: set them as two holds' };
    // each entry is checked with the whole hold, by holdProblem
    deny = [...new Set(opts['--deny'].split(',').map((item) => item.trim()))];
  }
  if (deny === null && Object.keys(limits).length === 0) return { error: `no limit: give ${Object.keys(LIMIT_OPTIONS).join(', ')}, or --deny <entry>[,<entry>...]` };
  const owner = opts['--owner']?.trim();
  if (!owner) return { error: '--owner is required: who answers for this hold' };
  const reason = opts['--reason']?.trim();
  if (!reason) return { error: '--reason is required: why the room is kept free' };
  const ticket = opts['--ticket'] === undefined ? null : opts['--ticket'].trim();
  if (ticket === '') return { error: '--ticket needs a key' };
  const kind = deny !== null ? 'deny' : limits.memoryReserveBytes !== undefined ? 'memory' : 'cpu';
  const settings = kinds?.[kind] ?? null;
  if (opts['--for'] === undefined && opts['--until'] === undefined) {
    const example = typeof settings?.default === 'string' ? `; for example lane hold set ${args.map(quoted).join(' ')} --for ${settings.default}` : '';
    return { error: `no end: every hold needs --for <length> or --until <iso>${example}` };
  }
  if (opts['--for'] !== undefined && opts['--until'] !== undefined) return { error: 'give --for or --until, not both' };
  let end;
  if (opts['--for'] !== undefined) {
    const length = parseLength(opts['--for']);
    if (length === null) return { error: `--for needs a length such as 90m, 8h or 7d (got ${JSON.stringify(opts['--for'])})` };
    end = Math.round(now + length);
  } else {
    if (!isEndTime(opts['--until'])) return { error: `--until needs an ISO time with Z or an offset, such as 2026-12-31T18:00:00Z (got ${JSON.stringify(opts['--until'])})` };
    end = Date.parse(opts['--until']);
  }
  const endDate = new Date(end);
  if (!Number.isFinite(endDate.getTime()) || !/^\d{4}-/.test(endDate.toISOString())) return { error: 'the end is too far away to be a date' };
  if (end <= now) return { error: `the end ${endDate.toISOString()} is not in the future` };
  const longest = typeof settings?.longest === 'string' ? parseLength(settings.longest) : null;
  if (longest !== null && end - now > longest) return { error: `a ${kind} hold lasts at most ${settings.longest} (${settingsFile}); this one would end ${endDate.toISOString()}` };
  const entry = { ...(deny !== null ? { deny } : { limits }), owner, reason, since: new Date(now).toISOString(), end: endDate.toISOString(), keep: opts['--keep'] === true, ticket, renewals: 0 };
  const problem = holdProblem(name, entry);
  if (problem) return { error: problem };
  return { name, entry, notChecked: longest === null ? `no longest length was checked: ${settingsFile} gives none for a ${kind} hold` : null };
}

/** Why a hold written now would not be seen by running processes, or null. */
function configProblem(home, now) {
  try {
    const { config } = loadEffectiveGlobalConfig({ home, now, readOnly: true });
    if (config.classesInvalid !== undefined) return config.classesInvalid;
    loadEffectiveGlobalConfig({ home, now, readOnly: true, configOnly: true });
    return null;
  } catch (err) {
    if (err instanceof ConfigError) return err.message;
    throw err;
  }
}

/** PKG-748: the different entries of the `deny` holds of `holds` in force at `now`. */
const denyInForce = (holds, now) => new Set([...holds.values()].filter((entry) => entry.deny && holdInForce(entry, now)).flatMap((entry) => entry.deny));

const serialize = (raw) => `${JSON.stringify({ holds: raw }, null, 2)}\n`;

/** Read, check and write `holds.json` under the state root's one lock. `change(store)` returns `{raw}` to write, or `{exitCode, message}`. */
async function rewrite(sub, { home, root, err, write }, change) {
  const file = holdsFile(home);
  let outcome;
  try {
    outcome = await withLock(root, () => {
      const store = readHolds(home);
      if (store.error) return { exitCode: 1, message: `${store.error}; it is left as it is and nothing was changed` };
      const next = change(store);
      if (next.raw === undefined) return next;
      try {
        write(file, serialize(next.raw), { fsync: true });
      } catch (writeErr) {
        return { exitCode: 1, message: `writing ${file} failed (${writeErr.code ?? writeErr.message}); the change may be in force: lane hold list shows what is` };
      }
      return { exitCode: 0, ...next };
    });
  } catch (lockErr) {
    outcome = { exitCode: 1, message: `could not take the lock of ${root} (${lockErr.message}); nothing was changed` };
  }
  if (outcome.exitCode !== 0) err.write(`lane hold ${sub}: ${outcome.message}\n`);
  return outcome;
}

async function setHold(args, ctx) {
  const { now, out, err, home, env } = ctx;
  const settingsFile = holdSettingsFile(env);
  const asked = holdFromArgs(args, { now, kinds: holdKinds(settingsFile), settingsFile });
  if (asked.error) {
    err.write(`lane hold set: ${asked.error}; nothing was written\n`);
    return { exitCode: 2 };
  }
  const broken = configProblem(home, now);
  if (broken) {
    err.write(`lane hold set: ${broken}; running processes would not see a hold until it is repaired, so nothing was written\n`);
    return { exitCode: 1 };
  }
  const { name, entry } = asked;
  const outcome = await rewrite('set', ctx, (store) => {
    const found = store.holds.get(name);
    const old = found && holdInForce(found, now) ? found : undefined;
    if (old && old.reason === entry.reason) return { exitCode: 2, message: `"${name}" is held already for "${old.reason}": a renewal needs a new --reason; nothing was written` };
    const next = old ? { ...entry, since: old.since, renewals: old.renewals + 1 } : entry;
    const entries = Object.entries(store.raw);
    const raw = Object.hasOwn(store.raw, name) ? Object.fromEntries(entries.map(([key, value]) => [key, key === name ? next : value])) : Object.fromEntries([...entries, [name, next]]);
    if (next.deny) {
      const total = denyInForce(new Map([...store.holds, [name, next]]), now).size;
      if (total > MAX_DENY_ENTRIES) return { exitCode: 2, message: `the deny holds in force would name ${total} different entries, more than the ${MAX_DENY_ENTRIES} the queue takes; nothing was written` };
    }
    return { raw, renewed: Boolean(old), next };
  });
  if (outcome.exitCode !== 0) return { exitCode: outcome.exitCode };
  const { next } = outcome;
  out.write(`lane hold: ${outcome.renewed ? `renewed (${next.renewals})` : 'set'} ${holdSource(name)} ${next.deny ? `deny ${JSON.stringify(next.deny)}` : JSON.stringify(next.limits)} until ${next.end}${next.keep ? ' (keep: stays in force after it, shown overdue)' : ''}\n`);
  if (asked.notChecked) out.write(`lane hold: ${asked.notChecked}\n`);
  out.write(`lane hold: file ${holdsFile(home)}${next.deny ? ' (a lane agent sees the hold only with this broker home)' : ''}\n`);
  return { exitCode: 0 };
}

async function clearHold(args, ctx) {
  const parsed = parseArgs(args, [], []);
  const words = parsed.words ?? [];
  if (parsed.error || words.length !== 1) {
    ctx.err.write(`lane hold clear: ${parsed.error ?? 'usage: lane hold clear <name>'}\n`);
    return { exitCode: 2 };
  }
  const [name] = words;
  const outcome = await rewrite('clear', ctx, (store) => {
    if (!Object.hasOwn(store.raw, name)) return { exitCode: 2, message: `no such hold "${name}"` };
    return { raw: Object.fromEntries(Object.entries(store.raw).filter(([key]) => key !== name)) };
  });
  if (outcome.exitCode === 0) ctx.out.write(`lane hold: cleared ${holdSource(name)}\n`);
  return { exitCode: outcome.exitCode };
}

/** Every hold (lifted ones too), each fault of `holds.json` and the local pause, as rows. */
export function holdRows({ home, root, now }) {
  const store = readHolds(home);
  const rows = [...store.holds].map(([name, entry]) => {
    const ended = now >= Date.parse(entry.end);
    return {
      ...(entry.deny ? { kind: 'deny', source: holdSource(name), deny: entry.deny } : { kind: 'overlay', source: holdSource(name), limits: entry.limits }),
      hold: { owner: entry.owner, reason: entry.reason, since: entry.since, keep: entry.keep, askAt: entry.keep ? entry.end : null, ticket: entry.ticket, renewals: entry.renewals },
      end: entry.end, expired: ended && !entry.keep, overdue: ended && entry.keep,
    };
  });
  rows.push(...store.faults.map((error) => ({ kind: 'unreadable', source: holdsFile(home), error })));
  rows.push(...overlayRows(home, now));
  const pause = readPause(root, now);
  if (pause) rows.push({ kind: 'pause', source: paths(root).pause, reason: pause.reason, end: pauseEndIso(pause) });
  rows.push(...readDrainMarkers(root, now).map((marker) => machineRow(root, marker, now)));
  return rows;
}

/** The limits a person may keep free with an overlay in `config.d`. */
const BOSUN_OVERLAY = `${CONFIG_OVERLAY_DIR}/50-bosun.json`;
const OVERLAY_HOLD_KEYS = ['memoryReserveBytes', 'cpuReserveCores', 'cpuAdmissionPercent', 'capacity'];

/**
 * PKG-756 (cut from PKG-746): a row per overlay a person wrote in `config.d` that sets a limit of `OVERLAY_HOLD_KEYS`, with
 * `hold: null`. Expired limit overlays have `limits: null` and `expired: true`. Unreadable files and unverified overlays
 * are rows of kind `unreadable`.
 */
function overlayRows(home, now) {
  const folder = path.join(home, CONFIG_OVERLAY_DIR);
  let overlays;
  try {
    overlays = loadOverlayLayers(home, now, { includeExpiredKeys: true });
  } catch (err) {
    return [{ kind: 'unreadable', source: folder, error: err.message }];
  }
  let effective = null;
  const rows = [];
  try {
    effective = loadEffectiveGlobalConfig({ home, now, readOnly: true });
  } catch (err) {
    rows.push({ kind: 'unreadable', source: path.join(home, 'config.json'), error: err.message });
  }
  for (const layer of overlays.layers) {
    if (layer.source === BOSUN_OVERLAY) continue;
    const limits = Object.fromEntries(OVERLAY_HOLD_KEYS.filter((key) => Object.hasOwn(layer.parsed, key)).map((key) => [key, layer.parsed[key]]));
    if (Object.keys(limits).length === 0) continue;
    if (!effective) {
      rows.push({ kind: 'unreadable', source: layer.file, error: 'limits could not be verified against the effective config' });
    } else if (!effective.files.includes(layer.source)) {
      rows.push({ kind: 'unreadable', source: layer.file, error: effective.faults.find((fault) => fault.includes(layer.file)) ?? 'dropped by the effective config' });
    } else {
      const enforced = {};
      const overriddenLimits = {};
      for (const [key, value] of Object.entries(limits)) {
        const target = effective.sources[key] === layer.source ? enforced : overriddenLimits;
        target[key] = value;
      }
      rows.push({
        kind: 'overlay', source: layer.source, limits: enforced, hold: null, end: layer.expiresAt ?? null, expired: false, overdue: false,
        ...(Object.keys(overriddenLimits).length ? { overriddenLimits } : {}),
      });
    }
  }
  rows.push(...overlays.expired
    .filter((gone) => gone.source !== BOSUN_OVERLAY && gone.keys.some((key) => OVERLAY_HOLD_KEYS.includes(key)))
    .map((gone) => ({ kind: 'overlay', source: gone.source, limits: null, hold: null, end: gone.expiresAt, expired: true, overdue: false })));
  // each warning begins with the file it is about
  rows.push(...overlays.warnings.map((error) => ({ kind: 'unreadable', source: /^(.+?\.json): /.exec(error)?.[1] ?? folder, error })));
  return rows;
}

function isoOrNull(ms) {
  if (!Number.isFinite(ms)) return null;
  const date = new Date(ms);
  return Number.isFinite(date.getTime()) ? date.toISOString() : null;
}

/** PKG-747: one drain marker in force. A keep drain's end is in its `drainId`; a marker with no end (an old one, an unreadable one) is listed with `end: null`. */
function machineRow(root, marker, now) {
  const askAt = askAtOf(marker);
  const end = Number.isFinite(marker.expiresAt) ? marker.expiresAt : askAt;
  const source = marker.owner === HUMAN_DRAIN_OWNER ? paths(root).remoteDrain : path.join(paths(root).drainOwners, `${marker.owner}.json`);
  return {
    kind: 'machine', source,
    hold: { owner: marker.owner, reason: marker.reason, since: isoOrNull(marker.since), keep: askAt !== null },
    end: isoOrNull(end), expired: false, overdue: askAt !== null && now >= askAt,
  };
}

const rowLine = (row) => {
  if (row.kind === 'unreadable') return `UNREADABLE ${row.source}: ${row.error}`;
  if (row.kind === 'pause') return `PAUSED ${row.source}: ${row.reason} (${row.end ? `ends ${row.end}` : 'no end: lane resume ends it'})`;
  if (row.kind === 'machine') return `DRAINED ${row.source} ${row.overdue ? 'OVERDUE' : 'in force'}, ${row.end ? `ends ${row.end}` : 'no end'}${row.hold.keep ? ' (keep)' : ''}; ${row.hold.owner}: ${row.hold.reason}`;
  const state = row.expired ? 'lifted' : row.overdue ? 'OVERDUE' : 'in force';
  if (row.hold === null && row.overriddenLimits) {
    const enforced = Object.keys(row.limits).length ? `${JSON.stringify(row.limits)} in force, ` : '';
    return `${row.source} ${enforced}${JSON.stringify(row.overriddenLimits)} overridden, ${row.end ? `ends ${row.end}` : 'no end'}; written by hand`;
  }
  if (row.hold === null) return `${row.source} ${row.limits ? JSON.stringify(row.limits) : '(limits not read)'} ${state}, ${row.end ? `ends ${row.end}` : 'no end'}; written by hand`;
  return `${row.source} ${row.kind === 'deny' ? `deny ${JSON.stringify(row.deny)}` : JSON.stringify(row.limits)} ${state}, ends ${row.end}${row.hold.keep ? ' (keep)' : ''}; ${row.hold.owner}: ${row.hold.reason}${row.hold.ticket ? ` [${row.hold.ticket}]` : ''}`;
};

function listHolds(args, { now, out, err, home, root }) {
  const parsed = parseArgs(args, [], ['--json']);
  if (parsed.error || parsed.words.length > 0) {
    err.write(`lane hold list: ${parsed.error ?? `unexpected argument "${parsed.words[0]}"`}\n`);
    return { exitCode: 2 };
  }
  const rows = holdRows({ home, root, now });
  out.write(parsed.opts['--json'] ? `${JSON.stringify(rows, null, 2)}\n` : `${rows.length ? rows.map(rowLine).join('\n') : 'no holds'}\n`);
  return { exitCode: 0 };
}

const USAGE = 'usage: lane hold set <name> ([--memory-reserve <bytes>] [--cpu-reserve <cores>] [--cpu-percent <n>] | --deny <entry>[,<entry>...]) --owner <o> --reason "<why>" (--for <length> | --until <iso>) [--keep] [--ticket <KEY>] | lane hold clear <name> | lane hold list [--json]';

/** `now`, the streams, the broker home, the state root, the environment and the write are arguments, for the tests. */
export async function holdCommand(args, { now = Date.now(), out = process.stdout, err = process.stderr, home = brokerHome(), root = stateHome(), env = process.env, write = atomicWriteFile } = {}) {
  const [sub, ...rest] = args;
  const ctx = { now, out, err, home, root, env, write };
  if (sub === 'set') return setHold(rest, ctx);
  if (sub === 'clear') return clearHold(rest, ctx);
  if (sub === 'list') return listHolds(rest, ctx);
  err.write(`lane hold: ${sub === undefined ? 'missing subcommand' : `unknown subcommand "${sub}"`}\n${USAGE}\n`);
  return { exitCode: 2 };
}
