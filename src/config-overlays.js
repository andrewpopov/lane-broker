import fs from 'node:fs';
import path from 'node:path';
// A cycle: config.js imports this module, so ConfigError is used only inside functions, never at load.
import { ConfigError } from './config.js';

export const isPlainObject = (value) => value !== null && typeof value === 'object' && !Array.isArray(value);

export const CONFIG_OVERLAY_DIR = 'config.d';

export const LIVE_RELOAD_KEYS = Object.freeze(['capacity', 'cpuAdmissionPercent', 'cpuReserveCores', 'memoryReserveBytes', 'schedulerMode', 'sampleMs', 'laneNice', 'priorityNice', 'localExecution', 'localLanes', 'deviceGates', 'cpuLearning']);

/** PKG-714: the keys an overlay should not set without an end, as a forgotten one keeps a machine below its limit. */
const NO_END_KEYS = Object.freeze(['capacity', 'cpuAdmissionPercent']);

// ISO 8601 with a date, a time and a zone (Z or an offset), so the same text names the same instant on every machine.
const EXPIRES_AT_RE = /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}(:\d{2}(\.\d+)?)?(Z|[+-]\d{2}:\d{2})$/;

// Date.parse rolls a day the month does not have (February 29, 2027) into the next month.
const isCalendarDate = (text) => new Date(Date.parse(`${text.slice(0, 10)}T00:00:00Z`)).toISOString().startsWith(text.slice(0, 10));

/** An end as an overlay's `expiresAt` may give it: ISO 8601 with a zone, on a day the calendar has. `lane hold set --until` reads it too. */
export const isEndTime = (text) => typeof text === 'string' && EXPIRES_AT_RE.test(text) && Number.isFinite(Date.parse(text)) && isCalendarDate(text);

const withoutUnderscoreKeys = (obj) => (isPlainObject(obj) ? Object.fromEntries(Object.entries(obj).filter(([key]) => !key.startsWith('_'))) : obj);

export function parseConfigFile(file, text) {
  try {
    return withoutUnderscoreKeys(JSON.parse(text));
  } catch (err) {
    throw new ConfigError(`${file}: invalid JSON (${err.message})`);
  }
}

const overlayNames = (home) => {
  try {
    return fs.readdirSync(path.join(home, CONFIG_OVERLAY_DIR)).filter((name) => name.endsWith('.json')).sort();
  } catch (err) {
    if (err.code === 'ENOENT' || err.code === 'ENOTDIR') return [];
    throw new ConfigError(`${path.join(home, CONFIG_OVERLAY_DIR)}: unreadable (${err.code ?? err.message})`);
  }
};

function readOverlay(home, name) {
  const file = path.join(home, CONFIG_OVERLAY_DIR, name);
  let text;
  try {
    text = fs.readFileSync(file, 'utf8');
  } catch (err) {
    throw new ConfigError(`${file}: unreadable (${err.code ?? err.message})`);
  }
  const whole = parseConfigFile(file, text);
  if (!isPlainObject(whole)) throw new ConfigError(`${file}: overlay must be a JSON object`);
  const { expiresAt, ...parsed } = whole;
  if (expiresAt !== undefined && !isEndTime(expiresAt)) {
    throw new ConfigError(`${file}: "expiresAt" must be an ISO 8601 time with Z or an offset, such as 2026-12-31T18:00:00Z (got ${JSON.stringify(expiresAt)})`);
  }
  const outside = Object.keys(parsed).find((key) => !LIVE_RELOAD_KEYS.includes(key));
  if (outside !== undefined) throw new ConfigError(`${file}: "${outside}" cannot be set in an overlay (only ${LIVE_RELOAD_KEYS.join(', ')}); keep it in config.json`);
  return { source: `${CONFIG_OVERLAY_DIR}/${name}`, file, parsed, expiresAt };
}

/**
 * PKG-714: the overlays of `home` in force at `now`: `layers` in filename order, `warnings` (faults only: each overlay dropped whole, with
 * why) and `expired` (`{source, expiresAt}` of each overlay skipped because its end has passed, which is not a fault).
 * Hold listing can also request the keys set by each expired layer.
 */
export function loadOverlayLayers(home, now, { includeExpiredKeys = false } = {}) {
  const layers = [];
  const warnings = [];
  const expired = [];
  for (const name of overlayNames(home)) {
    let layer;
    try {
      layer = readOverlay(home, name);
    } catch (err) {
      if (!(err instanceof ConfigError)) throw err;
      warnings.push(err.message);
      continue;
    }
    if (layer.expiresAt !== undefined && now >= Date.parse(layer.expiresAt)) {
      expired.push({ source: layer.source, expiresAt: layer.expiresAt, ...(includeExpiredKeys ? { keys: Object.keys(layer.parsed) } : {}) });
    } else layers.push(layer);
  }
  return { layers, warnings, expired };
}

/** PKG-714: one notice per limit an overlay in `layers` sets with no end. Not a fault: the overlay is in force. */
export const noEndNotices = (layers) => layers
  .filter((layer) => layer.source !== 'config.json' && layer.expiresAt === undefined)
  .flatMap((layer) => NO_END_KEYS.filter((key) => Object.hasOwn(layer.parsed, key)).map((key) => `${layer.file}: sets "${key}" with no "expiresAt", so it stays until removed`));

/** The layers merged in order, the later one winning per top-level key: `parsed`, and in `keySource` the source of each key. */
export function mergeLayers(layers) {
  const parsed = {};
  const keySource = {};
  for (const layer of layers) {
    for (const [key, value] of Object.entries(layer.parsed ?? {})) {
      parsed[key] = value;
      keySource[key] = layer.source;
    }
  }
  return { parsed, keySource };
}

export const overlaysSetting = (message, layers, keySource) => layers.filter((layer) => layer.source !== 'config.json' && Object.entries(keySource).some(([key, source]) => source === layer.source && message.includes(`"${key}`)));
