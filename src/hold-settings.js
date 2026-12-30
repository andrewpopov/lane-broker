import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { isPlainObject } from './config-overlays.js';

/** PKG-746: the fleet's hold settings (agent_brain `global/fleet/holds.json`, BRAIN-5865); `$HOLD_SETTINGS` names another file. */
export const holdSettingsFile = (env = process.env) => env.HOLD_SETTINGS || path.join(os.homedir(), 'proj', 'agent_brain', 'global', 'fleet', 'holds.json');

/** The settings' `kinds` (`{memory: {default, longest}, cpu: {...}}`), or null when the file is missing, unreadable or has none. */
export function holdKinds(file = holdSettingsFile()) {
  try {
    const whole = JSON.parse(fs.readFileSync(file, 'utf8'));
    return isPlainObject(whole) && isPlainObject(whole.kinds) ? whole.kinds : null;
  } catch {
    return null;
  }
}

const UNIT_MS = { ms: 1, s: 1000, m: 60_000, h: 3_600_000, d: 86_400_000 };

/** Milliseconds for a length such as `90m`, `8h` or `7d`, else null. */
export function parseLength(text) {
  const match = typeof text === 'string' ? /^(\d+(?:\.\d+)?)(ms|s|m|h|d)$/.exec(text) : null;
  if (!match) return null;
  const ms = Number(match[1]) * UNIT_MS[match[2]];
  return Number.isFinite(ms) ? ms : null;
}
