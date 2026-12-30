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

/**
 * PKG-747: the settings of kind `machine` (`lane drain`, `lane runner block-tests`): `longest` in ms (null when none is given or it is
 * unreadable), its text, the `default` text (null when none) and the file they come from.
 */
export function machinePauseSettings(env = process.env) {
  const file = holdSettingsFile(env);
  const machine = holdKinds(file)?.machine;
  const longestText = typeof machine?.longest === 'string' ? machine.longest : null;
  return { file, longest: parseLength(longestText), longestText, default: typeof machine?.default === 'string' ? machine.default : null };
}

/** Why a machine pause of `length` ms is refused (null when it is not); `example(default)` is the command with that end filled in. */
export function machineLengthProblem(length, settings, example) {
  if (settings.longest === null || length <= settings.longest) return null;
  return `a machine pause lasts at most ${settings.longestText} (${settings.file}), whoever sets it; set it again when it ends${settings.default ? `; for example ${example(settings.default)}` : ''}`;
}

export const notCheckedLine = (settings) => (settings.longest === null ? `no longest length was checked: ${settings.file} gives none for a machine pause` : null);
