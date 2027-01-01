import fs from 'node:fs';
import { paths } from './state.js';

/**
 * PKG-756: the one place that knows the form of `PAUSE`, the local pause of this machine.
 *
 * - A timed pause, as `lane pause` writes it now: `<reason> [until <ISO time>]` and then one NUL byte. The NUL is the mark: no command
 *   line can hold one, so no older `lane pause` wrote it, and an old file that happens to end in `[until <time>]` is still a pause with
 *   no end. `lane pause` cleans the reason of control characters, so the reason holds no NUL or line break of its own.
 * - Anything else (plain text from an older `lane pause`, the migration's own pause, a file written by hand, a timed file whose time is
 *   not exactly as `toISOString()` writes it): a pause with no end, until `lane resume`.
 *
 * An older lane-broker pauses while the file exists and shows the whole text as the reason, so for it a timed pause lasts until
 * `lane resume`, as before.
 */

const END_MARK = '\0';
const TIMED_RE = /^(.*) \[until (\S+)\]$/;
const DEFAULT_REASON = 'paused by operator';

/** The file's text for `reason` (already cleaned) ending at `endsAt` (ms); with no end, the plain reason. */
export const pauseText = (reason, endsAt = null) => (endsAt === null ? reason : `${reason} [until ${new Date(endsAt).toISOString()}]${END_MARK}`);

/** `text` when it is a time exactly as `toISOString()` writes it, in ms; else null. Never throws. */
function exactTime(text) {
  const ms = Date.parse(text);
  if (!Number.isFinite(ms)) return null;
  const date = new Date(ms);
  return Number.isFinite(date.getTime()) && date.toISOString() === text ? ms : null;
}

/** The form of a pause file's text: `{reason, endsAt}`, `endsAt` in ms or null. */
export function parsePause(text) {
  if (text.endsWith(END_MARK)) {
    const body = text.slice(0, -END_MARK.length);
    const match = TIMED_RE.exec(body);
    const endsAt = match ? exactTime(match[2]) : null;
    if (endsAt !== null) return { reason: match[1].trim() || DEFAULT_REASON, endsAt };
    return { reason: body.replaceAll(END_MARK, '').trim() || DEFAULT_REASON, endsAt: null };
  }
  return { reason: text.trim() || DEFAULT_REASON, endsAt: null };
}

/**
 * The pause in force at `now`: null when there is none (no file) or its end has passed, else `{reason, endsAt}`. A file that cannot
 * be read is a pause with no end: a machine is never let run by a file nobody can read. Deletes nothing: the next `lane pause`
 * replaces a passed file, `lane resume` removes it.
 */
export function readPause(root, now = Date.now()) {
  let text;
  try {
    text = fs.readFileSync(paths(root).pause, 'utf8');
  } catch (err) {
    if (err.code === 'ENOENT') return null;
    return { reason: `unreadable pause file (${err.code ?? err.message})`, endsAt: null };
  }
  const pause = parsePause(text);
  return pause.endsAt !== null && now >= pause.endsAt ? null : pause;
}

/** The end of `pause` as ISO text, or null. */
export const pauseEndIso = (pause) => (pause?.endsAt == null ? null : new Date(pause.endsAt).toISOString());

/** `, until <ISO>` for a timed pause, else ''. */
export const untilSuffix = (pause) => (pauseEndIso(pause) ? `, until ${pauseEndIso(pause)}` : '');
