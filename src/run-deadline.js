import { stripVTControlCharacters } from 'node:util';
import { formatWindow } from './no-progress.js';
import { originUrlOf, repoName } from './repo-name.js';

const TAIL_BYTES = 4096;
const LAST_OUTPUT_MAX = 300;

/** The host's `laneDeadlines` entry for `<repoName>/<lane>`, else null; `findRoot` is only called when the map names anything. */
export function hostLaneDeadline(laneDeadlines, lane, findRoot) {
  if (Object.keys(laneDeadlines ?? {}).length === 0) return null;
  const root = findRoot();
  const key = `${repoName(originUrlOf(root), { baseDir: root })}/${lane}`;
  return Object.hasOwn(laneDeadlines, key) ? laneDeadlines[key] : null;
}

export const deadlineMessage = (deadlineMs, lastOutput) => `lane run: still running after ${formatWindow(deadlineMs)} — killed (run deadline); last output: ${lastOutput || '(none)'}\n`;

// the queue stores this as JSONB, which refuses NUL and half a surrogate pair
const lastLine = (tail) => {
  const line = stripVTControlCharacters(tail.toString('utf8')).split(/[\r\n]/).map((text) => text.replace(/\p{Cc}/gu, ' ').trim()).filter(Boolean).at(-1) ?? '';
  return [...line].slice(0, LAST_OUTPUT_MAX).join('');
};

/** The run deadline of the supervisor that executes a command: its timer, and the output line it names when it kills. */
export class RunDeadline {
  #tails = new Map(); // least recently written stream first
  #timer = null;
  #lastOutput = '';

  constructor({ ms, source, enforce }) {
    this.ms = ms;
    this.source = source;
    this.enforce = enforce;
  }

  noteOutput(stream, chunk) {
    const tail = Buffer.concat([this.#tails.get(stream) ?? Buffer.alloc(0), chunk.subarray(-TAIL_BYTES)]).subarray(-TAIL_BYTES);
    this.#tails.delete(stream);
    this.#tails.set(stream, tail);
  }

  arm(spawnedAt, onExpire) {
    if (!this.enforce) return;
    this.#timer = setTimeout(() => {
      // read before the kill: what the command prints while it dies is not what it was running
      this.#lastOutput = [...this.#tails.values()].reverse().map(lastLine).find(Boolean) ?? '';
      onExpire();
    }, Math.max(0, spawnedAt + this.ms - Date.now()));
  }

  disarm() {
    clearTimeout(this.#timer);
  }

  settlement() {
    const lastOutput = this.#lastOutput;
    return { fields: { deadlineMs: this.ms, deadlineSource: this.source, ...(lastOutput ? { lastOutput } : {}) }, message: deadlineMessage(this.ms, lastOutput) };
  }
}
