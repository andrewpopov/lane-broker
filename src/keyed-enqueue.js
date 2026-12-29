import fs from 'node:fs';
import path from 'node:path';
import { paths, readJsonSafe } from './state.js';
import { DISPATCH_KEY_HELD_ELSEWHERE_EXIT } from './dispatch-key.js';
import { peekLedger } from './pull-ledger.js';
import { enqueueAckFile } from './pull-enqueue.js';
import { DUPLICATE_SUBMISSION_EXIT, readAttempt } from './attempts.js';

function sleep(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

/** Whether this machine submitted (or has any record of) the ticket: reads only. */
export const heldLocally = (root, id) => readAttempt(root, id) !== null || fs.existsSync(path.join(paths(root).results, `${id}.json`)) || peekLedger(root, id) !== null;

// a zero or tiny --timeout never reaches pg as a zero (no deadline) or a few milliseconds
const KEYED_ENQUEUE_POLL_MS = 100;
export const KEYED_ENQUEUE_CAP_MS = 60_000;

/**
 * PKG-438: waits for what the keyed supervisor's enqueue came to. The supervisor writes the queue-chosen ticket id to a durable ack file before anything
 * is published, so a ticket that finishes at once still tells us its id. Returns `{id}` (print it), or `{exitCode, note, held?}`: a refusal's exit, 73 when
 * the winner is a ticket this machine did not submit, 1 when the supervisor ended without an answer, 75 when the deadline passed (`--timeout`, else a fixed cap).
 */
export async function awaitKeyedEnqueue({ root, id, resultPath, supervisorEnded, timeoutMs, keyed = true, now = Date.now }) {
  let ended = null;
  supervisorEnded.then((how) => { ended = how ?? {}; });
  const deadline = now() + (timeoutMs ?? KEYED_ENQUEUE_CAP_MS);
  for (;;) {
    // the result is read before the ack: the ack is always written first, so a published result implies an ack that is already there
    const published = readJsonSafe(resultPath);
    const ack = readJsonSafe(enqueueAckFile(root, id));
    if (ack?.ticketId === id) return { id };
    if (ack?.ticketId) {
      return heldLocally(root, ack.ticketId) ? { id: ack.ticketId } : { exitCode: DISPATCH_KEY_HELD_ELSEWHERE_EXIT, held: { id: ack.ticketId, state: ack.state, host: ack.host }, note: `dispatch key is held by ticket ${ack.ticketId}, which this machine did not submit` };
    }
    // PKG-718: a refusal published with `lostResult` carries its text in `lostDetail`, not `error`
    if (published !== null) return { exitCode: Number.isInteger(published.exit) ? published.exit : 1, note: published.error ?? published.lostDetail ?? `${id} ended (exit ${published.exit}) before it was queued` };
    // a duplicate supervisor (exit 78) is the same submission arriving twice: the original one is followed through its ack, refusal or the deadline
    if (ended !== null && ended.code !== DUPLICATE_SUBMISSION_EXIT) return { exitCode: 1, note: `the supervisor of ${id} ended before the queue answered the enqueue` };
    // the read above was the last one at or after the deadline, so an answer that was there on time is never discarded
    const remaining = deadline - now();
    if (remaining <= 0) return { exitCode: 75, timedOut: true, note: `the queue had not answered the enqueue of ${id} within the time left (${timeoutMs ?? KEYED_ENQUEUE_CAP_MS}ms); not failed, ${keyed ? 'retry the same key' : `follow it with: lane wait ${id}`}` };
    await sleep(Math.min(KEYED_ENQUEUE_POLL_MS, remaining));
  }
}
