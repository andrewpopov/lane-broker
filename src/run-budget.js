/**
 * One deadline for everything `lane run --timeout` bounds: a timeout of 0 or none is no deadline, any other is a single instant. Each queue call is given that instant
 * (`deadlineAt`), so connect, query and teardown together cannot outlast it, and a wait is given what is left, read once.
 */
export function timeoutBudget(timeoutMs, startedAt = Date.now(), now = Date.now) {
  const bounded = Number.isFinite(timeoutMs) && timeoutMs > 0;
  const deadlineAt = startedAt + timeoutMs;
  const left = () => (bounded ? deadlineAt - now() : null);
  return {
    bounded,
    deadlineAt: bounded ? deadlineAt : undefined,
    left,
    expired: () => bounded && left() <= 0,
    limits: (connectCapMs, queryCapMs) => (bounded ? { attempts: 1, connectTimeoutMs: connectCapMs, queryTimeoutMs: queryCapMs, deadlineAt } : undefined),
    waitLeft() {
      const ms = left();
      if (ms === null) return { expired: false, timeoutMs: undefined };
      return ms <= 0 ? { expired: true } : { expired: false, timeoutMs: Math.ceil(ms) };
    },
  };
}

/** Await a readable stream reaching 'end'/'close'. Bounded by IDLE time, not total time: a stream that never ends
 *  (shouldn't happen -- the supervisor has already exited by the time this is called) can't hang `lane run` forever
 *  (BRAIN-308), but one still delivering bytes -- a big tail, a slow reader, a loaded machine -- is never cut off
 *  with output unread in the pipe (BRAIN-453). Only time spent readable and flowing counts as idle: a stream paused by
 *  its destination's backpressure is waiting on the consumer, not quiet. */
export function waitForStreamEnd(stream, idleMs = 2000) {
  if (!stream || stream.readableEnded || stream.destroyed) return Promise.resolve();
  return new Promise((resolve) => {
    const tickMs = Math.max(1, Math.min(50, Math.floor(idleMs / 4)));
    let idle = 0;
    let last = Date.now();
    const done = () => {
      clearInterval(ticker);
      stream.off('data', onData);
      resolve();
    };
    const onData = () => {
      idle = 0;
    };
    const ticker = setInterval(() => {
      const now = Date.now();
      if (stream.readableFlowing === true && stream.readableLength === 0) idle += now - last;
      last = now;
      if (idle >= idleMs) done();
    }, tickMs);
    stream.on('data', onData);
    stream.once('end', done);
    stream.once('close', done);
    stream.once('error', done);
  });
}
