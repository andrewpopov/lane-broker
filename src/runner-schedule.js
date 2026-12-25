/**
 * BRAIN-533: a runner's optional `schedule` -- the wall-clock windows in which it is powered on (a workstation shut down
 * every night). Pure and clock-injected: nothing here reads the system time or the filesystem.
 */

export const SCHEDULE_DAYS = ['mon', 'tue', 'wed', 'thu', 'fri', 'sat', 'sun'];
const TIME_RE = /^([01]\d|2[0-3]):([0-5]\d)$/;
const DAY_MS = 86_400_000;

const minutesOf = (hhmm) => {
  const m = TIME_RE.exec(hhmm);
  return Number(m[1]) * 60 + Number(m[2]);
};

/** Returns the first problem with a runner's `schedule` as a message, or null when it is valid. */
export function scheduleProblem(schedule) {
  if (!schedule || typeof schedule !== 'object' || Array.isArray(schedule)) return '"schedule" must be an object';
  if (typeof schedule.timezone !== 'string' || schedule.timezone.length === 0) return '"schedule.timezone" must be a non-empty IANA timezone name';
  try {
    new Intl.DateTimeFormat('en-US', { timeZone: schedule.timezone });
  } catch {
    return `"schedule.timezone" is not a known timezone: ${JSON.stringify(schedule.timezone)}`;
  }
  if (!Array.isArray(schedule.available) || schedule.available.length === 0) return '"schedule.available" must be a non-empty array of windows';
  for (const [i, win] of schedule.available.entries()) {
    const at = `schedule.available[${i}]`;
    if (!win || typeof win !== 'object' || Array.isArray(win)) return `"${at}" must be an object`;
    if (!Array.isArray(win.days) || win.days.length === 0) return `"${at}.days" must be a non-empty array`;
    for (const day of win.days) {
      if (!SCHEDULE_DAYS.includes(day)) return `"${at}.days" has an unknown day ${JSON.stringify(day)} (use ${SCHEDULE_DAYS.join(', ')})`;
    }
    if (new Set(win.days).size !== win.days.length) return `"${at}.days" lists a day twice`;
    for (const field of ['from', 'to']) {
      if (typeof win[field] !== 'string' || !TIME_RE.test(win[field])) return `"${at}.${field}" must be a 24-hour "HH:MM" time, got ${JSON.stringify(win[field])}`;
    }
    if (win.from === win.to) return `"${at}" has from equal to to (an empty or ambiguous window)`;
  }
  return null;
}

const formatters = new Map();
function formatterFor(timeZone) {
  if (!formatters.has(timeZone)) {
    formatters.set(
      timeZone,
      new Intl.DateTimeFormat('en-US', { timeZone, hourCycle: 'h23', year: 'numeric', month: 'numeric', day: 'numeric', hour: 'numeric', minute: 'numeric', second: 'numeric' }),
    );
  }
  return formatters.get(timeZone);
}

/** The wall-clock reading of instant `ms` in `timeZone`, as a UTC-based ms count (so calendar math is plain arithmetic). */
function wallMs(ms, timeZone) {
  const p = Object.fromEntries(formatterFor(timeZone).formatToParts(new Date(ms)).map((x) => [x.type, Number(x.value)]));
  return Date.UTC(p.year, p.month - 1, p.day, p.hour, p.minute, p.second);
}

/** The instant at which `timeZone`'s wall clock reads `wall` (a UTC-based ms count); a nonexistent DST-gap time lands just after the gap. */
function instantOf(wall, timeZone) {
  let guess = wall;
  for (let i = 0; i < 3; i += 1) guess = wall - (wallMs(guess, timeZone) - guess);
  return guess;
}

/**
 * The instant for a window's `edge` that leaves the most time inside it: a wall time read twice (autumn) gives its first reading
 * to a `start` and its second to an `end`, and a wall time never read (spring) gives the instant the clock jumps over it.
 */
function coveringInstant(wall, timeZone, edge) {
  const candidates = [wall - DAY_MS, wall + DAY_MS].map((near) => wall - (wallMs(near, timeZone) - near));
  const reads = candidates.filter((ms) => wallMs(ms, timeZone) === wall);
  if (reads.length > 0) return edge === 'start' ? Math.min(...reads) : Math.max(...reads);
  let jump = Math.min(...candidates);
  while (wallMs(jump, timeZone) < wall) jump += 60_000;
  return jump;
}

/** Every window as `[start, end)` instants, for the wall days `offsets` away from the day `ms` falls on. */
function* windowsNear(schedule, ms, offsets, resolve = instantOf) {
  const wall = wallMs(ms, schedule.timezone);
  const todayStart = wall - (((wall % DAY_MS) + DAY_MS) % DAY_MS);
  for (const win of schedule.available) {
    const from = minutesOf(win.from);
    const to = minutesOf(win.to);
    for (const offset of offsets) {
      const dayStart = todayStart + offset * DAY_MS;
      const day = SCHEDULE_DAYS[(new Date(dayStart).getUTCDay() + 6) % 7];
      if (!win.days.includes(day)) continue;
      const start = resolve(dayStart + from * 60_000, schedule.timezone, 'start');
      const end = resolve(dayStart + (to > from ? to : to + 1440) * 60_000, schedule.timezone, 'end');
      yield [start, end];
    }
  }
}

/**
 * Whether a runner is inside one of its windows at `now` (ms). No schedule: always available, `closesAt: null`. Outside every
 * window: `{ available: false, closesAt: null }`. Inside: `closesAt` is the end (ms) of the latest-ending window containing `now`.
 * A window whose `to` is not after its `from` crosses midnight and belongs to the day it starts on.
 */
export function runnerAvailability(schedule, now) {
  if (!schedule) return { available: true, closesAt: null };
  let closesAt = null;
  for (const [start, end] of windowsNear(schedule, now, [-1, 0])) {
    if (start <= now && now < end && (closesAt === null || end > closesAt)) closesAt = end;
  }
  return { available: closesAt !== null, closesAt };
}

/** Whether any window meets `[from, to]` (ms), a span of less than a day. */
export function scheduleOverlaps(schedule, from, to) {
  for (const [start, end] of windowsNear(schedule, from, [-1, 0, 1], coveringInstant)) {
    if (start >= end) continue; // wholly inside a spring-forward gap
    if (start <= to && from < end) return true;
  }
  return false;
}

/** BRAIN-1058: why a configured runner should not keep tickets queued on it at `now` (ms), or null when it may. */
export function runnerUnavailableReason(runner, now) {
  if (!runner) return null;
  if (runner.offline) return 'marked offline';
  return runnerAvailability(runner.schedule, now).available ? null : 'outside its schedule';
}
