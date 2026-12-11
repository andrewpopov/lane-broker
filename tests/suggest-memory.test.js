import { test } from 'node:test';
import assert from 'node:assert/strict';
import { buildSuggestions, renderSuggestText, suggestMemoryBytes, memoryVerdict, summarizeMemory } from '../src/suggest.js';

/** BRAIN-3504: `lane suggest` memory drift. */

const GIB = 1024 ** 3;
const MIB = 1024 ** 2;
const NOW = 10_000_000_000;
const SUSTAINED_MS = 5 * 60_000;

const row = (peak, { declared = GIB, exit = 0, age = 0, lane = 'l' } = {}) => ({
  repo: 'r',
  lane,
  resources: { cpuCores: 2, memoryBytes: declared },
  startedAt: NOW - age - SUSTAINED_MS,
  endedAt: NOW - age,
  exit,
  observedCpu: { peak: 1, mean: 1, samples: 5 },
  ...(peak === null ? {} : { observedCgroupMemoryPeakBytes: peak }),
});
const group = (rows) => buildSuggestions(rows, { repo: 'r', days: 7, now: NOW }).groups[0];
const five = (peak, opts) => [...Array(5)].map(() => row(peak, opts));

test('suggestMemoryBytes: p90 x 1.5 with a 256 MiB floor, rounded up to 0.25 GiB', () => {
  assert.deepEqual(suggestMemoryBytes(100 * MIB, 100 * MIB), { suggestedMemoryBytes: 0.25 * GIB, memoryOutlier: false }, 'floor 256 MiB is exactly 0.25 GiB');
  assert.equal(suggestMemoryBytes(GIB, GIB).suggestedMemoryBytes, 1.5 * GIB, 'p90 x 1.5 exactly on a step');
  assert.equal(suggestMemoryBytes(GIB + 1, GIB + 1).suggestedMemoryBytes, 1.75 * GIB, 'one byte over a step rounds up');
});

test('suggestMemoryBytes: max + 15% raises the figure only when max <= 2 x p90', () => {
  assert.equal(suggestMemoryBytes(GIB, 1.2 * GIB).suggestedMemoryBytes, 1.5 * GIB, '1.38 GiB < 1.5 GiB, p90 x 1.5 wins');
  assert.equal(suggestMemoryBytes(GIB, 1.4 * GIB).suggestedMemoryBytes, 1.75 * GIB, '1.61 GiB raises to the next step');
  assert.deepEqual(suggestMemoryBytes(GIB, 2 * GIB), { suggestedMemoryBytes: 2.5 * GIB, memoryOutlier: false }, 'max == 2 x p90 is not an outlier: 2.3 GiB -> 2.5');
});

test('suggestMemoryBytes: max > 2 x p90 is an outlier and is not floored', () => {
  assert.deepEqual(suggestMemoryBytes(GIB, 2 * GIB + 1), { suggestedMemoryBytes: 1.5 * GIB, memoryOutlier: true });
  assert.equal(suggestMemoryBytes(GIB, 8 * GIB).suggestedMemoryBytes, 1.5 * GIB);
});

test('memoryVerdict: needs both 25% and 0.5 GiB', () => {
  assert.equal(memoryVerdict(2 * GIB, 2.5 * GIB), 'under-booked', 'exactly 25% and 0.5 GiB');
  assert.equal(memoryVerdict(2 * GIB, 2.25 * GIB), 'ok', 'under 25%');
  assert.equal(memoryVerdict(GIB, 1.5 * GIB), 'under-booked', '50% and exactly 0.5 GiB');
  assert.equal(memoryVerdict(0.5 * GIB, 0.75 * GIB), 'ok', '50% but only 0.25 GiB');
  assert.equal(memoryVerdict(2 * GIB, 1.5 * GIB), 'over-booked', 'exactly 25% and 0.5 GiB below');
  assert.equal(memoryVerdict(2 * GIB, 1.75 * GIB), 'ok');
  assert.equal(memoryVerdict(4 * GIB, 3.5 * GIB), 'ok', '0.5 GiB but only 12.5%');
  assert.equal(memoryVerdict(0.75 * GIB, 0.25 * GIB), 'over-booked');
});

test('a group reports declared, runs, p90, max, suggestion and verdict', () => {
  const peaks = [1, 1, 1, 1, 1, 1, 1, 1, 1, 1].map((g, i) => (i === 9 ? 1.4 : g) * GIB);
  const g = group(peaks.map((p) => row(p, { declared: GIB })));
  assert.equal(g.memoryRuns, 10);
  assert.equal(g.declaredMemoryBytes, GIB);
  assert.equal(g.memoryP90Bytes, GIB);
  assert.equal(g.memoryMaxBytes, 1.4 * GIB);
  assert.equal(g.suggestedMemoryBytes, 1.75 * GIB);
  assert.equal(g.memoryOutlier, false);
  assert.equal(g.memoryVerdict, 'under-booked');
  assert.equal(g.verdict, 'over-booked', 'the CPU verdict (declared 2, mean 1) is computed independently');
});

test('an outlier max is flagged in JSON and marked ! in the text', () => {
  const g = group([...[1, 1, 1, 1, 1, 1, 1, 1, 1].map((p) => row(p * GIB)), row(6 * GIB)]);
  assert.equal(g.memoryOutlier, true);
  assert.equal(g.suggestedMemoryBytes, 1.5 * GIB);
  const text = renderSuggestText(buildSuggestions([...five(GIB), ...five(GIB), row(6 * GIB)], { repo: 'r', days: 7, now: NOW }));
  assert.match(text, /mem 1G→1\.5G! \(1G\/6G, n=11\) under-booked/);
});

test('fewer than 5 peaks is insufficient-data with no suggestion', () => {
  const g = group([...[2, 2, 2, 2].map((p) => row(p * GIB)), row(null)]);
  assert.equal(g.memoryRuns, 4);
  assert.equal(g.memoryVerdict, 'insufficient-data');
  assert.equal(g.suggestedMemoryBytes, null);
  assert.equal(g.memoryP90Bytes, null);
  assert.match(renderSuggestText(buildSuggestions([...[2, 2, 2, 2].map((p) => row(p * GIB)), row(null)], { repo: 'r', days: 7, now: NOW })), /mem 1G insufficient-data \(n=4\)/);
});

test('failed runs are excluded from the peaks', () => {
  const rows = [...five(GIB), ...[9, 9, 9].map((p) => row(p * GIB, { exit: 1 })), row(9 * GIB, { exit: null })];
  const g = group(rows);
  assert.equal(g.memoryRuns, 5);
  assert.equal(g.memoryMaxBytes, GIB);
  assert.equal(summarizeMemory([...five(GIB).slice(0, 4), row(9 * GIB, { exit: 1 })]).memoryVerdict, 'insufficient-data', 'a failed run cannot be the fifth');
});

test('rows without a cgroup peak are excluded', () => {
  const g = group([...five(GIB), row(null), row(null), { ...row(null), observedCgroupMemoryPeakBytes: 'x' }]);
  assert.equal(g.memoryRuns, 5);
  assert.equal(g.memoryP90Bytes, GIB);
});

test('declared memory is the newest row\'s', () => {
  const rows = [...five(GIB, { declared: 4 * GIB, age: 3 * 86_400_000 }), ...five(GIB, { declared: 2 * GIB, age: 1000 }), ...five(GIB, { declared: 8 * GIB, age: 5 * 86_400_000 })];
  const g = group(rows);
  assert.equal(g.declaredMemoryBytes, 2 * GIB);
  assert.equal(g.memoryVerdict, 'over-booked');
});

test('under-booked needs the 25% guard: 0.5 GiB over declared 4 GiB is ok', () => {
  assert.equal(memoryVerdict(4 * GIB, 4.5 * GIB), 'ok');
});

test('over-booked needs the 0.5 GiB guard: 25% under declared 1 GiB is ok', () => {
  assert.equal(memoryVerdict(GIB, 0.75 * GIB), 'ok');
});

test('a run with a cgroup peak but no observedCpu still counts toward its lane\'s memory', () => {
  const noCpu = (peak) => ({ ...row(peak), observedCpu: undefined });
  const g = group([...five(GIB), ...[3, 3, 3, 3, 3].map((p) => noCpu(p * GIB))]);
  assert.equal(g.memoryRuns, 10);
  assert.equal(g.memoryMaxBytes, 3 * GIB);
});

test('a lane with memory samples but no observed CPU gets a memory-only entry and a text line', () => {
  const rows = [...Array(5)].map(() => ({ ...row(2 * GIB), observedCpu: undefined }));
  const report = buildSuggestions(rows, { repo: 'r', days: 7, now: NOW });
  assert.deepEqual(report.groups, []);
  assert.equal(report.memoryGroups.length, 1);
  assert.equal(report.memoryGroups[0].suggestedMemoryBytes, 3 * GIB);
  assert.match(renderSuggestText(report), /r:l {2}\(memory only, no observed CPU\)\n {4}mem 1G→3G \(2G\/2G, n=5\) under-booked/);
});

test('memory text goes on its own line after the unchanged CPU line', () => {
  const lines = renderSuggestText(buildSuggestions(five(GIB), { repo: 'r', days: 7, now: NOW })).split('\n');
  assert.match(lines[0], /peak is informational\)$/);
  assert.match(lines[1], /suggested=1 {2}over-booked \(wastes capacity\)$/);
  assert.match(lines[2], /^ {4}mem 1G→1\.5G \(1G\/1G, n=5\) under-booked$/);
});
