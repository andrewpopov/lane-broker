// The test files whose every test ran, green or red. The train trusts a named file as proven (PKG-679), so doubt names less.
import path from 'node:path';

// Flags a child inherits that can hide tests from these events.
const NARROWING = /--(experimental[-_])?(test|config|default[-_]config)/;

export default async function* ranFiles(source) {
  const ownerOf = ({ entryFile, file }) => entryFile ?? file;
  const seen = new Map();
  const unrun = new Set();
  const summaries = new Map();
  // Failed as a whole, whatever its tests did.
  const broken = new Set();
  for await (const { type, data } of source) {
    // A file that exits early gets a file-level pass but no summary of its own.
    if (type === 'test:summary' && data.file !== undefined) summaries.set(data.file, data);
    if (type !== 'test:pass' && type !== 'test:fail') continue;
    if (type === 'test:fail' && data.file && path.resolve(data.name) === data.file) broken.add(data.file);
    if (data.skip !== undefined || data.todo !== undefined) unrun.add(ownerOf(data));
    else if (data.details?.type !== 'suite' && path.resolve(data.name) !== data.file) seen.set(ownerOf(data), (seen.get(ownerOf(data)) ?? 0) + 1);
  }
  // A skip whose test file is not one that finished cannot be traced, so then nothing is named.
  if (NARROWING.test(process.env.NODE_OPTIONS ?? '') || ![...unrun].every((file) => summaries.has(file))) return;
  for (const [file, { success, counts }] of summaries) {
    // A cancelled test is neither passed nor failed; a red file with no failed test broke outside its tests.
    const finished = counts.tests > 0 && counts.passed + counts.failed === counts.tests && seen.get(file) === counts.tests && success === (counts.failed === 0);
    if (finished && !unrun.has(file) && !broken.has(file)) yield `${path.relative(process.cwd(), file)}\n`;
  }
}
