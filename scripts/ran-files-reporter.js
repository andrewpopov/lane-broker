// The test files whose every test ended passed or failed. The train trusts a named file as proven (PKG-679), so doubt names less.
import path from 'node:path';

export default async function* ranFiles(source) {
  const ran = new Set();
  const unrun = new Set();
  for await (const { type, data } of source) {
    if (type !== 'test:pass' && type !== 'test:fail') continue;
    const file = data.file ? path.relative(process.cwd(), data.file) : '';
    if (data.skip !== undefined || data.todo !== undefined) unrun.add(file);
    else if (data.details?.type !== 'suite' && path.resolve(data.name) !== data.file) ran.add(file);
  }
  // A skip reported from a helper cannot be traced to its test file, so then nothing is named.
  if ([...unrun].every((file) => /^tests\/[^/]+\.test\.js$/.test(file))) {
    for (const file of ran) if (!unrun.has(file)) yield `${file}\n`;
  }
}
