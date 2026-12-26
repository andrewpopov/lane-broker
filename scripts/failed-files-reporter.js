// Each test file that finished, one `ran <path>` line, and `failed <path>` when it was red: test:summary names the file even when the failing test lives in a helper.
import path from 'node:path';

export default async function* failedFiles(source) {
  for await (const event of source) {
    if (event.type !== 'test:summary' || !event.data.file) continue;
    const file = path.relative(process.cwd(), event.data.file);
    yield `ran ${file}\n`;
    if (!event.data.success) yield `failed ${file}\n`;
  }
}
