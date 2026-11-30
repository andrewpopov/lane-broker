// Each test file whose run failed, one path per line: test:summary names the file even when the failing test lives in a helper.
import path from 'node:path';

export default async function* failedFiles(source) {
  for await (const event of source) {
    if (event.type === 'test:summary' && event.data.file && !event.data.success) yield `${path.relative(process.cwd(), event.data.file)}\n`;
  }
}
