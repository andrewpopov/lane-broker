// What node says of each test file: `ran <path>` once it finished, `failed <path>` when it was red. test:summary names the file even when the
// failing test lives in a helper. A file with no tests, or one whose process fails after its tests passed, gets only an event named after the file.
import path from 'node:path';

const relative = (file) => path.relative(process.cwd(), file);
const isFileEvent = ({ type, data }) => (type === 'test:pass' || type === 'test:fail') && data.nesting === 0 && data.file && path.resolve(data.name) === data.file;

export default async function* failedFiles(source) {
  for await (const event of source) {
    if (event.type === 'test:summary' && event.data.file) {
      yield `ran ${relative(event.data.file)}\n`;
      if (!event.data.success) yield `failed ${relative(event.data.file)}\n`;
    } else if (isFileEvent(event)) {
      yield `${event.type === 'test:pass' ? 'ran' : 'failed'} ${relative(event.data.file)}\n`;
    }
  }
}
