// Each requested file (LANE_BROKER_RUN_FILES) the run gave no green summary, one path per line. So a file that crashed while
// loading, left early or failed in a helper is counted by its own name, and a helper never is.
import path from 'node:path';

const nameOf = (file) => path.relative(process.cwd(), path.resolve(file));

export default async function* failedFiles(source) {
  const green = new Set();
  for await (const { type, data } of source) {
    if (type === 'test:summary' && data.file && data.success) green.add(nameOf(data.file));
  }
  for (const given of (process.env.LANE_BROKER_RUN_FILES ?? '').split(/\s+/).filter(Boolean)) {
    const file = nameOf(given);
    if (!green.has(file)) yield `${file}\n`;
  }
}
