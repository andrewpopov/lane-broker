import { execFileSync } from 'node:child_process';
import { scrubbedGitEnv } from './remote-manifest.js';

/**
 * PKG-752: the work a test is for, from the branch it was submitted on. A fleet build's branch `fleet/task/t-<12 hex>-<attempt>` gives
 * `t-<12 hex>`. The attempt is agent_fleet's 12-hex attempt id (`randomHex(6)`) or a decimal number, and may be missing: the
 * pushed branch `fleet/task/t-<12 hex>` is the same task. Any other ending is not a fleet branch. Any other branch gives its first ticket key (`feat/PKG-752-x` gives `pkg-752`), in lower case. undefined when there is none.
 * A false key such as `node-22` of `fix/node-22` is harmless: nobody lists it in a focus group, so the test ranks by its repo.
 */
export function workKey(branch) {
  if (typeof branch !== 'string') return undefined;
  const b = branch.toLowerCase();
  const fleet = /^fleet\/task\/(t-[0-9a-f]{12})(?:-(?:[0-9a-f]{12}|\d+))?$/.exec(b);
  if (fleet) return fleet[1];
  return /(?:^|[^a-z0-9])([a-z][a-z0-9]*-\d+)(?![a-z0-9])/.exec(b)?.[1];
}

/** The work key of the branch checked out at `worktreeRoot`; undefined at a detached HEAD or when git fails. */
export function workKeyAt(worktreeRoot) {
  try {
    const branch = execFileSync('git', ['-C', worktreeRoot, 'symbolic-ref', '--quiet', '--short', 'HEAD'], {
      env: scrubbedGitEnv(), encoding: 'utf8', stdio: ['ignore', 'pipe', 'ignore'], timeout: 5000,
    });
    return workKey(branch.trim());
  } catch {
    return undefined;
  }
}
