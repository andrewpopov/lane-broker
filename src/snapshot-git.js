import { execFileSync } from 'node:child_process';
import { scrubbedGitEnv } from './remote-manifest.js';

// BRAIN-319 T3: fixed, deterministic author/committer identity for the
// synthetic snapshot commit -- this is never a real authored change, just a
// tree real git commands (status/check-ignore/etc.) can run against.
const SYNTHETIC_GIT_ENV = {
  GIT_AUTHOR_NAME: 'lane-broker-remote-exec',
  GIT_AUTHOR_EMAIL: 'lane-broker-remote-exec@invalid',
  GIT_AUTHOR_DATE: '2020-01-01T00:00:00Z',
  GIT_COMMITTER_NAME: 'lane-broker-remote-exec',
  GIT_COMMITTER_EMAIL: 'lane-broker-remote-exec@invalid',
  GIT_COMMITTER_DATE: '2020-01-01T00:00:00Z',
};

/**
 * Give the extracted, verified snapshot a real (synthetic) git repo, so a
 * consumer whose own command shells out to git (a pre-push hook's `git
 * status --porcelain`, a test's `git check-ignore`, ...) sees a working
 * tree rather than "not a git repository". Runs with git's repo-local env
 * scrubbed (same helper `buildManifest` uses) plus a fixed author/committer
 * identity, hooks disabled, and gpg signing off. Auto-gc is off: a snapshot of
 * a few thousand files makes `git commit` start a detached `gc --auto` that keeps
 * rewriting `.git` (gc.pid, tmp_pack_*, info/refs) into the deps phase. Loose
 * objects are written uncompressed (PKG-803), since the repository is thrown away
 * after the job. Returns `{ok:true}` or `{ok:false, reason}` -- never throws.
 */
export function gitInitSnapshot(workDir) {
  const env = { ...scrubbedGitEnv(), ...SYNTHETIC_GIT_ENV };
  const common = {
    cwd: workDir,
    env,
    stdio: ['ignore', 'ignore', 'pipe'],
  };
  const gitArgs = ['-c', 'core.hooksPath=/dev/null', '-c', 'commit.gpgsign=false', '-c', 'core.autocrlf=false', '-c', 'core.fileMode=true', '-c', 'gc.auto=0', '-c', 'maintenance.auto=false', '-c', 'core.looseCompression=0'];
  try {
    execFileSync('git', [...gitArgs, 'init', '-q'], common);
    // --force: every file in the work dir right now IS the snapshot (verified against the manifest just after), and a
    // snapshot never carries an untracked ignored file, so an ignored path here is one the source repo tracks anyway
    // (force-added art, fixtures). Without it `git ls-files` on the runner omitted them (towerpower: 776 such files).
    execFileSync('git', [...gitArgs, 'add', '-A', '--force'], common);
    execFileSync('git', [...gitArgs, 'commit', '-q', '-m', 'snapshot'], common);
  } catch (err) {
    const stderr = err.stderr ? err.stderr.toString('utf8').trim() : err.message;
    return { ok: false, reason: `git init/commit failed: ${stderr}` };
  }
  return { ok: true };
}
