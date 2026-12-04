#!/usr/bin/env node
import { spawnSync } from 'node:child_process';
import { BOT_VAULT_ENV, LOCK_CONFLICT_EXIT, LOCK_ENV, lockedReexec, lookupBotVault, parseCli, runCli, spawnExec } from './runner-admin-lib.js';

const argv = process.argv.slice(2);
let reexec = null;
let vaultError = null;
try {
  const opts = parseCli(argv);
  if (opts.apply) {
    const needsVault = ['add', 'remove', 'add-submit', 'remove-submit'].includes(opts.command) && process.env[LOCK_ENV] !== opts.host;
    const vault = needsVault ? await lookupBotVault(spawnExec).catch((e) => { vaultError = e; }) : undefined;
    if (!vaultError) reexec = lockedReexec({ argv, host: opts.host, env: vault ? { ...process.env, [BOT_VAULT_ENV]: vault } : process.env });
  }
} catch { /* runCli reports usage errors */ }
if (vaultError) {
  process.stderr.write(`lane-runner-admin: ${vaultError.message}\n`);
  process.exitCode = 1;
} else if (reexec) {
  const child = spawnSync(reexec.cmd, reexec.args, { stdio: 'inherit', env: reexec.env });
  if (child.error) { process.stderr.write(`lane-runner-admin: could not run flock (${child.error.message}); install it with brew install flock\n`); process.exitCode = 1; }
  else if (child.status === LOCK_CONFLICT_EXIT) { process.stderr.write(`lane-runner-admin: another --apply run for this host holds the lock; only one admin may run it at a time\n`); process.exitCode = LOCK_CONFLICT_EXIT; }
  else process.exitCode = child.status ?? 1;
} else {
  process.exitCode = await runCli(argv, { exec: spawnExec });
}
