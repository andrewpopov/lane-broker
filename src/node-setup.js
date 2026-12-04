import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { spawnSync } from 'node:child_process';
import { isDeepStrictEqual } from 'node:util';
import { fileURLToPath } from 'node:url';
import { writeFileAtomic } from '@andrewpopov/bosun/module';
import { AgentConfigError, loadAgentConfig } from './agent/config.js';
import { ConfigError, loadEffectiveGlobalConfig } from './config.js';
import { aliasOf, hostKeyState, keyPathOf, knownHostsOf, planSshBlock, repoBlock, sshConfigOf, withPinnedHost } from './ssh-hosts.js';

export const UNSET = '-';
const USAGE = 'usage: lane node-setup (--check | --dry-run | --apply) [--queue-url <url>] [--runner-name <host>] [--rustfs-endpoint <url>] [--repos <a,b>] [--path <dirs>] [--browsers true|false]';
const SLOT_FILES = [['agent-password', 'password'], ['ca', 'ca.pem'], ['rustfs-env', 'rustfs.env']];
const REPO_SLOT = /^[a-z0-9][a-z0-9_-]{0,63}$/;
const PREREQS = path.join(path.dirname(fileURLToPath(import.meta.url)), '..', 'bosun', 'runner-prereqs.sh');
const FLAGS = { '--queue-url': 'laneQueueUrl', '--runner-name': 'runnerName', '--rustfs-endpoint': 'rustfsEndpoint', '--repos': 'repos', '--path': 'path', '--browsers': 'browsers' };

export function parseNodeSetupArgs(argv) {
  const args = { mode: null, laneQueueUrl: UNSET, runnerName: UNSET, rustfsEndpoint: UNSET, repos: UNSET, path: null, browsers: null };
  for (let i = 0; i < argv.length; i += 1) {
    const flag = argv[i];
    if (flag === '--check' || flag === '--dry-run') args.mode = 'check';
    else if (flag === '--apply') args.mode = 'apply';
    else if (Object.hasOwn(FLAGS, flag) && i + 1 < argv.length) args[FLAGS[flag]] = argv[++i];
    else return null;
  }
  return args.mode === null ? null : args;
}

const jsonText = (value) => `${JSON.stringify(value, null, 2)}\n`;
const readText = (file) => {
  try {
    return fs.readFileSync(file, 'utf8');
  } catch (err) {
    if (err.code === 'ENOENT') return null;
    throw err;
  }
};
const modeOf = (file) => fs.statSync(file).mode & 0o777;
const privateDir = (dir) => {
  fs.mkdirSync(dir, { recursive: true, mode: 0o700 });
  if ((fs.statSync(dir).mode & 0o777) !== 0o700) fs.chmodSync(dir, 0o700);
};

/** One run: `problems` counts what failed or, in check mode, drifted; every step runs so one pass names everything left to do. */
function reporter(out, err) {
  const state = { problems: 0 };
  return { state, ok: (line) => out(`ok: ${line}`), say: out, problem: (line) => { state.problems += 1; err(line); } };
}

function agentConfigText(args, dir, existing) {
  const managed = { runnerName: args.runnerName, laneQueueUrl: args.laneQueueUrl, passwordFile: path.join(dir, 'password'), caFile: path.join(dir, 'ca.pem'), rustfsEnvFile: path.join(dir, 'rustfs.env') };
  return { ...existing, ...managed, rustfs: { ...existing.rustfs, endpoint: args.rustfsEndpoint } };
}

// The candidate goes through the agent's own loader, from a private temp dir, before anything is written.
function candidateProblem(candidate, brokerConfig) {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'lane-node-setup-'));
  try {
    const file = path.join(dir, 'config.json');
    fs.writeFileSync(file, jsonText(candidate), { mode: 0o600 });
    loadAgentConfig({ file, brokerConfig, uid: process.getuid() });
    return null;
  } catch (err) {
    if (err instanceof AgentConfigError || err instanceof ConfigError) return err.message.replace(dir, '<candidate>');
    throw err;
  } finally {
    fs.rmSync(dir, { recursive: true, force: true });
  }
}

function settleFile({ file, text, apply, r, label, kept }) {
  const held = readText(file);
  if (held !== null && kept?.(held) === true && modeOf(file) === 0o600) return r.ok(`${label} ${file}`);
  if (!apply) return r.problem(`drift: ${label} ${file} ${held === null ? 'is absent' : 'differs'}; --apply writes it`);
  writeFileAtomic(file, text, 0o600);
  return r.say(`wrote: ${label} ${file}`);
}

function brokerConfigStep({ home, apply, r }) {
  const brokerHome = path.join(home, '.config', 'lane-broker');
  const file = path.join(brokerHome, 'config.json');
  if (readText(file) === null) {
    if (apply) privateDir(brokerHome);
    settleFile({ file, text: jsonText({ version: 1, remoteBlobCache: true }), apply, r, label: 'broker config' });
    return loadEffectiveGlobalConfig({ home: brokerHome }).config;
  }
  try {
    const { config } = loadEffectiveGlobalConfig({ home: brokerHome });
    if (config.remoteBlobCache !== true) throw new ConfigError('"remoteBlobCache" must be true: the agent runs a pulled snapshot only from the blob cache');
    r.ok(`broker config ${file} is hand-written and valid; it is not changed`);
    return config;
  } catch (err) {
    if (!(err instanceof ConfigError)) throw err;
    r.problem(`refused: broker config ${file}: ${err.message}; it is not changed`);
    return null;
  }
}

function agentConfigStep({ args, home, apply, r }) {
  const set = ['laneQueueUrl', 'runnerName', 'rustfsEndpoint'].filter((name) => args[name] !== UNSET);
  if (set.length === 0) return r.say('skipped: agent config, no queue-url, runner-name or rustfs-endpoint given (a hand-written config stays)');
  const unset = ['laneQueueUrl', 'runnerName', 'rustfsEndpoint'].filter((name) => args[name] === UNSET);
  for (const name of unset) r.problem(`missing: param ${name}, which the agent config needs`);
  const dir = path.join(home, '.config', 'lane-agent');
  const absent = SLOT_FILES.filter(([, name]) => !fs.existsSync(path.join(dir, name)));
  for (const [slot, name] of absent) r.problem(`missing: ${slot} at ${path.join(dir, name)}; bosun credentials put ${slot}`);
  if (unset.length > 0 || absent.length > 0) return undefined;
  const file = path.join(dir, 'config.json');
  const heldText = readText(file);
  let existing = {};
  try {
    existing = heldText === null ? {} : JSON.parse(heldText);
  } catch {
    return r.problem(`refused: agent config ${file} is not valid JSON; it is not changed`);
  }
  const brokerConfig = brokerConfigStep({ home, apply, r });
  if (brokerConfig === null) return undefined;
  const desired = agentConfigText(args, dir, existing);
  const problem = candidateProblem(desired, brokerConfig);
  if (problem !== null) return r.problem(`refused: agent config ${file}: ${problem}; it is not changed`);
  if (apply) privateDir(dir);
  return settleFile({ file, text: jsonText(desired), apply, r, label: 'agent config', kept: (held) => isDeepStrictEqual(JSON.parse(held), desired) });
}

function sshStep({ args, home, apply, r }) {
  if (args.repos === UNSET) return r.say('skipped: repo read keys, no repos given');
  const repos = args.repos.split(',').map((name) => name.trim()).filter(Boolean);
  const bad = repos.find((repo) => !REPO_SLOT.test(repo));
  if (bad !== undefined || new Set(repos).size !== repos.length || repos.length === 0) return r.problem(`refused: repos ${JSON.stringify(args.repos)} must be distinct names matching ${REPO_SLOT.source}`);
  const configFile = sshConfigOf(home);
  const linkDangles = fs.lstatSync(configFile, { throwIfNoEntry: false })?.isSymbolicLink() && !fs.existsSync(configFile);
  if (linkDangles) return r.problem(`refused: ${configFile} is a link to nothing; it is not changed`);
  const start = readText(configFile) ?? '';
  let text = start;
  for (const repo of repos) {
    const key = keyPathOf(home, repo);
    if (!fs.existsSync(key)) { r.problem(`missing: lane-ssh-ro --name ${repo} at ${key}; bosun credentials put lane-ssh-ro --name ${repo}`); continue; }
    const plan = planSshBlock(text, repoBlock(home, repo), home);
    if (plan.kind === 'conflict') r.problem(`refused: repo ${repo}: ${plan.detail}`);
    else if (plan.kind === 'ok') r.ok(`Host ${aliasOf(repo)} in ${configFile}${plan.note ? ` (${plan.note})` : ''}`);
    else {
      text = plan.text;
      if (apply) r.say(`wrote: Host ${aliasOf(repo)} in ${configFile}`);
      else r.problem(`drift: Host ${aliasOf(repo)} is not in ${configFile}; --apply writes it`);
    }
  }
  if (text !== start && apply) {
    fs.mkdirSync(path.dirname(configFile), { recursive: true, mode: 0o700 });
    writeFileAtomic(fs.existsSync(configFile) ? fs.realpathSync(configFile) : configFile, text, 0o600);
  }
  knownHostStep({ home, apply, r });
}

function knownHostStep({ home, apply, r }) {
  const file = knownHostsOf(home);
  const state = hostKeyState(home);
  if (state === 'pinned') return r.ok(`github.com ed25519 host key pinned in ${file}`);
  if (state === 'different') return r.problem(`refused: ${file} holds another ed25519 key, or a certificate authority, for github.com; it is not changed`);
  if (!apply) return r.problem(`drift: github.com ed25519 host key is not in ${file}; --apply pins it`);
  writeFileAtomic(fs.existsSync(file) ? fs.realpathSync(file) : file, withPinnedHost(home), 0o600);
  return r.say(`wrote: github.com ed25519 host key in ${file}`);
}

function prereqsStep({ args, r, run }) {
  const flags = [args.mode === 'apply' ? '--apply' : '--check', ...(args.path === null ? [] : ['--path', args.path]), ...(args.browsers === null ? [] : ['--browsers', args.browsers])];
  const status = run('/bin/bash', [PREREQS, ...flags]);
  if (status !== 0) r.problem(`prerequisites: runner-prereqs.sh ${flags[0]} exited ${status}`);
}

const runPrereqs = (file, argv) => spawnSync(file, argv, { stdio: 'inherit' }).status ?? 1;

/** Provisions what the lane agent needs under a root bosun: prerequisites, agent and broker configs, repo read-key ssh blocks. Exit 0 when nothing is left to do. */
export function runNodeSetup(args, { home = os.homedir(), out = (line) => process.stdout.write(`${line}\n`), err = (line) => process.stderr.write(`${line}\n`), run = runPrereqs, uid = process.getuid() } = {}) {
  if (uid === 0) {
    err('refusing to run as root: node setup provisions the service user\'s home');
    return 2;
  }
  const apply = args.mode === 'apply';
  const r = reporter(out, err);
  prereqsStep({ args, r, run });
  for (const step of [agentConfigStep, sshStep]) step({ args, home, apply, r });
  return r.state.problems === 0 ? 0 : 1;
}

export function nodeSetupCommand(argv) {
  const args = parseNodeSetupArgs(argv);
  if (args === null) {
    process.stderr.write(`${USAGE}\n`);
    return { exitCode: 2 };
  }
  return { exitCode: runNodeSetup(args) };
}
