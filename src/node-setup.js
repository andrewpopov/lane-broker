import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { spawnSync } from 'node:child_process';
import { isDeepStrictEqual } from 'node:util';
import { fileURLToPath } from 'node:url';
import { writeFileAtomic } from '@andrewpopov/bosun/module';
import { AgentConfigError, loadAgentConfig } from './agent/config.js';
import { denyEntryProblem } from './agent/facts.js';
import { ConfigError, loadEffectiveGlobalConfig } from './config.js';
import { aliasOf, hostKeyState, keyPathOf, knownHostsOf, planSshBlock, repoBlock, sshConfigOf, withPinnedHost } from './ssh-hosts.js';

export const UNSET = '-';
// Not "-", which removes `firstWork`, and not "", which bosun refuses as a param default.
export const KEEP = 'keep';
const USAGE = 'usage: lane node-setup (--check | --dry-run | --apply) [--queue-url <url>] [--runner-name <host>] [--rustfs-endpoint <url>] [--repos <a,b=alias>] [--memory-reserve-bytes <n>] [--cpu-reserve-cores <n>] [--deny <a,b>] [--first-work <json>|-|keep] [--path <dirs>] [--browsers true|false]';
const SLOT_FILES = [['agent-password', 'password'], ['ca', 'ca.pem'], ['rustfs-env', 'rustfs.env']];
const REPO_SLOT = /^[a-z0-9][a-z0-9_-]{0,63}$/;
const ALIAS = /^[A-Za-z0-9][A-Za-z0-9._-]*$/;
const PREREQS = path.join(path.dirname(fileURLToPath(import.meta.url)), '..', 'bosun', 'runner-prereqs.sh');
const FLAGS = { '--queue-url': 'laneQueueUrl', '--runner-name': 'runnerName', '--rustfs-endpoint': 'rustfsEndpoint', '--repos': 'repos', '--memory-reserve-bytes': 'memoryReserveBytes', '--cpu-reserve-cores': 'cpuReserveCores', '--deny': 'deny', '--first-work': 'firstWork', '--path': 'path', '--browsers': 'browsers' };

export function parseNodeSetupArgs(argv) {
  const args = { mode: null, laneQueueUrl: UNSET, runnerName: UNSET, rustfsEndpoint: UNSET, repos: UNSET, memoryReserveBytes: UNSET, cpuReserveCores: UNSET, deny: UNSET, firstWork: KEEP, path: null, browsers: null };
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

/** The `deny` param as the agent config's list: undefined when unset ("-", which removes the key), else the distinct entries or a problem naming the first bad one. */
export function denyOf(param) {
  if (param === UNSET) return { list: undefined };
  const list = [...new Set(param.split(',').map((item) => item.trim()).filter(Boolean))];
  if (list.length === 0) return { problem: `refused: deny ${JSON.stringify(param)} names nothing; give entries or "${UNSET}"` };
  const bad = list.find((entry) => denyEntryProblem(entry) !== null);
  return bad === undefined ? { list } : { problem: `refused: deny entry ${JSON.stringify(bad)} ${denyEntryProblem(bad)}` };
}

/** The `firstWork` param as a change to the agent config: nothing for "keep", a removal for "-", else the parsed JSON, whose shape the agent's loader judges. */
function firstWorkOf(param) {
  if (param === KEEP) return { keep: true };
  if (param === UNSET) return { value: undefined };
  try {
    return { value: JSON.parse(param) };
  } catch {
    return { problem: `refused: firstWork ${JSON.stringify(param)} is not JSON; give a list, "${UNSET}" or "${KEEP}"` };
  }
}

function agentConfigText(args, dir, existing, deny, firstWork) {
  const managed = { runnerName: args.runnerName, laneQueueUrl: args.laneQueueUrl, passwordFile: path.join(dir, 'password'), caFile: path.join(dir, 'ca.pem'), rustfsEnvFile: path.join(dir, 'rustfs.env') };
  const { deny: _held, ...kept } = existing;
  const desired = { ...kept, ...managed, rustfs: { ...existing.rustfs, endpoint: args.rustfsEndpoint }, ...(deny === undefined ? {} : { deny }) };
  if (firstWork.keep) return desired;
  const { firstWork: _replaced, ...rest } = desired;
  return firstWork.value === undefined ? rest : { ...rest, firstWork: firstWork.value };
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
  if (held !== null && kept(held) === true && modeOf(file) === 0o600) return r.ok(`${label} ${file}`);
  if (!apply) return r.problem(`drift: ${label} ${file} ${held === null ? 'is absent' : 'differs'}; --apply writes it`);
  writeFileAtomic(file, text, 0o600);
  return r.say(`wrote: ${label} ${file}`);
}

function brokerConfigProblem(brokerHome, readOnly) {
  const file = path.join(brokerHome, 'config.json');
  try {
    const { config } = loadEffectiveGlobalConfig({ home: brokerHome, readOnly });
    if (config.remoteBlobCache !== true) throw new ConfigError('"remoteBlobCache" must be true: the agent runs a pulled snapshot only from the blob cache');
    return { config };
  } catch (err) {
    if (!(err instanceof ConfigError)) throw err;
    return { problem: `refused: broker config ${file}: ${err.message}; it is not changed` };
  }
}

function agentConfigStep({ args, home, apply, r }) {
  const set = ['laneQueueUrl', 'runnerName', 'rustfsEndpoint'].filter((name) => args[name] !== UNSET);
  if (set.length === 0 && args.firstWork === KEEP) return r.say('skipped: agent config, no queue-url, runner-name or rustfs-endpoint given (a hand-written config stays)');
  const unset = ['laneQueueUrl', 'runnerName', 'rustfsEndpoint'].filter((name) => args[name] === UNSET);
  for (const name of unset) r.problem(`missing: param ${name}, which the agent config needs`);
  const dir = path.join(home, '.config', 'lane-agent');
  const absent = SLOT_FILES.filter(([, name]) => !fs.existsSync(path.join(dir, name)));
  for (const [slot, name] of absent) r.problem(`missing: ${slot} at ${path.join(dir, name)}; bosun credentials put ${slot} < <file>`);
  if (unset.length > 0 || absent.length > 0) return undefined;
  const file = path.join(dir, 'config.json');
  if (fs.lstatSync(file, { throwIfNoEntry: false })?.isSymbolicLink()) return r.problem(`refused: agent config ${file} is a symlink, which the agent will not open; it is not changed`);
  const heldText = readText(file);
  let existing = {};
  try {
    existing = heldText === null ? {} : JSON.parse(heldText);
  } catch {
    existing = null;
  }
  if (existing === null || typeof existing !== 'object' || Array.isArray(existing)) return r.problem(`refused: agent config ${file} is not a JSON object; it is not changed`);
  const brokerHome = existing.brokerHome ?? path.join(home, '.config', 'lane-broker');
  if (typeof brokerHome !== 'string' || !path.isAbsolute(brokerHome)) return r.problem(`refused: agent config ${file}: "brokerHome" must be an absolute path; it is not changed`);
  const broker = brokerConfigProblem(brokerHome, !apply);
  if (broker.problem !== undefined) return r.problem(broker.problem);
  const brokerConfig = broker.config;
  const deny = denyOf(args.deny);
  if (deny.problem !== undefined) return r.problem(`${deny.problem}; agent config ${file} is not changed`);
  const firstWork = firstWorkOf(args.firstWork);
  if (firstWork.problem !== undefined) return r.problem(`${firstWork.problem}; agent config ${file} is not changed`);
  const desired = agentConfigText(args, dir, existing, deny.list, firstWork);
  const problem = candidateProblem(desired, brokerConfig);
  if (problem !== null) return r.problem(`refused: agent config ${file}: ${problem}; it is not changed`);
  if (apply) privateDir(dir);
  return settleFile({ file, text: jsonText(desired), apply, r, label: 'agent config', kept: (held) => isDeepStrictEqual(JSON.parse(held), desired) });
}

const RESERVES = {
  memoryReserveBytes: { valid: (v) => /^(0|[1-9]\d*)$/.test(v) && Number.isSafeInteger(Number(v)), what: 'a non-negative integer number of bytes' },
  cpuReserveCores: { valid: (v) => /^(0|[1-9]\d*)(\.\d+)?$/.test(v) && Number.isFinite(Number(v)), what: 'a finite non-negative decimal number of cores' },
};

// The agent's claim figures subtract the broker config's memoryReserveBytes, its CPU budget cpuReserveCores; under bosun the budget already holds the system reserve, so a node sets them here.
// Every given reserve is validated first and all are written in one go, or none is. A managed CPU reserve also holds the file to mode 0600, owned by this account.
function brokerReservesStep({ args, home, apply, r }) {
  const given = Object.keys(RESERVES).filter((name) => args[name] !== UNSET);
  if (given.length === 0) return r.say('skipped: memoryReserveBytes and cpuReserveCores, not given (the broker config stays)');
  const bad = given.filter((name) => !RESERVES[name].valid(args[name]));
  for (const name of bad) r.problem(`refused: ${name} ${JSON.stringify(args[name])} must be ${RESERVES[name].what}, or "${UNSET}"`);
  if (bad.length > 0) return undefined;
  const want = Object.fromEntries(given.map((name) => [name, Number(args[name])]));
  const strict = given.includes('cpuReserveCores');
  const uid = process.getuid();
  const agentFile = path.join(home, '.config', 'lane-agent', 'config.json');
  let brokerHome = path.join(home, '.config', 'lane-broker');
  const agentText = readText(agentFile);
  if (agentText !== null) {
    let held;
    try {
      held = JSON.parse(agentText);
    } catch {
      held = null;
    }
    if (held === null || typeof held !== 'object' || Array.isArray(held)) return r.problem(`refused: agent config ${agentFile} is not a JSON object, so the broker home is unknown; it is not changed`);
    if (held.brokerHome !== undefined && (typeof held.brokerHome !== 'string' || !path.isAbsolute(held.brokerHome))) return r.problem(`refused: agent config ${agentFile}: "brokerHome" must be an absolute path; it is not changed`);
    brokerHome = held.brokerHome ?? brokerHome;
  }
  const file = path.join(brokerHome, 'config.json');
  const st = fs.lstatSync(file, { throwIfNoEntry: false });
  if (st?.isSymbolicLink()) return r.problem(`refused: broker config ${file} is a symlink; it is not changed`);
  const foreign = strict && st !== undefined && st.uid !== uid;
  if (foreign && !apply) return r.problem(`drift: broker config ${file} is owned by uid ${st.uid}, not ${uid}; --apply rewrites it`);
  let heldText;
  try {
    heldText = readText(file);
  } catch (err) {
    return r.problem(`refused: broker config ${file} is unreadable (${err.code ?? err.message}); it is not changed`);
  }
  let existing = {};
  try {
    existing = heldText === null ? {} : JSON.parse(heldText);
  } catch {
    existing = null;
  }
  if (existing === null || typeof existing !== 'object' || Array.isArray(existing)) return r.problem(`refused: broker config ${file} is not a JSON object; it is not changed`);
  try {
    const { config, sources } = loadEffectiveGlobalConfig({ home: brokerHome, readOnly: !apply });
    // A config.json written here would clear the fence of a classes block that was in force when the file vanished.
    if (heldText === null && config.classesInvalid !== undefined) return r.problem(`refused: broker config ${file} is absent while the class policy is unknown (${config.classesInvalid}); it is not created`);
    const clashes = given.filter((name) => !['config.json', 'default'].includes(sources[name]) && config[name] !== want[name]);
    for (const name of clashes) r.problem(`refused: ${sources[name]} in ${brokerHome} sets ${name} ${config[name]}, which overrides config.json at claim time; change or remove it, or give ${config[name]}`);
    if (clashes.length > 0) return undefined;
  } catch (err) {
    if (!(err instanceof ConfigError)) throw err;
    return r.problem(`refused: broker config ${file}: ${err.message}; it is not changed`);
  }
  const pairs = given.map((name) => `${name} ${want[name]}`).join(', ');
  const loose = strict && st !== undefined && (st.mode & 0o777) !== 0o600;
  if (given.every((name) => existing[name] === want[name]) && !loose && !foreign) return r.ok(`${pairs} in ${file}`);
  if (!apply) return r.problem(`drift: ${given.map((name) => `${name} is ${existing[name] ?? 'unset'}`).join(', ')}${loose ? `, mode is ${(st.mode & 0o777).toString(8)}` : ''} in ${file}, want ${pairs}${strict ? ' at mode 0600' : ''}; --apply writes it`);
  fs.mkdirSync(brokerHome, { recursive: true, mode: 0o700 });
  writeFileAtomic(file, jsonText({ ...existing, ...want }), strict || heldText === null ? 0o600 : modeOf(file));
  return r.say(`wrote: ${pairs} in ${file}`);
}

function sshStep({ args, home, apply, r }) {
  if (args.repos === UNSET) return r.say('skipped: repo read keys, no repos given');
  const items = args.repos.split(',').map((item) => item.trim()).filter(Boolean).map((item) => item.split('='));
  const repos = items.map(([name]) => name);
  const aliases = Object.fromEntries(items.map(([name, alias]) => [name, alias ?? aliasOf(name)]));
  const valid = repos.length > 0 && new Set(repos).size === repos.length && items.every(([name, alias]) => REPO_SLOT.test(name) && (alias === undefined || ALIAS.test(alias)));
  if (!valid) return r.problem(`refused: repos ${JSON.stringify(args.repos)} must be distinct names matching ${REPO_SLOT.source}, each optionally name=<ssh host alias>`);
  const configFile = sshConfigOf(home);
  const linkDangles = fs.lstatSync(configFile, { throwIfNoEntry: false })?.isSymbolicLink() && !fs.existsSync(configFile);
  if (linkDangles) return r.problem(`refused: ${configFile} is a link to nothing; it is not changed`);
  const start = readText(configFile) ?? '';
  let text = start;
  for (const repo of repos) {
    const key = keyPathOf(home, repo);
    const keyStat = fs.lstatSync(key, { throwIfNoEntry: false });
    if (keyStat === undefined) { r.problem(`missing: lane-ssh-ro --name ${repo} at ${key}; bosun credentials put lane-ssh-ro --name ${repo} < <file>`); continue; }
    if (!keyStat.isFile() || (keyStat.mode & 0o777) !== 0o600) { r.problem(`refused: repo ${repo}: ${key} must be a regular file with mode 0600`); continue; }
    const alias = aliases[repo];
    const plan = planSshBlock(text, repoBlock(home, repo, alias), home);
    if (plan.kind === 'conflict') r.problem(`refused: repo ${repo}: ${plan.detail}`);
    else if (plan.kind === 'ok') r.ok(`Host ${alias} in ${configFile}${plan.note ? ` (${plan.note})` : ''}`);
    else {
      text = plan.text;
      if (apply) r.say(`wrote: Host ${alias} in ${configFile}`);
      else r.problem(`drift: Host ${alias} is not in ${configFile}; --apply writes it`);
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

/** Provisions what the lane agent needs under a root bosun: prerequisites, the agent config, repo read-key ssh blocks. Exit 0 when nothing is left to do. */
export function runNodeSetup(args, { home = os.homedir(), out = (line) => process.stdout.write(`${line}\n`), err = (line) => process.stderr.write(`${line}\n`), run = runPrereqs, uid = process.getuid() } = {}) {
  if (uid === 0) {
    err('refusing to run as root: node setup provisions the service user\'s home');
    return 2;
  }
  const apply = args.mode === 'apply';
  const r = reporter(out, err);
  prereqsStep({ args, r, run });
  for (const step of [agentConfigStep, brokerReservesStep, sshStep]) step({ args, home, apply, r });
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
