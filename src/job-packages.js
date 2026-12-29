import fs from 'node:fs';
import path from 'node:path';
import { execFileSync } from 'node:child_process';
import { ConfigError, resolveTicketConfig } from './config.js';
import { buildManifest, scrubbedGitEnv, RemoteIneligibleError } from './remote-manifest.js';
import { excludingPattern } from './remote-exclude.js';
import { resolveTicketResources } from './resources.js';
import { isValidGroupId } from './priority.js';
import { isDispatchKey } from './dispatch-key.js';
import { oversizedWeight, oversizedWeightMessage } from './exclusive.js';
import { ADHOC_REPO, originUrlOf, repoName } from './repo-name.js';

/**
 * PKG-713: a test job made of packages, read from `.test-packages.json` at the repo root. Reads and validates only: nothing here
 * talks to the queue. `lane job check` and `lane job plan` (src/job.js) are its callers.
 */
export const PACKAGE_FILE = '.test-packages.json';
export const MAX_PACKAGES = 8;
export const MAX_LIMIT_MINUTES = 55;
export const PLAIN_LIMIT_MINUTES = 15;
export const MAX_ATTEMPT = 5;
/** A lane whose smallest grant is above this many cores needs a `wide` reason on the job. */
export const NARROW_GRANT_CORES = 2;
/** A full git tree id is 64 hex characters under SHA-256, the longest a key ever carries. */
const LONGEST_TREE_ID = 'f'.repeat(64);
const FILES_ARG = '{files}';
const NAME_RE = /^[A-Za-z0-9._-]+$/;
const TOP_KEYS = ['version', 'inventory', 'jobs'];
const JOB_KEYS = ['lane', 'inventory', 'limitMinutes', 'slow', 'wide', 'command', 'packages', 'parts'];
/** PKG-717: a `parts` job is the repo's gate cut as merge-train cuts it (`shardCommand`, src/gate.js), 2 to MAX_PACKAGES parts. */
const MIN_PARTS = 2;
export const PARTS_NOTE = "parts: the repo's own gate deals out the files; not checked here";
export const partCommand = (command, i, n) => ['env', `TRAIN_SHARD=${i}/${n}`, `TRAIN_SHARDS=${n}`, ...command];
const isPartCount = (value) => Number.isInteger(value) && value >= MIN_PARTS && value <= MAX_PACKAGES;
const PACKAGE_KEYS = ['match', 'limitMinutes', 'slow'];

/** A refusal that is the caller's usage, not the file's content: exit 64. */
export class JobUsageError extends Error {}

const isObject = (value) => value !== null && typeof value === 'object' && !Array.isArray(value);
const isReason = (value) => typeof value === 'string' && value.trim() !== '';
const isPatternList = (value) => Array.isArray(value) && value.length > 0 && value.every((p) => typeof p === 'string' && p !== '');
const unknownKeys = (obj, allowed) => Object.keys(obj).filter((key) => !allowed.includes(key));

/** `*` matches inside one path segment and `**\/` any number of whole directories; no other character is special. */
export function patternRegExp(pattern) {
  let source = '';
  for (let i = 0; i < pattern.length; ) {
    if (pattern.startsWith('**/', i)) {
      source += '(?:[^/]+/)*';
      i += 3;
    } else if (pattern[i] === '*') {
      source += '[^/]*';
      i += 1;
    } else {
      source += pattern[i].replace(/[.+?^${}()|[\]\\]/g, '\\$&');
      i += 1;
    }
  }
  return new RegExp(`^${source}$`);
}

const matcher = (patterns) => {
  const res = patterns.map(patternRegExp);
  return (file) => res.some((re) => re.test(file));
};

export const jobGroup = (repo, job) => `job:${repo}:${job}`;
export const jobKey = ({ repo, job, tree, pkg, attempt }) => `job:${repo}:${job}:${tree}:${pkg}:${attempt}`;

/** The smallest grant a lane accepts, as the pull placement check computes it (src/run-tags.js `checkRunnable`). */
export const smallestGrantCores = ({ cpuCores, minCpuCores }) => (Number.isFinite(minCpuCores) ? Math.min(Math.ceil(minCpuCores), cpuCores) : cpuCores);

function git(root, args) {
  return execFileSync('git', args, { cwd: root, env: scrubbedGitEnv(), encoding: 'utf8', stdio: ['ignore', 'pipe', 'ignore'], maxBuffer: 256 * 1024 * 1024 });
}

/** The checkout root holding `cwd`; a usage error outside one. */
export function checkoutRoot(cwd) {
  try {
    return git(cwd, ['rev-parse', '--show-toplevel']).trim();
  } catch {
    throw new JobUsageError(`${cwd} is not inside a git checkout`);
  }
}

/** `<repo>` of the group and the key: the origin's `owner/name`, as `lane run` stamps it. No such origin is a usage error. */
export function jobRepoName(root) {
  const origin = originUrlOf(root);
  const name = origin === null ? ADHOC_REPO : repoName(origin, { baseDir: root });
  if (name === ADHOC_REPO) throw new JobUsageError(`${root} has no origin with an owner/name; the group and the key are named after it`);
  return name;
}

function limitProblems(where, limit, slow) {
  if (!Number.isInteger(limit) || limit < 1 || limit > MAX_LIMIT_MINUTES) return [`${where}: limitMinutes must be a whole number from 1 to ${MAX_LIMIT_MINUTES}`];
  if (limit > PLAIN_LIMIT_MINUTES && !isReason(slow)) return [`${where}: limitMinutes ${limit} is over ${PLAIN_LIMIT_MINUTES} and needs a "slow" reason`];
  return [];
}

function commandProblems(where, command, parts) {
  if (!Array.isArray(command) || command.length === 0 || !command.every((arg) => typeof arg === 'string' && arg !== '')) return [`${where}: command must be a non-empty array of non-empty strings`];
  if (parts) return command.some((arg) => arg.includes(FILES_ARG)) ? [`${where}: a "parts" job's command has no "${FILES_ARG}"; the repo's gate deals out the files`] : [];
  const whole = command.filter((arg) => arg === FILES_ARG).length;
  if (whole !== 1 || command.some((arg) => arg !== FILES_ARG && arg.includes(FILES_ARG))) return [`${where}: command must have "${FILES_ARG}" exactly once, as a whole argument`];
  return [];
}

const INVENTORY_PROBLEM = `${PACKAGE_FILE}: inventory must be a non-empty array of patterns`;

/** The shape problems of the file's top level; throws JobUsageError when `job` is not one of its jobs. */
function shapeProblems(doc, job) {
  if (!isObject(doc)) return [`${PACKAGE_FILE}: must be a JSON object`];
  const problems = unknownKeys(doc, TOP_KEYS).map((key) => `${PACKAGE_FILE}: unknown key "${key}"`);
  if (doc.version !== 1) problems.push(`${PACKAGE_FILE}: version must be 1`);
  // a missing inventory is a problem only for a `packages` job (loadJob), but a malformed one always is
  if (doc.inventory !== undefined && !isPatternList(doc.inventory)) problems.push(INVENTORY_PROBLEM);
  if (!isObject(doc.jobs)) return [...problems, `${PACKAGE_FILE}: jobs must be an object`];
  if (!Object.hasOwn(doc.jobs, job)) throw new JobUsageError(`unknown job "${job}"; ${PACKAGE_FILE} has: ${Object.keys(doc.jobs).sort().join(', ') || 'none'}`);
  return problems;
}

/** Names and keys of one job and its packages. Every job gets this: an unknown key anywhere fails the file. */
function schemaProblems(job, def, prefix) {
  const where = `job "${job}"`;
  const problems = NAME_RE.test(job) ? [] : [`${where}: a job name is letters, digits, ".", "_" or "-"`];
  if (!isObject(def)) return [...problems, `${where}: must be an object`];
  problems.push(...unknownKeys(def, JOB_KEYS).map((key) => `${where}: unknown key "${key}"`));
  for (const [name, pkg] of Object.entries(isObject(def.packages) ? def.packages : {})) {
    const at = `${prefix}package "${name}"`;
    if (!NAME_RE.test(name)) problems.push(`${at}: a package name is letters, digits, ".", "_" or "-"`);
    if (!isObject(pkg)) problems.push(`${at}: must be an object`);
    else problems.push(...unknownKeys(pkg, PACKAGE_KEYS).map((key) => `${at}: unknown key "${key}"`));
  }
  return problems;
}

/** The values of the selected job. */
function jobProblems(job, def) {
  const where = `job "${job}"`;
  const problems = [];
  if (typeof def.lane !== 'string' || def.lane === '' || def.lane === '--') problems.push(`${where}: lane must be a lane name, not "--" (that ends the flags of \`lane run\`)`);
  if (def.inventory !== undefined && !isPatternList(def.inventory)) problems.push(`${where}: inventory must be a non-empty array of patterns`);
  const parts = def.parts !== undefined;
  problems.push(...limitProblems(where, def.limitMinutes, def.slow), ...commandProblems(where, def.command, parts));
  for (const key of ['slow', 'wide']) if (def[key] !== undefined && !isReason(def[key])) problems.push(`${where}: ${key} must be a non-empty reason`);
  if (parts && def.packages !== undefined) return [...problems, `${where}: has both "parts" and "packages"; a job has one of them`];
  if (parts) return isPartCount(def.parts) ? problems : [...problems, `${where}: parts must be a whole number from ${MIN_PARTS} to ${MAX_PACKAGES}`];
  if (def.packages === undefined) return [...problems, `${where}: needs "packages" or "parts"`];
  if (!isObject(def.packages) || Object.keys(def.packages).length === 0) return [...problems, `${where}: packages must be a non-empty object`];
  if (Object.keys(def.packages).length > MAX_PACKAGES) problems.push(`${where}: has ${Object.keys(def.packages).length} packages; at most ${MAX_PACKAGES}`);
  for (const [name, pkg] of Object.entries(def.packages)) {
    if (!isObject(pkg)) continue;
    const at = `package "${name}"`;
    if (!isPatternList(pkg.match)) problems.push(`${at}: match must be a non-empty array of patterns`);
    if (pkg.slow !== undefined && !isReason(pkg.slow)) problems.push(`${at}: slow must be a non-empty reason`);
    if (pkg.limitMinutes !== undefined) problems.push(...limitProblems(at, pkg.limitMinutes, pkg.slow ?? def.slow));
  }
  return problems;
}

function nameProblems(repo, job, packageNames) {
  const problems = [];
  const group = jobGroup(repo, job);
  if (!isValidGroupId(group)) problems.push(`group "${group}" is not a valid group (at most 128 characters of [A-Za-z0-9._:/-])`);
  const longest = packageNames.reduce((a, b) => (b.length > a.length ? b : a), '');
  const key = jobKey({ repo, job, tree: LONGEST_TREE_ID, pkg: longest, attempt: MAX_ATTEMPT });
  if (!isDispatchKey(key)) problems.push(`package "${longest}": its dispatch key can reach ${key.length} characters; at most 200`);
  return problems;
}

/** Which inventory file each package selects, and the problems of the split. */
function splitFiles(listed, inventory, packages, complete) {
  const inInventory = listed.filter(matcher(inventory));
  const inventorySet = new Set(inInventory);
  const owners = new Map(inInventory.map((file) => [file, []]));
  const problems = [];
  const files = Object.create(null); // a package may be named "__proto__"
  for (const [name, pkg] of Object.entries(packages)) {
    const matched = listed.filter(matcher(pkg.match));
    for (const file of matched.filter((f) => !inventorySet.has(f))) problems.push(`package "${name}": matches ${file}, which is outside the inventory`);
    files[name] = matched.filter((f) => inventorySet.has(f)).sort();
    if (files[name].length === 0) problems.push(`package "${name}": selects no file of the inventory`);
    for (const file of files[name]) owners.get(file).push(name);
  }
  for (const [file, names] of owners) {
    if (names.length === 0 && complete) problems.push(`file ${file}: is in no package`);
    if (names.length > 1) problems.push(`file ${file}: is in ${names.length} packages (${names.join(', ')})`);
  }
  return { files, problems };
}

function laneFacts(root, def, globalCfg) {
  let resolved;
  try {
    // the checkout's own `.lane-broker.json`, never the default branch's (the `LANE_BROKER_CONFIG_FROM=worktree` read)
    resolved = resolveTicketConfig({ cwd: root, lane: def.lane, configRoot: root });
  } catch (err) {
    if (!(err instanceof ConfigError)) throw err;
    return { lane: null, problems: [`lane "${def.lane}": ${err.message}`] };
  }
  const resources = resolveTicketResources({
    weight: resolved.weight,
    cpuCores: resolved.cpuCores,
    minCpuCores: resolved.minCpuCores,
    memoryBytes: resolved.memoryBytes,
    defaultMemoryBytesPerWeight: globalCfg?.defaultMemoryBytesPerWeight,
  });
  const lane = {
    name: resolved.lane,
    smallestGrantCores: smallestGrantCores(resources),
    memoryBytes: resources.memoryBytes,
    perMachine: resolved.maxConcurrent,
    remoteOmitEscapingSymlinks: resolved.remoteOmitEscapingSymlinks,
    remoteExclude: resolved.remoteExclude,
  };
  const problems = [];
  if (!resolved.remote) problems.push(`lane "${lane.name}": is not remote; a job's packages run on runners`);
  if (resolved.exclusive) problems.push(`lane "${lane.name}": is exclusive; an exclusive lane runs locally only`);
  if (oversizedWeight(resolved.weight, globalCfg?.maxLaneWeight, resolved.exclusive)) problems.push(`lane "${lane.name}": ${oversizedWeightMessage(resolved.weight, globalCfg.maxLaneWeight)}`);
  if (resolved.remoteArtifacts !== null) problems.push(`lane "${lane.name}": declares remoteArtifacts; a job's packages return none`);
  if (lane.smallestGrantCores > NARROW_GRANT_CORES && !isReason(def.wide)) {
    problems.push(`lane "${lane.name}": its smallest grant is ${lane.smallestGrantCores} cores, above ${NARROW_GRANT_CORES}; give the job a "wide" reason`);
  }
  return { lane, problems };
}

/** The selected files the runner's snapshot would leave out, each named with why. */
function unsentProblems(root, lane, selected) {
  let manifest;
  try {
    manifest = buildManifest(root, { omitEscapingSymlinks: lane.remoteOmitEscapingSymlinks, exclude: lane.remoteExclude });
  } catch (err) {
    if (!(err instanceof RemoteIneligibleError)) throw err;
    return [`lane "${lane.name}": the snapshot cannot be built (${err.message})`];
  }
  const sent = new Map(manifest.entries.map((entry) => [entry.path, entry]));
  const omitted = new Set(manifest.omittedSymlinks ?? []);
  const problems = [];
  for (const file of selected) {
    const entry = sent.get(file);
    if (entry?.type === 'symlink') {
      // the runner recreates the link itself, so its target has to travel too
      const target = path.posix.join(path.posix.dirname(file), entry.target);
      const steps = `${path.posix.dirname(file)}/${entry.target}`.split('/').filter(Boolean).slice(0, -1);
      const gap = steps.map((_, i) => path.posix.join(...steps.slice(0, i + 1))).find((dir) => dir !== '.' && !manifest.entries.some((e) => e.path.startsWith(`${dir}/`)));
      if (sent.get(target)?.type !== 'file') problems.push(`file ${file}: would not reach the runner (it is a symlink to ${target}, which the snapshot does not hold as a file)`);
      else if (gap !== undefined) problems.push(`file ${file}: would not reach the runner (its symlink passes through ${gap}, which the snapshot does not hold)`);
    }
    if (entry) continue;
    const pattern = lane.remoteExclude ? excludingPattern(lane.remoteExclude, file) : null;
    const why = pattern !== null ? `remoteExclude "${pattern}" drops it` : omitted.has(file) ? 'it is a symlink the snapshot leaves out' : 'it is missing from the working tree';
    problems.push(`file ${file}: would not reach the runner (${why})`);
  }
  return problems;
}

/**
 * Reads and checks one job. `{ problems }` when anything is wrong, else `{ problems: [], repo, group, lane, packages }` with each
 * package's sorted files, limit and expanded command. Throws JobUsageError for a missing or unreadable file, an unknown job and a
 * checkout with no origin.
 */
export function loadJob({ root, job, globalCfg }) {
  let text;
  try {
    text = fs.readFileSync(path.join(root, PACKAGE_FILE), 'utf8');
  } catch (err) {
    throw new JobUsageError(`${path.join(root, PACKAGE_FILE)}: cannot read (${err.code ?? err.message})`);
  }
  let doc;
  try {
    doc = JSON.parse(text);
  } catch (err) {
    return { problems: [`${PACKAGE_FILE}: invalid JSON (${err.message})`] };
  }
  const problems = shapeProblems(doc, job);
  if (!isObject(doc) || !isObject(doc.jobs)) return { problems };
  for (const [name, other] of Object.entries(doc.jobs)) problems.push(...schemaProblems(name, other, name === job ? '' : `job "${name}" `));
  const def = doc.jobs[job];
  if (!isObject(def)) return { problems };
  problems.push(...jobProblems(job, def));

  // each check below runs whenever its own inputs are sound, so one run names every problem
  const repo = jobRepoName(root);
  // a `parts` job: part-1 to part-N, each the job's command behind merge-train's TRAIN_SHARD; no file selection
  const parts = def.parts !== undefined && def.packages === undefined ? (isPartCount(def.parts) ? def.parts : 0) : null;
  const entries = parts !== null ? [] : isObject(def.packages) ? Object.entries(def.packages) : [];
  const names = parts !== null ? Array.from({ length: parts }, (_, i) => `part-${i + 1}`) : entries.map(([name]) => name);
  if (NAME_RE.test(job)) problems.push(...nameProblems(repo, job, names.filter((name) => NAME_RE.test(name))));
  const inventory = def.inventory ?? doc.inventory;
  if (parts === null && def.inventory === undefined && doc.inventory === undefined) problems.push(INVENTORY_PROBLEM);
  let split = null;
  let listing = null;
  const usable = entries.filter(([, pkg]) => isObject(pkg) && isPatternList(pkg.match));
  if (isPatternList(inventory) && usable.length > 0) {
    listing = git(root, ['ls-files', '-z']);
    split = splitFiles(listing.split('\0').filter(Boolean), inventory, Object.fromEntries(usable), usable.length === entries.length);
    problems.push(...split.problems);
  }
  let facts = null;
  if (typeof def.lane === 'string' && def.lane !== '') {
    facts = laneFacts(root, def, globalCfg);
    problems.push(...facts.problems);
  }
  if (split !== null && facts !== null && facts.lane !== null) {
    problems.push(...unsentProblems(root, facts.lane, [...new Set(Object.values(split.files).flat())].sort()));
    if (git(root, ['ls-files', '-z']) !== listing) problems.push('the tracked file list changed during the check; run it again');
  }
  // no file is selected, but a snapshot that cannot be built is still found here
  if (parts !== null && facts !== null && facts.lane !== null) problems.push(...unsentProblems(root, facts.lane, []));
  if (problems.length > 0) return { problems };

  const { remoteOmitEscapingSymlinks, remoteExclude, ...lane } = facts.lane;
  if (parts !== null) {
    const packages = names.map((name, i) => ({ name, files: [], limitMinutes: def.limitMinutes, command: partCommand(def.command, i + 1, parts) }));
    return { problems: [], repo, job, group: jobGroup(repo, job), parts, lane, packages };
  }
  const packages = names.map((name) => {
    const pkg = def.packages[name];
    const command = def.command.flatMap((arg) => (arg === FILES_ARG ? split.files[name] : [arg]));
    return { name, files: split.files[name], limitMinutes: pkg.limitMinutes ?? def.limitMinutes, command };
  });
  return { problems: [], repo, job, group: jobGroup(repo, job), lane, packages };
}
