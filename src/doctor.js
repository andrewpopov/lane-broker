import fs from 'node:fs';
import path from 'node:path';
import { parseArgs } from 'node:util';
import { parse as parsePgConnectionString } from 'pg-connection-string';
import { AGENT_CONFIG_DIR } from './agent/config.js';
import { agentPaths } from './agent/store.js';
import { brokerHome, isDispatchOnly, loadGlobalConfigOrError, LOCAL_EXECUTION_MARKER, pullConfigured, pullRunners } from './config.js';
import { activeLocalLanes } from './local-eligibility.js';
import { canonicalHostId } from './placement.js';
import { pullServices } from './pull-services.js';
import { QUEUE_PROBE } from './queue-client.js';
import { defaultRemoteRoot } from './remote-runner.js';
import { originUrlOf, repoName } from './repo-name.js';
import { noOnlineRunnerMessage } from './run-tags.js';
import { hostTag } from './runner-readiness.js';

const USAGE = 'usage: lane doctor --dispatch-only [--node <runner>] [--repo <owner/name>]';

/** Which of the three fail-closed sources of `isDispatchOnly` say refused; the check passes on any one, as the refusal does. */
function localExecutionRefused(cfg) {
  const sources = [
    ...(cfg.localExecution === 'refused' ? ['config localExecution "refused"'] : []),
    ...(process.env.LANE_BROKER_LOCAL_EXECUTION === 'refused' ? ['LANE_BROKER_LOCAL_EXECUTION=refused'] : []),
    ...(fs.existsSync(path.join(brokerHome(), LOCAL_EXECUTION_MARKER)) ? [`marker ${path.join(brokerHome(), LOCAL_EXECUTION_MARKER)}`] : []),
  ];
  const listed = activeLocalLanes(cfg); // PKG-505: a host that still runs listed lanes is not dispatch-only
  if (listed.length > 0) return { ok: false, detail: `this host still runs ${listed.join(', ')} itself (localLanes)` };
  return isDispatchOnly(cfg)
    ? { ok: true, detail: sources.join(', ') }
    : { ok: false, detail: `this host would execute lanes itself: set "localExecution": "refused", or create ${path.join(brokerHome(), LOCAL_EXECUTION_MARKER)}` };
}

/** The login lane-runner-admin add-submit makes for a node (ops/runner/runner-admin-lib.js submitRole; a test holds the two equal). */
export const nodeSubmitLogin = (id) => `lane_submit_${id.replaceAll('-', '_')}`;

function nodeId(cfg, node) {
  if (!node) return { error: 'no node identity: pass --node <runner> or run under bosun, which sets BOSUN_NODE' };
  try {
    return { id: canonicalHostId(node, cfg.hostAliases, 'node').id };
  } catch (err) {
    return { error: err.message };
  }
}

async function submitterReachesQueue({ cfg, configError, node, services, options }) {
  if (configError) return { ok: false, detail: configError };
  if (!pullConfigured(cfg)) {
    const gaps = [...(cfg.lanePull?.enabled === true ? [] : ['"lanePull.enabled" is not true']), ...(pullRunners(cfg).length > 0 ? [] : ['"runners" has no pull entry'])];
    return { ok: false, detail: `pull dispatch is not configured: ${gaps.length > 0 ? gaps.join(', ') : services.reason ?? 'a connection key is missing'}` };
  }
  if (!services.available) return { ok: false, detail: `no queue client: ${services.reason}` };
  const login = parsePgConnectionString(cfg.laneQueueUrl).user ?? '(no user)';
  if (node.error) return { ok: false, detail: `cannot tell whether ${login} is this node's login: ${node.error}` };
  if (login !== nodeSubmitLogin(node.id)) return { ok: false, detail: `${login} is not this node's submit login ${nodeSubmitLogin(node.id)}` };
  try {
    const known = await services.queue.knownHosts(options);
    return { ok: true, detail: `${login} answered ld_known_hosts as a submit principal (${known.length} known hosts)` };
  } catch (err) {
    return { ok: false, detail: `${login}: ${err.message}` };
  }
}

async function ownRunnerPlaceable({ node, repo, services, options }) {
  if (node.error) return { ok: false, detail: node.error };
  const { id } = node;
  if (!services.available) return { ok: false, detail: `cannot ask the queue about ${id}: ${services.reason}` };
  const tags = [hostTag(id)];
  try {
    const refusal = noOnlineRunnerMessage(await services.queue.placeableDetail(null, tags, repo, options), tags);
    return refusal === null ? { ok: true, detail: `runner ${id} is online and may claim ${repo}` } : { ok: false, detail: `${refusal} (repo ${repo}; --repo names another)` };
  } catch (err) {
    return { ok: false, detail: `ld_placeable_detail for ${id}: ${err.message}` };
  }
}

/** A submitter must never claim: any pull-agent config or state in its home means it is, or was, a runner too. */
function noPullAgentState({ agentConfigDir, remoteRoot }) {
  const found = [agentConfigDir, agentPaths(remoteRoot).root].filter((dir) => fs.existsSync(dir));
  return found.length === 0
    ? { ok: true, detail: `neither ${agentConfigDir} nor ${agentPaths(remoteRoot).root} exists` }
    : { ok: false, detail: `pull-agent state under this home: ${found.join(', ')}; the node's runner is its own lane agent's login, never the submitter's` };
}

/** BRAIN-1853: read-only checks that this home is a dispatch-only submitter whose node's own runner admits its lanes. */
export async function dispatchOnlyChecks({
  node, repo, cfg, configError = null, servicesFor = pullServices, agentConfigDir = AGENT_CONFIG_DIR, remoteRoot = defaultRemoteRoot(), options = QUEUE_PROBE,
}) {
  const services = servicesFor(cfg);
  const self = nodeId(cfg, node);
  return [
    { name: 'local-execution-refused', ...localExecutionRefused(cfg) },
    { name: 'submit-principal-reaches-queue', ...(await submitterReachesQueue({ cfg, configError, node: self, services, options })) },
    { name: 'own-runner-placeable', ...(await ownRunnerPlaceable({ node: self, repo, services, options })) },
    { name: 'no-pull-agent-state', ...noPullAgentState({ agentConfigDir, remoteRoot }) },
  ];
}

export async function doctorCommand(args, { out = process.stdout, err = process.stderr, env = process.env, cwd = process.cwd(), ...injected } = {}) {
  let values;
  try {
    ({ values } = parseArgs({ args, options: { 'dispatch-only': { type: 'boolean' }, node: { type: 'string' }, repo: { type: 'string' } } }));
  } catch (e) {
    err.write(`lane doctor: ${e.message}\n${USAGE}\n`);
    return { exitCode: 2 };
  }
  if (values['dispatch-only'] !== true) {
    err.write(`lane doctor: --dispatch-only is the only check\n${USAGE}\n`);
    return { exitCode: 2 };
  }
  const { config, error } = loadGlobalConfigOrError();
  const checks = await dispatchOnlyChecks({
    node: values.node ?? env.BOSUN_NODE, repo: values.repo ?? repoName(originUrlOf(cwd), { baseDir: cwd }), cfg: config, configError: error, ...injected,
  });
  for (const check of checks) out.write(`${check.ok ? 'PASS' : 'FAIL'} ${check.name}: ${check.detail}\n`);
  const failed = checks.filter((check) => !check.ok).length;
  out.write(failed === 0 ? 'lane doctor: dispatch-only submitter ready\n' : `lane doctor: ${failed} of ${checks.length} checks failed\n`);
  return { exitCode: failed === 0 ? 0 : 1 };
}
