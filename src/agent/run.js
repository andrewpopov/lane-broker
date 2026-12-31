import { openAgentCore } from './agent.js';
import { AgentConfigError } from './config.js';
import { brokerConfigReader, claimBlock, claimFigures, claimOnce, drainOwners, drainsOf, factsReporter, firstWorkHold, isDraining, presentTools } from './claims.js';
import { ExecutionDriver } from './execution.js';
import { createS3Client } from '../s3-client.js';
import { Waker } from './waker.js';
import { writeAgentMetrics } from './metrics.js';
import { openBudgetShadow } from './budget.js';
import { userManagerEnv } from '../cpu-limit.js';
import { loadApproaching, sampleDevice, updateDeviceGates } from '../device-gates.js';
import { startSweeper } from './sweeper.js';
import { limitReport } from '../runner-why.js';
import { loadEffectiveGlobalConfig } from '../config.js';
import { readDrainMarkers } from '../state.js';
import { heldDeny } from '../hold-store.js';

export const STOP_SETTLE_MS = 45_000;

const UNKNOWN_DEVICE_SAMPLE = { thermal: {}, power: {}, memory: {}, load: {} };

export const s3ClientOf = ({ endpoint, region, creds }, options = {}) => createS3Client({ endpoint, region, creds, ...options });

const LIVENESS_CALLS = new Set(['ld_claim', 'ld_heartbeat', 'ld_register']);

/**
 * Open the agent core (directories durable, owner taken, registered), adopt every record on disk, and keep claiming: on a NOTIFY hint,
 * every `config.pollMs` (at most 15 s) as the fallback, and again straight after each claim until the queue answers `none`. Whatever wakes
 * the loop, no more than `pollMs` passes between two liveness calls (`ld_claim`, `ld_heartbeat`, `ld_register`): a runner that is draining,
 * outside its window or short of headroom, holding nothing, pings with `ld_register`. An `upgrade` answer stops claiming for good and is
 * logged on every tick; running executions carry on. Stopping leaves running executions running: they outlive the agent. With a textfile
 * directory (`config.metricsTextfileDir`, else bosun's `BOSUN_TEXTFILE_DIR`) a tick writes `lane-agent.prom` there, at most once per `pollMs`.
 *
 * The broker's home and state directory come from `config` and replace whatever the environment says, here and in the lane processes this
 * agent spawns, so a supervisor's minimal environment and an operator's shell behave the same.
 */
export async function startAgent({ remoteRoot, config, version, log = (line) => process.stderr.write(`${line}\n`), figures, draining, now = Date.now, timing, s3 = s3ClientOf(config.rustfs), spawnEnv = process.env, laneBin, Driver = ExecutionDriver, coreOptions = {}, textfileDir = config.metricsTextfileDir ?? process.env.BOSUN_TEXTFILE_DIR, stopSettleMs = STOP_SETTLE_MS, platform = process.platform, driverOptions = {}, tools, deviceSampler = (gates) => sampleDevice(gates, { platform }), budgetOptions = {}, sweepOptions = {} }) {
  const brokerEnv = { LANE_BROKER_HOME: config.brokerHome, LANE_BROKER_STATE: config.stateDir, ...userManagerEnv({ ...process.env, ...spawnEnv }, { platform }) };
  Object.assign(process.env, brokerEnv);
  const readBrokerConfig = brokerConfigReader({ log });
  let budget;
  // Reuse offer samples for reporting. Report-only probes are limited to one per poll interval.
  let reportHost = null;
  let reportHostAt = -Infinity;
  // PKG-723: every offer, an injected one too, is capped under the config it was measured under, read once before the measuring.
  // PKG-722: the supervisors' capacity is read once per offer, and the cap's demand and fallback follow that same reading.
  const claimFiguresOf = async (pending) => {
    const cfg = readBrokerConfig();
    if (figures) return budget.cap(await figures(pending), cfg);
    const host = driver.supervisorHost();
    reportHostAt = now();
    reportHost = host;
    return budget.cap(await claimFigures({ cfg, host, ...pending }), cfg, host);
  };
  const isDrainingNow = draining ?? (() => isDraining(config.stateDir));
  const waker = new Waker();
  let driver;
  let poked = false;
  let lastLivenessAt = now();
  const onCall = (name, args) => {
    if (LIVENESS_CALLS.has(name)) lastLivenessAt = now();
    coreOptions.onCall?.(name, args);
  };
  const core = await openAgentCore({ remoteRoot, config, version, log, onWake: (event) => { poked = true; driver?.poke(event.channel); waker.poke(); }, ...coreOptions, onCall });
  if (core.ld.registered.host !== config.runnerName) {
    await core.close();
    throw new AgentConfigError(`"runnerName" is ${config.runnerName} but the queue registers this login as ${core.ld.registered.host}`);
  }
  budget = openBudgetShadow({ readConfig: readBrokerConfig, records: () => core.table.all(), log, now, ...budgetOptions });
  const laneEnv = { ...spawnEnv, ...brokerEnv };
  // PKG-748: the deny holds of `holds.json` in force, read on each report
  const reportFacts = factsReporter({ ld: core.ld, held: () => heldDeny(config.brokerHome, now()), deny: config.deny ?? [], log });
  const claimTools = tools ?? (() => presentTools({ ld: core.ld, envPath: laneEnv.PATH, report: reportFacts }));
  driver = new Driver({ core, remoteRoot, config, s3, timing, waker, log, spawnEnv: laneEnv, laneBin, draining: () => isDrainingNow() || firstWorkHold(config.firstWork, now()) !== null, now, onScopeChange: () => { poked = true; waker.poke(); }, ...driverOptions });
  driver.adoptAll();
  driver.watchScope();
  // PKG-547: `lane gc` in a child process, hourly, also while draining, outside the schedule or needing an upgrade.
  const sweeper = startSweeper({ remoteRoot, env: laneEnv, log, ...(laneBin ? { laneBin } : {}), ...sweepOptions });
  let stopped = false;
  let upgradeRequired = false;
  const claimAttempts = {};
  let claimed = 0;
  const countClaim = (answer) => { claimAttempts[answer] = (claimAttempts[answer] ?? 0) + 1; };
  let deviceGates = {};
  let deviceSampledAt = -Infinity;
  let deviceSampleError = null;
  let deviceGatesConfig = config.deviceGates;
  let metricsWrittenAt = -Infinity;
  // PKG-601: the last tick's limit report (`lane runner why`); `offered` is what this tick's claim measured, undefined while nothing was.
  let limit = null;
  let limitFailed = false;
  let offered;
  let pacedUntil = null;
  const writeMetrics = (tickAt) => {
    if (!textfileDir || tickAt - metricsWrittenAt < config.pollMs) return;
    metricsWrittenAt = tickAt;
    try {
      writeAgentMetrics(textfileDir, { now: now(), records: core.table.all(), claimed, claimAttempts, listening: core.ld.listening, registered: core.ld.registeredOnConnection, scopeAvailable: driver.scopeAvailable, version, deviceGates, budgetShadow: budget.shadow(), cpuLimit: limit?.cpu });
    } catch (err) {
      log(`metrics: ${err.message}`);
    }
  };
  // PKG-748: while a deny hold may be lost, no new claim; the text is logged once per change. Asked after claimBlock, so a first-work hold still recovers its pending claim.
  let holdsProblem = null;
  const holdsBlock = () => {
    let problem = null;
    try {
      heldDeny(config.brokerHome, now());
    } catch (err) {
      problem = err.message;
    }
    if (problem !== null && problem !== holdsProblem) log(`holds: ${problem}; no new claim until it is repaired`);
    holdsProblem = problem;
    return problem === null ? null : 'holds-unreadable';
  };
  const block = () => stopped ? 'stopping' : driver.scopeBlock() ?? claimBlock({ schedule: config.schedule, stopClaimingBeforeCloseMs: config.stopClaimingBeforeCloseMs, now: now(), draining: isDrainingNow, owners: () => drainOwners(config.stateDir), deviceGates, firstWork: config.firstWork, idle: !core.table.all().some((r) => r.subphase !== 'DONE') }) ?? holdsBlock();

  // PKG-723: a send after its offer was overtaken takes nothing new; the hold is read last.
  // PKG-748: nor does one sent while the refusals in force differ from those last reported, or cannot be read.
  const replayOnly = () => budget.overtaken(readBrokerConfig) || reportFacts.stale() || firstWorkHold(config.firstWork, now()) !== null;

  const reloadDeviceGatesConfig = () => { deviceGatesConfig = readBrokerConfig().deviceGates ?? null; };

  async function refreshDeviceGates() {
    if (now() - deviceSampledAt < config.pollMs) return;
    deviceSampledAt = now();
    reloadDeviceGatesConfig();
    let sample = UNKNOWN_DEVICE_SAMPLE;
    try {
      sample = await deviceSampler(deviceGatesConfig);
      deviceSampleError = null;
    } catch (err) {
      if (err.message !== deviceSampleError) log(`device gates: sampling failed, readings unknown: ${err.message}`);
      deviceSampleError = err.message;
    }
    const sensorWas = deviceGates.memory?.sensor;
    deviceGates = updateDeviceGates(deviceGates, deviceGatesConfig, sample);
    if (deviceGates.memory?.sensor === 'unavailable' && sensorWas !== 'unavailable') log('device gates: memory sensor-unavailable; the gate cannot close on unknown readings and reopens after 3 of them');
  }

  const deviceGateStatus = () => Object.fromEntries(Object.entries(deviceGates).map(([name, { closed, consecutiveOk, reading, sensor }]) => [name, { closed, consecutiveOk, reading, ...(sensor ? { sensor } : {}) }]));

  // PKG-440: a NOTIFY (including the one our own claim raises) starts a tick at once, so while load approaches its limit the pace is one claim per pollMs, not per tick.
  let hotClaimAt = -Infinity;
  async function claimRound() {
    while (!stopped && !upgradeRequired) {
      if (loadApproaching(deviceGates, deviceGatesConfig) && now() - hotClaimAt < config.pollMs) {
        pacedUntil = hotClaimAt + config.pollMs;
        return;
      }
      let answer;
      try {
        answer = await claimOnce({ core, remoteRoot, figures: async (pending) => (offered = await claimFiguresOf(pending)), block, now, replayOnly, tools: claimTools, log });
      } catch (err) {
        if (!stopped) log(`claim: ${err.code ?? ''} ${err.message}`);
        countClaim('error');
        return;
      }
      if (answer.status !== 'skipped') countClaim(answer.status);
      if (answer.status === 'upgrade') upgradeRequired = true;
      else if (answer.status === 'claimed') {
        claimed += 1;
        offered = undefined;
        driver.adopt(answer.execId);
        const claimedAt = now();
        await refreshDeviceGates(); // self-gating: a sample that fell due during a long round is taken before the next claim, so block() and the pacing see it
        if (loadApproaching(deviceGates, deviceGatesConfig)) {
          hotClaimAt = claimedAt;
          pacedUntil = claimedAt + config.pollMs;
          return;
        }
      }
      else return;
    }
  }

  // PKG-601: read-only; a failure is logged once and leaves the limit out of the tick, never the claim path.
  const limitOf = () => {
    try {
      if (now() - reportHostAt >= config.pollMs) {
        reportHostAt = now();
        reportHost = null;
        reportHost = driver.supervisorHost();
      }
      if (!reportHost) return null;
      const grant = budget.enforced(readBrokerConfig());
      const report = limitReport({
        effective: loadEffectiveGlobalConfig({ home: config.brokerHome, readOnly: true }), host: reportHost, grant: grant && { ...grant, expiresAt: budget.grantExpiresAt() },
        offered, registered: core.ld.registered, drains: readDrainMarkers(config.stateDir),
      });
      limitFailed = false;
      return report;
    } catch (err) {
      if (!limitFailed) log(`limit report: ${err.message}`);
      limitFailed = true;
      return null;
    }
  };

  const done = (async () => {
    let pollAt = now();
    let pingAt = 0;
    let pinging = false;
    while (!stopped) {
      if (poked || now() >= pollAt) {
        poked = false;
        const tickAt = now();
        pollAt = tickAt + config.pollMs;
        driver.watchScope();
        await refreshDeviceGates();
        offered = undefined;
        pacedUntil = null;
        if (upgradeRequired) log('UPGRADE REQUIRED: the queue refuses this agent\'s protocol, so no claims are made; update lane-broker and restart the agent');
        else await claimRound();
        const blocked = block() ?? reportFacts.block;
        limit = limitOf();
        // PKG-601: `tickAt` is this tick's own time; a LISTEN failure republishes the tick with a fresh `at` only
        core.tick({ claims: upgradeRequired ? 'stopped: upgrade required' : blocked ? `paused:${blocked}` : 'running', drains: drainsOf(config.stateDir), ...(Object.keys(deviceGates).length ? { deviceGates: deviceGateStatus() } : {}), tickAt: Date.now(), ...(limit ? { limit } : {}), ...(pacedUntil !== null ? { pacing: { reason: 'load-approaching', until: pacedUntil } } : {}) });
        writeMetrics(tickAt);
        budget.heartbeat();
      }
      const lastSignOfLife = () => Math.max(lastLivenessAt, pingAt);
      if (!stopped && !pinging && now() - lastSignOfLife() >= config.pollMs) {
        pingAt = now();
        pinging = true;
        core.ld.register().catch((err) => log(`register ping: ${err.code ?? ''} ${err.message}`)).finally(() => { pinging = false; });
      }
      if (!stopped && !poked) await waker.wait(Math.max(0, Math.min(pollAt, lastSignOfLife() + config.pollMs) - now()));
    }
  })();

  return {
    core, driver, done,
    /** Claims stop at once; in-flight claims and outbox finishes get `stopSettleMs` to settle; running lanes are left running. */
    async stop() {
      sweeper.stop();
      stopped = true;
      waker.poke();
      await driver.close({ settleMs: stopSettleMs });
      await core.close();
      await done;
      await budget.close();
    },
  };
}
