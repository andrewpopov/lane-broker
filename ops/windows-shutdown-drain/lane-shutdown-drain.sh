#!/bin/bash
# The WSL half of lane-shutdown-drain.ps1 (README.md). Runs as root, started at sign-in and held open: Windows refuses to start new
# processes once a shutdown has begun, so the drain must already have a process waiting for it.
#
# Usage: lane-shutdown-drain.sh <account>, the account the runner's `lane agent` runs as.
# Reads one command per line on stdin: `check` names the agents it would drain; `drain` drains them and exits. EOF exits without draining.
#
# The agent is found from its live process, so the drain uses the version, paths and state that agent uses. Everything taken from that
# process is run and read as its account, never as root, and always with a time limit.
set -u
PROC=${LANE_BROKER_TEST_PROC_DIR:-/proc}
DRAIN_WAIT_MS=${LANE_SHUTDOWN_DRAIN_WAIT_MS:-30000}
SETTLE_SECONDS=${LANE_SHUTDOWN_SETTLE_SECONDS:-15}

ACCOUNT=${1:-}
IFS=: read -r _ _ ACCOUNT_UID GID _ ACCOUNT_HOME _ < <(getent passwd "$ACCOUNT") && [ -n "$ACCOUNT_HOME" ] || { echo "no such account: '$ACCOUNT'"; exit 2; }
# A test may run as root; the real thing never drains as root.
[ "$ACCOUNT_UID" != 0 ] || [ "$PROC" != /proc ] || { echo 'the runner account may not be root'; exit 2; }

# How many jobs the queue may still count as running. FETCHING never started, so its claim goes back to the queue when it expires;
# KILLING and DONE the queue has already settled. A record that cannot be read is an error; one that has just gone is not.
COUNT_UNSETTLED='
const fs = require("fs"), dir = process.argv[1];
let left = 0;
for (const name of fs.readdirSync(dir).filter((n) => n.endsWith(".json"))) {
  try {
    if (!fs.lstatSync(dir + "/" + name).isFile()) throw new Error(name + " is not a file");
    if (["STARTING", "SPAWNING", "RUNNING", "SETTLING", "OUTBOX"].includes(JSON.parse(fs.readFileSync(dir + "/" + name, "utf8")).subphase)) left += 1;
  } catch (err) { if (err.code !== "ENOENT") throw err; }
}
console.log(left);'
# The agent takes these two from its config and sets them inside its own process, so its environment does not show them.
CONFIG_PATHS='
const c = JSON.parse(require("fs").readFileSync(process.argv[1] + "/config.json", "utf8")), h = process.env.HOME;
console.log((c.stateDir ?? h + "/.cache/lane-broker") + "\n" + (c.brokerHome ?? h + "/.config/lane-broker"));'

# Is process $1 the account's own: all four uids (not sudo or a setuid program), and not in a container that only maps to that uid?
owned() {
  local key r e s f
  [ "$PROC" != /proc ] || { [ "$(readlink "/proc/$1/ns/user")" = "$(readlink /proc/self/ns/user)" ] && [ "$(readlink "/proc/$1/ns/pid")" = "$(readlink /proc/self/ns/pid)" ]; } || return 1
  while read -r key r e s f; do
    [ "$key" != Uid: ] || { [ "$r $e $s $f" = "$ACCOUNT_UID $ACCOUNT_UID $ACCOUNT_UID $ACCOUNT_UID" ]; return; }
  done 2>/dev/null < "$PROC/$1/status"
  return 1
}

# One pid per line: `<node> <...>/bin/lane.js agent [--root <dir>] [--config <dir>]`, not a one-shot `--check` or `--claimable`.
agents() {
  local dir argv
  for dir in "$PROC"/[0-9]*; do
    argv=()
    { mapfile -d '' -t argv < "$dir/cmdline"; } 2>/dev/null
    [ "${#argv[@]}" -ge 3 ] && [[ ${argv[1]} == /*/bin/lane.js ]] && [ "${argv[2]}" = agent ] || continue
    [[ " ${argv[*]:3} " == *" --check "* || " ${argv[*]:3} " == *" --claimable "* ]] && continue
    owned "${dir##*/}" && echo "${dir##*/}"
  done
}

# as <seconds> <command...>: as the runner's account, with a clean environment, killed after that long.
as() {
  local limit=$1 drop=()
  shift
  [ "$ACCOUNT_UID" = "$(id -u)" ] || drop=(setpriv --reuid "$ACCOUNT_UID" --regid "$GID" --init-groups --no-new-privs)
  (cd / && timeout -k 2 "$limit" "${drop[@]}" env -i "${ENV_[@]}" "$@") </dev/null
}

# Sets NODE, LANE, ROOT, STATE and ENV_ for agent $1.
resolve() {
  local dir=$PROC/$1 argv cwd config='' path='' pair i paths
  NODE=$(readlink "$dir/exe") && cwd=$(readlink "$dir/cwd") && mapfile -d '' -t argv < "$dir/cmdline" || return 1
  LANE=${argv[1]} ROOT=''
  for ((i = 3; i < ${#argv[@]} - 1; i++)); do
    [ "${argv[i]}" = --root ] && ROOT=${ROOT:-${argv[i + 1]}}
    [ "${argv[i]}" = --config ] && config=${config:-${argv[i + 1]}}
  done
  ROOT=${ROOT:-$ACCOUNT_HOME/.cache/lane-broker/remote} config=${config:-$ACCOUNT_HOME/.config/lane-agent}
  [[ $ROOT == /* ]] || ROOT=$cwd/$ROOT
  [[ $config == /* ]] || config=$cwd/$config
  while IFS= read -r -d '' pair; do [[ $pair == PATH=* ]] && path=${pair#PATH=}; done < "$dir/environ"
  ENV_=("HOME=$ACCOUNT_HOME" "PATH=${path:-/usr/local/bin:/usr/bin:/bin}")
  paths=$(as 5 "$NODE" -e "$CONFIG_PATHS" "$config") || return 1
  STATE=${paths%%$'\n'*}
  ENV_+=("LANE_BROKER_STATE=$STATE" "LANE_BROKER_HOME=${paths#*$'\n'}")
}

# Drains one agent, then waits for it to report every stopped job to the queue: WSL dying before that costs the queue's 30-minute wait.
drain_agent() {
  local left deadline
  resolve "$1" || { echo "agent $1: gone, or its config cannot be read"; return 1; }
  as $((DRAIN_WAIT_MS / 1000 + 5)) "$NODE" "$LANE" drain --shutdown windows-shutdown --root "$ROOT" --wait-ms "$DRAIN_WAIT_MS" || { echo "agent $1: the drain failed"; return 1; }
  deadline=$((SECONDS + SETTLE_SECONDS))
  while :; do
    left=$(as 5 "$NODE" -e "$COUNT_UNSETTLED" "$ROOT/agent/executions") || { echo "agent $1: cannot read $ROOT/agent/executions"; return 1; }
    [ "$left" -gt 0 ] && [ "$SECONDS" -lt "$deadline" ] || break
    sleep 0.5
  done
  echo "agent $1: drained, $left still unreported to the queue"
  [ "$left" -eq 0 ]
}

echo ready
while IFS= read -r line; do
  line=${line%$'\r'}
  pids=$(agents)
  case $line in
    check)
      for pid in $pids; do
        if resolve "$pid"; then echo "would drain agent $pid ($ACCOUNT, state $STATE)"; else echo "agent $pid: its config cannot be read"; fi
      done
      [ -n "$pids" ] || echo "no lane agent is running as $ACCOUNT"
      ;;
    drain)
      [ -n "$pids" ] || { echo "no lane agent is running as $ACCOUNT"; exit 3; }
      rc=0; jobs=()
      for pid in $pids; do drain_agent "$pid" & jobs+=($!); done
      for job in "${jobs[@]}"; do wait "$job" || rc=1; done
      exit "$rc"
      ;;
    *) echo "unknown command: $line" ;;
  esac
done
