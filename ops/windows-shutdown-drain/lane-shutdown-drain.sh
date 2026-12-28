#!/bin/bash
# The WSL half of lane-shutdown-drain.ps1 (README.md). Runs as root, started at sign-in and held open: Windows refuses to start new
# processes once a shutdown has begun, so the drain must already have a process waiting for it.
#
# Reads one command per line on stdin: `check` names the agents it would drain; `drain` drains them and exits. EOF exits without draining.
# The runner is found from the live `lane agent` process, never from a fixed account or path: it runs as whatever account and version
# bosun gave it, and `lane drain --shutdown` reaches only the state of the account it runs as.
set -u
PROC=${LANE_BROKER_TEST_PROC_DIR:-/proc}
DRAIN_WAIT_MS=${LANE_SHUTDOWN_DRAIN_WAIT_MS:-30000}
SETTLE_SECONDS=${LANE_SHUTDOWN_SETTLE_SECONDS:-15}

# One pid per line: `<node> <...>/bin/lane.js agent [--root <dir>] [--config <dir>]`, not a one-shot `--check` or `--claimable`.
agents() {
  local dir argv
  for dir in "$PROC"/[0-9]*; do
    argv=()
    { mapfile -d '' -t argv < "$dir/cmdline"; } 2>/dev/null
    [ "${#argv[@]}" -ge 3 ] && [[ ${argv[1]} == */bin/lane.js ]] && [ "${argv[2]}" = agent ] || continue
    [[ " ${argv[*]:3} " == *" --check "* || " ${argv[*]:3} " == *" --claimable "* ]] && continue
    echo "${dir##*/}"
  done
}

owner() { stat -c %u "$PROC/$1"; }

# Drains one agent as its own uid, with its own environment, then waits for it to report every stopped job to the queue.
drain_agent() {
  local dir=$PROC/$1 uid gid node pair home='' root='' i argv env_args=() as=() left deadline
  uid=$(owner "$1") && gid=$(stat -c %g "$dir") && node=$(readlink "$dir/exe") || { echo "agent $1: gone or unreadable"; return 1; }
  mapfile -d '' -t argv < "$dir/cmdline"
  while IFS= read -r -d '' pair; do
    case $pair in
      HOME=*) home=${pair#HOME=}; env_args+=("$pair") ;;
      PATH=*|LANE_BROKER_*) env_args+=("$pair") ;;
    esac
  done < "$dir/environ"
  [ -n "$home" ] || { echo "agent $1: no HOME in its environment"; return 1; }
  root=$home/.cache/lane-broker/remote
  for ((i = 3; i < ${#argv[@]} - 1; i++)); do [ "${argv[i]}" = --root ] && root=${argv[i + 1]}; done
  [ "$uid" = "$(id -u)" ] || as=(setpriv --reuid "$uid" --regid "$gid" --clear-groups)
  (cd / && "${as[@]}" env -i "${env_args[@]}" "$node" "${argv[1]}" drain --shutdown windows-shutdown --root "$root" --wait-ms "$DRAIN_WAIT_MS") </dev/null 2>&1 \
    || { echo "agent $1 (uid $uid): the drain failed"; return 1; }
  # An execution's record goes once the queue has accepted its result; WSL dying before that would cost the queue's 30-minute wait.
  deadline=$((SECONDS + SETTLE_SECONDS))
  while left=$(find "$root/agent/executions" -maxdepth 1 -name '*.json' 2>/dev/null | wc -l); [ "$left" -gt 0 ] && [ "$SECONDS" -lt "$deadline" ]; do sleep 0.5; done
  echo "agent $1 (uid $uid): drained, $left still unreported to the queue"
  [ "$left" -eq 0 ]
}

echo ready
while IFS= read -r line; do
  line=${line%$'\r'}
  pids=$(agents)
  case $line in
    check)
      for pid in $pids; do echo "would drain agent $pid (uid $(owner "$pid"))"; done
      [ -n "$pids" ] || echo 'no lane agent is running'
      ;;
    drain)
      [ -n "$pids" ] || { echo 'no lane agent is running'; exit 3; }
      rc=0; jobs=()
      for pid in $pids; do drain_agent "$pid" & jobs+=($!); done
      for job in "${jobs[@]}"; do wait "$job" || rc=1; done
      exit "$rc"
      ;;
    *) echo "unknown command: $line" ;;
  esac
done
