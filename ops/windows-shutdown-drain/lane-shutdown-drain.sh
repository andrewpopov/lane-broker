#!/bin/bash
# The WSL half of lane-shutdown-drain.ps1 (README.md). Runs as root, started at sign-in and held open: Windows refuses to start new
# processes once a shutdown has begun, so the drain must already have a process waiting for it.
#
# Reads one command per line on stdin: `check` names the agents it would drain; `drain` drains them and exits. EOF exits without draining.
# At start it lifts a shutdown drain left over from this same boot (a cancelled shutdown, or a sign-out WSL survived).
#
# The runner is found from the live `lane agent` process, never from a fixed account or path. Any local account can start a process that
# looks like one, so what is run is only ever run as an unprivileged account that is already running it: never as root, never for a
# process whose real, effective, saved and filesystem uids differ (sudo, a setuid program), with HOME and groups from the account database.
set -u
PROC=${LANE_BROKER_TEST_PROC_DIR:-/proc}
DRAIN_WAIT_MS=${LANE_SHUTDOWN_DRAIN_WAIT_MS:-30000}
SETTLE_SECONDS=${LANE_SHUTDOWN_SETTLE_SECONDS:-15}
# Records whose job the queue may still count as running. FETCHING never started, so its claim goes back to the queue when it expires;
# KILLING and DONE the queue has already settled.
UNSETTLED='"subphase": "(STARTING|SPAWNING|RUNNING|SETTLING|OUTBOX)"'

# The one uid a process has in all four roles, or failure. Root is refused (a test's fake /proc excepted: tests may run as root).
uid_of() {
  local key r e s f
  while read -r key r e s f; do
    [ "$key" = Uid: ] || continue
    [ "$r" = "$e" ] && [ "$r" = "$s" ] && [ "$r" = "$f" ] && { [ "$r" != 0 ] || [ "$PROC" != /proc ]; } && echo "$r" && return 0
    return 1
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
    uid_of "${dir##*/}" >/dev/null || continue
    echo "${dir##*/}"
  done
}

# Sets UID_, NODE, LANE, ROOT, STATE and AS (the command prefix that runs as the agent's account) for agent $1.
resolve() {
  local dir=$PROC/$1 argv cwd gid home config='' path='' pair i broker_home paths
  UID_=$(uid_of "$1") && NODE=$(readlink "$dir/exe") && cwd=$(readlink "$dir/cwd") && mapfile -d '' -t argv < "$dir/cmdline" || return 1
  IFS=: read -r _ _ _ gid _ home _ < <(getent passwd "$UID_") && [ -n "$home" ] || return 1
  LANE=${argv[1]} ROOT=''
  for ((i = 3; i < ${#argv[@]} - 1; i++)); do
    [ "${argv[i]}" = --root ] && ROOT=${ROOT:-${argv[i + 1]}}
    [ "${argv[i]}" = --config ] && config=${config:-${argv[i + 1]}}
  done
  ROOT=${ROOT:-$home/.cache/lane-broker/remote} config=${config:-$home/.config/lane-agent}
  [[ $ROOT == /* ]] || ROOT=$cwd/$ROOT
  [[ $config == /* ]] || config=$cwd/$config
  while IFS= read -r -d '' pair; do [[ $pair == PATH=* ]] && path=${pair#PATH=}; done < "$dir/environ"
  AS=(env -i "HOME=$home" "PATH=${path:-/usr/local/bin:/usr/bin:/bin}")
  [ "$UID_" = "$(id -u)" ] || AS=(setpriv --reuid "$UID_" --regid "$gid" --init-groups --no-new-privs "${AS[@]}")
  # The agent takes these two from its config and sets them inside its own process, so its environment does not show them.
  paths=$(cd / && "${AS[@]}" "$NODE" -e 'const c = JSON.parse(require("fs").readFileSync(process.argv[1] + "/config.json", "utf8")), h = process.env.HOME; console.log((c.stateDir ?? h + "/.cache/lane-broker") + "\n" + (c.brokerHome ?? h + "/.config/lane-broker"))' "$config") || return 1
  STATE=${paths%%$'\n'*} broker_home=${paths#*$'\n'}
  AS+=("LANE_BROKER_STATE=$STATE" "LANE_BROKER_HOME=$broker_home")
}

lane() { (cd / && "${AS[@]}" "$NODE" "$LANE" "$@") </dev/null 2>&1; }

lift_leftover() {
  resolve "$1" || return 0
  "${AS[@]}" grep -qs '"shutdown": true' "$STATE/remote-drain.json" || return 0
  echo "agent $1 (uid $UID_): lifting the drain of a shutdown that did not happen"
  lane undrain
}

# Drains one agent, then waits for it to report every stopped job to the queue: WSL dying before that costs the queue's 30-minute wait.
drain_agent() {
  local records left deadline
  resolve "$1" || { echo "agent $1: gone, or its account or config cannot be read"; return 1; }
  records=$ROOT/agent/executions
  lane drain --shutdown windows-shutdown --root "$ROOT" --wait-ms "$DRAIN_WAIT_MS" || { echo "agent $1 (uid $UID_): the drain failed"; return 1; }
  deadline=$((SECONDS + SETTLE_SECONDS))
  while :; do
    [ -d "$records" ] && [ -r "$records" ] || { echo "agent $1 (uid $UID_): cannot read $records"; return 1; }
    left=$(find "$records" -maxdepth 1 -name '*.json' -exec grep -lE "$UNSETTLED" {} + 2>/dev/null | wc -l)
    [ "$left" -gt 0 ] && [ "$SECONDS" -lt "$deadline" ] || break
    sleep 0.5
  done
  echo "agent $1 (uid $UID_): drained, $left still unreported to the queue"
  [ "$left" -eq 0 ]
}

for pid in $(agents); do lift_leftover "$pid"; done
echo ready
while IFS= read -r line; do
  line=${line%$'\r'}
  pids=$(agents)
  case $line in
    check)
      for pid in $pids; do
        if resolve "$pid"; then echo "would drain agent $pid (uid $UID_, state $STATE)"; else echo "agent $pid: its account or config cannot be read"; fi
      done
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
