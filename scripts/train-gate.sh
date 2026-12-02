#!/usr/bin/env sh
# The merge train's command. With no argument: lint and the suite (PR CI), or this shard's share of it when the train sets TRAIN_SHARD=i/N. With `heavy`: this shard's share of the scale, perf and soak tests under tests/heavy/,
# which the master verify runs (top-level `command`) so PR CI stays short. A failed
# install stays infra; only a failed suite prints the train's red line.
set -e
export LANE_TEST_REQUIRE_PG=1
npm ci --prefer-offline --no-audit --no-fund

rerun_files() {
  [ "$TRAIN_RERUN_FAILED" = 1 ] && [ -n "$TRAIN_FAILED_FILES" ] || return 1
  printf '%s\n' "$TRAIN_FAILED_FILES" | while IFS= read -r file; do
    case "$file" in
      '') ;;
      *' '* | tests/*/*) return 1 ;;
      tests/*.test.js) [ -f "$file" ] || return 1 ;;
      *) return 1 ;;
    esac
  done
}

case "${1:-}" in
  heavy)
    heavy=$(node scripts/test-files.js tests/heavy)
    files=$heavy
    if [ -z "$heavy" ]; then echo "train-gate.sh: shard ${TRAIN_SHARD:-1/1} holds no heavy files"; step=true
    else step="node --test --test-concurrency=1 --import ./tests/helpers/hermetic-host.js $(echo $heavy)"; fi ;;
  '')
    files=$(node scripts/test-files.js)
    if rerun_files; then files=$TRAIN_FAILED_FILES; step="sh scripts/test-shard.sh $(printf '%s\n' "$TRAIN_FAILED_FILES" | grep -v '^$' | tr '\n' ' ')"
    elif [ -n "$TRAIN_SHARDS" ]; then step="sh scripts/test-shard.sh"
    else step='npm run verify'; fi ;;
  *) echo "train-gate.sh: unknown tier '$1'" >&2; exit 64 ;;
esac
# A missing capability is infra: exit 78 (any other preflight failure is red) and no `gate FAILED` line, so the train retries elsewhere instead of calling the commit red.
rc=0
# shellcheck disable=SC2086
node scripts/check-requirements.js $files || rc=$?
[ "$rc" = 78 ] && exit 78
[ "$rc" = 0 ] || { echo "gate FAILED: requirements preflight exited $rc"; exit 1; }
$step || {
  echo "gate FAILED: \`$step\` exited non-zero."
  exit 1
}
