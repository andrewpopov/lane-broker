#!/usr/bin/env sh
# The merge train's command; `shard i/N` below is TRAIN_SHARD. With no argument (PR CI): lint and the tests the change can
# affect (scripts/affected.json), on shard 1 alone; when the selector answers FULL, lint and this shard's share of the suite.
# With `heavy` (top-level `command`, the master verify): this shard's share of the whole suite, then of tests/heavy/.
# A failed install or selector stays infra; only a failed suite prints the train's red line.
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

# Exit 1 without the red line: the train tries elsewhere. A shard that cannot select never guesses while the others use a list.
infra() {
  echo "train-gate.sh: INFRA $*" >&2
  exit 1
}
selected() { printf '%s\n' "$selection" | grep -qxF "$1"; }

heavy=
case "${1:-}" in
  heavy)
    heavy=$(node scripts/test-files.js tests/heavy)
    files="$(node scripts/test-files.js) $heavy"
    step="sh scripts/test-shard.sh" ;;
  '')
    files=$(node scripts/test-files.js)
    if rerun_files; then files=$TRAIN_FAILED_FILES; step="sh scripts/test-shard.sh $(printf '%s\n' "$TRAIN_FAILED_FILES" | grep -v '^$' | tr '\n' ' ')"
    else
      rc=0
      selection=$(node node_modules/@andrewpopov/merge-train/bin/train-affected.js --config scripts/affected.json) || rc=$?
      [ "$rc" = 0 ] || infra "the test selector exited $rc"
      case "$selection" in
        'FULL '*)
          echo "train-gate.sh: $selection"
          if [ -n "$TRAIN_SHARDS" ]; then step="sh scripts/test-shard.sh"
          else step='npm run verify'; fi ;;
        *)
          selected tests/test-requirements-guard.test.js && selected tests/zz-tmp-leak-guard.test.js || infra "the test selector's list lacks a guard"
          case "${TRAIN_SHARD:-1/1}" in
            1/*) files=$selection; step="sh scripts/test-shard.sh $(echo $selection)" ;;
            *) echo "train-gate.sh: shard $TRAIN_SHARD has nothing to do: shard 1 runs the selected tests"; exit 0 ;;
          esac ;;
      esac
    fi ;;
  *) echo "train-gate.sh: unknown tier '$1'" >&2; exit 64 ;;
esac
# A missing capability is infra: exit 78 (any other preflight failure is red) and no `gate FAILED` line, so the train retries elsewhere instead of calling the commit red.
rc=0
# shellcheck disable=SC2086
node scripts/check-requirements.js $files || rc=$?
[ "$rc" = 78 ] && exit 78
[ "$rc" = 0 ] || { echo "gate FAILED: requirements preflight exited $rc"; exit 1; }
run_step() {
  "$@" || {
    echo "gate FAILED: \`$*\` exited non-zero."
    exit 1
  }
}
run_step $step
# One file at a time: they measure the host as much as the code.
[ -z "$heavy" ] || run_step node --test --test-concurrency=1 --import ./tests/helpers/hermetic-host.js $heavy
