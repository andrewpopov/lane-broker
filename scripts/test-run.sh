#!/usr/bin/env sh
# The test files given (default: this shard's share, scripts/test-files.js), several at a time, then the tmp-leak guard
# alone: it checks what every other file left behind, so nothing may still be running beside it (docs/guides/testing.md "Running the tests").
# With LANE_BROKER_RETRY_FAILED=1 (set by scripts/test-shard.sh), a red run re-runs only its failed files, once, when there
# are at most RETRY_MAX of them; a file green on the retry is named on a `test-run: FLAKY` line and the run passes.
# Given files by name, it names those that finished on a `train-ran-files:` line (docs/guides/testing.md "The merge train").
set -e
LAST=tests/zz-tmp-leak-guard.test.js
RETRY_MAX=3
# A test still running after this fails by name (node's --test-timeout, the default for every test and suite with no timeout of its own),
# so a hung test is one red test, not a silent file until the train's 20-minute watchdog. Over 3x the slowest suite without its own timeout (186 s on zirkbot).
TEST_TIMEOUT_MS=${LANE_BROKER_TEST_TIMEOUT_MS:-600000}
files=${*:-$(node scripts/test-files.js)}
rest=$(printf '%s\n' $files | grep -vxF "$LAST" || true)
conc=${LANE_BROKER_TEST_CONCURRENCY:-$(node -e 'const c = Number(process.argv[1]) || 2; console.log(Math.max(1, Math.min(4, Math.floor(c))))' "${LANE_BROKER_CPU_CORES:-}")}
case $0 in /*) here=$(dirname "$0") ;; *) here=./$(dirname "$0") ;; esac
results=$(mktemp)
ran=''
named=$#
finish() {
  rm -f "$results"
  if [ "$named" -gt 0 ] && [ -n "$(echo $ran)" ]; then echo "train-ran-files:" $(printf '%s\n' $ran | sort -u); fi
}
trap finish EXIT

run() {
  run_rc=0
  node --test --test-timeout="$TEST_TIMEOUT_MS" --test-concurrency="$conc" --import ./tests/helpers/hermetic-host.js \
    --test-reporter=spec --test-reporter-destination=stdout \
    --test-reporter="$here/failed-files-reporter.js" --test-reporter-destination="$results" "$@" || run_rc=$?
  ran="$ran $(sed -n 's/^ran //p' "$results")"
  return $run_rc
}

run_all() {
  rc=0
  # shellcheck disable=SC2086 # one path per word; test file names never contain spaces
  [ -z "$rest" ] || run $rest || rc=$?
  [ "$rc" -le 1 ] || return $rc
  case " $(echo $files) " in *" $LAST "*) node --test --test-timeout="$TEST_TIMEOUT_MS" --import ./tests/helpers/hermetic-host.js "$LAST" || rc=1 ;; esac
  return $rc
}

run_all && exit 0 || rc=$?
# A killed runner (137, 143) left files unrun: retrying the failed ones could turn that green.
[ "$rc" -le 1 ] || exit "$rc"
[ "$LANE_BROKER_RETRY_FAILED" = 1 ] || exit 1
retry=$(sed -n 's/^failed //p' "$results" | sort -u | grep -vxF "$LAST" || true)
count=$(printf '%s\n' $retry | grep -c . || true)
if [ "$count" -eq 0 ] || [ "$count" -gt "$RETRY_MAX" ]; then exit 1; fi
echo "test-run: retrying once, the failed files only: $(echo $retry)"
run $retry || exit 1
echo "test-run: FLAKY (red, then green on retry): $(echo $retry)"
