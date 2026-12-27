#!/usr/bin/env sh
# The test files given (default: this shard's share, scripts/test-files.js), several at a time, then the tmp-leak guard
# alone: it checks what every other file left behind, so nothing may still be running beside it (docs/guides/testing.md "Running the tests").
# With LANE_BROKER_RETRY_FAILED=1 (set by scripts/test-shard.sh), a red run re-runs only its failed files, once, when there
# are at most RETRY_MAX of them; a file green on the retry is named on a `test-run: FLAKY` line and the run passes.
set -e
LAST=tests/zz-tmp-leak-guard.test.js
RETRY_MAX=3
# A test still running after this fails by name (node's --test-timeout, the default for every test and suite with no timeout of its own),
# so a hung test is one red test, not a silent file until the train's 20-minute watchdog. Over 3x the slowest suite without its own timeout (186 s on zirkbot).
TEST_TIMEOUT_MS=${LANE_BROKER_TEST_TIMEOUT_MS:-600000}
files=${*:-$(node scripts/test-files.js)}
rest=$(printf '%s\n' $files | grep -vxF "$LAST") || [ $? -eq 1 ]
conc=${LANE_BROKER_TEST_CONCURRENCY:-$(node -e 'const c = Number(process.argv[1]) || 2; console.log(Math.max(1, Math.min(4, Math.floor(c))))' "${LANE_BROKER_CPU_CORES:-}")}
case $0 in /*) here=$(dirname "$0") ;; *) here=./$(dirname "$0") ;; esac
failed_list=$(mktemp)
ran_list=$(mktemp)
trap 'rm -f "$failed_list" "$ran_list"' EXIT

run() {
  node --test --test-timeout="$TEST_TIMEOUT_MS" --test-concurrency="$conc" --import ./tests/helpers/hermetic-host.js \
    --test-reporter=spec --test-reporter-destination=stdout \
    --test-reporter="$here/failed-files-reporter.js" --test-reporter-destination="$failed_list" \
    --test-reporter="$here/ran-files-reporter.js" --test-reporter-destination="$ran_list" "$@"
}

run_all() {
  rc=0
  # shellcheck disable=SC2086 # one path per word; test file names never contain spaces
  [ -z "$rest" ] || run $rest || rc=1
  case " $(echo $files) " in *" $LAST "*) node --test --test-timeout="$TEST_TIMEOUT_MS" --import ./tests/helpers/hermetic-host.js "$LAST" || rc=1 ;; esac
  return $rc
}

# The train's quick recheck counts only when the run names its files, so a green one does: those with no test skipped
# ($LAST has no reporter, so is never named). Node reads a pattern as a glob, so an unusual name vouches for nothing.
if run_all; then
  ran=$(printf '%s\n' $files | grep -xF -f "$ran_list" || true)
  case "$*" in '' | *[!A-Za-z0-9._/\ -]*) ;; *) [ -z "$ran" ] || echo "train-ran-files: $(echo $ran)" ;; esac
  exit 0
fi
[ "$LANE_BROKER_RETRY_FAILED" = 1 ] || exit 1
retry=$(sort -u "$failed_list" | grep -vxF "$LAST" || true)
count=$(printf '%s\n' $retry | grep -c . || true)
if [ "$count" -eq 0 ] || [ "$count" -gt "$RETRY_MAX" ]; then exit 1; fi
echo "test-run: retrying once, the failed files only: $(echo $retry)"
run $retry || exit 1
echo "test-run: FLAKY (red, then green on retry): $(echo $retry)"
