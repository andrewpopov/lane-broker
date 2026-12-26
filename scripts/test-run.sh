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
files=$(printf '%s\n' ${*:-$(node scripts/test-files.js)} | sed 's#^\./##')
# node skips a missing file that is named beside an existing one, and passes.
for file in $files; do [ -f "$file" ] || { echo "test-run: no such file $file"; exit 1; }; done
rest=$(printf '%s\n' $files | grep -vxF "$LAST" || true)
conc=${LANE_BROKER_TEST_CONCURRENCY:-$(node -e 'const c = Number(process.argv[1]) || 2; console.log(Math.max(1, Math.min(4, Math.floor(c))))' "${LANE_BROKER_CPU_CORES:-}")}
case $0 in /*) here=$(dirname "$0") ;; *) here=./$(dirname "$0") ;; esac
results=$(mktemp)
ran=''
failed=''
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
  failed="$failed $(sed -n 's/^failed //p' "$results")"
  return $run_rc
}

# Every file given has reported a result since `ran` was last cleared. A killed runner or test file reports none.
all_ran() {
  for file in "$@"; do
    case " $(echo $ran) " in *" $file "*) ;; *) echo "test-run: no result for $file"; return 1 ;; esac
  done
}

rc=0
# shellcheck disable=SC2086 # one path per word; test file names never contain spaces
[ -z "$rest" ] || run $rest || rc=$?
case " $(echo $files) " in *" $LAST "*) run "$LAST" || exit $? ;; esac
[ "$rc" -ne 0 ] || exit 0
# A retry replaces only the results of files that failed, so everything else must have finished.
[ "$rc" -le 1 ] && [ "$LANE_BROKER_RETRY_FAILED" = 1 ] && all_ran $files || exit "$rc"
retry=$(printf '%s\n' $failed | sort -u)
count=$(printf '%s\n' $retry | grep -c . || true)
if [ "$count" -eq 0 ] || [ "$count" -gt "$RETRY_MAX" ]; then exit 1; fi
echo "test-run: retrying once, the failed files only: $(echo $retry)"
first_ran=$ran; ran=''
run $retry && all_ran $retry || { ran="$first_ran $ran"; exit 1; }
ran="$first_ran $ran"
echo "test-run: FLAKY (red, then green on retry): $(echo $retry)"
