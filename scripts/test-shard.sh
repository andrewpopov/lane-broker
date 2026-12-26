#!/usr/bin/env sh
# One merge-train shard: lint, then this shard's files (scripts/test-files.js), run the way `npm test` runs them.
# Given files by name (the train's re-run hint), it then names them on a `train-ran-files:` line, green or red: without
# it the train discards the result. A failed lint, or any exit other than 0 or 1, prints no line, as the files may not have run.
set -e
npm run lint
rc=0
LANE_BROKER_RETRY_FAILED=1 sh scripts/test-run.sh "$@" || rc=$?
if [ $# -gt 0 ] && [ "$rc" -le 1 ]; then echo "train-ran-files: $*"; fi
exit "$rc"
