#!/usr/bin/env sh
# The suite step of `npm run verify`. Split out from package.json's script
# chain because, unlike lint (a single command), running the suite needs
# real shell: try the lane broker first, and only fall back to a direct
# `npm test` when the broker isn't on PATH or we're already inside a lane.
# That conditional can't live in a one-line npm script chain.
set -e

LABEL="${LABEL:-${1:-verify}}"

# Run the suite through the lane broker when it's available, so it goes to a
# pull runner instead of contending with other lanes on this box. Skip the
# broker when we're already inside a lane (the inherited lease is reused per
# docs/reference/history-and-suggest.md "Reentrancy"), or when no `lane` binary is on PATH.
if [ -z "$LANE_BROKER_LEASE" ] && command -v lane >/dev/null 2>&1; then
  # Foreground `lane run` streams the child's stdout/stderr straight through
  # (BRAIN-308), so a failure here is no longer silent and there's nothing to
  # replay -- the default per-id log under lane-broker's own state dir is
  # enough; no need for a scratch --log path here.
  lane run --repo lane-broker --lane verify -- npm test
else
  echo "$LABEL: running npm test directly (no lane broker on PATH, or already inside a lane)"
  npm test
fi
