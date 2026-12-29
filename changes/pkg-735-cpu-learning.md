---
bump: minor
---
New switch `cpuLearning` (`"off"` by default, live reload). With `"on"`, a run past its first two minutes is counted, for admission and for what a runner offers, at its lane's usual processor use on this machine (p90 of the mean of its last 50 counted runs in 14 days, from 5 runs), never under half its grant and never under its own recent mean. Its CPU limit and grant do not change. The admission log marks such a lease `(learned)`. A pull run that the queue shrank below its request no longer counts as a full grant, here or in history-informed CPU; a pull row written before this version is not counted either.
