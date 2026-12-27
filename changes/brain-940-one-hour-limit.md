---
bump: minor
---
Every run is now stopped after 1 hour by default (`deadlineEnforcement: enforce`): exit 124, reason `deadline_exceeded`, with the last output line. The most any run may ask for is 2 hours; a longer `deadlineMs` in a host or repo config, or `--deadline`, is refused. A host names slow lanes in `laneDeadlines`. An exclusive run keeps the deadline it names.
