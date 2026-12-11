---
bump: minor
---
`lane run --runner` and `--tag` refuse to enqueue when all matching runners report CPU budgets below the run's minimum claim. The refusal names the largest budget and its runner.
