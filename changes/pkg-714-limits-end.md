---
bump: minor
---
A config overlay can carry an `expiresAt` end time, after which the next reload ignores it with no restart; `lane config effective` warns about an overlay that sets `capacity` or `cpuAdmissionPercent` with no end. With `lanePull.budgetEnforce`, a runner under bosun whose grant is missing or expired claims within the new `lanePull.budgetFallback` (default: half of its standalone budget) instead of its maximum, and a claim send never asks for more than the budget in force at that send.
