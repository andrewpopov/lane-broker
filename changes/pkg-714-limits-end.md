---
bump: minor
---
A config overlay can carry an `expiresAt` end time, after which the next reload ignores it with no restart; `lane config effective` warns about an overlay that sets `capacity` or `cpuAdmissionPercent` with no end.
