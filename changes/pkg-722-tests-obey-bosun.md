---
bump: minor
---
With `lanePull.budgetEnforce` true, bosun's grant alone bounds the processors a machine offers for tests, up as well as down: `cpuAdmissionPercent` and `cpuReserveCores` no longer limit them. With no grant or no bosun the `budgetFallback` applies, never the whole machine, and the demand and fallback follow the supervisors' capacity. Nothing changes while `budgetEnforce` is false, its default.
