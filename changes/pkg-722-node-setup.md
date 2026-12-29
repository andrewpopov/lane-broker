---
bump: minor
---
The bosun lane module takes `budgetEnforce` and `budgetFallback` (both default `-`, which changes nothing); `lane node-setup --budget-enforce true|false --budget-fallback <json>` writes `lanePull.budgetEnforce` and `lanePull.budgetFallback` into the runner's broker config together with `memoryReserveBytes`, in one checked write or none. Enforcement without fallback processors is refused, `"false"` switches a machine off, and no machine is switched on by default (PKG-774). Checking a broker config in `node-setup` no longer changes the classes fence in the state dir.
