---
bump: minor
---
With `lanePull.budgetEnforce` on, a runner under bosun whose grant is missing or expired now claims within `lanePull.budgetFallback` (half its standalone figures by default) instead of its whole self, and a claim send whose offer was overtaken by a config or budget change takes nothing new.
