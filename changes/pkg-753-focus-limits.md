---
bump: minor
---
Each focus group can have a target and a maximum of running tests: `ld_set_focus_groups(groups, low_hold_s, limits)` (migration 025, up to 40 groups). A group at its max gets no new claim, a group under its target goes first after `urgent`, and `urgent` passes a max. `ld_focus()` returns `limits` and `running`.
