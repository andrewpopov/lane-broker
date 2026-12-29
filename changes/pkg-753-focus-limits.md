---
bump: minor
---
Pull queue: each focus group can have a target and a maximum of running tests (`ld_set_focus_groups(groups, low_hold_s, limits)`, migration 025), so one project cannot take every test place; `ld_focus()` reports `limits` and `running`, and the list takes up to 40 groups. Urgent tests pass a maximum and still go first.
