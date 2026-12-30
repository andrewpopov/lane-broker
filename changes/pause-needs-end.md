---
bump: major
---
A machine pause needs a reason and an end (PKG-747). `lane drain` refuses to run without a reason and `--expires`, and `lane runner block-tests` without `--for`; both refuse a length over the `longest` of kind `machine` in the hold settings (`7d`), for every owner and host. `lane drain --keep` keeps the drain in force after its end, and `lane hold list` lists every drain marker, a keep drain `overdue` once its end has passed. `lane drain --shutdown` and bosun's `lane drain-hook` are unchanged. **Before this version is installed on the Mac that runs the test fixer, change agent_brain's `global/hooks/test-fixer-lane-guard.sh` to pass an end (`lane drain "<reason>" --expires 30m`), or its drain is refused.**
