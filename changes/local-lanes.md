---
bump: minor
---
`localLanes` (PKG-505): a host with `localExecution: "refused"` still runs the lanes it lists as `<owner>/<repo>/<lane>`, and sends every other lane to a runner as before. The marker file and `LANE_BROKER_LOCAL_EXECUTION=refused` still refuse every lane, a wrong list is set aside with a warning and opens nothing, and `lane status`, `lane capabilities` and `lane doctor --dispatch-only` report the listed lanes. The default empty list changes nothing.
