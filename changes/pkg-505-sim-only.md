---
bump: minor
---
`localExecution: "sim-only"` (PKG-505): a host runs `class: "sim"` lanes locally as before and treats every other lane as dispatch-only (exit 76/69, no local fallback, `localWindow` and `--local` do not apply). `lane status` and `lane capabilities --json` report the mode.
