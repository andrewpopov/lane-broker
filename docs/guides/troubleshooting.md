---
kind: guide
summary: How a lease is reaped, how an ORPHANED lease is handled and the current-load caveat
---
# Troubleshooting

## ORPHANED handling

A lease is reaped (removed) only when **(the supervisor is dead AND its child
process group is dead AND no recorded descendant is alive) OR the machine's boot id has changed** (a reboot). PID
existence alone never decides this — process start-time is compared against
what was recorded at spawn time, to defeat PID reuse.

If the supervisor dies but the child group is still alive, the lease is
marked **ORPHANED** and is *never* auto-reaped — `lane status` flags it, and
the scheduler continues to treat it as held (see [Scheduling](../reference/scheduling.md)): it blocks
conflicting keys and counts against capacity exactly like a RUNNING lease.
Use `lane cancel <id>` to tear it down: it TERMs the process group, waits a
grace period, KILLs, verifies the group is gone, and only then releases the
lease. This is intentionally conservative: an ORPHANED lease still represents
real, possibly-important, running work.

Ordinary `lane cancel` reports success once it has verified the outcome. If
the lease's supervisor is alive but unresponsive (stopped, starved) and does
not release the lease within its grace period, `lane cancel` exits non-zero
and reports the lease as still held, rather than silently declaring success —
it does not take over killing the group out from under a supervisor that
might still resume and act on its own.

`lane cancel --force-settle <id>` records an orphaned remote attempt as lost locally (result exit 75, reason `force-settled`). The command exits 0 after settlement and refuses attempts with live supervisors or interrupted moves. It makes no runner or pull queue calls, so remote work may continue.

## The current-load caveat

The load gate reads the *current* machine-wide loadavg, not "load this broker
caused." On a heavily loaded machine (many concurrent agent sessions, none of
them going through `lane run`), the broker will refuse every new lane
immediately and keep refusing — correctly, but it cannot repair processes it
did not start. Bringing load back down (stopping stray sessions, `pkill`ing
runaway processes) is a human job; `lane status` shows the current load and
the queue so you know what's waiting and why.
