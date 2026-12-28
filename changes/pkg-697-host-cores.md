---
bump: patch
---
CPU admission now measures "how busy is this machine" against every processor on it, not this account's cgroup CPU quota: `cpuReserveCores` and `cpuAdmissionPercent` apply to the host, and our own leases are still held to the quota. On a machine with a CPU quota the budget RISES (12 of 16 CPUs with a reserve of 6: from 6 to 10), so check `cpuReserveCores` in the same step as the upgrade. Unchanged without a quota.
