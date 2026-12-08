---
bump: patch
---
A queued lane is no longer settled as `supervisor-died-while-queued` (exit 75) when only the `/proc/stat` btime boot id drifted (WSL2): a boot change now needs the kernel boot id, otherwise the supervisor liveness check decides (PKG-513).
