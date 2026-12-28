---
bump: patch
---
The Windows shutdown drain works again. Its WSL half now starts at sign-in, because Windows refuses to start `wsl.exe` once a shutdown has begun, and it drains the account the `lane agent` runs as instead of the signed-in user. The agent now gives a job stopped by a host shutdown 8 seconds to upload its log, not 10 minutes, before it tells the queue. A drain somebody set by hand now survives a shutdown drain and the restart after it. Hosts that use it must reinstall both files (`ops/windows-shutdown-drain/README.md`).
