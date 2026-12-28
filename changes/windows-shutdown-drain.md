---
bump: patch
---
The Windows shutdown drain works again. Its WSL half now starts at sign-in, because Windows refuses to start `wsl.exe` once a shutdown has begun, and it drains the account the `lane agent` runs as instead of the signed-in user. Hosts that use it must reinstall both files (`ops/windows-shutdown-drain/README.md`).
