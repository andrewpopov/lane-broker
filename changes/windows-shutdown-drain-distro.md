---
bump: patch
---
The Windows shutdown drain attaches to WSL. It passed the distro's name in quotes, which `wsl.exe` takes as part of the name, so it logged `WSL_E_DISTRO_NOT_FOUND` every minute and would have drained nothing; `-Check` starts WSL another way and still passed. Reinstall `lane-shutdown-drain.ps1`.
