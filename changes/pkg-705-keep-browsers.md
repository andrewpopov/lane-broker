---
bump: patch
---
A job on a runner no longer deletes other projects' Playwright browsers when it installs its own (PKG-705). The runner sets `PLAYWRIGHT_SKIP_BROWSER_GC=1` unless its environment already sets it.
