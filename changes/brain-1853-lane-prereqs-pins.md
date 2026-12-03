---
bump: minor
---
The lane module's setup installs numpy 2.5.5 and Pillow 13.0.0 from hash-pinned wheels (`pip --require-hashes`, CPython 3.12-3.15 on macOS arm64/x86_64 and linux x86_64, so python3 >= 3.12 is now required), and `--check` reports an installed version that differs from its pin. The Playwright browsers are a manifest param, `browsers` (default `"false"`, passed as `--browsers`); with them on, setup installs the browsers `playwright.lane-runner.txt` names for the pinned version, firefox now among them, and prunes browser builds in the Playwright cache that the pinned version does not install (`--check` reports them, `--apply` deletes them). The README documents running the module from a pinned package on a macOS root daemon (BRAIN-1853).
