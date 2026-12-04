---
bump: minor
---
`lane --version` and `lane version` print `lane <version>` from the package's own package.json and exit 0, so the fleet toolchain manifest can pin lane by an exact version (BRAIN-1948).
