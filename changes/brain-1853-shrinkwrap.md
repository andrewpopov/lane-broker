---
bump: patch
---
The package ships `npm-shrinkwrap.json` (renamed from `package-lock.json`), so bosun can install it into an account store from a version and integrity pin: bosun refuses a package with dependencies and no shrinkwrap (BRAIN-1853).
