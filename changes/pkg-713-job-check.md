---
bump: minor
---
`lane job check` and `lane job plan` read a test job made of packages from `.test-packages.json`: check says whether every test file is in exactly one package and the lane fits, plan prints each package's files, limit and command. Neither submits anything.
