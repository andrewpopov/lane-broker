---
bump: minor
---
`lane runner block-tests <host> --reason "<why>" [--for <duration>]` stops a pull runner taking new tests until lifted or for a duration, `lane runner allow-tests <host>` lifts it, and `lane runner status` shows who blocked which machine and why. Needs queue migration 020.
