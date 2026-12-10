---
bump: patch
---
`lane-runner-admin add --repos` refuses a bare repo name (it must be `owner/repo`, `*` or `adhoc`, as tickets carry it), and `status` flags an existing principal that holds one and exits 1.
