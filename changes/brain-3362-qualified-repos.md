---
bump: patch
---
`lane-runner-admin add --repos` refuses a repo that is not a lowercase `owner/repo`, `*` or `adhoc` (the forms tickets carry), and `status` shows `repo_mode` and, for an enforcing principal holding such a name, prints a PROBLEM line and exits 1.
