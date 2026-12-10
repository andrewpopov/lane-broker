---
bump: patch
---
lane-broker no longer pauses claims on systemd older than 254. The scope probe retries without `--expand-environment=no` when `systemd-run` rejects that option (such a systemd never expands `$VAR` in scope argv), and lease and supervisor scopes then omit the flag. Every other probe failure still fails closed.
