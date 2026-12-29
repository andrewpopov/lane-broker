---
bump: minor
---
`lane node-setup` takes `--cpu-reserve-cores <n>`, and the bosun `lane` module (revision 5) passes it from the overridable `cpuReserveCores` param, so a node's CPU reserve lives in `bosun.yaml`. It is written with `memoryReserveBytes` in one atomic broker config update, mode 0600, and `--check`/`--dry-run` no longer move the classes fence.
