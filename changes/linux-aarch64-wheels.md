---
bump: patch
---
The lane runner's pinned numpy and Pillow wheels now cover manylinux aarch64 (CPython 3.12-3.15), so `runner-prereqs.sh` and the lane child's `bosun setup` succeed on a Linux arm64 node such as the AWS t4g worker; before, pip's `--require-hashes` found no matching wheel and setup failed.
