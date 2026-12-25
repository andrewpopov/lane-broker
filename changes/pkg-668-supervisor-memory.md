---
bump: patch
---
- A supervisor now starts with `--max-semi-space-size=1`. One supervisor lives for each lane's whole queue wait and only polls the queue, but on the train's controller 19 of them held about 1.15 GB. In a synthetic poll loop on Node 24 the flag cut anonymous memory from 38 MB to 25 MB. A `--max-semi-space-size` in `NODE_OPTIONS` still wins. (PKG-668)
