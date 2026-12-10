---
bump: minor
---
A pull runner admits more than one claim for the same lane key, up to that lane's `maxConcurrent`, which the pull header now carries when it is above 1 (PKG-529). Before this, a runner took only one ticket per lane key, so a repo's sharded PR checks ran one shard per host. Releases #378.
