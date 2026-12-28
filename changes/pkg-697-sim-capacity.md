---
bump: patch
---
The capacity a pull runner reports with a claim no longer includes the cores of a claimed simulation that holds no lease, so the queue does not hold cores for a ticket the runner cannot reach (PKG-697).
