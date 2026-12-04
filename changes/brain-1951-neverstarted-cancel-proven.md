---
bump: patch
---
Cancelling a lane that was still queued on its runner (never started) now settles as a confirmed cancel at once. Before, the result carried no stop proof, so the submitter waited out `unprovenCancelLostAfterMs` and then reported it lost 75 `cancel-unproven`.
