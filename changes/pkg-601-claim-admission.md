---
bump: patch
---
A pull agent whose local admission keeps refusing a claimed ticket for memory (60 consecutive polls, about 5 minutes) now returns it to the shared queue through the requeueable finish instead of holding it until cancelled by hand; the claim-time memory figure is pinned to local admission's own rule by a test of the 2.6 GiB, 1 GiB reserve host that stalled on a 2 GiB ticket.
