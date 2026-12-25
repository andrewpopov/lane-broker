---
bump: patch
---
Pull queue: an aged low or medium ticket now ties a high-priority one only after 3 hours, not 1. From 1 hour it still goes ahead of younger low and medium work, so a waiting high is claimed first and no cores are held against it. A high-priority ticket that has waited 10 minutes is claimed oldest first, ahead of the preference for tickets fewer hosts can run. Takes effect when `sql/lane/functions.sql` is applied to the queue database.
