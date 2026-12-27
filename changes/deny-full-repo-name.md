---
bump: patch
---
A runner's `deny` list takes the full repo name (`repo:<owner>/<name>`, `lane:<owner>/<name>/<lane>`), the name the queue compares. The short form was accepted but never held a ticket back, and is now refused. A runner whose config still holds a short `repo:` or `lane:` entry does not start until the entry is changed or removed; going back to an older version needs the full-name entries removed first.
