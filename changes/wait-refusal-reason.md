---
bump: patch
---
`lane wait` of a run refused before the queue now prints the stored reason on stderr (one line, at most 500 characters, URLs, connection values and passwords removed), so it lands in the caller's own output. The exit code is unchanged.
