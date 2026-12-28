---
bump: patch
---
Tests only: the remote test harness copies one git repository template per test file instead of running `git init` per fixture, the deadline-cancel and lease-key cases end on the event they wait for instead of a fixed sleep, and the `lane runner` usage errors are checked in process with two program starts.
