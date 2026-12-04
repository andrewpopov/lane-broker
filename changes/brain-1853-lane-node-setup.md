---
bump: minor
---
BRAIN-1853 L-1/L-4: the lane module's setup is now `lane node-setup`, which runs the prerequisites script and then writes the agent config (from the new `laneQueueUrl`, `runnerName` and `rustfsEndpoint` params and the slot files) and, for each repo in the new `repos` param, writes a catalog-style `Host github-<repo>` ssh block (`agent_brain` is `github-agent-brain`) on the `lane-ssh-ro` key and pins GitHub's ed25519 host key. It is idempotent, refuses a missing slot or a conflicting hand-written block by name, and `--check` reports drift.
