---
bump: patch
---
A pull runner returns a claim its local admission has refused for CPU (`projected-over-budget`) for 5 minutes, as it already did for memory, and the result names what it stalled on (`stalledOn`). On Linux the CPU it offers is now measured from the user manager's cgroups, where its supervisors run local admission, instead of the agent's own.
