---
bump: patch
---
A remote test job's throwaway snapshot repository now stores files without compression, so `git add` takes about a third less time before each job (measured on a 9,768-file, 133 MB repository: about 4.1 s to 2.6 s).
