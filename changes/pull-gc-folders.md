---
bump: patch
---
`lane pull gc` lists old blobs one `blobs/<ns>/` folder at a time, starting at another folder each hour, so a store that cancels long listings no longer stops the whole blob sweep and one folder that cannot be listed is reported while the others are still swept.
