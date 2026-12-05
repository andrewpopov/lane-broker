# Release notes for the next version

Don't change the version in `package.json` or `npm-shrinkwrap.json`, and don't edit `CHANGELOG.md`. The merge train owns all three (`.train.json` `release`, PKG-502): a PR that changes them is not landable.

Instead, a PR that changes behaviour adds one file here, any name ending `.md`:

```
---
bump: patch
---
What changed, in a sentence or two, for someone reading the release history.
```

`bump` is `patch` (a fix or an internal change), `minor` (a new feature, option or command) or `major` (a breaking change). When the train lands a batch that holds fragments, it raises the version by the largest bump, writes a `## <version>` section to `CHANGELOG.md` from the fragments (each followed by its PR number), deletes them, tests that tree, pushes it and tags `v<version>`. The registry publishes from the tag.

A test-only, docs-only or config-only PR needs no fragment.
