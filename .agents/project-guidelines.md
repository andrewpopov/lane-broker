# lane-broker: project guidelines

<!-- Canonical workspace guidance. CLAUDE.md and AGENTS.md symlink here. -->

`@andrewpopov/lane-broker` is the machine-wide test-lane CLI (`lane run`, `lane status`, `lane wait`) that every other repo's tests go through. Cairn project: `PKG`. Contract and config reference: `README.md` (long; search it by heading, do not read it whole).

## Verify

- `npm run lint` is `node --check` over the sources and `sh -n` over scripts: parse errors only.
- `npm run verify` is lint plus the suite through `lane run --repo lane-broker --lane verify -- npm test`. Lanes: `default`, `verify`, `train`, `pr`.
- Tests: `lane run --repo lane-broker --lane verify -- sh scripts/test-run.sh tests/<file>.test.js` for one file. `npm test` never retries a flaky file; the train's shards do.
- `tests/heavy/` (scale, soak) runs only on master verify via `npm run test:heavy`. Do not run it by hand.
- A test file that needs Postgres starts with `// @requires pg`; `tests/test-requirements-guard.test.js` fails a file tagged wrongly.
- `npm run hooks` once after cloning turns on the pre-push gate (lint only, takes no lane).

## Landing and release

- Land with `train pr add <pr>`; PR CI runs `scripts/train-gate.sh` in 4 shards, batched up to 4 PRs.
- A PR never bumps the version or edits `CHANGELOG.md`. Add `changes/<name>.md` with `bump: patch|minor|major` frontmatter (see `changes/README.md`); the train cuts the version, changelog and `v<version>` tag, and the registry publishes from the tag. Test-, docs- or config-only PRs need no fragment.
- A PR that edits `scripts/train-gate.sh` or `.lane-broker.json` (the `gatePaths`) is not landable by the train; it lands on the operator path.

## Docs

`docs/guides/README.md` indexes the guides (the lane_dispatch database runbook).
