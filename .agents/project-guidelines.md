# lane-broker: project guidelines

<!-- Canonical workspace guidance. CLAUDE.md and AGENTS.md symlink here. -->

`@andrewpopov/lane-broker` is the machine-wide test-lane CLI (`lane run`, `lane status`, `lane wait`) that every other repo's tests go through, plus the pull runner agent and the `lane-store` snapshot store. Plain JavaScript ES modules, Node 20 or later, no build step. Cairn project: `PKG`.

## Commands and gates

- Lint (parse errors only: `node --check` and `sh -n`): `npm run lint`.
- Full check: `npm run verify`, which is lint plus `lane run --repo lane-broker --lane verify -- npm test`. Lanes: `default`, `verify`, `train`, `pr`.
- One test file: `lane run --repo lane-broker --lane verify -- sh scripts/test-run.sh tests/<file>.test.js`. `npm test` never retries a flaky file; the train's shards do.
- `tests/heavy/` (scale, soak) runs only on the master verify (`npm run test:heavy`). Do not run it by hand.
- A test file that needs Postgres starts with `// @requires pg`; `tests/test-requirements-guard.test.js` fails a file tagged wrongly.
- `npm run hooks` once after cloning turns on the pre-push gate (`npm run verify:fast`, lint only, takes no lane).
- Land with `train pr add <pr>`; PR CI runs `scripts/train-gate.sh` in 4 shards, batched up to 4 PRs.
- A PR never bumps the version or edits `CHANGELOG.md` or `npm-shrinkwrap.json`. Add `changes/<name>.md` with `bump: patch|minor|major` frontmatter ([`changes/README.md`](../changes/README.md)). The train cuts the version, the changelog and the `v<version>` tag, and the registry publishes from the tag. Test-, docs- or config-only PRs need no fragment.
- A PR that edits `scripts/train-gate.sh` or `.lane-broker.json` (the `gatePaths`) is not landable by the train; it lands on the operator path.
- Release, install, upgrade, rollback and recovery: [`docs/guides/operations.md`](../docs/guides/operations.md).

## Architecture rules

There is no `docs/architecture/rules.md`. Read [`docs/architecture/overview.md`](../docs/architecture/overview.md) before you change code. The rules agents break most:

- Processes coordinate only through the state root and its one lock (`src/state.js`). Add no shared memory, no second lock and no daemon the CLI depends on.
- Reach the queue database only through `src/queue-client.js` (submitters) and `src/agent/ld-client.js` (runners), and only through `ld_*` functions.
- A SQL migration only moves forward: add `sql/lane/migrations/NNN-*.sql` numbered with no gap, and keep older `ld_*` call forms working. `lane migrate-scheduler` is one-way for old code.
- A new config key is validated in `src/config.js` and added to [`docs/reference/config.md`](../docs/reference/config.md) in the same change; a new command, flag or exit code goes into `docs/reference/cli.md` and `exit-codes.md`.
- A source file over 1,000 lines (`src/supervisor.js`, `src/scheduler.js`, `src/deps-cache.js`, `src/config.js`, `src/remote-client.js` and others) may only shrink, and splits on next touch.

## Conventions

- Edit JavaScript as JavaScript. Do not port a file to TypeScript as a side effect.
- Test seams are env variables named `LANE_BROKER_TEST_*`. Document one in [`docs/guides/testing.md`](../docs/guides/testing.md).
- A test or hook that shells out to git scrubs its git env first (`tests/git-env-isolation.test.js`).
- Shared standards (tests and lanes, code standards, docs): `~/proj/CLAUDE.md`. This file keeps only what differs.

## Pointers

- Docs map: [`docs/README.md`](../docs/README.md)
- Overview: [`docs/architecture/overview.md`](../docs/architecture/overview.md)
- Operations and runbooks: [`docs/guides/operations.md`](../docs/guides/operations.md), [`docs/guides/`](../docs/guides/README.md)
- CLI, config and exit codes: [`docs/reference/cli.md`](../docs/reference/cli.md), [`config.md`](../docs/reference/config.md), [`exit-codes.md`](../docs/reference/exit-codes.md)
- Consumer contract (what other repos rely on): `knowledge/lane-broker.md` in agent_brain
