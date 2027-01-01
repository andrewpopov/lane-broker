# @andrewpopov/lane-broker

A machine-wide **test-lane coordinator**. Agents on a shared laptop run heavy
test suites with no awareness of each other. `lane run` serializes conflicting
lanes, caps how many heavy lanes run at once, and refuses to start new work
while the machine is overloaded, so no agent has to guess. A lane can also run
on a remote runner, through a Postgres queue or over ssh.

The package ships two commands: `lane` and `lane-store` (the snapshot store).
It needs Node 20 or later.

## Install

Install from the fleet registry. The registry flag is required, because the
`@andrewpopov/bosun` dependency is served only there.

On a host with no `lane` yet, there's nothing to pause:

```sh
npm i -g @andrewpopov/lane-broker --registry https://npm.tail615381.ts.net/
```

To upgrade a host that already runs lanes, pause it first. The pause needs a
reason and an end, the trap is set only once the pause is in place, and
nothing is installed when the pause is refused:

```sh
lane pause 'upgrade' --expires 1h && trap 'lane resume' EXIT && \
  npm i -g @andrewpopov/lane-broker --registry https://npm.tail615381.ts.net/
```

Do not run `npm install -g github:owner/repo#tag`. On npm 11.9.0 with node 24 it
can exit 0 and leave a package directory with no `bin/lane.js`. Verify an
install by running `lane --help`, not by reading a version. Upgrade, rollback
and per-host steps are in [operations](docs/guides/operations.md).

## Quick start

```sh
lane run --repo rouge --lane default -- npm test      # queue, wait, exit with the command's code
lane run --repo rouge --lane e2e --detach -- npm run e2e   # print the id and return
lane wait <id> --timeout 5m                           # exit 75 means "waited, not failed"
lane status                                           # lanes, queue, runners
lane cancel <id>
```

Everything after `--` is the command, passed as `argv`. It does not go through a
shell: use `sh -c '...'` for pipes or globbing. The lane names and weights come
from the repo's `.lane-broker.json` ([config](docs/reference/config.md)).

## Documentation

[`docs/README.md`](docs/README.md) is the map. The anchors:

| Question | Doc |
|---|---|
| How do I work in this repo? | [`.agents/project-guidelines.md`](.agents/project-guidelines.md) |
| How is it built? | [`docs/architecture/overview.md`](docs/architecture/overview.md) |
| How is it released, run, rolled back and recovered? | [`docs/guides/operations.md`](docs/guides/operations.md) |
| Every command and flag | [`docs/reference/cli.md`](docs/reference/cli.md) |
| Every config key and environment variable | [`docs/reference/config.md`](docs/reference/config.md) |
| Every exit code | [`docs/reference/exit-codes.md`](docs/reference/exit-codes.md) |

## License

[MIT](./LICENSE)
