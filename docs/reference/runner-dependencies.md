---
kind: reference
summary: Dependencies and setup on a runner, and the installed-deps cache
---
# Runner dependencies

### Dependencies and setup on the runner

```json
// .lane-broker.json (the repo)
"lanes": {
  "default": {
    "weight": 2,
    "remote": true,
    "remoteDeps": ["."],
    "remoteSetup": [["npm", "run", "build"]]
  }
}
```

- `remoteDeps`: dirs (relative to the repo root, `.` for the root) whose
  `package-lock.json` the runner installs from with
  `npm ci --no-audit --no-fund`, or from the runner's installed-deps cache
  when it has seen the same lockfile and environment before (below).
- `remoteDepsCache`: `false` opts this lane out of that cache.
- `remoteDepsCacheRootScriptsSafe`: `true` declares that the root lifecycle
  scripts produce reusable dependency trees. In a workspace repository, all
  repository source bytes and executable modes are keyed: a deterministic
  generator may write inside dependency trees when its inputs are entirely
  covered by that key and the keyed install environment. Writes outside those
  trees prevent publication. Custom root scripts are not replayed on a hit;
  their generated dependency output must be complete in the cached tree.
  In a repository without npm workspaces nothing bounds those inputs, so the
  flag also needs `remoteDepsCacheKeyFiles` (below) and the cache refuses
  (`skip`) without it. Scripts reading external state or fetching
  unpinned generator inputs do not satisfy this declaration; leave the flag off.
- `remoteDepsCacheKeyFiles` (PKG-277): a non-empty array of repo-root relative
  files or directories (no absolute path, `..`, `.`/empty segment, backslash,
  trailing slash, duplicate, or anything under `node_modules` or `.git`) whose
  bytes, executable modes and names key the cache, for a lane whose root
  scripts generate code into `node_modules` from known repo files (bewks:
  `prisma/schema.prisma` into `node_modules/.prisma/client`). It requires
  `remoteDepsCacheRootScriptsSafe: true` and may not name a path the lane's
  `remoteExclude` removes (both are config errors); each path must exist in
  the snapshot or the cache skips. A workspace repository whose lock has a
  dependency install script keeps keying the whole source tree and ignores the
  list, unless the lane also sets
  `remoteDepsCacheKeyFilesCoverInstallScripts` (below); without one, the list
  replaces the whole-tree key. The field rides in
  the protocol-2 header only with the safe flag, and the lane is placed only
  on runners advertising `deps-key-files/1` (an older runner would ignore the
  field and key without it); `lane runner prewarm` does not probe, so warm
  such a lane only on upgraded runners.
- `remoteDepsCacheKeyFilesCoverInstallScripts` (BRAIN-926): `true` extends that
  key-files list to a workspace repository whose lockfile has a dependency
  install script, which otherwise keys the whole source tree on every commit.
  It requires `remoteDepsCacheKeyFiles` (and so
  `remoteDepsCacheRootScriptsSafe: true`), and defaults to `false`. Setting it
  is a trust contract: the listed paths must be **every** repository input
  that the root *and* the dependency install scripts read, transitively —
  schemas, generators, config, vendored sources — and no install script may
  read an unkeyed external input (a network fetch of unpinned content, another
  checkout, host state). Anything those scripts read that is not listed, and
  not already in the key (the lockfile, every `package.json`, the install
  environment), can serve a stale cached tree; publication only detects
  *writes* outside dependency trees, never an omitted read. A key path holding
  a symlink below it is refused (`key: null`), because the digest hashes the
  link text rather than its target's bytes. The covered key carries its own
  marker, so it never collides with a non-covered one over the same files.
  The field rides in the protocol-2 header only when the lane sets it *and*
  the chosen runner advertises `deps-key-files/2`; it adds no placement
  requirement, so a `deps-key-files/1` runner still takes the lane and simply
  keys the whole tree. `lane runner prewarm` does not probe and therefore
  never sends it: warming keys the whole tree.
- `remoteSetup`: argv arrays run in the repo root after deps, before the
  command.
- `remoteExclude` (BRAIN-642): an array of at most 64 patterns (each at most 256 characters) naming paths to leave out of
  the remote snapshot to shrink it. `*` stays within one path segment, `**` is a whole segment, and a trailing `/` means
  a directory and everything under it. Excluded files are never read or hashed, and are out of consideration entirely
  (an excluded `.env` is not an ineligibility refusal). No `!`, absolute paths or `..`. A pattern that would exclude
  `.lane-broker.json`, a `remoteDeps` dir's `package.json` or lockfile, or the directory the lane runs in is refused
  (config load, or `lane run` for the working directory). Dispatch prints `lane: remote snapshot excludes N files / X MB
  (pattern: count)` and warns about a pattern that matched nothing. Caveat: the runner's synthetic git repo only sees the
  included files, so a command that needs an excluded file fails remotely. Client-side only; works with any runner.
- `remoteOmitEscapingSymlinks` (BRAIN-334): `true` leaves a tracked symlink
  whose target points outside the repo root (a relative target that climbs
  above it, or any absolute target) out of the snapshot instead of making the
  lane ineligible. Default `false`: such a link keeps the lane local, exactly
  as before. Only those two plain escapes are omitted; a link whose ancestor is
  a symlink, or whose target walks through another symlink entry, still
  refuses. Use it only when the lane's command tolerates the links being absent
  (an agent-brain-style repo whose `projects/*` mirrors point at sibling
  repos). The omission is submitter-side only: the runner never sees the flag
  and still rejects any escaping symlink that arrives in a manifest. Omitted
  paths are logged (`lane: remote snapshot omits N symlink(s) ...`, first 10
  names) and recorded on the history row as `remoteOmittedSymlinks` (count) and
  `remoteOmittedSymlinkNames`. Inherited through `undeclaredLanes.as`.

Both apply only when the lane runs remotely; a local run (including a
fallback) uses the local worktree as it is. A lane with either option
speaks protocol 2 and is only sent to runners that offer it; a lane with
neither speaks protocol 1 exactly as before.

On the runner, deps, setup and the command run as one pipeline under the
ticket's single admission, in one process group, so the CPU/memory grant
and cancellation cover all of them. `npm ci` runs with a controlled
environment: inherited `npm_config_*` and `NODE_ENV` are removed, and the
download cache (`<root>/npm-cache`, integrity-checked by npm and the only
thing reused between runs), user and global npmrc (`<root>/npmrc`,
`<root>/npmrc-global`) belong to the runner. A tracked repo `.npmrc` still
applies. Lifecycle scripts run, as they would locally.

Eligibility is checked on both ends: every deps dir must have a
lockfile, `package-lock.json` or `npm-shrinkwrap.json` but not both (npm would prefer the shrinkwrap), no
tracked files under its `node_modules`, and no two dirs may overlap. On
the client a violation keeps the run local; on the runner (which also
rejects a deps dir that is missing or reached through a symlink) it is a
rejection, which falls back.

A run is green only if the **command** phase exited 0. A failure in deps
or setup is a final red with that exit code — it is not re-run locally,
because the local tree's own dependencies could turn it green — and prints
`lane: remote failed during deps (exit N); this can also be a registry or
network failure on <runner>`.

### Installed-deps cache

`npm ci` costs 25-45 s on every remote run, which dwarfs a short lane. The
runner keeps each installed `node_modules` under
`<root>/deps-cache/<key>/` and a later run with the same key gets a copy of
that tree instead of installing. The cache must never hand a run a different
tree than a fresh `npm ci` would, so it fails closed: anything it cannot
prove reproducible is installed normally and logged as `skip` with the
reason.

- **Eligibility**, per `remoteDeps` dir. The lockfile (`package-lock.json`,
  or `npm-shrinkwrap.json` when present) must be v2 or v3 with a `packages`
  map, and every non-root entry must be a tarball with a valid SRI `integrity` (`sha512-<base64>` etc.; `""` or `"x"` is refused) on a
  registry in `depsCacheRegistries` (default `https://registry.npmjs.org/`),
  a `git+...#<40-hex sha>`, or a `file:*.tgz` with `integrity`. A tarball on
  any other registry is refused naming its origin (`resolves to a registry
  not in depsCacheRegistries`). Matching parses the `resolved` URL and
  compares it to each configured URL by prefix (scheme, host, port, path), so
  `registry.npmjs.org.evil` or `host@evil` never match. `file:` dirs, unresolved entries and anything else are
  refused. An npm-workspace repo (BRAIN-466) is eligible: a `link: true` entry
  whose `resolved` is a plain relative path inside the repo, with a lock entry
  of its own, is accepted; one that is absolute or escapes the repo with `..`
  is refused, as is any path that is not plain (trailing slash, backslash,
  `.`/`..`/empty segment, case alias) or whose real path passes through a
  symlink (checked before every read, copy, move and delete). The
  `workspaces` globs of the root `package.json` are re-discovered on every run
  and must equal the lock's links exactly (empty included, whenever the root
  declares `workspaces`), with unique package names. Only plain segments, `*`
  and `**` are understood: a `!` pattern, any other glob syntax or the object
  form is refused. A workspace with a lifecycle script, `binding.gyp` or lock
  install script is always ineligible, even with `remoteDepsCacheRootScriptsSafe`.
  The key covers the discovered set and each workspace's path, lock entry and
  whole `package.json` (canonical JSON). A source link that dangles but points inside the keyed tree (cairn's `.agent-brain` links, absent on a runner) is keyed by its text, marked dangling; one that dangles outside the tree is still refused (BRAIN-856). A workspace declaring `bin` is refused until its executable links can be restored. In a workspace repo, when a dependency has an install script, or the lane declares root scripts safe, the key also covers repository source bytes and executable modes outside `.git` and `node_modules` (PKG-277: a safe lane with `remoteDepsCacheKeyFiles` and no dependency install script keys only those paths instead; a repo without workspaces keys only its `remoteDepsCacheKeyFiles` and is refused without them; BRAIN-926: a safe lane that also sets `remoteDepsCacheKeyFilesCoverInstallScripts` keys only those paths even with a dependency install script, adds a `key-files-cover` marker so its key cannot collide with a non-covered one, and is refused if a key path holds a symlink below it). Source links escaping that keyed tree are refused; an install that writes outside dependency trees still cannot publish a cache entry.
  The store holds only installed packages, never the workspace symlinks or
  sources, and records which workspaces had a nested `node_modules`: a hit
  recreates each `node_modules/<name>` link (relative, as `npm ci` makes it)
  and restores exactly those trees, and it is refused (so `npm ci` runs) if any
  workspace already has a `node_modules` or a stored tree is missing. An entry with no `resolved` is allowed only when
  an enclosing package bundles it (the parent's `bundleDependencies`, or
  `inDepBundle`) and that parent passes the same checks; a top-level
  bundled entry gets the normal checks. Every root script `npm ci` can run
  (`predependencies`, `dependencies`, `postdependencies`, `preinstall`,
  `install`, `postinstall`, `prepublish`, `preprepare`, `prepare`,
  `postprepare`; from npm 11.9.0's `arborist/reify.js` and `lib/commands/ci.js`)
  must be an exact command on the allowlist (today only
  `git config core.hooksPath .githooks || true`), or the lane must declare
  `remoteDepsCacheRootScriptsSafe: true` under the lifecycle-input contract above.
  Declaring a workspace generator safe requires a cold/warm restore check and
  a changed-input check that verifies regenerated output, not just a cache hit.
- **Key**: sha256 of the lockfile and `package.json` bytes, the `.npmrc` of
  that dir and of the repo root, the bytes of every `file:` tarball the
  lockfile names, the node version, platform and arch, the glibc runtime
  version and `/etc/os-release` `ID` and `VERSION_ID`, the npm version, the
  exact `npm ci` argv, and the WHOLE deps-phase environment (plus the bytes
  of the runner's user/global npmrc). When any lock entry has an install
  script, the first line of `cc --version` and `python3 --version` too (a
  missing tool is a value). Also in the key: npm's effective `ignore-scripts` and
  `script-shell` (asked of `npm config get` in the install's own env and cwd),
  and, for each of `TMPDIR`, `TMP` and `TEMP` BY NAME (`unset`, or the fs
  type and `noexec`/`nosuid`/`nodev`/`ro` of its target; plus the
  `os.tmpdir()` fallback when `TMPDIR` is unset), the filesystem properties of
  the temp dirs (from `/proc/self/mountinfo` on Linux or `mount` on macOS),
  since a build can behave differently where it cannot execute from its temp
  dir. The paths themselves differ per run and are not hashed; they join the
  relocatability scan instead. The variables that differ on every run are
  REMOVED from the environment npm and every script see, not just left out of
  the key: `PWD`, `OLDPWD`, `SHLVL`, `_`, `GIT_CEILING_DIRECTORIES`, systemd's
  per-invocation `INVOCATION_ID`, `JOURNAL_STREAM`, `SYSTEMD_EXEC_PID`,
  `NOTIFY_SOCKET` and `MEMORY_PRESSURE_*`/`LISTEN_*`, logind's `XDG_SESSION_*`,
  and any `LANE_*` (BRAIN-423: left in, they gave every run its own key).
  Every other value is hashed verbatim. Each entry's `meta.json` records a
  digest per key input (`keyParts`, an HMAC under a host-local 0600 secret in
  the store root, never a plain hash), and a miss logs `keydiff=<labels>`
  against the newest entry, so a still-unstable input names itself. Only these named variables reach the install without being
  hashed: authentication (`SSH_AUTH_SOCK`, `SSH_AGENT_PID`, `GIT_SSH`,
  `GIT_SSH_COMMAND`) and ssh per-connection info (`SSH_CONNECTION`,
  `SSH_CLIENT`, `SSH_TTY`). Credentials decide whether a pinned git
  dependency can be fetched, not which commit it is; a pin does not constrain
  what a dependency's own lifecycle scripts generate, so every other `SSH_*`
  variable is hashed like any other. Any other change is a miss.
- **Hit**: the stored tree is COPIED into the work dir (on macOS one APFS
  `clonefile(2)` of the whole tree, then made writable; elsewhere file by file), as private writable files, so nothing a lane does to
  its tree can reach the store. The store itself is read-only. The copy is
  slower than a hardlink farm and is the price of that isolation. Recorded
  install paths are then substituted: the stored copy of each recorded
  file holds placeholder tokens (`@@LANE_PREFIX_<roles>_<nonce>@@`, the
  nonce per entry in `meta.json`) where the install path was, and a restore
  replaces each token, as exact bytes, with the new path of its role (via a
  temp file renamed over the original with its mode kept; symlinks
  re-created with the substituted target). It then verifies that each
  recorded entry held a token and that no file or symlink target anywhere in
  the restored tree still holds a token of that nonce. At store time the
  published copy is verified the same way before it is committed (each
  recorded entry templated, no raw install path or token in any other file). Roles
  that shared a path at store time must still map to one path (else
  `relocation: ambiguous roles`), and every recorded role must exist. A
  failure discards the tree and installs normally, logging
  `deps-cache materialize failed, installing instead: relocation: ...`. `npm ci`
  is skipped, so the allowlisted root scripts (whose effect is on the work
  dir's `.git/config`, not on `node_modules`) are REPLAYED, in npm's order,
  by calling npm's own `@npmcli/run-script` the way `lib/commands/ci.js`
  does, with the install's env plus what `npm ci` adds (`npm_command=ci`,
  `INIT_CWD`, `npm_execpath` and friends; compared against a real `npm ci`).
  Not reproduced are the informational `npm_config_{prefix,global_prefix,
  init_module,noproxy,npm_version,user_agent}` echoes, which no allowlisted
  command reads. Nothing is replayed when npm's effective `ignore-scripts` is
  true, because a miss would not have run them.
- **Miss**: `npm ci` runs exactly as before, then the result is copied into
  the store and published with an atomic rename. Two runs missing on the same
  key at once both install; one publish wins and the other is discarded. The
  tree is NOT published when
  - the install changed a file outside `node_modules` (a hit would skip
    whatever wrote it). The only exception is the one `.git/config` line the
    allowlisted script writes (`hooksPath = .githooks`); a new hook file or
    any other `.git` write is not cached. The synthetic snapshot commit runs
    with `gc.auto=0` and `maintenance.auto=false`, because a snapshot of a few
    thousand files made git start a detached `gc --auto` that rewrote `.git` into the deps phase;
  - npm's own record (`node_modules/.package-lock.json`) lacks a lock entry
    that applies to this platform (`os`, `cpu`, `libc`), as when npm skips an
    optional dependency: `reason=incomplete-optional missing=<names>`;
  - a file names an install path (the work dir, its real path or a per-run
    temp dir) and is not rewritable text: it has a NUL byte, is not valid
    UTF-8, or its extension is not one of `.js .cjs .mjs .ts .json .map
    .prisma .txt .md .sh .yml .yaml` (or a `#!` script under `.bin/`):
    `reason=absolute-install-path-binary file=<rel>`;
  - an occurrence of an install path is not followed by a path terminator
    (`/`, a quote, a backtick, `) ] }`, whitespace, or the end), or is not preceded by a path
    start (start of file, a quote, a backtick, whitespace, `( [ {`), so `/backup/runs/job` and
    `/backup:/runs/job` never count as `/runs/job`; file-name-legal bytes such as `: = ; , \`
    on either side make the tree ambiguous: `reason=absolute-install-path-ambiguous
    file=<rel>`. A symlink target counts only when it is the install path or starts with it
    plus `/`.

    **Accepted residual:** only `/` and NUL are illegal in file names, so no byte rule can
    prove that `"/backup /runs/job/x"` names the install path rather than a directory called
    `backup ` (trailing space). The prefixes matched are the run's own per-ticket paths
    (`.../remote/tickets/<id>/work` and its temp dirs), which text only contains when it was
    generated from that path, so this case cannot arise from content not written for that run.

  Build leftovers that name the install path but are never loaded are
  neither scanned nor stored, and only these exact ones: under `<pkg>/build/`
  with `<pkg>/binding.gyp` beside it, `Makefile`, `binding.Makefile`,
  `*.target.mk`, `config.gypi`, `gyp-mac-tool`, `Release|Debug/.deps` and
  `Release|Debug/obj.target` (`build/deps/`, `build/Release/*.node` and the
  rest stay); and node-gyp's own `__pycache__` under `pylib/` where each
  `.pyc` has its `.py` beside it; and `node_modules/.cache/jiti`
  (the root one or a workspace's own: jiti's transpile cache, written when a
  postinstall such as `prisma generate` loads a `.ts` config), which embeds the
  work dir in forms the scan cannot bound. It is not scanned, stored or counted in
  the entry's size, so a hit has no `node_modules/.cache/jiti` and jiti rebuilds it.
  The list is an allowlist of caches that are pure and self-regenerating; any other
  `.cache` entry may hold data a package's runtime reads, so it is scanned and
  stored like any file. A symlink pointing into a pruned path of any published tree (the root or a workspace)
  skips the cache (`reason=symlink-into-pruned-or-unresolvable`); every symlink is resolved with `realpath`, and one that leaves the tree or does not resolve is refused too (unless its text names an install path, which relocation handles). `npm rebuild`
  still works, as it runs `node-gyp rebuild`, which configures again.

  Every other tree that names an install path in text files or symlinks is
  published anyway (conda-style relocation, what Prisma's generated client
  needs): the decision is made once, here, against the original tree. Each
  occurrence in the stored copy becomes a placeholder token, and the places
  are recorded in `meta.json` (`relocation`: `nonce`, `prefixes` as
  `{ roles, path }` with roles sharing a path in one group, `entries` as
  `{ relPath, kind: text | symlink }`). Every file is scanned, large ones in
  chunks; a fresh nonce is drawn if the tree already holds the token text.

  The run still uses its own tree in every case, and the log says why.
- **Leases and eviction**: least recently used first, whenever a publish, a
  lease release or `lane gc` (the agent's hourly sweep) finds the store over
  its bound. The bound (PKG-816) is the smallest of `remoteDepsCacheMaxBytes`
  (runner global config, default 10 GiB, the upper bound), 20% of the store's
  disk, and what leaves 5 GiB of that disk free; a disk that cannot be read
  leaves `remoteDepsCacheMaxBytes` alone. When a removal frees less than the
  entry's recorded size (cloned blocks) and the disk is still under 5 GiB
  free, the trim reads the disk again and goes on, at most four rounds. A run
  holds a lease on its key until its pipeline ends; taking and dropping a
  lease, and choosing and quarantining eviction victims, each happen under the
  broker lock, so a lease either protects its key or finds it already gone (a
  miss). An unreadable lease, or a `leases` folder that cannot be read, counts
  as live; one left by a dead process is ignored. A half-finished set
  (`.tmp-<pid>-*`) goes in the next trim once its process is dead or it is
  older than the boot.
- **Where the store is** (PKG-816): `<root>/deps-cache` of the runner whose
  `tickets/<id>` the run is in; `pipeline.json` names no store path. A store
  that is a link or lies outside the root, a linked entry or a linked `leases`
  folder is refused: nothing in it is written or deleted, by a publish, a
  lease, its release or `lane gc`. A refused entry is not counted towards the
  bound. The run itself goes on without the store.
- **Config** (runner machine's global config): `remoteDepsCache` (default
  `true`), `remoteDepsCacheMaxBytes`, and `depsCacheRegistries` (BRAIN-1010:
  a non-empty array of `https://` registry URLs ending in `/`, no credentials,
  query or fragment; default `["https://registry.npmjs.org/"]`; a bad entry is
  a config error). To cache a private registry add it beside npmjs, e.g.
  `"depsCacheRegistries": ["https://registry.npmjs.org/", "https://npm.tail615381.ts.net/"]`.
  The package ships only the npmjs default; a fleet's private registry is
  runner config, so the package stays generic. The list is an eligibility gate,
  not key material: the lock's `integrity` pins the tarball bytes, so the same
  lock yields the same tree whichever allowlisted host served it, and changing
  the list never invalidates existing entries. A lane's `remoteDepsCache: false`
  opts that lane out.
- **Install locale** (BRAIN-429): the dependency install (`npm ci` and the
  install-time checks) runs with every `LC_*` and `LANG` removed and `LC_ALL`
  pinned to `C.UTF-8` (plain `C` on a host whose `locale -a` lacks it), and the
  pinned value is hashed as `install-locale`, so submitters with different
  locales share a key. The lane's own command still gets the submitter's locale.
- **Observability**: the run logs `deps-cache hit|miss key=<12 hex> dir=<d>
  ms=<n>` (`skip` when caching is off or refused, with a reason), and the
  result and history row carry `depsCache` (`hit`, `miss` or `skip`) and
  `depsMs` for the whole deps phase.

Not covered: native code that links against system libraries beyond glibc,
the compiler and python versions (a toolchain or library upgrade that keeps
the same versions); clear `<root>/deps-cache` after a runner OS or toolchain
change that those do not reflect.
