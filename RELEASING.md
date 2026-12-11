# Releasing

A release publishes every module that is not marked `"private": true` to npm, as `@hhs3/<module folder>`. They all share one version, and they are always released together. Releases are made by hand with `npm run release` ([release/release.mjs](release/release.mjs)), from a clone of this repository kept only for releasing, and each one is tagged in git. Before a version goes to npmjs, it is published as prereleases (`0.2.0-pre1`, `0.2.0-pre2`, …) to a registry on your own machine, and tried from there.

Why the process is this way is recorded in [plans/publish-tools-npm.md](plans/publish-tools-npm.md).

## Setting up, once

- **An npm account** that can publish to the `@hhs3` org, with **two-factor authentication** turned on for authorization and writes (npmjs.com, your avatar, *Account*, *Two-Factor Authentication*). npmjs refuses a publish from an account without it: `403 Forbidden ... Two-factor authentication or granular access token with bypass 2fa enabled is required to publish packages`. `npm profile get` shows the setting on its `two-factor auth` line.
- **Node 22.14.0 or later and npm 11.16 or later**, so that the root `package.json`'s `allowScripts` entry stops the build step npm otherwise adds for better-sqlite3 (see the README's [Building](README.md#building)). Git needs push access to GitHub, since a release pushes its tag.
- **The release clone**: `git clone https://github.com/hyperhyperspace/hhs3-ts hhs3-ts-release`, in a folder that no other project contains, such as `~/hhs3-release/`. Node and TypeScript look for packages in every folder above the clone, and a `node_modules` there would supply a package that a module forgot to declare, which the release would then miss. Never release from a working checkout, and never work in the release clone: the script refuses a clone with changes or untracked files.
- **The local registry**: in the release clone, `npm run registry` runs Verdaccio 6 (through `npx`, with [release/verdaccio.yaml](release/verdaccio.yaml)) on `http://localhost:4873`; leave it running while you prerelease and rehearse. The first time, create a user on it with `npm adduser --registry http://localhost:4873`: any name, password and email, since it is local. Its packages and users are kept in `release/.registry/`, which git ignores; deleting `release/.registry/storage` drops every prerelease. It serves `@hhs3` packages only from what was published to it, and every other package from npmjs.

## Choosing the version

Apps depend on ranges such as `^0.1.0`, which npm reads as 0.1.x while the major version is 0. So a release that an app on 0.1.0 can take without changing anything is 0.1.1, and any other release is 0.2.0.

The modules declare the version before it is prereleased; the script refuses to publish a version they don't declare. In a working checkout:

```bash
npm run release -- set-version 0.2.0
```

This gives every module version 0.2.0 and every dependency between modules the range `^0.2.0`, moves the README links pinned to the last release's tag (such as rdb's download of its example script) to `v0.2.0`, and regenerates `package-lock.json`. Commit and push it, shortly before the first prerelease: until the release makes the tag, those links lead nowhere. A project that links these modules from its own npm workspace moves its ranges to `^0.2.0` at the same time, or npm fetches the modules from the registry instead of linking them.

## Prereleases

In the release clone, with the local registry running:

```bash
git pull --ff-only          # or: git checkout --detach <a commit on GitHub>
npm ci
npm run release -- 0.2.0-pre1 --registry http://localhost:4873
```

The script:

1. **checks** that the clone is clean, that the modules declare 0.2.0, and that you are logged in to the registry;
2. **builds** and **tests** everything (`npm run build`, `npm test`);
3. **checks imports**: every package that a published package's built files import is one of its `dependencies` or `peerDependencies`, no published package depends on a private one, and a declaration file that imports a dependency shipping no types has its `@types/` package among the dependencies too;
4. **sets the prerelease version** in the working tree only: every module gets `0.2.0-pre1`, and every internal range `^0.2.0-pre1`;
5. **packs** each package, with the root LICENSE copied in, and checks that each tarball holds only `dist/`, `package.json`, the README and LICENSE;
6. **tags** the commit `v0.2.0-pre1`. A prerelease's tag is never pushed: it stays in the release clone, where the release looks for it;
7. **publishes** the packages in dependency order, under the dist-tag `next`, skipping any the registry already has at that version;
8. **cleans up**: the package.json files, the LICENSE copies and the tarballs go back as they were, also after a failure or Ctrl-C.

The script refuses to send a prerelease to npmjs. `--dry-run` stops before the tag and lists what it would publish.

### Rehearsing a prerelease

```bash
sh release/rehearse.sh 0.2.0-pre1
```

[release/rehearse.sh](release/rehearse.sh) installs the prerelease from the local registry into `~/hhs3-rehearsal/0.2.0-pre1` (or a folder you name), the way users get it, and checks:

- the tools install globally with no install script, every `@hhs3` package they bring is at 0.2.0-pre1, and `rdb --help` and `rkeys list` run;
- `rkeys`, `rpack` and `rhost` together: a key, a catalog released, an app and a host from it, and the host started, queried and stopped (`rhost start` relaunches itself, which a global install has to allow);
- an app's repository with the tools as a devDependency and the `allowScripts` entry installs again from its lockfile with neither Python nor `make` on the PATH;
- mesh_tracker_client, mesh_tracker and rdb_react, each installed alone, import; mesh_ws, rhost_client_node and rhost_browser, each installed alone, type-check strictly (`skipLibCheck: false`). A dependency a package forgot to declare goes unnoticed in a full install, which often brings it anyway; these are the packages that had one.

It prints `ok` or `FAILED` for each check, with a log, and uses a scratch keystore (`RDB_HOME`), never `~/.rdb`. The tools never replace the commands of a checkout's `npm link`: they go in the folder's own global prefix.

Then use the tools as a reader of the docs would:

```bash
export PATH=~/hhs3-rehearsal/0.2.0-pre1/tools/bin:$PATH RDB_HOME=~/hhs3-rehearsal/0.2.0-pre1/rdbhome
```

Follow the walkthrough in rdb's README (*Using Rdb*), taking the example script from the release clone's `modules/rdb/examples/` (the README's download link names the release's tag, which doesn't exist yet), and try whatever changed in this version.

A problem is fixed in a working checkout and pushed, and the next prerelease, `0.2.0-pre2`, is made from the new commit. A prerelease's ranges (`^0.2.0-pre1`) also match later prereleases, so rehearse the newest one.

## The release

In the same release clone as the prerelease that passed, on its commit, which must be on GitHub's `main`:

```bash
npm login                              # the session lasts two hours
npm ci
npm run release -- 0.2.0 --dry-run     # every check, and lists the packages it would publish
npm run release -- 0.2.0
```

The release runs the same steps as a prerelease, without the version step, to npmjs. It refuses a commit that isn't on `origin/main` or doesn't carry a prerelease tag `v0.2.0-pre*`, and it makes an annotated tag `v0.2.0`. npm asks for your second factor while publishing, as a code or as a link to confirm in the browser; answer it each time it asks. `--otp <code>` hands a code to every `npm publish`, but a code expires within a minute, long before all of them are done.

A package that has no `latest` on npmjs yet (every package of a first release, or a new module) is published straight to `latest`. Any other package is published under `next`, and once all of them are up, `latest` moves to the new version for each one, so that an install of `latest` gets the previous version's packages until the new version is complete. Then the tag is pushed to GitHub.

If the run stops partway (a network error, an expired code, Ctrl-C), run the same command again. It skips the packages npmjs already has, accepts the tag it made on HEAD, and finishes moving `latest`.

## After the release

```bash
npm view @hhs3/rdb_tools dist-tags                        # latest: 0.2.0
git ls-remote --tags origin v0.2.0                        # the tag is on GitHub
sh release/rehearse.sh 0.2.0 https://registry.npmjs.org/  # the release as users get it
```

`git fetch --tags` brings the tag to your working checkouts. An npm page shows the README of the version tagged `latest`, so a fix to a README reaches npm with the next release.

## When something goes wrong

| The script says | What to do |
| --- | --- |
| `not logged in to https://registry.npmjs.org/` | `npm login`, then run it again. |
| `403 ... Two-factor authentication ... is required to publish packages` | Turn on two-factor authentication on the npm account (see *Setting up, once*), `npm login` again, run it again. |
| another `403 Forbidden` from `npm publish` | The account may not publish to `@hhs3`: an owner of the org gives it access. |
| `the workspace modules declare 0.1.0, not 0.2.0` | Set the version first (see *Choosing the version*). |
| `HEAD is not on origin/main` | Push the commit, or check out the one that is on GitHub. |
| `HEAD has no tag v0.2.0-pre*` | Prerelease this commit first, in this clone. |
| `tag v0.2.0-pre1 exists on another commit` | A prerelease number is used once: make `0.2.0-pre2`. |
| `tag v0.2.0 exists on another commit` | An earlier release run tagged another commit. If it published nothing, delete the tag (`git tag -d v0.2.0`) and run again; if it published some packages, check out the tagged commit and run again there, so all of them come from one commit. |
| `imports that an install from npm would not satisfy` | Declare the dependency in that module's `package.json`, in a working checkout, and prerelease again. |
| `its tarball would hold ...` | The module's `package.json` lacks `"files": ["dist"]`, or widens it. |

A global install that fails with `EEXIST` on `rdb` or another command means a checkout's `npm link` owns it. `npm rm -g @hhs3/rdb_tools` removes the link, or install into a folder of its own with `--prefix`.

### A broken release

npm never accepts a version number twice, not even after unpublishing it, and unpublishing is allowed only within 72 hours and only for a package no other package on the registry depends on ([npm's policy](https://docs.npmjs.com/policies/unpublish)), which rules out most of these. So a broken release is fixed by the next one, 0.2.1, made like any other. Until it is out, `latest` can be moved back to the previous version, and the broken one marked deprecated, which npm shows on every install of it. In the release clone:

```bash
for f in modules/*/package.json; do
  p=$(node -p "const m = require('./$f'); m.private ? '' : m.name")
  [ -n "$p" ] || continue
  npm dist-tag add "$p@0.1.0" latest
  npm deprecate "$p@0.2.0" "broken release, use 0.2.1"
done
```

## Adding a module

A new module is published from its first release, unless its `package.json` says `"private": true`. A published module needs what the others have, so copy these from a neighbour:

- `"files": ["dist"]`, without which its tarball would hold its sources and tests, and the script stops;
- `"homepage"`, `"repository"` (with `"directory": "modules/<module>"`) and `"publishConfig": {"access": "public"}`, which the script does not check;
- a README, or its npm page is empty (the script notes it);
- `"version"` set to the version the other modules declare, and `^<version>` for each module it depends on.

A published module may not depend on a private one; the script stops if it does. The README's [Installing](README.md#installing) names the modules that aren't published.

## TODO

- **Release notes.** Nothing records what changed in a version: there is no changelog, and a release doesn't write one.
- **GitHub Releases.** A release pushes its tag, but makes no GitHub Release for it.
- **Checking a new module's metadata.** The release script doesn't check that a published module has `homepage`, `repository` and `publishConfig` (see *Adding a module*).
- **`npx` in the rehearsal.** `release/rehearse.sh` doesn't try `npx -p @hhs3/rdb_tools rdb`, which rdb_tools's README offers as a way to run the tools without installing them.
