# Publishing the rdb tools to npm

- **Status:** done. 0.1.0 was published to npmjs on 2026-12-03 from `0669dd6`, tagged `v0.1.0` (see *As done*). How to release is now [RELEASING.md](../RELEASING.md), which supersedes *How a release runs* and *Rehearsal* below; this plan records why. better-sqlite3 13, which had to land first, landed in `db1cab2`.
- **Written:** 2026-12-02 in the sibling checkout `../hhs3-ts-bettersqlite3-13`, against `65c11ed`. Revised 2026-12-03 and finalized the same day against `e4be982`, where every check below was run again; line numbers are from `e4be982`, and still hold on `247b1a9`, where step 1 was redone.
- **Modules:** every module (the move to the `@hhs3` scope); the package.json of every published module; mesh_tracker_client, mesh_tracker, rdb_react, rhost_browser, mesh_ws and rhost_client_node (dependencies declared wrong); dag_test, rdb_adapter_test and rdb_adapter_test_gen (marked private); rdb_tools's README and the root README, and new READMEs for rdb_repl, rdb_runtime and util; a new `release/` folder with the release script and a local registry's configuration. Outside the repo: the dev workspace projects mb-user, rhost-ui, mb-chat and memoblocks, after this work lands in main, and the release checkout `/Users/santi/Hyper-release/hhs3-ts-release`.

## Summary

Today the only way to get `rdb`, `rpack`, `rhost` and `rkeys` is to clone the monorepo, build it and `npm link` the tools (`modules/rdb_tools/README.md`, *Build*). This plan publishes 44 of the workspace modules to npm under the `@hhs3` scope, each named after its folder, all at version 0.1.0, so that a user can run `npm install -g @hhs3/rdb_tools` and have the four commands.

Releases are made by hand on the maintainer's machine, from a clean clone of the GitHub repository kept for that purpose, and each release tags its commit in git. Before a release, prereleases (0.1.0-pre1, 0.1.0-pre2, …) are published to a local registry only and rehearsed there. 0.1.0 goes to npmjs only from a commit that was prereleased.

Much of it is in place: the packages ship ES modules with type declarations and name each other by version range (`^0.1.0`), so `npm publish` needs no rewriting, and better-sqlite3 13 installs without an install script. What is missing:
- the move from `@hyper-hyper-space/hhs3_<module>` to `@hhs3/<module>`;
- package metadata: what goes in a tarball, the repository, public access;
- dependency fixes in six packages;
- a release script that makes prereleases and releases, checks each package's imports and each tarball, and tags the commit;
- install instructions in the READMEs, including the `allowScripts` entry an app's repository needs.

## Background

- **Workspace module**: one folder of `modules/`, one npm package. There are 48, and 47 are not marked private. Each is named `@hyper-hyper-space/hhs3_<folder>` today, for example `@hyper-hyper-space/hhs3_rdb_tools` for `modules/rdb_tools`.
- **The tools' package**: `modules/rdb_tools`. Its `bin` maps the four commands to `dist/bin/rdb.js`, `rpack.js`, `rhost.js` and `rkeys.js`. Through its dependencies it needs 32 workspace modules:
  - crypto, dag, dag_sql, dag_sqlite, file_watch, json and util;
  - mesh, mesh_folder_discovery, mesh_node, mesh_rtc, mesh_rtc_node, mesh_tracker_client, mesh_ws, sync and replica;
  - mvt and std_types;
  - rdb, rdb_lang, rdb_runtime, rdb_repl, rdb_adapter, rdb_adapter_sqlite, rdb_projection and rdb_files_node;
  - rpack, rhost, rhost_client, rhost_node, rhost_client_node, and rdb_tools itself.

  Outside the workspace it needs `@noble/ciphers`, `@noble/curves`, `@noble/hashes`, `@noble/post-quantum`, `better-sqlite3`, `@types/better-sqlite3`, `ws` and `werift`. Only better-sqlite3 is native.
- **Dev workspace**: `/Users/santi/Hyper/package.json` (`hyper-dev`), where `npm install` is run for day-to-day work. Its workspaces are this repo's modules and the memoblocks projects, which import this repo's packages by name. Its `node_modules` serves this repo, with one link per workspace module under `node_modules/@hyper-hyper-space/` today, and its postinstall regenerates this repo's `package-lock.json`.
- **Release checkout**: `/Users/santi/Hyper-release/hhs3-ts-release`, a clone of `https://github.com/hyperhyperspace/hhs3-ts` from which releases are made: it checks out commits that are on GitHub, and tags them. This plan's own changes are made there too, because the dev checkout is in use by another change; they reach main from there. It sits outside `/Users/santi/Hyper` on purpose. Node looks for a package missing from a folder's `node_modules` in every parent folder's `node_modules`, and TypeScript does the same for an import's types, so inside the dev workspace a missing package would be found in the dev workspace's `node_modules`, whose links point at `hhs3-ts`'s modules, and the run would quietly build and test the wrong code. Outside it, no parent folder has a `node_modules` (none of `/Users/santi/Hyper-release`, `/Users/santi`, `/Users` or `/`, and `NODE_PATH` is not set), so a missing package fails. It needs its own `node_modules`: `npm ci` at its root.
- **`npm ci`**: npm's clean install. It deletes `node_modules`, installs exactly the versions `package-lock.json` records, fails if the lockfile and the package.json files disagree, and never writes the lockfile. `npm install`, by contrast, resolves ranges and may rewrite `package-lock.json`.
- **Ways to get a command from npm**:
  - A global install, `npm install -g <pkg>`, which puts the package's `bin` entries on the PATH.
  - `npx`, which runs a command from a package without installing it. `npx <pkg>` alone works only when the package has one bin, or a bin named like the package without its scope, so with four bins it takes `npx -p <pkg> <command>`.
  - A project dependency, `npm install --save-dev <pkg>`, then `npx <command>` inside the project. That suits `rpack`, whose version an app's repository can pin.
- **Tarball contents**: a `files` field in package.json lists what goes in. Without one, npm takes the package folder minus what `.npmignore` (or, failing that, `.gitignore`) excludes, untracked files included. `package.json`, the README and a LICENSE file are always included.
- **Version ranges at 0.x**: `^0.1.0` means at least 0.1.0 and below 0.2.0. A release that breaks an API therefore bumps the minor version.
- **Prerelease version**: a version with a suffix, such as `0.1.0-pre1`. It sorts before `0.1.0`, and `-pre2` after `-pre1`. A range without a suffix never matches a prerelease: `^0.1.0` does not match `0.1.0-pre1`. `^0.1.0-pre1` matches it, every later prerelease of 0.1.0, and 0.1.0 itself. npm refuses to publish a prerelease without an explicit dist-tag (`You must specify a tag using --tag when publishing a prerelease version`, checked in npm 11.16's `publish` command).
- **Scoped package**: a name of the form `@scope/name`. Only the scope's owner can publish under it. Its first publish is private (`restricted`) unless it says `access: public`.
- **Dist-tag**: a name pointing at one published version. `npm install <pkg>` takes `latest`.
- **Local registry**: an npm registry on localhost, here Verdaccio. A publish there goes nowhere else, and it can fetch third-party packages from npmjs for installs. It lets a release be rehearsed end to end.
- **Install scripts and lockfile installs** (from `plans/better-sqlite3-13.md`): npm 12 blocks a dependency's install script unless the root `package.json`'s `allowScripts` map approves it. better-sqlite3 13 has no install script and ships its binaries in the package. But on a *lockfile install* (`npm ci`, or `npm install` with a lockfile and unchanged dependencies), npm adds a `node-gyp rebuild` step for it, because a lockfile does not record that the package needs no build ([npm/cli#9837](https://github.com/npm/cli/issues/9837), open). The step compiles nothing, but it fails on a machine without Python and `make`. `"allowScripts": {"better-sqlite3": false}` stops it on npm 11.16 and later; npm 12 without the entry blocks it with a warning; npm 10, which comes with Node 22, and npm 11.13 to 11.15 run it whatever the entry says. A global install and `npx` use no lockfile and add no step. The root README's *Building* section explains this to app authors.
- **Type declarations from `@types/`**: some packages ship no type declarations of their own, and their types live in a separate package, such as `@types/ws` for `ws`. A published declaration that imports such a package needs the `@types/` package installed too. Without it, a TypeScript app that type-checks declarations (`skipLibCheck: false`) fails with `TS7016: Could not find a declaration file for module`. With `skipLibCheck: true` the error goes away and the types quietly become `any`.

## What happens today

Checked 2026-12-03, with npm 11.16.0, unless it says otherwise:
- **Tarballs carry the sources, the tests and untracked files.** `npm pack` puts `dist`, `src`, `test`, the tsconfigs and the docs into each tarball. For example, rdb's holds 303 files, 3.1 MB unpacked: 164 under `dist`, 82 under `src`, 48 under `test`. Each module's `.gitignore` lists `dist`, but npm always packs the file named in `main`, and including `dist/index.js` makes it take the whole `dist` folder (shown on 2026-12-02 with a scratch package, which packed `dist` with a `main` field and left it out without one; npm 12 also warns that it falls back to `.gitignore`). In the dev checkout, untracked files go in too:
  - mesh_tracker's tarball would carry `tracker-identity.json`, an untracked tracker identity with a `secretKey` field;
  - mvt's would carry the untracked `paper/` folder, 13 PDF and TeX files, which make most of its 1.5 MB.

  A fresh clone has neither, but nothing but the `files` field and a check of each tarball keeps such a file off npm.
- **Missing metadata.** No package has `files`, `repository`, `homepage` or `publishConfig`. Five have `engines`, from the better-sqlite3 13 upgrade.
- **Six packages declare their dependencies wrong.** A dependency missing from `dependencies` still resolves inside the monorepo, and usually in a full install, through another package's copy. An app that installs the package from npm may not get it.
  - mesh_tracker_client imports `random` from crypto at runtime (`modules/mesh_tracker_client/src/tracker_client.ts:16`), but its `dependencies` list only mesh and util.
  - mesh_tracker's `dist/main.js`, the tracker server its `start` script runs, imports mesh_ws (`modules/mesh_tracker/src/main.ts:10`), which its package.json does not list at all.
  - rdb_react imports rdb_adapter at runtime (`isWritableTarget`, `modules/rdb_react/src/use_writer.ts:3`; also `use_query.ts:8`), but lists it only under `devDependencies`, which an app installing rdb_react never gets.
  - rhost_browser's published type declarations import types from rdb_projection and rpack (`modules/rhost_browser/src/platform.ts:15` and `:26`), which it lists only under `devDependencies`. Its JavaScript is unaffected. A TypeScript app finds those types only because rhost, a dependency, installs both packages.
  - mesh_ws's type declarations import `ws` (`modules/mesh_ws/src/ws_transport.ts:5`, `ws_transport_provider.ts:5`), whose types are in `@types/ws`, which mesh_ws lists only under `devDependencies`. A scratch TypeScript app compiled against mesh_ws without `@types/ws` failed with `TS7016` under `skipLibCheck: false`.
  - rhost_client_node's type declarations import `better-sqlite3` (`modules/rhost_client_node/src/client.ts:15`), and it does not list `@types/better-sqlite3`. It resolves only because rdb_adapter_sqlite, a dependency, lists it.

  A scan of every built import of the 44 packages on `13b00ef`, skipping Node builtins and the packages' own names, found no other case, and the imports the four commits since then add are all declared. A text search for imports also matches import-like text in strings and comments (it found 9 such false hits in dag, mvt, rdb and rdb_lang), so the release script's check parses the files instead.

  rdb_react's declarations import `react`, whose types are in `@types/react`, a devDependency only. That stays: `react` is a peerDependency of rdb_react, and an app that uses rdb_react is a React app and installs `@types/react` itself. The release script's check therefore asks for an `@types/` package only for a dependency, never for a peerDependency.
- **Install scripts.** None of the tools' dependencies has one. The only packages in the lockfile with install scripts, esbuild and fsevents, are dev tooling of rdb_repl_web. The build step npm adds on lockfile installs (see *Background*) reaches an app that has the tools, or any of the five SQLite packages, as a dependency in its own repository.
- **Docs.** rdb_tools's README says "This is a local workspace bin, not published to npm." (line 59). rdb_repl, rdb_runtime and util have no README, so their npm pages would be empty. No module has its own LICENSE file. There is only the root's.
- **The release checkout** exists: a clone of GitHub on `main` at `e4be982`. There, `npm ci`, `npm run build` and `npm test` pass as they are (2,594 tests). The repository has no git tags.

Checked and fine as is:
- The imports that reach into another package's `dist` (into dag, json, util, mvt) are allowed by those packages' `exports` maps, or by having none. The monorepo already enforces those maps.
- `rhost start` relaunches itself through `process.argv[1]` (`modules/rdb_tools/bin/rhost.ts:664`), which is a real file path from a global install and from npx.
- No package reads files outside its own folder at runtime.
- No package locates files next to its own code (no `import.meta.url`, `__dirname` or package.json read in any `dist`), so a tarball holding only `dist` runs.
- No compiled tests sit in any published `dist`. rdb_tools and rdb_repl build into `dist/src` and `dist/bin`, which `"files": ["dist"]` keeps.
- No package emits source maps or declaration maps, so leaving `src` out breaks no maps.
- All 44 declare the MIT license, the license of the root `LICENSE`.
- The package names appear only in package.json files, import statements and docs: no code uses one as a string at runtime, so the rename changes no stored data and no hash.
- No code reads its own package's version, so a prerelease's tarballs, whose package.json files say `0.1.0-pre1`, run the same code as the release's.

## What a user does after the release

```
npm install -g @hhs3/rdb_tools          # rdb, rpack, rhost, rkeys on the PATH
npx -p @hhs3/rdb_tools rdb my.db        # one run, no install
npm install --save-dev @hhs3/rdb_tools  # in an app's repo; then npx rpack ...
```

They need Node.js 22.14.0 or later (23.6.0 or later on Node 23), the floor the better-sqlite3 13 upgrade set. An app's repository that has the tools as a dependency also needs `"allowScripts": {"better-sqlite3": false}` in its `package.json` for its lockfile installs, and on npm 10 or npm 11.13 to 11.15 Python and `make`, or `--ignore-scripts`.

## Decisions

1. **Which modules to publish.** *Settled: (a).*
   - *(a) Every module except the test helpers* (dag_test, rdb_adapter_test, rdb_adapter_test_gen, marked private) *and rdb_repl_web* (already private): 44 packages. An app built on rdb can then install what it needs from npm too, such as rdb_projection, rdb_react or rhost_client_browser.
   - *(b) Only the 32 the tools need.* Apps still need the monorepo.
   - *(c) One bundled package for the tools*, built with esbuild, with better-sqlite3 as its only dependency. It is the smallest install, but none of the libraries are published.

   A third party writing its own projection target may want rdb_adapter_test's shared suites; publishing it can be decided later. rdb_adapter_test_gen, the generator of pseudo-random histories that rdb_adapter_test and rdb_adapter's planner fuzzer use, is private only because nothing published needs it: it is an ordinary library whose dependencies (crypto, dag, json, mvt, rdb, util) are all published, and rdb_adapter_test lists it in `dependencies`. So it goes public with rdb_adapter_test, or before it, at no other cost than one more package in each release.
2. **The package names.** *Settled: the module's folder name under the scope*: `@hhs3/rdb_tools`, `@hhs3/rdb`, `@hhs3/rhost_client_browser`. The tools keep `npx -p`: `npx <pkg>` alone runs a bin named like the package without its scope, and `@hhs3/rdb`, `@hhs3/rpack` and `@hhs3/rhost` are the libraries' names. The option not taken kept today's part after the scope (`@hhs3/hhs3_rdb_tools`); it saved no work, since every import changes either way.
3. **Versioning.** *Settled: 0.1.0, after prereleases on a local registry.* All packages share one version and move together. The first release is 0.1.0, the version they already declare. Before it, prereleases `0.1.0-pre1`, `0.1.0-pre2`, … go to the local registry only, never to npmjs; the release script refuses a prerelease without a `--registry` other than npmjs.
4. **Where to publish from.** *Settled: by hand, from the maintainer's machine, in the release checkout, with a git tag.* A release tags its commit `v<version>` and pushes the tag to GitHub; a prerelease tags its commit `v<version>-preN` in the release checkout only, and that tag is never pushed. A release is made only from a commit that carries a prerelease tag of the same version. npm asks for two-factor authentication when publishing, and its sign-in session lasts two hours. Whether each of the 44 publishes asks again was not established, so the script runs `npm publish` attached to the terminal, passes `--otp` through when given one, and can be run again after a failure. Publishing from CI, with npm's trusted publishing and provenance, is left for later.
5. **The scope.** *Settled: `@hhs3`*, which the user secured on npm. It replaces `@hyper-hyper-space`, the scope the earlier Hyper Hyper Space packages used (HIP-5 names v2's `@hyper-hyper-space/react`), which the first draft of this plan published under.

## How a release runs

Once:
- The release checkout: `git clone https://github.com/hyperhyperspace/hhs3-ts /Users/santi/Hyper-release/hhs3-ts-release` (done).
- The local registry: `npm run registry` (Verdaccio 6, through npx, with `release/verdaccio.yaml`), left running, and `npm adduser --registry http://localhost:4873` once.
- For npmjs: `npm login`, on the account that owns `@hhs3`.

Each prerelease, in the release checkout:

```
git pull --ff-only                    # or: git checkout --detach <commit>, a commit on GitHub
npm ci                                # npm 11.16 or later, so allowScripts stops the build step
npm run release -- 0.1.0-pre1 --registry http://localhost:4873
```

Then the rehearsal (below) against `0.1.0-pre1`. A problem is fixed in the dev checkout, pushed, and the next prerelease (`0.1.0-pre2`) is made from the new commit.

The release, in the release checkout, on the commit of the prerelease that passed:

```
npm ci
npm run release -- 0.1.0 --dry-run    # every check, and asks npmjs which packages it has
npm run release -- 0.1.0              # to npmjs; tags v0.1.0 and pushes the tag
```

The release-only parts of the script (publishing to `latest`, promote, pushing the tag) run for the first time in the real release: the script refuses to send a release anywhere but npmjs, and Verdaccio sets `latest` on a package's first publish anyway.

A later release first gets its version in a commit, made in the dev checkout and pushed: `npm run release -- set-version 0.2.0` gives every workspace module version 0.2.0 and every internal dependency range `^0.2.0`, private modules included, and regenerates `package-lock.json` as the dev workspace's `lock:sync` does. The dev workspace projects' ranges move by hand at the same time; a range that no longer matches the workspace's version would make npm fetch the package from the registry instead of linking it. Then prereleases `0.2.0-pre1`, … and the release, as above.

## Changes, in landing order

0. **better-sqlite3 13.** Done in `db1cab2`.
1. **The move to `@hhs3`**, in its own commit, before anything else, so that every later step and the prereleases use the published names. It is made on a tree with no other uncommitted change to tracked files.
   - In every tracked file, `@hyper-hyper-space/hhs3_` becomes `@hhs3/`: 2,667 occurrences in 659 files on `247b1a9` (the same count as on `e4be982`). They are the names and dependency keys of the 48 package.json files, imports in 578 files under `src`, `test` and `bin`, 27 module READMEs, HIPs 2, 5, 12 and 20, and `plans/projection-api-cohesion.md`. Afterwards a search for `@hyper-hyper-space/hhs3_` finds only this plan.
   - Left as they are: HIP-5's mention of v2's `@hyper-hyper-space/react`, and a commented-out path mapping in `tsconfig.base.json`.
   - The module folders keep their names.
   - The root `package.json` gets `"name": "hhs3-ts"`. Without a name, npm writes the folder's name into the lockfile (`hhs3-ts` in the dev checkout, `hhs3-ts-release` here), so the lockfile would change with the checkout it is generated in. The root is private and never published.
   - `package-lock.json` gets the same replacement, then `npm install --package-lock-only` regenerates it: besides the rename, it gains only the root's `name`.
   - Verified by, in the release checkout: `npm ci`; `node_modules/@hhs3` holds 48 links, all into the checkout's `modules/`, and there is no `node_modules/@hyper-hyper-space`; `npm run clean`, `npm run build` and `npm test`; no built file names the old scope.
   - The dev workspace, after this work lands in main, not before: the same replacement in mb-user, rhost-ui, mb-chat and memoblocks (40 files on 2026-12-03), then `npm install` in `/Users/santi/Hyper`, whose postinstall regenerates this repo's `package-lock.json`. Verified by `node_modules/@hhs3` in the dev workspace holding the 48 links and `node_modules/@hyper-hyper-space` none of them, and by `npm run build:mb` and mb-chat's test passing. Until then the memoblocks projects build only against a checkout with the old names.
   - The change in progress in the dev checkout meets the rename when it is merged or rebased: its new imports and dependency keys take the same replacement.
2. **Package metadata, on every published package:**
   - `"files": ["dist"]`. The tarball keeps the build, package.json and the README, and drops `src`, `test`, the tsconfigs, the docs and any untracked file. rdb_tools's bins are under `dist/bin`, so they stay.
   - `"repository": {"type": "git", "url": "git+https://github.com/hyperhyperspace/hhs3-ts.git", "directory": "modules/<module>"}` and `"homepage"` pointing at the module's README on GitHub.
   - `"publishConfig": {"access": "public"}`.
   - A LICENSE file. The release script copies the root's into each package before packing and removes it after, so the repository keeps one copy.
3. **Dependency fixes:**
   - mesh_tracker_client: add `@hhs3/crypto` (`^0.1.0`) to `dependencies`.
   - mesh_tracker: add `@hhs3/mesh_ws` (`^0.1.0`) to `dependencies`.
   - rdb_react: move `@hhs3/rdb_adapter` from `devDependencies` to `dependencies`.
   - rhost_browser: move `@hhs3/rdb_projection` and `@hhs3/rpack` from `devDependencies` to `dependencies`.
   - mesh_ws: move `@types/ws` from `devDependencies` to `dependencies`.
   - rhost_client_node: add `@types/better-sqlite3` (`^7.6.0`, as dag_sqlite and rdb_adapter_sqlite have it) to `dependencies`.
4. **The test helpers**: `"private": true` on dag_test, rdb_adapter_test and rdb_adapter_test_gen. Other modules keep them as devDependencies, which a published package's users never install.
5. **The release script**, `release/release.mjs`, run as `npm run release -- …` from the root (the root `package.json` gains the `release` and `registry` scripts), with `--dry-run` (everything up to publishing, nothing published or tagged; it still asks the registry which packages it has), `--registry <url>` and `--otp <code>`:

   ```
   release <version>
     prerelease = <version> has a suffix (0.1.0-pre1); base = <version> without it (0.1.0)

     check     prerelease: --registry is given and is not npmjs
               release:    the registry is npmjs; HEAD is on origin/main;
                           HEAD carries a tag v<base>-pre*
               tag v<version> is absent or on HEAD
               git status prints nothing
               every workspace module declares version <base>
               not a dry run: npm whoami on the registry succeeds
     build     npm run build; npm test
     imports   every bare import in each published package's dist is a Node builtin,
                 the package itself, or one of its dependencies or peerDependencies;
                 no published package depends on a private one;
                 in a .d.ts, an imported dependency that ships no declarations also needs
                 its @types package among the dependencies (not a peerDependency: the app
                 installs a peer, and its types)
     version   prerelease only, in the working tree: every workspace module gets version <version>,
                 every internal dependency range ^<version>
     license   copy LICENSE into each published package
     pack      npm pack each published package into a scratch folder; each tarball holds only
                 dist/, package.json, the README and LICENSE, or the run stops
     tag       prerelease: git tag v<version>                          (never pushed)
               release:    git tag -a v<version> -m "Release <version>"
     publish   in dependency order, each package the registry does not have at <version>:
                 prerelease:                         npm publish <tarball> --tag next
                 release, no latest on the registry: npm publish <tarball> --tag latest
                 release, any other package:         npm publish <tarball> --tag next
               (always with --registry and --access public, and --otp when given)
     promote   release only, once every package is published: each package whose latest is
                 not <version>: npm dist-tag add <pkg>@<version> latest
     push      release only: git push origin v<version>
     clean     restore the package.json files the version step changed, remove the LICENSE copies
               and the tarballs; also when a step fails

   release set-version <version>
     every workspace module gets version <version>, every internal dependency range ^<version>;
     npm install --package-lock-only --ignore-scripts
   ```

   - The import check is the scan that found the six cases above, so a new one stops the release. It reads imports with TypeScript's parser (`ts.preProcessFile`, from the `typescript` the repo already has), which skips strings and comments.
   - The tarball check runs on every run, prereleases included: it is what keeps a file like the tracker identity off npm if a `files` field is lost or widened.
   - The tarballs of a release are built again from its commit; they differ from the last prerelease's only in their package.json files' versions and ranges.
   - A registry refuses to publish a version twice, so the script skips packages already published at that version. After a failure midway it is run again and publishes the rest; the tag it made is on HEAD, which the checks allow.
   - A package that has no `latest` on the registry yet, every package in 0.1.0 and a module added later, publishes straight to `latest`. Any other package publishes under `next` first, so `latest` stays on the previous complete set until every package is up, and promote then moves it. Promote looks at each package's `latest`, so a run after a failure in promote finishes it.
   - Prereleases publish under `next` because npm requires a dist-tag for them. A prerelease's internal ranges are `^0.1.0-preN`, which a later prerelease of 0.1.0 also matches, so an install of an older prerelease can take newer dependencies; the rehearsal installs the newest.
   - The dependency order comes from the packages' `dependencies`, the same order the root `build` script follows.
   - `release/verdaccio.yaml` keeps the local registry's storage and users in `release/.registry/`, which git ignores, serves `@hhs3/*` only from what was published to it, and fetches every other package from npmjs. So an install from it can never take an `@hhs3` package from npmjs.
   - After Ctrl-C the run stops at the npm or git command it interrupts, or at the next one, and the cleanup still runs.
6. **Docs:**
   - rdb_tools's README gets an *Install* section: the three commands above, the Node floor, and for an app's repository the `allowScripts` entry, linking the root README's paragraph on lockfile installs (*Building*). It loses "not published to npm", and keeps *Build* for working from source.
   - The root README names the install command beside its build instructions, and gets a short *Releasing* section: the release checkout, the commands of *How a release runs*, and the rule that a release comes from a prereleased commit.
   - READMEs for rdb_repl, rdb_runtime and util are optional.

## Rehearsal

Each prerelease is rehearsed against the local registry before the next step. Every scratch folder and scratch global prefix below lives outside `/Users/santi/Hyper` and outside the release checkout, or Node would find one of their `node_modules` and hide a missing dependency. The rehearsal runs under npm 11.16 and npm 12; npm 12 is not installed here, so it goes in a scratch prefix of its own.
1. The release script's own checks pass, and mesh_tracker's tarball holds no identity file.
2. In a scratch global prefix, under npm 11.16 and under npm 12, `npm install -g --registry http://localhost:4873 @hhs3/rdb_tools@0.1.0-preN`. Expect:
   - no install-script warning;
   - `rdb` runs a script that creates a key, a schema, a catalog and a database, starts a SQLite projection and inserts rows;
   - `rpack` initializes a catalog repository and makes a release;
   - `rhost` starts a host, reports its status and stops it, which exercises its relaunch from a global install;
   - `rkeys list` runs.
3. The same with `npx -p`.
4. A scratch project with the tools as a devDependency. After `npm install`, remove `node_modules` and run `npm ci` with a `PATH` that holds only `node`, `npm` and `/bin` (no Python, no `make`):
   - npm 11.16 with `"allowScripts": {"better-sqlite3": false}`: installs, and `npx rdb` runs;
   - npm 12 without the entry: installs with a warning that the step was blocked, and `npx rdb` runs;
   - npm 11.16 without the entry: fails with `gyp ERR! find Python`, which is why the README asks for the entry.
5. Packages installed alone, where a full install could hide an undeclared dependency:
   - a scratch project that installs only mesh_tracker_client and imports it, and one that does the same with rdb_react;
   - a scratch TypeScript project with `skipLibCheck: false` and `strict` for each of mesh_ws, rhost_client_node and rhost_browser, installed alone, that compiles an import of the package's main types.

A prerelease passes when all five do. The release is then made from its commit.

## After the release

- In a scratch global prefix outside `/Users/santi/Hyper` and the release checkout, `npm install -g @hhs3/rdb_tools` from npmjs, and run `rdb --help` and `rkeys list`.
- `npm view @hhs3/rdb_tools dist-tags` shows `latest: 0.1.0`.
- `v0.1.0` is on GitHub.

## As done

Each step is made in the release checkout and reported before the next one.

- **Before step 1**, at `e4be982`: `npm ci` installs with no build step for better-sqlite3 (it warns once that `fsevents`, an optional dependency of rdb_repl_web's dev tooling, has an install script with no `allowScripts` entry); `npm run build` passes; `npm test` runs 2,594 tests and all succeed.
- **Step 1, the move to `@hhs3`**, 2026-12-03: first made on `e4be982`, where it passed the same checks. Main then gained `247b1a9`, which edits import lines the rename edits in four files (`rdb_adapter/src/ingest_chain.ts`, and `authz_suggest.ts`, `ref_auto_update.ts` and `test/run_tests.ts` in rdb_runtime), so the rename was made again on `247b1a9` rather than merged. On `247b1a9`: 2,667 occurrences replaced in 659 files; the 48 package.json files name `@hhs3/<folder>`; the only mentions of the old scope left are HIP-5's `@hyper-hyper-space/react` and the comment in `tsconfig.base.json`. No package name is built from parts in code (checked for concatenation and template strings). The root `package.json` is named `hhs3-ts`, and the lockfile, regenerated in the release checkout, still says `hhs3-ts`; its other changes are the rename. `npm ci`, then `node_modules/@hhs3` holds 48 links, all into the checkout's `modules/`. `npm run clean` and `npm run build` pass, and no built file names the old scope. `npm test` runs 2,601 tests, and all succeed: the 2,594 of `e4be982`, with one renamed, and the 7 `247b1a9` adds (`OBSFRAME23` to `25`, `RDB_RT22` to `25`). The memoblocks projects are untouched.
- **Step 2, package metadata**, 2026-12-03: the 44 published package.json files gain `files`, `homepage`, `repository` and `publishConfig`, 12 lines each. `files` goes after `types`, and the other three after `license`. They are inserted as text, because dag, file_watch, json, rdb_adapter and util write their `exports` entries on one line, which rewriting the files as JSON would expand. The four private packages are untouched. The lockfile does not change, and `npm ci` installs as before. `npm pack --dry-run` of each of the 44 lists only files under `dist/`, `package.json` and the README: 993 entries and 4.7 MB unpacked in all; rdb's goes from 303 files and 3.1 MB to 166 files and 995 kB. Every `main` and every rdb_tools bin is in its tarball. A packed rdb_tools carries the four fields in its package.json. rdb_repl, rdb_runtime and util have no README (step 6). The LICENSE copy belongs to the release script (step 5). The new fields don't touch what builds or runs, so the test suite was not run again.
- **Step 3, dependency fixes**, 2026-12-03: the six changes as listed, in mesh_tracker_client, mesh_tracker, rdb_react (which gains a `dependencies` field, before its `peerDependencies`), rhost_browser, mesh_ws and rhost_client_node. Dependency lists stay sorted. The lockfile changes only by the same moves, plus a `"dev": true` dropped from a type package that is now a runtime dependency; it still says `hhs3-ts`. A scan of the 908 built `.js` and `.d.ts` files of the 44 packages, parsing them with TypeScript's `preProcessFile` and applying the rule of step 5's import check, finds all six cases against the manifests from before this step and none after it, apart from `react` in rdb_react, a peerDependency (see *What happens today*). `npm ci` and `npm run build` pass, and the tests of the six packages pass (66 tests).
- **Step 4, the test helpers**, 2026-12-03: dag_test, rdb_adapter_test and rdb_adapter_test_gen are marked `"private": true`, after `description`, where rdb_repl_web has it. The packages that use them list them only as devDependencies, except rdb_adapter_test, itself private, which depends on rdb_adapter_test_gen. Now exactly the 44 packages to publish are the ones not marked private, so the release script can tell them by that field alone. npm refuses to publish a private package, and skips one when it publishes a whole workspace. The lockfile does not change, and `npm ci` installs as before.
- **Step 5, the release script**, 2026-12-03: `release/release.mjs`, `release/verdaccio.yaml`, `/release/.registry/` in `.gitignore`, and the `release` and `registry` scripts in the root `package.json`. Tested in a throwaway clone of the release checkout with these files committed there (the script refuses a checkout with changes), with a scratch `origin`, against a throwaway Verdaccio (6.11.4) with its own user, under a separate npm config:
  - Each refusal: a prerelease without `--registry` or to npmjs, a release with `--registry`, a version other than the declared one (which names `set-version`), a malformed version, a missing or unknown option, `set-version` with a suffix or the current version, an untracked file, a release not on `origin/main`, a release without a prerelease tag on HEAD, a tag on another commit.
  - A real prerelease, `0.1.0-pre1`: 2,601 tests, 908 files checked, 48 manifests rewritten, 44 tarballs checked, the tag made, and the 44 packages published under `next` in dependency order. Afterwards the clone was clean, its manifests back at 0.1.0, with no LICENSE copies and no tarball folder left. The published ranges are `^0.1.0-pre1`.
  - A global install of `@hhs3/rdb_tools@0.1.0-pre1` from it into a scratch prefix outside both checkouts: 18 s, no install-script warning, no build of better-sqlite3, the four commands on the PATH; `rdb --help` and `rkeys list` (on a scratch keystore) run; its 31 `@hhs3` dependencies are at 0.1.0-pre1.
  - The registry's answers the script relies on: a version it doesn't have is a 404, as is a package it doesn't have; one it has prints its version.
  - A release dry run on the prereleased commit passes the checks.
  - Ctrl-C. Node runs a signal handler only when its event loop gets a turn, and the script was synchronous, so a Ctrl-C during the script's own work was lost and the run went on (shown with a probe). Each step, publish and promote now gives the loop a turn, and a command that Ctrl-C ended stops the run as "interrupted". Ctrl-C to the whole process group during the build, and to the script alone, each stop the run with "release: interrupted", and the clone is clean.
  - A dry run of `0.1.0-pre1` again, with the tag moved onto the new commit: the registry already has 44 of them, it would publish none, and the clone is clean.
  - `set-version 0.2.0` in a second throwaway clone: 48 version lines and 289 internal ranges change and nothing else; the regenerated lockfile is the old one with 0.1.0 replaced by 0.2.0, and still says `hhs3-ts`.
- **Step 6, docs**, 2026-12-03, on `0971d72`: main had gained step 5's commit and six more, among them README rewrites and one sealed keystore for Node and the browser, which moves `@noble/hashes` from rhost_node and rhost_browser into rdb_runtime.
  - rdb_tools's README gets *Install*, before *Build*: the Node floor, the global install and `npx`, the tools as a devDependency of an app's repository, and the `allowScripts` entry, linking the root README's *Building*. "Not published to npm" and "Run it from anywhere in the repo" go.
  - The root README gets *Installing*, before *Building*: the global install, and which modules are published under which names. It also gets *Releasing*, after *Tests*: the release clone, the local registry, the prerelease and release commands, what each run checks, and `set-version`.
  - rdb_repl, rdb_runtime and util get short READMEs, so every published package has one.
  - `npm ci` and `npm run build` pass on the new commits. The import scan of the 910 built files finds only `react` in rdb_react, the peerDependency the release script exempts. The test suite was not run, since this step changes only docs and every release runs it.
- **0.1.0-pre1**, 2026-12-03, from `0669dd6`, step 6's commit, to the local registry. Rehearsed in part: a global install into a scratch prefix, where the four commands were on the PATH and `rdb --help` and `rkeys list` ran. A plain `npm install -g` had failed first with `EEXIST`, because the user's global `rdb` came from an `npm link` of a working checkout. The rest of *Rehearsal* was not run.
- **0.1.0**, 2026-12-03, from `0669dd6`. The dry run passed: 2,602 tests, 910 built files checked, 44 tarballs, none of them on npmjs yet. The first real run made the tag and stopped at the first package, `@hhs3/crypto`, with `E403 ... Two-factor authentication or granular access token with bypass 2fa enabled is required to publish packages`: the npm account had two-factor authentication off, and npmjs refuses a publish without it. Decision 4 had taken it for granted. Nothing was published, and the tag stayed on HEAD. With two-factor authentication on, the same command published the 44 packages straight to `latest` and pushed `v0.1.0`. Afterwards every one of them has `latest` at 0.1.0, and the tag is on GitHub.
- **After 0.1.0**: rdb's README installs the tools from npm instead of saying packaging is in progress (`642bf4d`). The dev workspace projects had moved to the `@hhs3` names by 2026-12-11, apart from mb-chat-exploration, which is not one of them.
- **The release docs**, 2026-12-11, on `ba95157`:
  - *Releasing* moved from the root README into `RELEASING.md`, which the README links. It adds what 0.1.0 showed was missing: two-factor authentication, choosing the version, releasing from the same clone as the prerelease, the checks after a release, what to do for each refusal, a broken release (npm never takes a version number twice, so it is fixed by the next one), and adding a module.
  - `release/rehearse.sh` runs most of *Rehearsal* against any registry, in a folder of its own: the tools installed globally, a key, an rpack release and an rhost host, an app's repository installed from its lockfile without Python, and six packages installed alone. Run against 0.1.0 on npmjs, every check passed except starting the host, which refused a scratch folder whose socket path was 134 bytes, over macOS's 103; the script now refuses such a folder up front. Under npm 12.2.3, the app's repository without the `allowScripts` entry installs with a warning that the build step was blocked, and under npm 11.16 it fails with `gyp ERR! find Python`, as *Background* says.
  - rdb's README downloaded its example script from `main`, whose C-SQL had moved on since 0.1.0 (HIP-37 and HIP-38 write `CREATE SCHEMA $admin:hhs/user` where 0.1.0 reads `CREATE SCHEMA hhs:user CREATORS ($admin)`), so the tools from npm could not run it. The link now names the tag `v0.1.0`, and `set-version` moves README links pinned to the last release's tag to the new version's. Tried with `set-version 0.2.0` in a throwaway clone: 48 manifests, the link, and a lockfile that is the old one with 0.1.0 replaced by 0.2.0.

## Not in this plan

- **Bin names.** `rdb`, `rpack`, `rhost` and `rkeys` are short names. Another globally installed package may own one of them, and `npm install -g` then refuses to overwrite it. Not checked against the registry.
- **CI publishing**, with trusted publishing and provenance (decision 4). npm targets January 2027 for removing direct publishing with tokens that bypass two-factor authentication, which does not touch publishing by hand.
- **Publishing rdb_adapter_test and rdb_adapter_test_gen** (decision 1).
- **The old scope.** Nothing is published, deprecated or renamed under `@hyper-hyper-space`.
- **Commands for the tracker and signal servers.** mesh_tracker and mesh_signal ship their server as `dist/main.js` but have no `bin`. Installed from npm, they start with `node node_modules/@hhs3/mesh_tracker/dist/main.js`.
- **Standalone executables and Homebrew**, which would remove the need for Node. better-sqlite3 13's binaries ship inside its package, which makes that easier, but they remain a native addon.
- **node:sqlite**: see `plans/better-sqlite3-13.md`, *Not in this plan*.
- **dag_sqlite's query count**, a performance issue of its own (same place).

## Decision log

From the user, 2026-12-02:
- Make the tools easy to install and use, by publishing them to npm, and write this plan.
- They own `@hyper-hyper-space` on npm (then decision 5).
- "0.1.0 is ok" (decision 3).
- Publish the 44 packages (decision 1 (a)).

From the user, 2026-12-03:
- The blockers to executing the plan have been removed: better-sqlite3 13 landed in `db1cab2`.
- "I've also secured the org @hhs3, instead of the old @hyper-hyper-space. This would open shorter package names like @hhs3/rdb_tools." (decision 5)
- "decision 2: option a is the way" (decision 2: the folder names).
- "let's use a clean checkout in hhs3-ts-release to make the releases." They cloned it from GitHub, then moved it out of the dev workspace to `/Users/santi/Hyper-release/hhs3-ts-release`.
- "I want to publish from my machine, making a tag of the repo." (decision 4)
- "can we make pre releases first? like 0.1.0-pre1 etc. and publish them locally only." (decision 3)

- "Let's do the renaming, depenendency fixing, etc there, because the main tree is in use by another change. … Stop after each step and report back."
- "do not update the memoblocks packages references, we'll do that after this work lands in main."

From the user, 2026-12-11:
- "Let's move releasing instructions to a separate md file, and link to it from the main README. Add anything that's missing in the process."

Worked out in this plan, not by the user: the import check's `@types/` rule skips peerDependencies; prerelease tags stay in the release checkout; a release needs a prereleased commit; `set-version` for later releases; the `release/` folder and its Verdaccio configuration; what `RELEASING.md` adds, the rehearsal script, and `set-version` moving pinned README links.

## History

- 2026-12-02: drafted in the sibling checkout `../hhs3-ts-bettersqlite3-13`, uncommitted, against `65c11ed` and that checkout's trial of the better-sqlite3 13 upgrade. It said better-sqlite3 13 needs no install step at all, as the trial's draft did; the landed upgrade found the build step npm adds on lockfile installs.
- 2026-12-03: moved here and revised against `13b00ef`: step 0 done; the move to `@hhs3`; the lockfile build step in *Background*, the user's install instructions, the docs and the rehearsal; untracked files in tarballs, with a tarball check in the release script; two more dependency fixes for `@types/` packages, and a parsed import check; line numbers.
- 2026-12-03: finalized against `e4be982` with decisions 2, 3 and 4: folder names, prereleases on the local registry, releases by hand from the release checkout with a git tag. *How a release runs* and the release script's prerelease, tag and `set-version` steps are new.
- 2026-12-03: copied into the release checkout, which moved to `/Users/santi/Hyper-release/hhs3-ts-release`, outside the dev workspace; the release script's link check dropped, since nothing above the checkout can stand in for a missing package; the changes are made there, one step at a time, and the memoblocks projects wait until this work lands in main.
- 2026-12-11: done; the release process moves to `RELEASING.md`.
