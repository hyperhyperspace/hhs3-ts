# better-sqlite3 13

- **Status:** implemented 2026-12-02, committed in `db1cab2`. See *As implemented* for what differs from the plan below. A trial of most of it sits uncommitted in the sibling checkout `../hhs3-ts-bettersqlite3-13`, at `65c11ed`. This plan replaces the draft of the same name there and corrects it in four places (see *What the trial draft got wrong*).
- **Written:** 2026-12-02, against `8dacb97`. Implemented on `4a1a353`.
- **Modules:** util (a bounded map); dag_sqlite, rdb_adapter_sqlite, rhost_node, rhost_client_node and rdb_tools (dependency, Node floor, statement reuse); dag_sql (test dependency); the root `package.json`, `package-lock.json` and `README.md`. Outside the repo: the dev workspace's `package.json` and mb-chat's.

## Summary

The tools (`rdb`, `rpack`, `rhost`, `rkeys`) depend on better-sqlite3 12, which fetches its native binary in an install script. npm 12 blocks dependency install scripts unless they are approved. So once the tools are published, `npm install -g` succeeds and the first run crashes. better-sqlite3 13 ships its binaries inside the package and has no install script.

Moving to 13 has three costs, and this plan pays each:

- **A Node floor.** 13 needs Node 22.14.0 or later (23.6.0 or later on Node 23). On an older Node it crashes with no message. The tools check and say so.
- **Statement memory.** 13 frees an unreferenced statement only when control returns to the event loop. Our code prepares a statement per call, and whole passes run without returning to it. Measured: 100,000 such calls take 362 MB on 13 and 11 MB on 12. Two places now prepare each SQL text once: dag_sqlite's connection and `SqliteTarget`.
- **Installing from a lockfile.** npm invents a `node-gyp rebuild` step for 13 when it installs from a lockfile. With the repo's current `allowScripts` entry that step runs, and on a machine without Python the install fails. The entry becomes `false`, which stops it.

Everything under *What was checked* was run on 2026-12-02 (Node 24.18.0, macOS arm64, better-sqlite3 13.2.0 and 12.11.1, npm 10.9.11, 11.16.0 and 12.2.3), for this plan unless it says the trial did.

## Background

- **Install script**: a package's `preinstall`, `install` or `postinstall` script, which npm runs when it installs the package. better-sqlite3 12's is `prebuild-install || node-gyp rebuild --release`: download a binary, or compile one.
- **`allowScripts`**: a map in the root `package.json`. `"name": true` approves a dependency's install script and `"name": false` denies it. npm 12 blocks a script that has no entry. npm 11 runs it and warns, and only from 11.16 on does `false` stop the invented build step below: 11.13.0, 11.14.1 and 11.15.0 run it regardless. npm 10 has no such map and runs every script.
- **Lockfile install**: an install that takes its package list from `package-lock.json`: `npm ci`, or `npm install` with a lockfile and unchanged dependencies. A global install (`npm install -g`) and `npx` use no lockfile.
- **The invented build step**: a lockfile does not record a package's `gypfile: false`. For a package that ships a `binding.gyp` file and has no install script, npm then assumes the default one, `node-gyp rebuild` ([npm/cli#9837](https://github.com/npm/cli/issues/9837), open). better-sqlite3 13 is such a package. Since 13.2.0 its `binding.gyp` compiles nothing when the package already holds a binary for the machine, but node-gyp itself still needs Python and `make` to get that far.
- **Node-API**: Node's stable interface for native addons, versioned. Version 10 arrived in Node 22.14.0 and 23.6.0. `process.versions.napi` gives the running Node's version. better-sqlite3 13 is built for version 10, and an older Node crashes when it loads it ([WiseLibs/better-sqlite3#1514](https://github.com/WiseLibs/better-sqlite3/issues/1514), open).
- **Prepare**: compiling SQL into a statement (`db.prepare(sql)`), which can then run many times. A statement holds about 3 KB.
- **Event-loop turn**: one round of Node's event loop. Timers and I/O callbacks run between turns. An `await` on a promise that is already resolved does not end a turn.
- **13's finalizer**: since 13.0 a statement nobody references is freed from a Node-API finalizer, and Node runs those from the event loop, not during garbage collection ([WiseLibs/better-sqlite3#1535](https://github.com/WiseLibs/better-sqlite3/issues/1535), open). Until a turn ends, every such statement stays allocated.
- **Pass**: one run of the projection or ingestion machinery over a target. A projection pass ends in `SqliteTarget.apply()`, one transaction for every row of the batch. An ingestion pass calls `resolveRow` and `writeRecord` once per captured change and ends in the settle, `commitIngest`, also one transaction. Neither can return to the event loop in the middle.
- **`SqlConnection`**: dag_sql's driver-neutral interface, `query(sql, params)` and `execute(sql, params)`. dag_sqlite implements it over better-sqlite3. Every SQL text sent through it is a constant of dag_sql or dag_sqlite (checked: none is built from a value).
- **Dev workspace**: `/Users/santi/Hyper/package.json` (`hyper-dev`), where `npm install` is run. Its `node_modules` serves this repo, and its postinstall regenerates this repo's `package-lock.json`.

## What was checked

### Installing

| Case | Result |
|---|---|
| npm 12.2.3, better-sqlite3 12.11.1, no approval, fresh install | exits 0 with a warning that the script was blocked; `require` then fails with `Could not locate the bindings file` |
| better-sqlite3 13.2.0, fresh install, any of the three npm versions | no build step runs; loads the binary in the package |
| 13.2.0 installed with `-g` and with `npx`, npm 11.16 and 12.2.3 | installs and runs, no warning (checked by the trial, with a throwaway package) |

Installing 13.2.0 from a lockfile (`npm ci`):

| npm | `allowScripts` entry for better-sqlite3 | `node-gyp rebuild` | With no Python on `PATH` |
|---|---|---|---|
| 10.9.11 | (not supported) | runs, compiles nothing | install fails; `--ignore-scripts` installs and loads |
| 11.16.0 | `true` (the repo today) | runs, compiles nothing | install fails |
| 11.16.0 | none | runs, with a warning | install fails |
| 11.13.0, 11.14.1, 11.15.0 | `false` | runs | install fails |
| 11.16.0 | `false` | does not run | installs and loads |
| 12.2.3 | `true` | runs, compiles nothing | install fails |
| 12.2.3 | none | blocked, with a warning | (not run) |
| 12.2.3 | `false` | does not run, no warning | (not run) |

"Install fails" means `npm ci` exits 1 and leaves no `node_modules/better-sqlite3`.

### Statements

- 100,000 `db.prepare(sql).get()` calls in one synchronous loop: 47 → 409 MB on 13.2.0, 47 → 58 MB on 12.11.1. With the statement prepared once, 47 → 53 MB on 13.2.0.
- The trial measured the workloads: an `rdb` script of 200 inserts created 610,157 statements in one turn and reached 2.6 GB. With each text prepared once it created 98 and ran in 3.2 s instead of 12.4 s. An initial projection of 3,000 rows created 18,032, then 28.
- Only a turn frees a statement: yielding with `await Promise.resolve()`, `queueMicrotask` or `process.nextTick` frees nothing (trial).
- A statement prepared once stays right across schema changes on 13.2.0. Each of these was run against statements prepared before the change:
  - a column added by the same connection, and by another connection: `SELECT *` returns the new column;
  - a table rebuilt (new table, copy, drop, rename): the statement reads the rebuilt table;
  - `PRAGMA schema_version` returns the new value after a change by either connection, also inside a transaction after the transaction's own schema change;
  - a statement whose table is gone throws `no such table`, and works again once the table is back;
  - an `INSERT … RETURNING` keeps working after an index is created.
- No source file calls `bind`, `pluck`, `raw`, `expand`, `safeIntegers`, `columns` or `iterate` on a statement. `rdb_like_match`, the one SQL function the target registers, does not touch the database.

### Tests

In the trial checkout, with its own `npm install`: `npm run build`, `npm test` (2,569 passing tests) and rdb_adapter_sqlite's `test:projection:full` pass on 13.2.0.

## What the trial draft got wrong

1. **The `allowScripts` entry is not inert.** The draft says `"better-sqlite3": true` "does nothing now. Remove it or not." With it, or with no entry on npm 11, a lockfile install runs `node-gyp rebuild` and fails without Python. It must become `false`.
2. **The statement map needs a limit.** The draft proposes replacing the trial's limited cache with an unlimited map, arguing that the texts are bounded by the schema. They are not: `SqliteTarget.readQuery` writes the query's `LIMIT` into the text as a number and writes one `?` per value of an `IN` list. An app that pages with a growing limit, or filters by lists of varying length, makes a new text each time. The limit stays.
3. **The dev workspace.** `node_modules` for this repo comes from `/Users/santi/Hyper`, whose `package.json` has its own `allowScripts` entry, and whose workspace mb-chat depends on better-sqlite3 `^12.11.1` for one test. Left alone, the workspace would hold two copies.
4. **No tests.** The trial added none for the floor or for statement reuse.

## Design

```
prepared(sql)              s = statements[sql]
                           if s is missing: s = db.prepare(sql); statements[sql] = s
                           return s

dag_sqlite connection      statements: a map per connection, no limit (the texts are constants)
                           query and execute run prepared(sql)

SqliteTarget               statements: a StatementCache per target, private to the package
                           every prepare in an instance method is prepared(sql)
                           schemaVersion: prepared('PRAGMA schema_version').get(), not db.pragma()

StatementCache             a map from SQL text to statement that keeps the 1,024 most recently used;
                           asking for a text moves it to the front, a new text past the limit drops the oldest

each bin of rdb_tools      first import: node_floor
node_floor                 if process.versions.napi < 10: print "<tool>: needs Node.js 22.14.0 or later
                           (23.6.0 or later on Node 23); this is Node.js <version>" and exit 1
```

- **Why a map and not preparing outside loops, or yielding.** The trial's analysis holds. The loops that issue dag_sqlite's queries are in dag and dag_sql, which only see `SqlConnection`. `SqliteTarget`'s per-row statements are spread over helpers that three kinds of caller reach, and their texts depend on the table and the columns a row sets. `apply()` and the settle are single transactions and cannot yield.
- **The limit.** 1,024 statements is about 3 MB. A dropped statement is freed at the next turn, like any other. The fixture's two tables need 27 texts.
- **`db.pragma()`** prepares a new statement on every call. `schemaVersion()` runs at every entry point, so it moves to a prepared statement. The other `pragma` calls run once per open and stay.
- **`SqliteTarget.inspect(db)`** is static and takes a bare database. It keeps `db.prepare`: it runs once per call and has no target to hold a cache.
- **rhost_client_node** keeps `database().prepare(...)`. Its client prepares 1 to 4 statements per API call (`registerKey`, `lookupKey`, an events read), and the app drives those calls. Its texts are constants, from 9 `prepare` calls.
- **The floor check runs before any better-sqlite3 code.** better-sqlite3 loads its binary when the first `Database` is constructed, and the bins import `node_floor` first.

## Changes, in landing order

The trial's working tree has steps 1, 3 and most of 4. Of the files it changed, only `sqlite_target.ts` and the root `package.json` differ in this checkout from `65c11ed`, so every other file can be copied from the trial. `sqlite_target.ts` has to be redone here (step 4).

0. **Before starting.** Commit or set aside the uncommitted target-format work, so this lands as its own commit.
1. **Manifests.**
   - `better-sqlite3`: `^12.11.1` → `^13.2.0` in dag_sqlite, rdb_adapter_sqlite, rhost_node, rhost_client_node, rdb_tools and, as a test dependency, dag_sql. `@types/better-sqlite3` stays at `^7.6.0`.
   - `"engines": {"node": "^22.14.0 || >=23.6.0"}` in the five packages that load better-sqlite3 at runtime.
   - Root `package.json`: `allowScripts` gets `"better-sqlite3": false`.
2. **The dev workspace** (outside this repo).
   - `/Users/santi/Hyper/package.json`: `allowScripts` gets `"better-sqlite3": false`.
   - `/Users/santi/Hyper/mb-chat/package.json`: `better-sqlite3` → `^13.2.0`.
   - `npm install` in `/Users/santi/Hyper`. Its postinstall rewrites this repo's `package-lock.json`. Expected there: better-sqlite3 at 13.2.0 with no `hasInstallScript`, `node-addon-api` added, and `prebuild-install`, `bindings` and their dependencies gone (35 packages in the trial).
3. **The Node floor.**
   - `modules/rdb_tools/src/node_floor.ts`, as in the trial, the first import of `bin/rdb.ts`, `rpack.ts`, `rhost.ts` and `rkeys.ts`.
4. **Statement reuse.**
   - dag_sqlite, `openSqliteConnection`: a map per connection, as in the trial.
   - rdb_adapter_sqlite: `src/statement_cache.ts` as in the trial, **not** exported from `src/index.ts`.
   - `SqliteTarget`: a `statements` field made in the constructor, a private `prepared(sql)`, and every `this.db.prepare(` in the class replaced by `this.prepared(` (92 today). `schemaVersion()` reads `prepared('PRAGMA schema_version').get()`. The two `db.prepare(` calls in the static `inspect` stay.
   - rhost_client_node's `client.ts` is left as it is here. The trial's change to it is not ported.
5. **Docs.**
   - Root `README.md`, *Building*: the supported Node is 22.14.0 or later, and one paragraph on lockfile installs: with npm 11 or 12, an app that depends on these packages puts `"allowScripts": {"better-sqlite3": false}` in its `package.json`; with npm 10, a lockfile install needs Python and `make`, or `--ignore-scripts`. It links npm/cli#9837.
   - rdb_tools's README, *Build*: the Node floor, as in the trial.
   - The READMEs of dag_sqlite, rdb_adapter_sqlite and rhost_client_node link that paragraph.

## Tests

- **Statements per pass (rdb_adapter_sqlite).** A capturing target projects 50 rows, then 500 more, with `prepare` counted on its database. The second apply prepares no more statements than the first. Then 500 native inserts are ingested and settled: the pass prepares fewer statements than a fixed small number, whatever the row count. This fails if a per-row `this.db.prepare` comes back.
- **The cache's limit (rdb_adapter_sqlite).** A cache with limit 3: a text asked for again is the same statement, a fourth text drops the least recently used one, and a dropped text is prepared again when asked for.
- **Statements per query (dag_sqlite).** 1,000 `loadHeader` calls on one DAG prepare one statement.
- **The floor (rdb_tools).** Each of the four bins, run with a preload that sets `process.versions.napi` to 9, exits 1 and prints the floor message with the tool's name. Run normally, `rkeys --help` exits 0.

## Verification

After step 2:
- `npm ls better-sqlite3` in `/Users/santi/Hyper` lists one version, 13.2.0.
- `node_modules/better-sqlite3/build` does not exist (no build step ran).

After step 5, from this repo:
- `npm run build`.
- `npm test`: every suite passes. The trial's count was 2,569 at `65c11ed`; this checkout has more tests.
- `npm run test:projection:full --workspace=modules/rdb_adapter_sqlite`.
- `grep -c "this.db.prepare(" modules/rdb_adapter_sqlite/src/sqlite_target.ts` prints 0.
- The `rdb` script of 200 inserts with a SQLite projection stays under 500 MB and creates fewer than 200 statements.
- A lockfile install with no Python: copy `package.json`, `package-lock.json` and each module's `package.json` to a scratch folder and run `npm ci` there with a `PATH` that holds only `node`, `npm` and `/bin`. It exits 0, and `require('better-sqlite3')` opens a database. Checked with the trial's manifests and lockfile: exit 0 with `false`, and exit 1 (`gyp ERR! find Python`) with `true`.
- mb-chat's tests pass.

## Stop and report

- A test fails on 13 that passes on 12, other than by running out of memory before step 4.
- The dev workspace install leaves two versions of better-sqlite3, or creates `node_modules/better-sqlite3/build`.
- A statement prepared once returns wrong columns or rows after a schema change. The checks above say it will not; if a test shows otherwise, the map is the wrong tool and the plan needs rethinking.

## Rollback

Revert the commit and the two files outside the repo, and run `npm install` in `/Users/santi/Hyper`. 12 has an install script, so both `allowScripts` entries go back to `true` with the revert.

## As implemented

Done on 2026-12-02 on `4a1a353`, and committed in `db1cab2`. What differs from the plan above:

- **One bounded map for both places.** Asked whether to keep the trial's `StatementCache` or to put a generic bounded map in util and use it in dag_sqlite and in `SqliteTarget`, with the second recommended, the user answered "go ahead now" without choosing. The second was built. `LruMap<K, V>` in util keeps its `limit` most recently used entries (`get`, `set`, `has`, `size`). dag_sqlite's connection and `SqliteTarget` each hold an `LruMap<string, Statement>` of 1,024 and a `prepared(sql)` of five lines over it. There is no `statement_cache.ts`. util moves from a test dependency to a dependency of dag_sqlite and rdb_adapter_sqlite. dag_sqlite does not need the limit, since its texts are constants, but it has the same mechanism.
- **`allowScripts: false` needs npm 11.16.** On 11.13.0, 11.14.1 and 11.15.0 a lockfile install runs `node-gyp rebuild` whatever the entry says. The root README says so: the entry from npm 11.16 on, and for an older npm Python and `make`, or `--ignore-scripts`. The README names npm 11.13.0 as supported, which holds on a machine that has Python and `make`.
- **The floor's message** takes the tool's name from `rdb.js` or `rdb.ts`, so it reads the same when a bin runs from source.
- **rhost_node's README** links the install note too: it loads better-sqlite3 like the other four.

Tests added:

- `[ADPTS-SQL37]` (rdb_adapter_sqlite): projecting 150 more rows prepares 1 statement and ingesting 150 native writes prepares 11, each checked against a bound of 30. With reuse switched off, projecting prepares 914 and the test fails.
- `[ADPTS-SQL38]` (rdb_adapter_sqlite): the same query again prepares nothing, 1,099 more limits prepare one statement each, the last is still prepared, and the first was dropped and is prepared again. Fails with reuse switched off.
- `[ADPTS-SQL39]` (rdb_adapter_sqlite): `LruMap` itself. util has no suite of its own.
- `[SQLITE_DB_05]` (dag_sqlite): 1,000 reads of a header and 38 appends prepare nothing new. With reuse switched off the reads prepare 1,000 and the test fails.
- `[RDB_TOOLS71]` (rdb_tools): each of the four bins, run with a preload that reports Node-API 9, exits 1 with the floor message and nothing on stdout, and `rdb --help` runs normally. Fails when a bin loses the import.

Verified:

- `npm ls better-sqlite3` in the dev workspace lists one version, 13.2.0, and no `build` folder was made.
- `package-lock.json`: better-sqlite3 13.2.0 with no install script, `node-addon-api` added, `prebuild-install`, `bindings` and their dependencies gone.
- `npm run build` passes. `npm test` passes: every module's suite, 2,590 passing tests. rdb_adapter_sqlite's `test:projection:full` passes.
- No `this.db.prepare(` is left in `sqlite_target.ts` outside `prepared`.
- The `rdb` script of 200 inserts with a SQLite projection: 99 statements created, 46 → 432 MB.
- A lockfile install of this repo's manifests on a `PATH` with no Python or `make`, npm 11.16.0: exit 0, and better-sqlite3 13.2.0 opens a database.
- mb-chat's test passes.

Outside the repo, the dev workspace's `package.json` has `"better-sqlite3": false`, mb-chat depends on `^13.2.0`, and `npm install` was run in `/Users/santi/Hyper`.

## Decisions

1. **The statement map in `SqliteTarget`: limited or not.** Recommended: limited to 1,024, as the trial has it, because a query's text carries its `LIMIT` and the length of its `IN` lists. The other option, the draft's, is an unlimited map; it would also need `LIMIT ?` in `readQuery` and would still grow with `IN` lists. *Built limited.*
2. **Where the statement map's class lives.** Recommended at first: private to rdb_adapter_sqlite, and rhost_client_node unchanged. *Built as a generic `LruMap` in util, used by dag_sqlite too (see As implemented). rhost_client_node is unchanged.*
3. **Whether to wait for upstream.** Recommended: do not wait. #1535 (the finalizer) and npm/cli#9837 (the invented build step) are open with no fix scheduled, and this plan works around both.

## Not in this plan

- **A runtime floor in the libraries.** An app that uses dag_sqlite, rhost_node or rhost_client_node directly on an old Node gets npm's `engines` warning at install, then the crash. For rdb_adapter_sqlite the app constructs the `Database` itself, so no check of ours could run first.
- **Statements an app prepares.** Apps write through the handle `wrapDatabase` gives them, which prepares what the app asks. An app that prepares inside a long loop meets the same memory growth in its own code.
- **node:sqlite.** Moving to Node's built-in SQLite would remove the native dependency. On 2026-12-02 it is stable only in the Node 27 alpha. Worth another look after Node 27.0.0 (planned for 2027-04-22).
- **dag_sqlite's query count.** An insert issues more DAG queries the longer the history is. Preparing once makes each query cheaper and does not change how many there are. That is separate work.
