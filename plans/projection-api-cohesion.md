# Projection reads and writes: one API

- **Status:** implemented on 2026-11-30, in the commit that adds this file: the fixes that needed no design on 2026-11-29 (*Landed*), and steps 1 to 5, the docs and their follow-ups on 2026-11-30 (*As implemented*). Revised after a review on 2026-11-29 and another on 2026-11-30, which are folded in (*History*).
- **Written:** 2026-11-29, against `8917000`, revised twice the same day and once on 2026-11-30. Line numbers are from the working tree with the fixes, on top of `8917000`.
- **Modules:** rdb_adapter, rdb_adapter_sqlite, rdb_adapter_idb, rdb_adapter_test, rdb_projection, rdb_react, rhost, rhost_client, rhost_client_node, rhost_client_browser
- **Open questions:** settled as proposed, as both reviews agreed. Each answer is in the section it decides (*History*).

## Summary

Reads come from HIP-5's query engine (`QuerySource`, `QueryEngine`), and writes from HIP-20's writer (`RowWriter`). The two were designed at different times, but they already agree on most things: row shapes, value forms, `null`, and handles that start nothing until they are used. A component that reads with `useQuery` and writes with `useWriter` works the same on memory, SQLite and IndexedDB.

What still differs is of two kinds. The bugs that needed no design were fixed first (*Landed*). What is left needs decisions, and lands in this order:

1. **The id column.** A custom `idColumn` breaks queries on SQLite. This proposal removes the option.
2. **Query refusals and json comparisons.** A bad query fails differently on each target, and so does a json value in a comparison, also in the engine's own check of which commits concern a query. Queries get a typed refusal, as writes have. A json column gets one meaning everywhere, and the engine learns each table's column types.
3. **What the query source can answer.** It gains `lookupKey`, a read of the writer key's id, and `canWrite()`, and `watchRowHash` can report a refused insert.
4. **Op events on the query source.** An app hears the refusals and flips of rows no query shows, without rhost's polling.
5. **One call to open a projection from a client.** `openProjection` in the Node and browser clients.

## Landed

Implemented in the working tree on 2026-11-29. Each new test failed on `8917000` where it says so, and every suite of the six modules passes.

- **`QueryEngine` is a `QuerySource`.**
  - The engine has `openWriter` only when its target can write (`modules/rdb_adapter/src/query_monitor.ts:63-79`), so `isWritableTarget(engine)` answers.
  - `QuerySourceImpl` and `engine.source` are gone: an app passes the engine itself, as in `<ProjectionProvider source={engine}>`.
  - `monitor` also takes a query or a query set typed as either one, as `QuerySource` declares it.
  - The callers in this repo's tests and READMEs were updated. mb-user and mb-chat use `RdbProjection` and don't change.
- **`RdbProjection.stop()` closes its query engine** (`modules/rdb_projection/src/projection.ts`, `doStop`).
  - A target that outlives the projection, as a `MemoryTarget` does, no longer re-runs its queries.
  - The closed engine is kept, and a projection stopped before its first query makes a closed one, so nothing attaches to the target after `stop()`.
  - `[RDBPROJ40]` failed before.
- **`RdbProjection.openWriter()` over a target that can't write refuses with `WriteRefusedError('no-capture')`,** not a plain `Error`. `[RDBPROJ41]` failed before.
- **SQLite binds a value compared with a `json` column as the column stores it: canonical json text** (`compileWhere`, `modules/rdb_adapter_sqlite/src/sqlite_target.ts:1962`).
  - Before, a string, a boolean or an integer compared with a `json` column matched no row. better-sqlite3 binds a number as a REAL, so `7` compared as `'7.0'`. Only a float with a fraction matched.
  - A page after a row (`.after(id)`) binds the anchor's values the same way, so it no longer came back empty when it was ordered by a `json` column. Step 2 then refused ordering by a `json` column, so this binding now matters for no query, and `[WR26]` lost its page.
  - Memory and IndexedDB already compared these values by value.
  - `[WR26]` runs on all three targets. It failed on SQLite.
- **SQLite gives `undefined` for the row identity of a table it doesn't have,** as memory and IndexedDB do (`rowIdentityForLocalId` and `localIdForRowHash`, `sqlite_target.ts:1906-1922`). It threw before. `[WR27]` failed on SQLite.
- **`useProjection()`'s error reads "rdb_react's hooks must be used inside ProjectionProvider".** It named `useQuery`, whatever hook was used. `[REACT15]` failed before.

## What happens today

1. **A custom id column breaks queries on SQLite.**
   - `AdapterConfig.idColumn` renames the id column (`modules/rdb_adapter/src/types.ts:49`), and each table's meta records the name.
   - The query engine takes one id column for every table, `'id'` by default (`query_monitor.ts:76`). `RdbProjection` makes its engine with the default (`projection.ts:511`).
   - So on SQLite, a query with `.select()` asks for an `"id"` column the table doesn't have, and so does the read of a page's anchor (`query_monitor.ts:592`). Both fail.
   - `TableQuery.whereExpr` (`modules/rdb_adapter/src/query_builder.ts:179`), `evalWhere`'s fallback for `id` (`query_eval.ts:89`), the engine's relevance check (`query_monitor.ts:546`) and `strip` (`query_monitor.ts:728`) also assume `id`.
   - A row of a table with another id column holds both keys, `id` and its own (`memory_target.ts:465`, `sqlite_target.ts:1282`, `idb_target.ts:89`). Spread into an update, it is refused with `unknown-column` on `id`.
   - One test sets a custom id column (`modules/rdb_adapter/test/schema_actions_tests.ts:493`), and it runs no query.
   - The option frees `id` for a schema column of that name. `columnNames` does that too, and the projection already refuses such a column and suggests renaming it (`schema_actions.ts:111`).
2. **A bad query fails differently on each target.**
   - Writes have one check, `checkWrite` (`writer.ts:106`), and one error, `WriteRefusedError`, with a reason. Reads have neither.
   - An unknown table gives `[]` on memory and IndexedDB (`memory_target.ts:435`, `idb_target.ts:619`), and throws on SQLite.
   - An unknown column throws SQLite's own error. Memory and IndexedDB read it as `null` in `WHERE`, and leave it out of `select`.
   - A bad predicate, a missing parameter, or a query with both `before` and `after` throws a plain `Error` (`where_parser.ts:274-280`, `query_builder.ts:87`).
3. **A json value compares differently on each target, and in the engine.**
   - **Objects.** SQLite compares json text, so two equal objects match. Memory and IndexedDB never match an object or an array: `compareProjectedValues` gives them no order (`query_eval.ts:142`), and a comparison with no order is false (`query_eval.ts:71`).
   - **Mixed types.** Memory and IndexedDB compare `true` equal to `1`: the comparison turns a boolean and a number into 0 or 1 (`query_eval.ts:126`), as a boolean column needs. In a json column they are different values, and SQLite compares `'true'` with `'1'`.
     - So `data != 1` leaves out a row whose `data` is `true` on memory and IndexedDB, and keeps it on SQLite.
     - `"hi" != 7` is false on memory and IndexedDB, which give the pair no order, and true on SQLite.
   - **The engine's relevance check** decides which commits concern a query (`query_monitor.ts:548`).
     - It evaluates the predicate with no column types, as memory does, so it gives the same answers.
     - Over SQLite it then misses a change the query would show. For a query on `data != 1`, an apply that inserts a row whose `data` is `true` re-runs nothing.
     - The engine has no column types to give it: its target type exposes none (`query_monitor.ts:23-24`).
   - **No shared read of a table's column types.** Memory has `columnTypes(table)` (`memory_target.ts:708`), IndexedDB `columnType(table, column)` (`idb_target.ts:1232`), and SQLite none.
   - **A list parameter can't stand for one value** (`where_parser.ts:275`), so a json column can't be compared with an array at all.
   - **Ordering, ranges, `LIKE`, `length()` and arithmetic** follow json text on SQLite and JavaScript types on memory and IndexedDB.
     - A string and a number in the same column order differently.
     - `length(data)` counts the quotes on SQLite (`length('"hi"')` is 4), and the characters elsewhere (2, `query_eval.ts:95`).
   - **IndexedDB sorts and pages without the column types** (`idb_target.ts:628`, `:630`), which memory passes (`memory_target.ts:452`, `:454`).
4. **A row read again with the same value can come back as a new object.**
   - The engine compares rows with `JSON.stringify` (`query_monitor.ts:468`, `:745`), which depends on key order. The writer compares with `json.eq`.
   - On SQLite, a native write can store json text in any key order. The settle that ingests it rewrites the text in canonical form and names the table (`sqlite_target.ts:1630-1634`). So the query re-runs and reads `{"a":2,"b":1}` where it read `{"b":1,"a":2}`. The row and the snapshot are new, and a component renders, for a value that didn't change. This was checked on 2026-11-29.
   - Memory and IndexedDB don't rewrite json at a settle (`types.ts:391-393`), and rdb gives a row back in the key order it was written. So a write through the writer keeps its row there.
   - `.col()` dedups and sorts the keys it exports by `JSON.stringify` too (`query_monitor.ts:496-508`).
5. **Key lookups and the writer key live outside the query source.**
   - `QuerySource` has row identity (`rowHash`, `localId`, `watchRowHash`) and `tableNames` (`query_builder.ts:15-35`), but nothing for keys.
   - To find a public key's id, a binding out of process calls `RhostClient.lookupKey` (`modules/rhost_client/src/types.ts:130`). Each client implements it on its own: `modules/rhost_client_node/src/client.ts:231` and `:293`, and `modules/rhost_client_browser/src/client.ts:163` and `:364`. In process, `RdbProjection.idForKeyHash` takes a key hash instead (`projection.ts:443`).
   - The writer key's id comes from `RowWriter.writerKeyId()` (`types.ts:742`) or from `RhostClient.me()`.
     - The first needs a writer, and opening one throws `no-capture` on a target without capture (`memory_target.ts:502`). Without a writer key, it throws `no-writer-key`.
     - The second interns the host's key, which is a write (`rhost_client_node/src/client.ts:286`).
6. **What became of a write is heard in three places.**
   - `watchRowHash` ends silently when ingestion refuses the insert (`query_monitor.ts:143`).
   - A query's snapshot carries the events of the rows it shows.
   - Anything else needs `RdbProjection.subscribeOpEvents` (`projection.ts:389`), which delivers after each sync and filters flips by the `eventAuthors` option (`projection.ts:108`). The other way is `RhostClient.events`, which polls the log every 500 ms (`rhost_client_node/src/client.ts:28`, `:271`).
   - rhost's in-process client uses `subscribeOpEvents` for its own `events.watch`, as a signal that events arrived (`modules/rhost/src/client.ts:63-87`), and rdb_repl uses `RdbProjection.open`'s `onOpEvents` option (`modules/rdb_repl/src/projection/command.ts:197`).
7. **A client process assembles its projection by hand:** the client, a target over the projection's database, the host's commits forwarded to the target (`watchCommits`, then `notifyExternalCommit`), and a query engine.
   - Before the host's first start there is no projection database, and `openClient` takes care not to create one.
   - On Node it opens the file with `fileMustExist` (`rhost_client_node/src/client.ts:172-176`). In a browser it deletes a database its own open created (`rhost_client_browser/src/client.ts:91-121`).
   - `new Database(path)` and `IdbTarget.open` would create one.
   - rhost sets capture up in the projection's database (`modules/rhost_node/src/platform.ts:283`, `modules/rhost_browser/src/platform.ts:158-161`). The setting stays with the database: a target opened over it later captures, with the flag or without it (`sqlite_target.ts:523-527`, `idb_target.ts:171-174`).

## Design

### 1. The id column is always `id`

- `AdapterConfig.idColumn` goes away. Every projected table's id column is `id`, and `ProjectedRow.id` is the only id a row has.
- The code that gives a row a second id key goes (`memory_target.ts:465`, `sqlite_target.ts:1282`, `idb_target.ts:89`), and so does the engine's `idColumn` parameter (`query_monitor.ts:76`). A row read from a query then spreads into `update` as it is.
- The projection's refusal of a schema column named `id` suggests only `columnNames` (`schema_actions.ts:111`).
- Nothing uses the option today. hhs3 is unreleased, so a database projected under it is projected again, as HIP-20 does for targets made by earlier code (`hips/0020-unified-write-api.md:555`).
- The other choices were to keep the option and have the engine and the writer refuse such tables, or to support a different id column per table. The second would have to reach the engine, the row type and every hook, for an option nothing uses.

### 2. Query refusals and json comparisons

**A typed refusal for reads**, like the one for writes (`types.ts:759`):

```ts
export type QueryRefusal = 'unknown-table' | 'unknown-column' | 'invalid-query';

export class QueryRefusedError extends Error {
    constructor(readonly reason: QueryRefusal, message: string) {
        super(message);
        this.name = 'QueryRefusedError';
    }
}
```

- A shared `checkQuery(shape, plan)` in rdb_adapter checks each column a plan names, in `select`, `where` and `orderBy`, against the table's columns: the id column, the author column and the columns of its meta. Each target runs it in `executeQuery`, inside its read.
- An unknown table is refused with `unknown-table` on every target.
  - That matches writes, and what SQLite already did. A mistyped name shows at once, not as an empty list forever.
  - The other choice, `[]` as memory and IndexedDB gave, would have let a component that mounts before its group's first sync show nothing instead of an error.
  - A monitor that meets it shows the error, and runs again when an apply creates the table: the apply names the table in `schemaTables` (`query_monitor.ts:441`).
  - rdb_react's README shows `if (error !== undefined) throw error;` (`modules/rdb_react/README.md:27`). A component that queries a table before it exists would throw there. A binding takes its table names from `tableNames`, which gives `{}` until the tables exist, so it doesn't query them before. The README says so beside the example. An app's startup screen can wait for its groups first, with `whenTableGroupReady` (*As implemented*).
- The parser and the builder throw `invalid-query` for a bad predicate, a missing parameter, a list given for one value, `before` with `after`, and a limit that isn't a non-negative integer. It extends `Error`, so code that catches any error still does.

**One meaning for a json column.**

- **What a query can do with one.** It can select it, test it with `IS [NOT] NULL`, and compare it with a literal or a parameter by `=`, `!=`, `IN` or `NOT IN`, under any `AND`, `OR` or `NOT`. Anything else that names a json column is refused with `invalid-query`:
  - ordering by it, `<`, `<=`, `>` and `>=`;
  - `LIKE`, `length()` and arithmetic;
  - a comparison with another column.

  None of these has a meaning that holds on every target, so refusing them leaves no query whose answer depends on the target. Leaving them to each target would work for an app whose json column holds one type, but its queries would mean something else on another target.
- **The comparisons it can make are by value on every target,** as canonical json text, which is how SQLite stores it.
  - Scalars of one type already compare that way (*Landed*).
  - `compareProjectedValues` compares canonical text for a json column before any other rule. So `true` and `1`, or `"hi"` and `7`, are different values, as on SQLite, and two equal objects are equal.
  - `evalWhere` gains the column types, as `compareSortTuples` has them (`query_eval.ts:157`). It passes the column's type to both `cmp` and `IN`.
- A json column still can't be compared with an array: a list parameter means `IN`.
- **The engine learns each table's column types.**
  - Targets gain an optional read of them:
    ```ts
    export interface ColumnTypeIndex {
        // A table's projected column types, by column; undefined for a table
        // the target doesn't have.
        columnTypes(table: string): MaybePromise<{ [column: string]: ColumnType } | undefined>;
    }
    ```
    Memory's `columnTypes(table)` (`memory_target.ts:708`) already is one. IndexedDB and SQLite read theirs from the table's meta.
  - The engine passes them to `evalWhere` in its relevance check (`query_monitor.ts:548`). The check then gives the target's answer, so a commit that changes what a query shows always re-runs it.
  - It keeps a table's types once it has read them. It drops them for a table an apply names in `schemaTables`, and for every table at a `reconnect`.
  - A monitor's run reads its table's types before its query, when the engine has none for the table: on its first run, and on the run after they are dropped. An apply that names the table in `schemaTables`, and a `reconnect`, re-run every monitor they concern (`query_monitor.ts:441`, `:427`), so no monitor stays without them.
  - A commit that arrives while they are being read is checked without them. Its rows are in the run's result anyway: it committed before the run's query started.
  - Over a custom target without the read, the check runs untyped, as today.
- **Rows compare by value.**
  - The engine compares rows value by value (`query_monitor.ts:468`, `:745`): a json value by its canonical text, as `json.eq` does, and anything else as it is. `json.eq` on a whole row would throw on any NULL column. `.col()`'s keys are deduplicated and sorted by canonical text.
  - SQLite's rewrite of json text at a settle then changes nothing a component sees.
- **IndexedDB passes the column types to its sort and its page bound** (`idb_target.ts:628`, `:630`), as memory does. No result a test can see changes today, but the two targets' code then matches.

### 3. What the query source can answer

These go on `QuerySource`, which keeps its name. With them, it still names what it is: queries, and what a binding needs to name rows, tables and keys.

- **`lookupKey(publicKey): Promise<number | undefined>`** on `QuerySource`, so on `QueryEngine` and `RdbProjection`.
  - It checks the key with `validateKey`, hashes it with the recorded hash suite, and gives its id in the key table, or `undefined`. It stores nothing. It throws on a malformed key, and on a target with no writer record, whose hash suite is unknown.
  - The check and the hash are one function in rdb_adapter, the one the writer's `keyOf` already does (`writer.ts:255`). The Node and browser clients call it too, in place of their own.
  - A binding can then check whether a key is in a table before it writes, with no client:
    ```ts
    const id = await source.lookupKey(publicKey);
    const member = id !== undefined
        && (await source.selectFrom(t.caps).where("grantee_key_id = :id AND label = 'member'", { id }).results()).length > 0;
    if (!member) await w.insert(t.caps, { label: 'member', grantee_key_id: { pk: publicKey } });
    ```
  - `.where()` keeps taking key ids, not `{ pk }`. A query's plan is built synchronously, and a key that isn't interned yet would have to be looked up again at every commit. `{ pk }` there waits until a binding asks for it.
- **The writer key's id, read without a writer:** `ownKeyId(): Promise<number | undefined>`, from the writer record. It gives `undefined` when the record holds no writer key, and stores nothing.
  - Its name isn't `writerKeyId`, because `RowWriter.writerKeyId()` throws without a key. A writer that asks for its signing key expects one. A read-only view that asks which rows are "mine" doesn't, and a second `writerKeyId` with another contract would be read as the same method. `RhostClient.me()` is the client's name for a similar read, but it interns the key, which is a write.
- **`canWrite(): boolean`,** on targets and on `QuerySource`: whether capture is set up, so whether `openWriter()` gives a writer.
  - The three targets always have `openWriter`, which throws `no-capture` on a target opened without capture (`types.ts:746-747`). So `isWritableTarget` tells a target that can never write from one that can, not whether this one will, and a UI couldn't tell a read-only projection without trying.
  - It answers at once, so a component can read it as it renders, to show or hide its edit controls. Memory knows at construction (`memory_target.ts:207`), IndexedDB once `IdbTarget.open` has returned (`idb_target.ts:174`), and SQLite at its first use, which is synchronous (`sqlite_target.ts:523-527`). That is also why it is a read, not an `openWriter` given only when capture is set up: SQLite learns it from the database file after the target and any engine over it are made.
  - It stays `true` while capture is switched off, which can happen at runtime (`memory_target.ts:382`): a UI's edit controls shouldn't follow that. A write made then is still refused with `no-capture`.
  - The engine gives `false` over a target without `openWriter`, and the target's answer over one with it. A custom target that has `openWriter` and no `canWrite` gives `true`, as `isWritableTarget` does today. `RdbProjection` answers the same way for its target.
- **`watchRowHash(table, id, onHash, { onFailure })`.**
  - `onFailure` is called once when the row's mapping is marked `ingestion_failure`, where the wait ends silently today (`query_monitor.ts:143`). It is never called after `onHash`, nor after the wait is stopped.
  - The options are optional, so hand-built sources and today's callers stay as they are. `useRowHash` doesn't change.
- **Left out until a binding needs them:**
  - `keyHashForId` and `publicKeyForId`, which `RdbProjection` already has (`projection.ts:435-441`);
  - a one-row read, `get(table, id)`;
  - more hooks and shorthands: `useOwnKeyId`, `useTableNames` and `TableQuery.byId(id)`.

### 4. Op events on the query source

```ts
// The log, read as RdbProjection.opEvents reads it: [] on a target without one.
opEvents(opts?: OpEventQuery | number): Promise<StoredOpEvent[]>;
// The events logged from the mark on, each once, in log order. Returns a
// function that stops them.
onOpEvents(listener: (events: OpEvent[]) => void): () => void;
```

- **The mark.** The engine keeps one: the id of the last event it has delivered.
  - When the first listener arrives, the engine reads the mark from the log's end, as a monitor reads its own when it starts (`query_monitor.ts:413-417`). Delivery starts there.
  - Events of commits that arrive while that read runs are held, and delivered if they are past the end it read.
  - So delivery starts a moment after the call, not at it: an event logged in between comes before the mark. `opEvents({ afterId })` reads anything earlier, as with `subscribeOpEvents` today (`projection.ts:385-388`).
  - `onOpEvents` returns before the mark is read. `QueryEngine.whenOpEventsReady()` resolves once it is read, and at once when it already is or no listener is attached. An event logged after it resolves is delivered. It is on the engine, not on `QuerySource`: `RdbProjection` waits on it (below).
  - A listener added later gets what comes after the mark.
  - When the last listener leaves, the mark is dropped, as `RdbProjection.unsubscribeOpEvents` does (`projection.ts:401-404`). The next first listener reads it again. Events logged while nobody listened are never delivered, also after a reconnect.
- **A `reconnect` reads the log after the mark.**
  - A process that doesn't run the projection may have missed commits while its connection was down.
  - Commits that arrive while the read runs are held behind it, and delivered after it, past what it read. So the missed events come first, and none comes twice.
- **`close()` drops the listeners, the mark and what is held.** A read still running delivers nothing.
- **On `RdbProjection`,** `onOpEvents` hands the call to its engine, and applies `eventAuthors` as `pushOpEvents` does (`projection.ts:573`).
  - `subscribeOpEvents` is rebuilt on it, and so is `RdbProjection.open`'s `onOpEvents` option. Its timing changes from after each sync to each commit. It stays, rather than going, because rhost and rdb_repl use it (`rhost/src/client.ts:81`, `rdb_repl/src/projection/command.ts:197`).
  - The rebuilt `subscribeOpEvents` stays async. It resolves once its engine's `whenOpEventsReady()` does, as today's resolves once it has read the mark (`projection.ts:389-397`).
  - So `open` keeps its order. It awaits `subscribeOpEvents` before its first sync (`projection.ts:180-183`), so the events of that sync are past the mark and delivered, and the log's backlog is not (`[RDBPROJ10]`).
  - rhost's in-process `events.watch` uses the push only as a signal, and reads the log by its own cursor (`rhost/src/client.ts:63-87`). It keeps working on the rebuilt one.
- **Out of process,** the engine hears the host's events only when its target is given the host's commits, as queries and `watchRowHash` need already (rdb_adapter's README, *Row identity and table names*). For an app that runs a query engine, this replaces `RhostClient.events` and its polling.

### 5. One call to open a projection from a client

```ts
// @hyper-hyper-space/hhs3_rhost_client_node
export function openProjection(hostDir: string): ProjectionClient;

// @hyper-hyper-space/hhs3_rhost_client_browser
export function openProjection(appName: string, host: string): Promise<ProjectionClient>;

export type ProjectionClient = {
    // A QuerySource, with openWriter when the target can write.
    readonly source: QueryEngine;
    readonly client: RhostClient;
    close(): Promise<void>;
};
```

- **On Node:**
  - it opens the projection's SQLite file with `fileMustExist` and `busy_timeout = 5000`, as `openClient` does (`rhost_client_node/src/client.ts:172-176`), and makes a `SqliteTarget` over it with capture, as rhost does (`rhost_node/src/platform.ts:283`);
  - it opens the client on the same database (`openClient(hostDir, { db })`);
  - it forwards the host's commits to the target, and makes a `QueryEngine` over it.

  `close()` closes all three.
- **In a browser:**
  - it checks that the projection's database exists, as the client's `openIfPresent` does (`rhost_client_browser/src/client.ts:91-121`), before `IdbTarget.open` on `browserProjectionDatabase(appName, host)`, which would create it. It opens the target with capture, as rhost does (`rhost_browser/src/platform.ts:158-161`);
  - the target's BroadcastChannel already carries the host's commits;
  - it opens the client, and makes the engine.
- **Before the host's first start** there is no projection, and `openProjection` throws on both clients, as `openClient` does. It leaves no file or database behind.
- **The writer is `source.openWriter()`.** The engine is the source, so the helper returns no writer of its own.
- **`client` is typed `RhostClient` on both,** since `openProjection` wires the Node client's `watchCommits` itself.
- **It takes no options.** A `{ readOnly: true }` that opened the target without capture couldn't work: rhost sets capture up in the projection's database, and a target opened over it captures with the flag or without it (*What happens today* 7). An app that only reads doesn't call `openWriter()`.
- An app that needs other target options still assembles the pieces itself.

## Changes, in landing order

1. **The id column** (rdb_adapter and its three targets).
   - Remove `AdapterConfig.idColumn`, `idColumn()` in `names.ts`, and the engine's `idColumn` parameter.
   - Remove the second id key from rows.
   - Reword the refusal in `schema_actions.ts:111`.
2. **Query refusals and json comparisons** (rdb_adapter, rdb_adapter_sqlite, rdb_adapter_idb).
   - `types.ts`: `QueryRefusal`, `QueryRefusedError` and `ColumnTypeIndex`.
   - A new `query_check.ts`: `checkQuery`, with the rule for json columns.
   - `where_parser.ts` and `query_builder.ts`: `invalid-query`.
   - `query_eval.ts`: canonical text first for a json column in `compareProjectedValues`, and the column's type in `evalWhere`'s `cmp` and `IN`.
   - `query_monitor.ts`: the column types per table, read by a run when the engine has none, and given to the relevance check; rows compared by `json.eq`; `.col()`'s keys by canonical text.
   - The three targets: `checkQuery` in `executeQuery`. IndexedDB and SQLite implement `ColumnTypeIndex`, and IndexedDB passes the column types to its sort and page bound.
3. **The query source's reads** (rdb_adapter, rdb_adapter_sqlite, rdb_adapter_idb, rdb_projection, rhost_client_node, rhost_client_browser).
   - `types.ts`: `canWrite` on `WritableTarget`, optional, so a custom target needn't have it. The three targets implement it.
   - `query_builder.ts`: `lookupKey`, `ownKeyId`, `canWrite`, and `watchRowHash`'s options.
   - `writer.ts`: the key check made shared.
   - `query_monitor.ts` and `projection.ts`: the implementations.
   - The two clients call the shared check.
4. **Op events** (rdb_adapter, rdb_projection, rhost).
   - `query_builder.ts` and `query_monitor.ts`: `opEvents` and `onOpEvents`, with the mark, its reset, the reconnect's read and `close()`; `QueryEngine.whenOpEventsReady()`.
   - `projection.ts`: `onOpEvents` through the engine, with `eventAuthors`. `subscribeOpEvents` and `open`'s option are rebuilt on it. `subscribeOpEvents` resolves once the mark is read, so `open` keeps its order.
   - rhost's in-process `events.watch` is checked against the rebuilt push.
5. **`openProjection`** (rhost_client_node, rhost_client_browser), with no options, refusing before the host's first start.
6. **Docs:**
   - rdb_adapter's README (*Reactive queries*, *Writing*, *Row identity and table names*);
   - rdb_react's README, with the note on `tableNames` beside its example;
   - the READMEs of rdb_projection, rhost_client_node and rhost_client_browser.

## Tests

**Existing tests that change.**
- `[ADPT05]` stops setting `idColumn`.
- `[REACT10]` builds a `QuerySource` by hand (`modules/rdb_react/test/run_tests.ts:443`). It gains `lookupKey`, `ownKeyId` and `canWrite` in step 3, and `opEvents` and `onOpEvents` in step 4.
- A test that expects `[]` from an unknown table on memory or IndexedDB will expect `unknown-table` instead.

**New, in the shared target suites** (`modules/rdb_adapter_test/src`), run on memory, SQLite and IndexedDB:
- **Step 1:** a row read from a query, spread into `update(table, row.id, { ...row, label: 'next' })`, is written.
- **Step 2:**
  - An unknown table is refused with `unknown-table`. A monitor over a table that doesn't exist yet shows the error, then the rows, once an apply creates the table.
  - An unknown column in `select`, `where` or `orderBy` is refused with `unknown-column`.
  - A bad predicate, a missing parameter, and `before` with `after` are refused with `invalid-query`.
  - Two equal objects in key orders of their own match with `=` and `IN`.
  - Inline literals compare as parameters do: `data = true` and `data = 'b'` find the rows that `data = :v` finds.
  - Mixed types compare as SQLite compares them: `data != 1` keeps a row whose `data` is `true`, `data = 1` leaves it out, and `"hi" != 7` holds.
  - The relevance check gives the same answers. An apply that inserts a row whose `data` is `true` re-runs a monitor on `data != 1`, and one that changes an object value re-runs a monitor filtered on it.
  - It still gives them after an apply that names the monitor's table in `schemaTables`, and after a reconnect: an apply that then inserts a row whose `data` is `true` re-runs a monitor on `data != 1`.
  - Ordering, ranges, `LIKE`, `length()`, arithmetic, and a comparison with another column are refused on a json column.
- **Step 3:**
  - `lookupKey` gives `undefined` before a key is interned and its id after an insert with `{ pk }`, on SHA-256 and BLAKE3 replicas, and throws on a malformed key.
  - `ownKeyId` gives the id with a writer key and `undefined` without one, also on a target without capture.
  - `canWrite()` gives `true` on a target with capture and `false` on one without, on the target and through the engine. It stays `true` while capture is switched off. On SQLite, a handle opened without the flag over a database set up for capture gives `true`.
  - `onFailure` is called once for the refused insert that `IN84` makes, and `onHash` never is.
- **Step 4:**
  - `onOpEvents` delivers the refusals and flips of rows no query shows, each once, in log order.
  - A listener added while the mark is being read loses nothing past the mark.
  - `whenOpEventsReady()` resolves once the mark is read, also over a target that reads the log's end slowly, and an event logged after it resolves is delivered.
  - Events logged while no listener was attached reach no later listener, also after a reconnect.
  - After a reconnect, the events missed while disconnected are delivered once, on a client handle as in `[ADPTS-SQL31]`. A commit that arrives during the reconnect's read is delivered after them, and once.
  - After `close()`, nothing is delivered, also when it comes during the mark's read or a reconnect's read.

**New, in rdb_adapter_sqlite:** a native write of json text in another key order. The settle rewrites it, and the query keeps its snapshot and its row, and calls no listener.

**New, in rdb_projection:**
- `onOpEvents` applies `eventAuthors`.
- `canWrite()` gives the target's answer, and `false` over a target that can't write.
- `open({ onOpEvents })` delivers the events of its first sync and not the backlog, also over a target that reads the log's end slowly.
  - A local insert that ingestion refuses, made before `open` over a target projected already, is delivered. No test checks that today: `[RDBPROJ10]` checks only the backlog.
  - `[RDBPROJ10]` keeps passing on the rebuilt push.

**New, in rhost:** the in-process `events.watch` delivers on the rebuilt push.

**New, in rhost_client_node and rhost_client_browser:** an app opened with `openProjection`:
- writes through `source.openWriter()`, and sees the row in a query;
- gets `watchRowHash` and `onOpEvents` from a running host;
- after `close()`, holds no watcher, socket or database handle.

Before the host's first start, `openProjection` throws on both, and leaves no file or database.

## As implemented

Steps 1 to 5 and the docs, on 2026-11-30, as *Changes* lists them. Every suite of the 17 modules that depend on the changed packages passes, as it did before.

**Where it differs from the design:**
- The engine's check of which commits concern a query never throws. A query that can't be bound used to throw from it, inside the target's commit loop: the apply rejected after it committed, and the monitors after that one heard nothing. Now the monitor keeps its refusal, and every other monitor hears the commit (`[ADPTQ37]`).
- A monitor refused again for the same reason keeps its snapshot and calls no listener (`[ADPTQ40]`).
- Rows compare value by value, not with `json.eq` on whole rows (*Design* 2).
- `checkQuery` also refuses a limit that isn't a whole number of rows, an order other than `asc` and `desc`, and a value that isn't JSON: SQLite pastes the first two into its SQL, and its canonical json text throws on the third. The parser refuses a number that isn't one, such as `1.2.3`.
- IndexedDB reads a table's meta and its rows in one transaction, so `checkQuery` checks the meta the rows were read under.
- The engine reads a table's query shape, `QueryShapeIndex.queryShape(table)`: the columns `checkQuery` checks a plan against, with their types and the author column. It replaces *Design* 2's `ColumnTypeIndex`, whose column types left out the author column, so the engine can also check the columns `.col()` reads (*Follow-ups*). Memory keeps its own `columnTypes(table)`.
- rhost's in-process client, too, calls the shared key check, and its `lookupKey` is the projection's.
- rdb_repl's test target forwards queries and commits, which the projection's op events now go through.
- The clients depend on rdb_adapter, and on rdb_adapter_sqlite or rdb_adapter_idb. crypto and mvt are now only their tests' dependencies. `hhs3-ts/package-lock.json` is updated for both.

**Tests,** by step:
- **Step 1:** `[ADPT29]`, `[WR28]`; `[ADPT05]` changed.
- **Step 2:** `[ADPTQ36]` to `[ADPTQ40]`, `[WR29]` to `[WR35]`, `[ADPTS-SQL32]`; `[WR26]` changed.
- **Step 3:** `[ADPTQ41]`, `[WR36]` to `[WR39]`, `[ADPTS-SQL33]`, `[ADPTI-15]`, `[RDBPROJ42]`; `[REACT10]` changed.
- **Step 4:** `[WR40]` to `[WR44]`, `[ADPTS-SQL34]`, `[ADPTI-16]`, `[RDBPROJ43]` to `[RDBPROJ45]`, `[RHOST29]`; `[REACT10]` changed.
- **Step 5:** `[RHOST_CLIENT_NODE07]`, `[RHOST_CLIENT_NODE08]`, `[RHOST_CLIENT_BROWSER04]`, `[RHOST_CLIENT_BROWSER05]`.

The `WR` tests are in the shared suite and run on memory, SQLite and IndexedDB.

**Follow-ups, the same day:**
- **A query after `openProjection`'s `close()` used to exit Node.** A new monitor reads the op-event log for its mark, and that read rejected with nothing to handle it.
  - A failed read now leaves the mark at 0, and the run shows any error.
  - A closed `QueryEngine` starts no query: `results()` rejects with `QueryEngine is closed`, and a later subscription is never called. `watchRowHash` on a closed engine calls nothing, as `onOpEvents` already didn't.
  - A query listener that throws is reported, and the others are still called.
  - Tests: `[WR45]`, `[WR46]`, `[ADPTQ42]`, `[ADPTQ44]`, `[ADPTS-SQL35]`, `[ADPTI-17]`. `[RHOST_CLIENT_NODE07]` and `[RHOST_CLIENT_BROWSER04]` are extended.
- **`x NOT LIKE p` parses, as `NOT (x LIKE p)`.** LIKE on a value or pattern that isn't text is now false on SQLite too, as it is on memory, on IndexedDB and in rdb. Tests: `[ADPTQ43]`, `[WR47]`.
- **`QuerySource` gains `whenTableGroupReady(member, { timeoutMs })`.** An app's startup screen waits with it, once, until a group has tables. Before, a component that mounted before its group's first sync was refused with `unknown-table`.
  - It resolves with `tableNames(member)`, and reads the names again after each apply that changes a schema and after each reconnect.
  - It rejects after the timeout (30 s by default), with a failed read's error, and with `QueryEngine is closed` once the engine is closed.
  - mb-chat-exploration's `chatTables` waits with it, and the server's screen shows the wait, with a retry when it runs out.
  - Tests: `[WR48]` to `[WR50]`, `[RDBPROJ46]`.
- **`RowWriter.update` compares by default, and `updateAlways` writes every column.** `update`'s `{ compare: true }` option is gone. It named a mechanism, not what the caller means, and it left as the default the write that rewrites unchanged columns, which loses concurrent edits and clears when a form or a spread row is saved.
  - `update` writes only the columns whose value changed, as `{ compare: true }` did. `updateAlways` writes every column given, as `update` did.
  - Each target's `openWriter()` gives both over its private `writerUpdate`, with the flag the shared check already took.
  - The ingestion suites' writer-backed harness uses `updateAlways`, since it stands for a native write of the columns given.
  - mb-chat-exploration's channel form drops the option.
  - Tests: `[WR04]`, `[WR06]` to `[WR08]`, `[WR10]` and `[WR28]` changed; `[WR51]`.
- **Three of the findings left from the review, fixed:**
  - **IndexedDB reads a page's anchor by its id,** also when the `WHERE` drops it, as memory and SQLite do. It used to look among the rows that passed, and gave an empty page. Test: `[WR52]`.
  - **A `.col()` column the upstream table doesn't have is refused on the query that reads it,** with `unknown-column`, and is never added to the upstream query.
    - Before, with a `.select()` on the upstream query, it was added there. That query is shared by every subscription that runs it, so at its next run each of them showed the refusal, and the query that named the column showed none. Without a `.select()`, the downstream query matched nothing, and no error showed.
    - The engine checks the column against the shape it reads (above). Over a custom target without that read, a column the table doesn't have still reads as `NULL`.
    - Tests: `[WR53]`; `[ADPTQ38]` changed, to count reads of `queryShape`.
  - **rhost's in-process `events.watch` wakes on the projection's commits** that log events, not on its op-event push, which `eventAuthors` can empty. It gives every event the log has, as the out-of-process clients do. rhost never set `eventAuthors`, so nothing showed it. Test: `[RHOST30]`.
- **A `.col()` reader of a query another subscription already runs gets its column's keys.** Queries with one fingerprint share a monitor, which stands for the query's rows, and a `.col()` column only adds to what it fetches. That column was added only when the query ran.
  - So a reader attaching to a query running with a `.select()` that left its column out bound every key as `null`, and matched nothing until the query ran again. Even `results()` gave `[]`.
  - Each monitor now records the columns its result fetched. A reader whose column the upstream result lacks makes the upstream run again, and waits for a result that has it, before it binds keys. That includes a run under way when the reader came, planned without the column.
  - The extra run fetches a column the upstream's subscribers never see, so their snapshot stays the same object.
  - `TableQuery.exportedColumns()`, which always gave `[]`, is gone.
  - Tests: `[WR54]`, `[WR55]`. `[WR53]`'s author-column check reads the shared query again.
- **A monitor runs one run at a time.** Two runs of one monitor could overlap: a commit during `start()`'s run, or a flush queued while another waited, started a second one. If the older run, which read older rows, ended last, the snapshot went back to them, and stayed there until something else ran the query.
  - `Monitor.run()` now runs one run at a time. Asked while a run is under way, it runs once more when that run ends.
  - A `.col()` reader waits for an upstream run under way that will fetch its column, and asks for a new run only when that run won't. So readers of new columns that arrive during one run share the next.
  - Tests: `[WR56]`; `[WR55]` changed, to two readers that arrive during one run, and a count of the upstream's runs.

**Left as it is:** on SQLite, json text that a native write stores in another form than the canonical one matches `=` only after the settle that ingests it rewrites it. A function that canonicalized in the query would close that window, at the cost of any index on the column. A footnote in rdb_adapter's README, *Json columns*, says so, and rdb_adapter_sqlite's README describes the rewrite.

## Considered and not taken

- **A conservative relevance check instead of a typed one** (the first review's other option): with no column types, treat a commit as relevant whenever a boolean meets 0 or 1. The engine reads the types instead (*Design* 2), which keeps `evalWhere` one function and gives the target's answer.
  - The review took the targets to share a read of the types already. They didn't: memory had `columnTypes(table)`, IndexedDB `columnType(table, column)`, and SQLite neither. Hence `ColumnTypeIndex`.
- **Row identity lost on memory and IndexedDB,** the first review's case for comparing rows by value: an object written as `{ b: 1, a: 2 }` and read back in canonical order after an apply.
  - It doesn't happen. rdb gives the value back in the order it was written, and IndexedDB doesn't rewrite json at a settle. This was run on memory on 2026-11-29.
  - The failure is SQLite's. A settle rewrites non-canonical json text from a native write and names the table, so the query ran again and delivered new rows for values that hadn't changed. Rows compare by value for that reason (*Design* 2), and the test runs on SQLite.
- **`openWriter` only when capture is set up,** in place of `canWrite()` (the first review, on open question 1). SQLite learns whether capture is set up from the database file at its first use, after the target and any engine over it are made (*Design* 3).
- **`writerKeyId(): Promise<number | undefined>` on the query source** (the first review, on open question 5): `RowWriter.writerKeyId()`'s name with another contract (*Design* 3).
- **Removing `subscribeOpEvents`** (the first review, on open question 7): rhost's in-process client and rdb_repl use it (*Design* 4).
- **A `{ readOnly: true }` that the source enforces** (the second review's first option): hide `openWriter`, and make `canWrite()` false. The option went instead (*Design* 5).
  - It would make the source read-only, not the projection. `client` still writes: `registerKey`, and `me()`, which interns the host's key. Native writes are still captured.
  - An app that only reads doesn't call `openWriter()`. And `canWrite()` would say what the app chose, not what the target can do.
  - The review also said that a SQLite handle opened read-only fails in `ensureBookkeeping()`. On a database the host has set up, it opens: this was checked on 2026-11-30, and `drainOpEvents`, `tableNames` and `executeQuery` ran on it. It fails only where bookkeeping still has something to create, as on a database never set up. On a handle that opens, `openWriter()` gives a writer whose first write fails with SQLite's own error, not with `no-capture`.

## Not in this proposal

- **Typed rows** (`TableQuery<Row>`, `RowWriter<Schema>`): a schema-codegen HIP (HIP-20's open question 2).
- **Atomic batches of writes:** their own HIP (HIP-20's open question 1).
- **Signing with several identities, and anonymous updates and deletes** (HIP-20's open question 3).
- **Removing the native write paths or `RhostClient`:** `openProjection` builds on them.
- **Joins or full SQL in `TableQuery`:** single-table plans and `.col()` stay the read model (HIP-5).
- **`keyHashForId`, `publicKeyForId` and `get(table, id)` on the query source,** until a binding needs them.
- **`{ pk }` in `.where()`,** until a binding asks for it (*Design* 3).
- **More hooks and shorthands** (`useOwnKeyId`, `useTableNames`, `TableQuery.byId(id)`), until a binding asks for them (*Design* 3).
- **A read-only `openProjection`:** capture belongs to the projection's database, not to one handle (*Design* 5).

## History

Two reviews of the draft, each with a response, were folded in and removed: `projection-api-cohesion.critique.md` and `.response.md`, of 2026-11-29, and `.critique-2.md` and `.response-2.md`, of 2026-11-30. They were never committed. What they raised is in the design, and the options not taken are in *Considered and not taken*.
- **The first review** found that:
  - the engine's relevance check had no column types, so it missed changes that SQLite matched (*Design* 2, *The engine learns each table's column types*);
  - a json column's rule had to come before the scalar rules, and `length()`, arithmetic and comparisons with another column had to be refused too (*Design* 2);
  - rows had to compare by value, for another failure than the one it gave (*Design* 2);
  - the op-event mark's reset, a reconnect's read, and `close()` were left unspecified (*Design* 4);
  - nothing said what `openProjection` does before the host's first start (*Design* 5), and `[REACT10]`'s source needed the op-event reads (*Tests*).

  Answering it also showed that *Design* 4 claimed delivery "from subscribe onward". It starts at the mark (*Design* 4).
- **The second review** found that:
  - column types dropped at a schema change or a reconnect were never read again (*Design* 2);
  - `open` had to wait for the mark before its first sync, hence `whenOpEventsReady()` (*Design* 4);
  - `{ readOnly: true }` did nothing, since capture is set up in the database. The option went (*Design* 5);
  - `canWrite()` was agreed, but missing from *Design*, *Changes* and *Tests* (*Design* 3).
- **The draft's open questions,** by the numbers the reviews used:
  - 1, `canWrite`; 5, `ownKeyId`'s name; and 8, the name `QuerySource`: in *Design* 3;
  - 2, the id column: in *Design* 1;
  - 3, unknown tables; and 4, json ordering: in *Design* 2;
  - 7, `subscribeOpEvents`: in *Design* 4;
  - 6, `{ pk }` in `.where()`; and 9, more hooks: deferred, under *Not in this proposal*.
