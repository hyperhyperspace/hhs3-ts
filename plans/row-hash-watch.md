# Row hashes: delivered to the app as they arrive

- **Status:** implemented 2026-11-28, in the working tree (not committed)
- **Written:** 2026-11-28, against `2a2222b`
- **Modules:** rdb_adapter, rdb_adapter_sqlite and rdb_adapter_idb (settle events, row identity), rdb_projection, rdb_react, with their tests and READMEs; rdb_adapter_test (the shared suites); rhost_client_node (README)

## Summary

A row written on this device has no row hash until the host ingests it, and nothing tells the app when that happens. `rowHash(table, id)` answers `undefined` until then. So an app that shows or shares a new row's hash has to ask again on a timer, as mb-user's names view does. This plan lets the app wait for the hash instead: `watchRowHash(table, id, onHash)` on the query source, and `useRowHash` and `useRowHashes` in rdb_react. Every settle wakes the waiting lookups, and they ask the database. Only the hash reaches the app.

Two fixes come with it:
- A settle that refuses nothing sends no commit event today, so the targets will send one for every settle.
- `rowHash` gives the hash of an insert that ingestion refused, a row rdb never had. It will give `undefined` there instead.

This is the only way an app sees ingestion. Queries, snapshots and their events don't change.

## Background

- **Local id**: the target's own integer id for a row, specific to this device.
- **Row hash**: rdb's id for a row, the same on every device.
  - It is derived from the row's uuid and its author, and the host's ingestion mints the uuid (`modules/rdb_adapter/src/ingest.ts:349-350`).
  - So a row written on this device has no row hash until it is ingested, and none at all while the host is stopped.
- **Mapping**: the row of a table's sync table that pairs a local id with a row hash.
  - A local id has at most one.
  - Its mark is `active`, `deleted` or `ingestion_failure` (`modules/rdb_adapter/src/types.ts:191`).
- **Settle**: the transaction that ends an ingestion pass (`commitIngest`, HIP-29).
  - It writes the mappings of the inserts the pass handled (`modules/rdb_adapter/src/ingest_chain.ts:568-591`, `:613`). An accepted insert gets an `active` mapping. A refused insert whose local id had no mapping yet gets one marked `ingestion_failure`.
  - Nothing else writes the mapping of a row inserted on this device.
  - A settle runs only when the outbox had rows (`ingest_chain.ts:627`).
- **Flip**: a concurrent op can void a row that rdb accepted, and a later one can reinstate it.
  - A void removes the row and marks its mapping `deleted`, keeping the mapping.
  - A reinstate brings the row back under the same local id and marks the mapping `active` again.
  - The hash never changes.
  - The code: memory `modules/rdb_adapter/src/memory_target.ts:1014-1016` and `:1112-1118`; SQLite `modules/rdb_adapter_sqlite/src/sqlite_target.ts:1125-1128` and `:1225-1236`; IndexedDB `modules/rdb_adapter_idb/src/idb_target.ts:528` and `:586`.
- **Commit event**: what a target tells its listeners after a transaction commits.
  - The query engine reacts to it.
  - The host passes it on to clients in other processes (`modules/rhost/src/serve.ts:67`), and IndexedDB broadcasts it to other tabs (`idb_target.ts:1078`).
  - A client in another process gets a `reconnect` event when its connection comes back, since it may have missed some events (`modules/rhost_client_node/src/client.ts:318`).

## What happens today

- `rowHash` gives `undefined` until the settle, and nothing tells the app when to ask again.
- A settle that reverted nothing and logged no events sends no commit event (`memory_target.ts:678`, `sqlite_target.ts:1642`, `idb_target.ts:912`). That is the usual settle of an accepted insert, the one that gives it its hash.
- `rowHashForLocalId` reads the mapping whatever its mark (`memory_target.ts:744`, `sqlite_target.ts:1890`, `idb_target.ts:1135`). For an insert that ingestion refused, it gives the hash of a row rdb never had, and an invite carrying that hash would point to nothing.

## The rule

```
watchRowHash(table, id, onHash)   w = the waiter for (table, id), or a new one
                                  add onHash to w's listeners       -- before any lookup
                                  if w is new: look(w)
                                  returns stop: remove onHash; with no listener left, drop w

a settle or reconnect event       look(w) for every waiter w        -- whatever it names

look(w)                           if w's lookup is running: mark w "again"; return
                                  repeat
                                      clear "again"
                                      m = the mapping of (table, id), with its mark
                                      if w was dropped: return
                                      if m is marked ingestion_failure: drop w; return
                                      if m exists: drop w; call each listener with m's hash; return
                                  while "again"                      -- a settle came while it ran
```

- **The database decides; a settle is only a cue to look.** The settle that wakes a waiter may have taken its rows from the outbox before the app's row was written. Then the lookup finds no mapping, and the waiter keeps waiting. The row is still in the outbox, so a later settle maps it.
- **Waiting starts before the first lookup, and a settle that arrives during a lookup makes the waiter look again.** Without this, the following order loses the hash:
  1. The app inserts row 42 and asks for its hash.
  2. The lookup reads the database.
  3. The settle maps row 42, commits and sends its event.
  4. The lookup returns nothing.

  The waiter would then wait for another settle, which never comes if nothing else is written. None of the three targets prevents this order. With the host in the same process, for example, a lookup reads the database at once, but its answer reaches the waiter a moment later, and a settle can commit and send its event in between.
- **Any settle wakes every waiter; the tables it touched don't matter.**
  - A list of tables would only save some lookups.
  - Few rows ever wait: rows written on this device, not yet ingested, that the app asked about. Each costs one indexed read per settle on SQLite and IndexedDB.
  - A list is one more thing each target has to get right, and one that left out a table would leave that table's hashes waiting.
- **A `reconnect` wakes them too.** It covers the settles that a client in another process missed while its connection was down.
- **What each mark means for a waiter:**
  - **`active` and `deleted`** both deliver the hash. A `deleted` mapping still holds the row's hash in rdb, and a flip can bring the row back under the same local id, `active` again and with the same hash. Whether a void row is worth showing or sharing is for the app to decide, and it sees flips in its query's events.
  - **`ingestion_failure`** is final. The refused insert was never appended, so rdb has no row with that hash for a flip to bring back. A waiter that finds it delivers nothing and stops looking.
- **Only the hash reaches the app.** Each listener is called once, with the hash, and never with anything else. A refusal reaches the app as it does today, through its query's events. While the host is stopped, nothing is delivered.
- **A failed lookup** is logged, and the waiter looks again at the next settle.
- **`QueryEngine.close()`** drops every waiter.
- **A process that doesn't run the projection** hears the host's settles only if its target is given the host's commits (`target.notifyExternalCommit`), as its queries need too.
  - A `SqliteTarget` on a second handle announces only its own outbox growing (`sqlite_target.ts:1836-1845`), and a settle shrinks it.
  - Without forwarding, the hash of a row written there never arrives. IndexedDB tabs need nothing, since each settle is broadcast.

## What changes for an app

| Situation | Today | After |
|---|---|---|
| A new row's hash | `rowHash` is `undefined` until ingestion, and the app asks again on a timer | `useRowHash` gives it once the settle maps it |
| A row whose hash is known | `rowHash` gives it | the same; `useRowHash` gives it after one lookup |
| An insert that ingestion refused | `rowHash` gives a hash rdb never had | `rowHash` gives `undefined`; `useRowHash` stays `undefined` and stops looking |
| A row voided, then reinstated | its hash is unchanged | the same |
| The host is stopped | no hash | no hash |
| Queries and their snapshots | | unchanged: a settle that names no table re-runs no query (`modules/rdb_adapter/src/query_monitor.ts:330`) |

## Changes, in landing order

1. **Every settle sends its event.**
   - `commitIngest` on memory, SQLite and IndexedDB sends the settle event after every settle, not only when something was reverted or an event was logged (`memory_target.ts:678`, `sqlite_target.ts:1642`, `idb_target.ts:912`).
   - The event's `revertedTables` and `events` are built as they are now, so a settle that only accepted writes sends both empty.
   - IndexedDB broadcasts it, as it does now.
   - A comment says that waiting row hashes listen for these events.

2. **Row identity with its mark.**
   - `RowIdentityIndex` (`modules/rdb_adapter/src/types.ts:843`) gains `rowIdentityForLocalId(table, id): Promise<{ rowHash: B64Hash; status: SyncStatus } | undefined>`. On each target it is one read of the sync table.
   - On all three targets, `rowHashForLocalId` gives `undefined` for a mapping marked `ingestion_failure`. Every `rowHash` above it (`QueryEngine`, `RdbProjection`) then does too, with no change of its own.
   - `localIdForRowHash` doesn't change.

3. **The engine.**
   - In `modules/rdb_adapter/src/query_monitor.ts`, `QueryEngine` gains `watchRowHash(table, id, onHash): () => void`, which follows the rule above.
     - There is one waiter per table and local id, however many watches it has.
     - `receive()` wakes the waiters on `settle` and `reconnect` events, after the monitors.
     - `close()` drops them.
   - In `query_builder.ts`, `QuerySource` and `QuerySourceImpl` gain `watchRowHash`. Like `rowHash`, it is required.

4. **The projection.** `RdbProjection.watchRowHash` (`modules/rdb_projection/src/projection.ts`) hands the call to its query engine, so a projection is still a whole `QuerySource`.

5. **The hooks.** A new `modules/rdb_react/src/use_row_hash.ts`, exported from the index, has two hooks:
   - `useRowHash(table, id): string | undefined` watches while mounted and keeps the hash it is given. A change of row shows `undefined` until the new row's hash comes.
   - `useRowHashes(table, ids): ReadonlyMap<number, string>` gives the hashes found so far.
     - It watches each listed id with no hash yet while the id is listed. A change of the list watches the ids still waiting again, at one lookup each.
     - It keeps the same map object until what it holds changes: a hash is added, or an id that has one leaves the list.

6. **Docs.**
   - The full explanation goes in rdb_adapter's README, under *Row identity and table names* (`modules/rdb_adapter/README.md:378`). It covers `watchRowHash`, that only the hash reaches the app, what the marks mean for it, and that a row has no hash while the host is stopped.
   - The sentence in that README on obtaining row hashes (`README.md:32`) mentions `watchRowHash` too.
   - rdb_react's *API* lists the two hooks and links to that section.
   - rdb_projection's README adds `watchRowHash` to the reads it hands to the query engine (`modules/rdb_projection/README.md:14`).
   - The comments on `RowIdentityIndex` say that `rowHashForLocalId` now leaves out mappings marked `ingestion_failure`.
   - rdb_adapter's *Reactive queries* says that every settle sends its event. rhost_client_node's README says that forwarding the host's commits also delivers `watchRowHash`'s hashes.

## Tests

**Existing tests that change.** `[REACT10]` builds a `QuerySource` by hand (`modules/rdb_react/test/run_tests.ts:418`). It gains `watchRowHash`, since the type requires it. No other test is expected to change outcome. None asserts that a settle sends no commit event: the "no event" of the shared suite's `IN61` is about the op-event log.

**New, in the shared target suites** (`modules/rdb_adapter_test/src`), run on memory, SQLite and IndexedDB:
- In `writer_suite.ts`, from `WR24`: after a writer's insert, `watchRowHash` gives the row's hash once its ingestion settles, with no timer, and it equals rdb's row hash. The settle, which only accepted that insert, sent a settle event with no tables and no events.
- In `ingestion_chain_suite.ts`, from `IN96`, with the refused insert that `IN84` makes:
  - `rowHash` gives `undefined`;
  - `rowIdentityForLocalId` gives the mapping marked `ingestion_failure`;
  - a watch started before the pass delivers nothing.

**New, in rdb_adapter** (`modules/rdb_adapter/test/query_monitor_tests.ts`, from `[ADPTQ26]`). These run on a `MemoryTarget` with capture. Each settle is made by calling `commitIngest` directly, and each flip by applying a `delete-row` and then an `upsert-row` for the same row hash.
- A row whose hash is known: it is delivered once, after one lookup.
- A new row: nothing is delivered until a settle maps it, then the hash is delivered once. Later settles look nothing up for it.
- A settle that maps another row: the waiter looks, finds nothing and keeps waiting, and the next settle delivers.
- A lookup is held back while a settle maps the row and sends its event. The target's `rowIdentityForLocalId` waits until the test releases it. The hash is still delivered, with no further settle.
- A mapping marked `ingestion_failure`: nothing is delivered, and later settles look nothing up.
- A row voided by a flip: a watch started while its mapping is `deleted` gives its hash. After the reinstate, the row has the same local id and hash, marked `active`.
- A watch stopped before its hash arrives: nothing is delivered, and later settles look nothing up.
- A `reconnect` event makes the waiters look again.
- Two watches of one row: one lookup per settle, and both are called.
- A settle that names no table re-runs no query and changes no snapshot.

**New, in rdb_react** (`modules/rdb_react/test/run_tests.ts`, from `[REACT12]`):
- `useRowHash` renders `undefined`, then the hash after the settle, and doesn't render again on later settles.
- `useRowHashes` over a list gives the known hashes after their first lookups, and a new row's hash after its settle. An id that leaves the list leaves the map, and its wait stops.
- Unmounting before the settle leaves no waiter in the engine.

The tests that check that no waiter is left read the engine's private waiters through a cast. No API is added for them.

Each new test is first run against today's code, and all must fail there, with two exceptions that guard the new code: the one about a known hash and the one about a settle that re-runs no query.

## Verification

1. Write the tests first, run them on today's code, and note which fail.
2. Implement steps 1 to 3. Then run `npm run build --workspace=modules/rdb_adapter` from the repo root, since the other modules load the adapter from `dist`. Then implement steps 4 and 5.
3. Run `npm test` in `modules/rdb_adapter`, `modules/rdb_adapter_sqlite`, `modules/rdb_adapter_idb`, `modules/rdb_projection` and `modules/rdb_react`, and wherever the shared suites run. Typecheck each module's tests with a temporary tsconfig that includes `test/**`, since a type error in a test dies silently at load.
4. Run the root `npm run build`, to check that nothing downstream breaks.

## Stop and report

Stop, without patching around it, if any of these turns up:
- an existing test changes outcome, other than the one listed above;
- the mapping of a row inserted on this device is written anywhere but in the settle, so that waking on settles alone could miss it;
- a mapping marked `ingestion_failure` can come back `active`;
- a settle event can reach a listener before a lookup can see what the settle wrote.

None of these turned up.

## As implemented

- **Tests first, as far as they could load.** ts-node typechecks test files, so a test that calls the new API can't load before the API exists. Only the three tests that need none ran on today's code:
  - `WR24` and `IN96` failed on memory, SQLite and IndexedDB;
  - `[ADPTQ26]` passed, as a guard.

  The others ran after the step that adds their API.
- **Checking `[ADPTQ30]`.** The ordering rule was turned off in a copy of the engine, to check that the test covers it. The test then failed, with no hash after one lookup.
- **The shared tests are split in two,** so that one half of each could run on today's code:
  - `WR24` checks the settle event, and `WR25` the watch;
  - `IN96` checks `rowHash` of a refused insert, and `IN97` its mark and a watch that is never called.
- **Two target tests that this plan didn't list.** They came from a review of the implementation plan, which also found the forwarding condition in *The rule*.
  - `[ADPTS-SQL31]` covers a client handle on SQLite. Without the host's commits nothing is delivered. After a reconnect, and with the commits forwarded, the hash is delivered.
  - `[ADPTI-14]` covers a second IndexedDB target, where the hash is delivered over the BroadcastChannel.
- **`watchRowHash` checks for `rowIdentityForLocalId` itself.** `identities()`, which `rowHash` and `localId` share, is unchanged, so those two keep working on a target without the new read.
- **A delivery goes over the live set of listeners,** so a watch stopped during the delivery is not called (`[ADPTQ33]`).
- **Errors are reported,** both a failed lookup and a listener that throws, as the IndexedDB facade reports an app's exceptions: through `reportError` where the platform has it, and `console.error` otherwise. A failed lookup counts as "no mapping yet".
- **`useRowHash` takes `id: number | undefined`.** Hooks can't be called conditionally, and a component may render before its row exists.
- **How `useRowHashes` works:**
  - It watches through one effect keyed by the list's content.
  - A ref holding the hashes found so far, written where the state is set, lets the effect skip ids already found.
  - Its map is memoized on what it holds.
- **`until(done, ms)`** joins the exports of rdb_adapter_test. It is for tests that wait for what IndexedDB may deliver from its queue.
- **HIP-5's old rule stays.** Its text (`hips/0005-reactive-queries.md:253`) still says a settle that reverts nothing and logs nothing sends no event. HIP-5 has landed, and under HIP-1 only its header changes.
- **Results:**
  - `npm test` passes in rdb_adapter (109 tests), rdb_adapter_test (240), rdb_adapter_sqlite (271), rdb_adapter_idb (258), rdb_projection (55) and rdb_react (14).
  - No existing test changed outcome. `[REACT10]`'s hand-built source gained `watchRowHash`.
  - The test files of those six modules typecheck, the root build passes, and mb-user and mb-chat typecheck against it.

## Decisions

All from the conversation of 2026-11-28:
- **Wait for the hash, don't mint the uuid early.** The user chose this over minting a new row's uuid at capture, which would make its hash known at insert: "I don't want to generate the UUID within the projection (even worse inside the database). that opens a potential randomess vulnerability per projection, I don't want that. let's do the "the app sees the hash as it arrives"."
  - This settles HIP-20's open question 4. It takes the question's first idea, a function that waits for the row's ingestion, and not its second, minting the uuid before ingestion.
  - It differs from the question's sketch in two ways. A refusal reaches the app through its query's events, not through the wait. A voided row's hash is still delivered, since a flip can bring the row back.
- **The database answers, and any settle is the cue.** In the user's words, "the useQuery or equivalent would have to query the db for the actual rowId before informing the app. "informing" here may just be delivering the hash I guess", and ""a settle has ran" is enough to trigger any waiting rowIds to query the db, I think the actual tables are irrelevant."
- **`ingestion_failure` is final, and `deleted` is not.** The user asked whether "any other mark means this row will never have a hash" held "even with a chain of flips". It doesn't: a void marks the mapping `deleted`, and a reinstate marks it `active` again. On the other mark: "agreed for ingestion_failure, that's as permanent as death."
- **A plan, not a HIP:** "I think this is too small for a HIP. just write a plan in plans".

## Not in this plan

- **A cache of known hashes in the engine.** A row's first render with `useRowHash` shows `undefined` until its lookup returns, as mb-user's view does today.
- **`localId` of a refused insert's hash.** It still gives the local id. That hash reaches the app only in the refusal's event, which already names the row.
- **A native insert that reuses a deleted row's local id**, by an explicit id on SQLite or a `put` on IndexedDB.
  - A watch gives the deleted row's hash at once, as `rowHash` does, because that local id keeps naming the old row. Ingestion refuses the insert (HIP-29), and a flip can bring the old row back under that id.
  - HIP-20 leaves this kind of misuse to a binding's own tests.
- **Settle events that name the tables or rows they mapped.** Queries and snapshots are unchanged.
- **Code outside this repo**, once this lands:
  - mb-user's names view can replace `IdentityLookups.rowHash` and its timer with two `useRowHashes`.
  - mb-chat's own `rowHash` goes through `rowHashForLocalId` (`mb-chat/src/app/writes.ts:42`), so it stops giving refused hashes with no change.
- No commit. The user commits.
