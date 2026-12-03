# HIP-33: A metadata index for filtered covers

- **Type:** implementation
- **Status:** draft
- **Modules:** dag, dag_sql, dag_idb
- **Requires:** —
- **Superseded by:** —
- **Implemented in:** —
- **Code references:** to the tree at `db1cab2`

## Summary

rdb reads by asking the DAG for the latest entries whose metadata matches a filter, and the DAG answers by walking back through the history one entry at a time. A read of something that is not there, such as earlier writes to a new row, walks the whole history, so an insert costs more with every row already written. This HIP indexes each entry's metadata, so that a walk loads only entries that can match and ends when none is left. It also remembers the answers of covers that had no predicate, by position, and it answers a concurrent cover with nothing when both positions see the same latest matches. No cover returns a different result, a predicate is asked about the same entries in the same order, and the level index is asked for nothing it is not asked today.

## Background

- **Entry**: one item of a DAG. It names its parents, the entries it was written after.
- **History** of an entry: the entry and everything before it, through its parents. The history of a set of entries is the union.
- **Position**: a set of entries, standing for their history. The frontier is the position made of the entries nothing was written after.
- **Metadata**: what an entry is indexed by, a map from keys to sets of string values (`MetaProps`). It is not part of the entry's hash. A row operation on table `products` has, among others, the key `t-products-rows` with the row's tag as its value. A type computes an entry's metadata from its payload when it appends it. Sync hands a received payload to the type (`applyPayload`), so a peer does not supply metadata.
- **Filter** (`EntryMetaFilter`): the keys, and the values under keys, that a cover asks for. An entry **matches** when its metadata has all of them (`checkFilter`).
- **Topo index**: a number each store gives an entry when it appends it, counting up. An entry's topo index is higher than that of everything in its history.
- **Filtered cover** (`findCoverWithFilter(from, filter, predicate)`): the latest matching entries in the history of `from`. "Latest" means no other match was written after them, so there are several when writers were concurrent. rdb reads this way: a column's value is the latest write to that column of that row, and a group's schema version is the latest update of its schema reference.
- **Concurrent cover** (`findConcurrentCoverWithFilter(from, concurrentTo, filter, predicate)`): the latest matching entries that `from` sees and that are concurrent with `concurrentTo`, which means neither in its history nor after all of it.
- **Predicate**: a function a cover may be given. A match it rejects does not count, and the cover goes on below it.
- **Walk**: how a filtered cover is answered today. It starts at the entries of `from` and goes back parent by parent, highest topo index first. A match is kept, and the walk does not go below it. The walk ends when every path has reached a match or the start of the history. On SQLite each visited entry costs three queries: the entry, its parents, and a parent's topo index.
- **Level index**: the DAG's default index. Besides parents, it keeps coarser links that skip over stretches of history. It answers the **minimal cover** of a position (which of its entries are not in the history of another) and the **fork position** of two positions (where their histories part).

## Why

The figures below count every SQL statement run on the workspace file by the `rdb` tool's session, and record which code asked. The workload is a key, a schema with one table, a catalog and a database, then single-row inserts.

### An insert walks the whole history ten times

The first insert runs 62 queries. Each one after runs 30 more than the one before: 632 at the 20th, 1,232 at the 40th, 6,032 at the 200th. 200 inserts run 609,987 queries in all, and take 1.4 seconds.

The 30 are ten walks over the whole history, at three queries per entry:

| Walks | Looking for | Asked by |
|---|---|---|
| 8 | the latest update of the group's schema reference | `resolveSchemaVersion`: twice while binding the statement, three times while preparing the operation and three while validating it again at append |
| 2 | earlier operations on the row | `validateRowEnvelope`, at prepare and at append |

Neither exists in this workload: the schema reference was never updated, and the row is new. A walk for something that is not there has nothing to stop at, so it goes back to the first entry.

### A schema upgrade does not end it

After a schema upgrade (a column added, released in the catalog and deployed), the eight schema walks have an answer, the upgrade's entry, and stop there. They still walk back to it every time, and the two row walks still go to the start. The count drops at the upgrade and grows again at the same rate: with the upgrade after the 20th insert, 389 queries at the 21st and 5,759 at the 200th.

### A projection pass adds more

With a SQLite projection, an insert and the pass it starts run 283 queries for the first row and 10,841 for the 100th. The pass walks for the same reasons: each projected row's state, the schema view of each entry it diagnoses, and concurrent covers for deletes and reference updates. A concurrent cover reads the history up to three times, whatever it is looking for.

## Design

```
append(entry)                 as today, and in the same transaction, under the entry's topo index:
                              one index row for each key of its metadata
                              one index row for each value under each key

latestMatch(filter, max)      the entry with the highest topo index at or below max that matches the filter.
                              One index read per key and per value the filter asks for. With several, each
                              read lowers max until they agree on one entry.

filtered cover(from, filter, predicate)
    if there is no predicate and answer[filter, from] is remembered: return it
    walk back from `from`, highest topo index first, as today, except:
      (a) before taking an entry, if there is no predicate and answer[filter, the entries queued] is
          remembered: keep those entries as matches and end the walk
      (b) on taking an entry with topo index t, if the last answer of latestMatch() is above t:
              next = latestMatch(filter, t)
              if there is none: end the walk         // nothing at or below t can match
      (c) the entry is a match only if it is `next`. Only then is it loaded and the predicate asked.
    result = the minimal cover of the matches kept, as today
    if there is no predicate: remember answer[filter, from] = result
    return result

concurrent cover(from, concurrentTo, filter, predicate)
    if latestMatch(filter, the highest topo index in `from`) is none: return nothing
    if filtered cover(from, filter) and filtered cover(concurrentTo, filter) are the same set: return nothing
    otherwise as today
```

### The metadata index

It is an inverted index, as a search engine keeps: for each metadata key, and for each value under a key, the entries that have it, in topo order, read from the top. A filter that asks for several keys or values is answered by intersecting their lists from the top down.

With it, a walk knows which entry is the next that can match. It loads no other, and it ends when there is none. A cover for something no entry has costs one index read per key or value asked.

A filter that asks for nothing matches every entry. Its cover is walked as today.

The flat and topo indexes, which exist as references for tests, keep walking.

### Remembered answers

The index alone does not help a cover whose answer exists but is far back: after a schema upgrade, each insert still walks back to the upgrade.

The answer of a cover without a predicate depends only on its filter and on the history of its position, and a history never changes. So each DAG object remembers recent answers, by filter and position. A cover asked at a remembered position returns at once. A walk ends as soon as the entries it has left to visit are a remembered position: after one insert, the next insert's cover takes one step back and finds the position the previous one answered for.

The memory is bounded: the most recently used filters, and for each the most recently used positions. Nothing in it goes stale, so nothing is ever dropped for any reason but room.

A cover with a predicate neither stores nor uses an answer.

### The concurrent cover

A concurrent cover is asked far more often than something concurrent exists. Two checks answer the common case before the three reads of the history:

- If no entry at or below `from` matches the filter, nothing is concurrent.
- If `from` and `concurrentTo` see the same latest matches, nothing is concurrent. The two covers this compares have no predicate, so they are remembered.

### Costs

- **Reading.** A cover for something no entry has: one index read per key or value asked. A cover at a position one write after an answered one: one step. A cover with no remembered answer near: two queries per entry walked instead of three, down to its answer.
- **Writing.** One row per key and per value. A row operation in the measured schema has 4 keys and 5 values, so 9 rows, and the workspace file grew from 373 KB to 598 KB for 206 entries.
- **Memory.** Per DAG object, the answers for the 8 most recently used positions of each of the 512 most recently used filters. An answer is a small set of hashes.

### What it changes

Measured on a prototype, with the same workload. "Today" is the unchanged code for the counts without a schema upgrade. For the times, and for the rows with a schema upgrade, it is the prototype's build with its three rules off, which still writes the index rows: 9 queries more per insert.

| | Today | Index only | All three |
|---|---|---|---|
| Queries for the 1st insert | 62 | 61 | 45 |
| Queries for the 200th insert | 6,032 | 63 | 46 |
| 200 inserts, time (three runs) | 1.4 to 1.5 s | 82 to 98 ms | 103 to 122 ms |
| After a schema upgrade at the 20th: the 21st insert | 389 | 263 | 211 |
| The same: the 120th insert | 3,359 | 1,847 | 213 |
| The same: the 200th insert | 5,759 | | 213 |
| The same: 200 inserts, time (three runs) | 2.1 to 2.2 s | | 213 to 225 ms |
| Insert and its projection pass, 100th | 10,841 | 678 | 623 |
| The same after a schema upgrade: the 100th | 10,178 | 6,437 | 1,160 |
| The same after a schema upgrade: the 200th | 20,366 | | 848 |
| The same: highest of the 200 | 20,366 | | 1,484 |

What is left in an insert with its pass is the level index's own work. Each pass asks for two fork positions, up to 300 queries each. That cost depends on the distance to the nearest coarser link, at most 64 entries, and not on the length of the history: it rises and falls back every 64 entries.

## Why it is sound

- **(b) Ending when no match is left.** The walk takes entries from the highest topo index down, and everything in an entry's history has a lower topo index than the entry. When no matching entry is at or below `t`, none is in the history of anything still queued.
- **(c) Loading only entries that can match.** An entry is in the index under a filter's keys and values exactly when it passes today's check, because its index rows are written from its metadata in its own transaction. So the walk takes the same entries in the same order, keeps the same ones, and asks the predicate about the same entries in the same order.
- **Remembering.** The latest matches in a position's history are a function of that history, and a history only gains entries that come after it.
- **(a) Ending at an answered position.** At any point of the walk, the matches not yet found are in the history of the queued entries. If a cover already answered for exactly those entries, the latest matches there are its answer. The matches kept above and those are then reduced to their minimal cover, as the walk's own finds would be.
- **Only without a predicate.** A predicate's verdicts are not part of what is remembered. No verdict is ever kept, so nothing here can hold an answer that depended on the order of a computation.
- **The concurrent cover's second check.** Suppose `from` sees a matching entry `x` that `concurrentTo` does not. Some latest match `m` of `from` is at or after `x`. If `concurrentTo` saw `m` it would see `x`, so it does not, and the two covers differ. So when they are equal, no matching entry is seen by `from` only, and a concurrent entry is one of those.
- **The level index.** A filtered cover's last step is the level index's minimal cover of the matches kept, today and with this HIP. That step has a defect on long histories that is tracked apart from this HIP. Nothing here depends on it more than today's code does, and the comparisons under *Tests* were against today's code.

## Changes

1. **dag.**
   - `level_idx.ts`: `LevelIndexStore` gains `addMeta(node, topoIndex, meta, tx)`, which writes the index rows, and `latestWithMeta(key, value, maxTopoIndex)`, which reads the entry with the highest topo index at or below the bound that has the key, or the value under it. `addToLevelIndex` takes the entry's metadata. `findCoverWithMetaUsingLevelIndex` becomes the walk above, and the plain walk stays as the tests' reference. `findConcurrentCoverWithMetaUsingLevelIndex` gets its two checks.
   - `CoverMemory`, the remembered answers, one per index made by `createDagLevelIndex`.
   - `dag_idx.ts`, `dag.ts`: `DagIndex.index(hash, after, meta, tx)`, and `append` passes the entry's metadata. The flat and topo indexes take the argument and ignore it.
   - `level_idx_mem_store.ts`: per key and per value, the entries that have it, in topo order, searched by halving.
2. **dag_sql.**
   - `sql_schema.ts`: table `meta_index (dag_id, key, has_value, value, topo_index, hash)`, primary key on the first five columns, `WITHOUT ROWID`. `SCHEMA_VERSION` goes from 1 to 2.
   - `sql_level_index_store.ts`: `addMeta` inserts the rows. `latestWithMeta` reads the row with the highest `topo_index` at or below the bound, by the primary key.
3. **dag_idb.**
   - An object store with the same key, read with a reverse cursor. Its schema version goes up with it.
   - The store assigns an entry's topo index when it flushes, so the index rows are written in the flush too, with the assigned index.
4. **Docs.** dag's README gains a section on how a filtered cover is answered and what it costs. dag_sql's README lists the table.

Steps 1 to 3 land together: all three level stores get the index, so a cover behaves the same on each.

**Existing stores.** A store written before this change has no index rows, and reading it with the new code would find nothing. The schema version makes the new code refuse it, as it refuses any other version. The project is unreleased: workspace files, host stores and browser databases are recreated.

## Tests

- **Same answers as the plain walk, at random positions (dag).** Random histories of four shapes: a chain where one write in ten attaches a few entries back, a history where each write picks its parents among the last dozen entries, one where it picks them among all earlier entries, and two interleaved lines. For each: level factors 4, 8 and 64, a dozen filters (a common value, a rare one, one a single entry has, one no entry has, two together, a key alone, nothing asked), ten positions, both covers, with and without a predicate. A check of this kind was run on the prototype against the unchanged code: 26,400 comparisons, none differing, with 15,800 answers taken from memory.
- **Same answers as the plain walk, at positions that advance (dag).** Three replicas, each writing after everything it has seen and syncing now and then, into one store. After every append, both covers are asked at the store's frontier, at the new entry, at its parents and at an older frontier, for filters that repeat. On the prototype: 107,525 comparisons, none differing, 85,913 answers taken from memory, 22,473 concurrent covers ended by the second check.
- **The index holds what the metadata says (dag, dag_sql, dag_idb).** After a random history, `latestWithMeta` for every key and value and a range of bounds returns what a scan of the entries gives.
- **The memory's bounds (dag).** With bounds of 2 filters and 2 positions: a third position drops the least recently used one, a third filter drops the least recently used filter, and an answer handed out is a copy.
- **Covers do not grow (dag_sqlite).** With statements counted on the connection: a cover for a value no entry has runs the same number of queries on a DAG of 10 entries and on one of 1,000. So does a cover at the frontier for a value one early entry has, when the frontier before it was asked too.
- **A refused store (dag_sql, dag_idb).** Opening a store of schema version 1 fails with the migration error.
- The existing suites. On the prototype every module's suite passed.

## Considered and not taken

- **Jumping straight to the latest match.** With no remembered answer near, a cover still walks down to its answer: the first covers after a process starts, and a write to a row last written long ago. The walk could be skipped by asking the level index whether the latest match is in the history of `from` and below no other match. The prototype has this. Given exact answers to those two questions it agreed with the flat index on 26,400 comparisons. Given the level index's answers it did not, because the level index's fork position is wrong on some histories today. It can be taken up once that is fixed.
- **Remembering in rdb.** An insert resolves the schema version at one position eight times, and rdb could keep that answer for the length of a statement. It would help rdb only, and each new statement would still walk. Remembering in the DAG covers every type and every position.
- **Remembering covers that have a predicate.** A predicate's verdicts can depend on the computation that asked. Keeping them is what HIP-17 defers.
- **Filling the index when an old store is opened.** One pass over the entries would do it. It is an upgrade path for an unreleased format.

## Open questions

1. **Which metadata gets a row.** Proposed: every key and every value, as prototyped. It keeps one rule: an entry is in the index under a filter exactly when it matches. The other option is rows for values only, 5 rows per row operation instead of 9 in the measured schema. A filter that asks for a key alone would then be walked as today. One filter in the code does (`rdb/src/rtable/view.ts:656`, every row operation of a table), and it matches almost every entry, so its walk ends at once. Not prototyped.
2. **How much to remember.** Proposed: 512 filters and 8 positions each, per DAG object. An insert asks for two filters at one position, and a pass for a few more.
3. **What still walks.** A cover with a predicate whose answer is far back is not helped. Reading a whole table is the case that shows: 174,588 queries for 200 rows on the prototype, against 262,366 for 100 rows today. Whether that needs its own work depends on how much apps read through rdb and not through a projection.

## History

A prototype of the design was built and measured on 2026-12-02, on `65c11ed` with better-sqlite3 13. It called the index rows "tags". The names in *Changes* are the DAG's own: metadata, filter, cover.
