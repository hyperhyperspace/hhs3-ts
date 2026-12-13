# Rdb Internals & Engine Reference

This document covers the internal data model, validation and reconciliation rules, value encodings, and lifecycle mechanics of the `rdb` engine. For a high-level introduction to Rdb, C-SQL concepts, architectural tradeoffs, and CLI usage, start with [README.md](./README.md).

## Building blocks

Rdb is implemented as eight content-addressed [Monotone View Types](../mvt) (MVTs). [C-SQL](../rdb_lang) and the [relational projection adapter](../rdb_adapter) are the intended application interfaces; the types below are the engine vocabulary used across the codebase and companion specifications.

- **RSchema** — the specification for one table group: tables, columns, foreign keys, restrictions, and migration rules. A standalone object with its own versioned history (every entry carries a semver that increases along every causal path); it evolves independently and is reusable by many groups. Every entry is signed by whoever wrote it, and any key may add one. The key that signs the create is the schema's author; entries by another key, or under another name, are a fork of it (see [Forks, bases and merging back](#forks-bases-and-merging-back)).
- **RCatalog** — a developer-signed DAG of semver releases describing a database's table groups: which schema each group uses at which version, its bindings, gates, identity provider, and genesis rows (with deploy-time `:params`). See [Databases, catalogs and releases](#databases-catalogs-and-releases).
- **RTableGroup** — the unit of atomicity, snapshot, observation, and composition. Its member tables share one causal history, so a single position is a consistent snapshot of every table at once and a multi-table write (`bundle`) is one atomic operation. Pins one schema version (advanced forward only via deploys), binds and observes foreign groups, and is where deploys and cross-group references happen. Pinning at the group is the only path from group to schema, so member tables cannot drift onto different schema versions.
- **RTable** — a member table on a scoped projection of its group's history. Member tables are nested handles (`getTable`), not standalone replica roots; foreign keys and `exists` predicates name a bound group plus table, not a registered `RTable` object. Rows are write-once identities with permanent deletes; both row liveness and per-field column values are pinned to the structural table/column incarnation active at write time (per-field last-writer-wins within that incarnation), so a drop+re-add resets the table or column. See [Schema evolution and incarnations](#schema-evolution-and-incarnations).
- **RDb** — the deployment sync root: records which catalog releases were deployed and with which params, computes its member groups from them, and keeps the catalog, its schemas, and the members present and syncing in the replica.
- **RDeployGate** — a replica-local record of the schema versions one group has adopted. Never synced; see [Adoption and RDeployGate](#adoption-and-rdeploygate).
- **RBlobStore** and **RFileMap** — a `FILES` member's bytes and its folder: content-addressed upload chains, and the files at their paths. See [Files](#files).

All eight are `RObject`s, so a consumer can observe advances through `subscribe` and pull deltas in response — the mechanism [rdb_projection](../rdb_projection) uses to stay in sync without polling. See [mvt Reactivity](../mvt#reactivity).

Observed targets in Rdb's [State-Observation-as-Data](../mvt#composability-soad-architecture) (SOaD) graph are **groups and schemas** (roots in the replica map). The observed group or schema is unaware of its observers, the dependency graph stays acyclic, and reusing a schema, sharing a capability table, and composing applications are all the same primitive: a forward-only observation of a content-addressed object.

## Identities

Operations are signed. An identity is a public key; its id is the key's hash. The signing suite is selectable — Ed25519, ML-DSA, or a hybrid requiring both — so post-quantum identities are opt-in. A group's identity provider, a table mapping key ids to public keys (its own or a bound group's), is where it finds an author's key: every operation that claims an author must verify through it at validation, or it is rejected. The provider is fixed when the group is created.

An author's key is looked up where the operation is written. With a provider in a bound group, that is the version of the bound group the writing group has observed at that position, so a key registered there can sign once an observation has brought its registration in. That observation is the exception: an observation of the group that holds the provider is verified against the version it imports, which is also where its gate reads that group. A key just registered there can then sign the observation that makes it known, and no identity the group already knows has to. An observation of any other bound group is verified like a row operation.

A group without an identity provider is anonymous. It has no key source for row operations, bundles, and observations, so it accepts them only unsigned. None of its restrictions or observation gates may read `$author`, and updates and deletes are open by default rather than reserved to the row's author. Deploys are the exception; see [Deploy authority](#deploy-authority).

Permissions are data. A capability is a row; restrictions gate operations on positive existence predicates ("allowed if a live row grants it to the author"). Granting is an insert, revoking a delete, and delegation chains follow from re-evaluating each grant at use. See [CAPABILITIES.md](./CAPABILITIES.md).

## Writing in two steps

An operation is written in two steps when the caller has to know its hash before it exists in the DAG. `prepareRowOp`, `prepareBundle`, and `prepareObserve` build an entry, sign it, validate it, and return it with its hash without appending it; `appendPrepared` appends it (a row op through its table's scope, which wraps it as a native write would). A table's `insert`, `update`, and `delete`, and a group's `bundle` and `observe`, execute the two steps back-to-back. [rdb_adapter](../rdb_adapter#ingestion-and-checkpoints) records an entry's hash in its outbox between the two, so that after a crash it can tell whether the entry reached the DAG. If the DAG ever gives the appended entry another hash than the prepared one, `appendPrepared` throws `PreparedHashMismatchError`.

The first step can also check what the operation's verdict will read. An operation's validation checks read a bound group through every observe of it, while its verdict reads it through the live observes only, and the two differ while an observe is void (for instance when its author was removed from the group concurrently). An operation can then pass its checks and be void from the moment it is written. With `{ liveReads: true }`, `prepareRowOp` and `prepareBundle` validate through the live observes as well, and refuse such an operation instead. `prepareObserve` always validates, whatever the replica's `selfValidate` says, so an observe it returns passes its gate.

## Deltas & Projections

A delta reports how a group differs between two versions, on three channels:

- **Schema** — how the schema evolved: added columns and defaults, dropped tables, changed foreign keys, restrictions, flags, and table/column **reincarnations** (a same-shape drop+re-add whose resolved def is unchanged but whose incarnation reset, so a consumer must clear and re-materialize rather than diff in place).
- **Row (data)** — rows whose live values changed (materialized projection diff). Each side of a column change is a value, NULL, or unset when no live write gives the column anything, in which case the consumer applies the column's default (see [Nulls and defaults](#nulls-and-defaults)).
- **Op** — group DAG entries whose at-use void verdict flipped (reconciliation mind-changed), including gated observes when they void. Each flip carries a structured void reason at the voided horizon (`start` when un-voided, `end` when became voided): restriction failure, dangling FK, observe-gate failure, or an undecided dependency cycle.

A row-channel liveness transition pinpoints operations discarded by reconciliation: an insert that never went live, or a row revoked when a concurrent revoke or deploy came into view, appears as a row going from live to dead. So does a row deleted by a deploy that adds an FK it doesn't honor, though no op flips for it. The op channel names the underlying entry-level void flip and explains *why* at the voided horizon; the row channel does not.

Deltas project the database into ordinary SQL: [rdb_adapter](../rdb_adapter) maps deltas onto a relational store, and [rdb_projection](../rdb_projection) supervises bidirectional sync over a whole `RDb`. How `RTableGroup` bounds incremental delta walks without replaying full history is detailed in [INCREMENTAL_DELTA_BOUND.md](./INCREMENTAL_DELTA_BOUND.md).

## Databases, catalogs and releases

A database's structure is published by its developer as a catalog, deployed by an admin into an `RDb`, and adopted by each client. The three steps have three verbs:

- **Release** (developer, `CREATE CATALOG` / `ALTER CATALOG`). Every catalog entry is signed by the catalog's author, the key that signed its genesis, and an entry by any other key is invalid: a catalog is closed where a schema is open, so the application's creator bounds what a database of the application can run. The genesis is the first release. A release is a diff against its parents (the maximal releases below its position): the group definitions it adds, and the versions it sets for existing groups. A merge of several parents must set every group they disagree on. Its semver must exceed every parent's. A release that introduces schemas is preceded by a signed, dependency-free `declare` entry naming them, so a replica discovers the new schemas from validated catalog state and fetches them before the release that pins them validates.
- **Deploy** (admin, `CREATE DATABASE ... USING CATALOG`, `UPDATE CATALOG ... ON db`). The `RDb` records the deployed release and the params it first needs (signed by a database creator when the `RDb` declares creators). A deploy never moves backwards: the release must not be at or below one already deployed. A release concurrent with a deployed one merges with it: both stay deployed, and each member's target is the union of its versions in them, so an instance can run "2.0.0 + 1.5.1" until a release above both is deployed. The catalog planner then creates any new member groups and deploys the new schema versions to existing ones, bound groups first (advancing their dependents' refs), and records the release last, as the commit point.
- **Adopt** (participant's device, gated by installed app version). Each replica admits deployed releases into its members' local deploy gates only within the database's adoption range (`^<major>` of the create release by default: patches and minors flow, while a new major waits until the user updates the app and widens the range; a host built for major `M` sets `<(M+1).0.0`, every release below its next major). A group deploy synced from a peer waits until its version is adopted.

Membership is computed, never stored: every replica derives the same group ids from the deployed releases, the params, and the database id, so group creates are never served by peers. Two concurrently deployed definitions with the same name are told apart deterministically: the definition from the higher release keeps the name, then the larger definition hash; the other gets a `_<hex8>` suffix.

Schemas don't belong to the `RDb`: it reaches them only through its catalog's group definitions. `catalogStatus(rdb)` reports how a replica's database stands against its catalog: the released, deployed, adopted, and held releases, and for each member its target version, current version, and adopted version.

While it syncs, an `RDb` walks its objects again (the catalog, its schemas, the member groups, and their file objects) whenever one grows or a new one arrives: it fetches what's missing, opens a sync session for each, ensures deploy gates, and runs adoption. `RDbRuntimeConfig.onReconciled` is called after each walk that completes, so it follows every change `catalogStatus` can see. [rhost](../rhost#clients) uses it to notify status listeners.

### Deploy authority

Who may deploy a schema version to a group is its `canDeploy` predicate (`ALLOW DEPLOY IF` in the catalog). Without one, a group of a database with creators accepts deploys by those creators only: `canDeploy` defaults to an `$author` predicate over them, and their keys are embedded in the group (`deployKeys`), so their deploys verify even in a group without an identity provider. A deploy's author key resolves through the group's identity provider first, then `deployKeys`; a signed deploy whose key resolves through neither is rejected, and a `canDeploy` that references `$author` needs one of the two (in a catalog, an explicit `ALLOW DEPLOY IF` over `$author` needs `USING IDENTITIES`). The planner signs a deploy only when `canDeploy` reads `$author`; a `canDeploy` that doesn't takes unsigned deploys.

`canDeploy` is the one authority over the schema a group runs. A schema entry may be written by any key, and it changes a group only when a deploy that the group accepts moves the group to a version that holds it. A catalog's pins are coordination: they say which versions a database's devices take a group to (adoption, below), and they grant nothing.

### Adoption and RDeployGate

Each group has a replica-local `RDeployGate`, derived from `{group, schema}`, that mirrors the part of the schema DAG this replica has adopted (each mirror entry tagged with its schema entry's hash). A group deploy carries the precomputed gate hashes of its target version; they are the deploy's sync dependencies on the gate, and validation recomputes them from the schema DAG rather than trusting them. So a synced deploy is applied only once the adoption policy admits the version into the local gate, while local deploys never wait. The gate never enters a group's view: it gates when a deploy arrives, not what the group means.

## Schema evolution and incarnations

Schema evolution is coordination-free: `add-table` / `drop-table` / `add-column` / `drop-column` / `restore-table` / `restore-column` / `set-fks` / `set-restrictions` / `set-concurrent-deletes` are per-slot writes resolved by last-writer-wins, so two replicas can migrate concurrently and still converge. To make that convergence *meaningful* — and to make a drop+re-add genuinely reset a table or column — every table and column carries a **structural incarnation id**.

Every schema entry also carries the schema's own **version** (strict semver: the create's is the first, `0.0.1` unless given; each update's must be above every version at its position, so versions increase along every causal path). The version decides last-writer-wins between *concurrent* writes to one slot: the write from the entry with the higher version wins, and only equal versions fall back to the larger entry hash. A causally later write wins regardless. So when two lines of a schema (say a 1.x patch and 2.0.0) both change the same slot, the schema's author's numbering says which one an instance that merges them keeps. `RSchemaView.getVersions()` reports the versions at a view's position, highest first.

An incarnation id is a content hash of the birth definition plus a **drop generation** (the number of causal-ancestor drop tombstones for that slot). Three consequences follow directly:

- **Structurally-identical concurrent adds converge.** Two branches that independently `add-table t` (or `add-column c`) with a byte-identical definition compute the *same* incarnation id, so neither masks the other and independently-run identical migrations are safe to merge. For a converged `add-table`, both branches' rows *and* column values merge under ordinary LWW; for a converged `add-column`, both branches' values for that column merge.
- **Structurally-different concurrent adds pick a winner.** Different definitions (say a different default) yield different ids; the per-slot LWW picks one winner (the higher schema version, then the larger entry hash) and the loser's writes are masked (resolve to the winning default / absent), exactly as a losing concurrent value write would.
- **Drop + re-add resets.** A re-add is always causally after the drop it follows, so its drop generation is higher and its id differs — even for a byte-identical definition. The old incarnation's rows and column values are masked; the table/column starts empty. Because the generation is a *count* (not a set of drop hashes), two replicas that independently run the same drop+re-add migration still converge.

Row **liveness** is incarnation-scoped, not just column values: a row belongs to the table incarnation it was written under, so a table reset makes prior rows non-live and lets a `rowId` be re-inserted under the new incarnation. A delta reports a same-shape reset as `reincarnated` on the table (or column) change; a projection consumer treats it as drop + create + backfill (see [rdb_adapter](../rdb_adapter)). Object identity is unchanged — a table's id stays `hash(groupId, name)`; the incarnation is a filter *within* that name-keyed scope. See [`src/rschema/incarnation.ts`](./src/rschema/incarnation.ts).

**What a drop refuses.** An update may not drop what something still names: a table that another table's foreign key or `EXISTS` names, a column with a foreign key, a column a restriction reads, and a table's last column. Nor a column that its table's identity provider names: the provider is fixed when the table is added, so a dropped and re-added column could not hold a key. The way to change such a column is to reset the table. These checks run on the update's own position, like every rule's applicability.

**Adopting an FK.** A `set-fks` that adds or retargets an FK always deploys, whatever the existing data. The deploy deletes the rows live at its parents that don't honor the FK (a value that isn't the `rowId` of a live target), as if it carried a delete of each: they are dead from the deploy on, permanently within the table incarnation, and a branch concurrent to the deploy sees the deletion at the merge when the table's `concurrentDeletes` flag is on. The deletion follows chains and self-references through the FKs the same deploy adopts; a row pointing at a deleted row through an FK that already held stays live, dangling, as after any delete. A table the deploy resets and a column it re-creates hold no old values, so they lose nothing. A table or column that a deploy brings back (a restore, below) is not empty: its foreign keys count as adopted, so a row that comes back and whose target is gone is deleted, and it counts as a target that holds rows, so the rows that point at it stay. Each replica derives the deleted rows when it applies the deploy and stores them in the entry's meta, so the rule is part of the protocol: changing it needs a store migration.

### Forks, bases and merging back

A schema is one object, and a fork lives in it as a branch lives in a repository.

- **A name is a key and a path.** The key is the one that signs an entry, and the path is the entry's `name`, or the schema's own when it carries none. The schema's own name is its author's key with the path in its create. Anything else is a fork: another key, another path, or both. A fork usually keeps the path, so an entry stores a `name` only when its path differs. `getLines()` lists a schema's names, and `getLineVersion(name)` says where one is: the highest entries its key signed under its path, which is what `LATEST` means for a name. Nothing in a database resolves by a name: references are hashes. `RSchemaView.getContributions()` lists the live entries that write something, each with its name, signer and version, and `isOwnLine()` holds when all of them are the schema's own.
- **A base makes the schema restart from a version.** An update may name a `base` (`BASE`): a version strictly below it. From that entry on, the schema is the state at its base plus the entry's rules. The entries strictly below it that are not at or below its base are **discarded**: they write no slot at any version at or above the entry, and their incarnations count for nothing there. Which entries are live at a version is decided by walking down from its top, so it depends on nothing outside the version. At a version below the entry they still apply, so a view of an older position reads what it always read.
- **A fork follows upstream by being written again** on the newer version as its base. Its earlier entry is discarded. Incarnation ids are structural, so a column the fork adds with the same definition is the same column across its entries.
- **A merge back is an entry with a base and no rules.** From it on, the schema is exactly the state at its base. It is valid only when it brings nothing back (below) and adopts no foreign key: the state it is written on already has every table, column and foreign key of its base, unchanged. So a merge back hides what the fork added and changes no data its base knows.
- **Forks combine like any concurrent updates**, slot by slot, when a group runs two at once.

A delta between two versions compares every table of both, since a slot can change only because its writer was discarded (`slotsWrittenBetween` reports the slots of the updates live at one version and not the other).

### Restoring

`restore-table` and `restore-column` are the opposite of a drop. What they name comes back as it was: the same incarnation, with the rows and values it held. An `add` after a drop makes a new, empty one instead.

- A restore cancels the drops that precede it with no add in between. It works in the schema's own line, where it undoes a drop in its past, and in an entry with a base, where it names what may come back.
- **Nothing comes back unasked.** An entry with a base may bring back a table or column that the entries it discards had dropped or reset only with a restore rule for it. Without one the entry is not valid.
- A restore that restores nothing is not valid either.
- **A column every row must have takes a backfill.** A column that is not nullable and has no default is restored only with a `backfill`, a value of its type, which the rows written while it was gone read. A column that is nullable or has a default takes none.
- **A backfill is not a default.** It changes nothing in the column's definition, and an insert still has to give the column. The resolved column carries it beside the default (`ColumnDef.backfill`, which no payload has), and reading uses `missingValue`: the default, then the backfill.
- **A backfill outlives the entry that gave it.** It is the one thing a discarded entry still counts for, because it is about rows already written. So after a merge back, the definition is the base's and the rows the fork left without a value still read the backfill.

`RSchema.previewUpdate` says what an update would do without writing it: the view it results in, why the schema would refuse it, and the tables and columns it would bring back. It refuses what the write refuses, with the write's first refusal in the write's words, from the update's format to each rule. An update that is malformed, or whose base is not in its history, has no state to resolve: its view is then the schema as it is, and nothing comes back. `getRestorable` gives the table or column a restore would bring back. A delta marks a column that came back as `restored`, and a projection re-reads its table, since the column holds values already.

## Nulls and defaults

A nullable column of a row is in one of three states: it was never written, it holds a value, or it is set to NULL. An insert or an update sets a column to NULL by naming it with a null (`NULL` in C-SQL, `null` in the write API). As in SQL, an explicit NULL wins over the column's default, and a column that is left out gets the default.

| Write | Column has a default | No default |
|---|---|---|
| Insert, column left out | the default | NULL |
| Insert, explicit NULL | NULL | NULL |
| Update to a value | the value | the value |
| Update to NULL | NULL | NULL |
| Row older than the column | the default | NULL |
| Row written while the column was dropped, once it is restored | the default | NULL, or the backfill of a column that is not nullable |

**Where a NULL is allowed.** Only in a nullable column. An update cannot set a `readonly` column to NULL, as it cannot set it to anything; an insert can. An identity provider's key id and public key columns always need a value.

**Reading.** A column that reads NULL is absent from a row's values. "Set to NULL" and "never written, with no default" read the same, and nothing in the read API tells them apart. A comparison with a NULL column is false, in queries and in allow rules. In a query, `isNull` (`IS NULL` in C-SQL) holds for a column with no value, and on `rowAuthor` it finds the anonymous rows. A NULL adds nothing to the index of a `pub` column, so a lookup by a value never finds it, and a lookup by the default's value does not find a row that set the column to NULL.

**The operation.** A row operation carries the columns it gives a value in `values`, and the names of the ones it sets to NULL in `nulls`. A json literal has no null, so the two travel apart and no null enters a hash. `nulls` has one spelling: left out when empty, its names in ascending order by UTF-16 code unit, none repeated, and none also in `values`. `rowWriteParts` builds both from a write. An update must write something, a value or a NULL.

**Concurrency.** A NULL is a write like any other: it hides the writes its writer had seen. Among concurrent writes to one column, a value wins over a NULL, and the larger entry hash decides between two values or between two NULLs. So a NULL clears only what its writer saw, and a clear never wins a race against a write. When two concurrent inserts create the same row, a column that one of them leaves out does not compete: the other insert's value, or NULL, shows.

**Voiding.** A NULL write that becomes void is ignored, like any void write. What it hid shows again: the earlier value, or the default when there was none.

**No way back to the default.** Nothing takes a column back to "never written". Writing the default's value gives the same result, because a default never changes: no rule edits a column's default or nullability in place. A column gets a new default only by being dropped and added again, which starts a new incarnation and leaves the old writes, NULLs included, behind.

### What an operation answers for

A foreign key reference is checked on the operation that makes it, at that operation's own position (a target deleted concurrently voids it; one deleted later does not). An operation answers for the references it makes, and for no others:

- an insert answers for each foreign key column it sets, and for the default of each one it leaves out;
- an update answers only for the foreign key columns it sets. It never re-checks a default, nor the reference its row already holds, so a row whose target was deleted later stays live and still takes updates;
- a column set to NULL makes no reference. Where the column has a default, an explicit NULL also drops the reference the default would have made.

The same holds for the row an allow rule reads: an insert's row is its values, its NULLs, and the defaults of the columns it leaves out.

**A column or a table added again.** An operation is checked twice: when it is appended, under the schema at its own position, and again by every reader, under a schema that also holds the deploys concurrent with it. So by the second check a column of its table may have been dropped and added again. What the operation carries for such a column, a value or a NULL, was written to the old column, and its row does not read it. The checks follow the row:

- an insert is checked as if it left the column out: its rule reads the new column's default, and it answers for the default's reference;
- an update is checked as if it did not write the column, and its other columns apply as usual;
- an operation whose table was dropped and added again is void, as one for a dropped table is. Its row belongs to the old table, and a bundle that carries it is void as a whole.

## Column types

A column has a base type and, optionally, a set of type-scoped `constraints`. It may also be `nullable` and have a `default`: see [Nulls and defaults](#nulls-and-defaults). Values are carried in the row as `json.Literal`s; the string-carried numeric and byte types use a **canonical string** so they hash stably and round-trip losslessly across target databases (SQLite / Postgres / IndexedDB).

| Type | Carrier | Canonical form | Constraints |
|------|---------|----------------|-------------|
| `string` | JS string | — | `maxLength` |
| `integer` | JS number | `Number.isSafeInteger` | `min`, `max` |
| `float` | JS number | `Number.isFinite` | *(none)* |
| `boolean` | JS boolean | — | *(none)* |
| `json` | any non-null literal | — | *(none)* |
| `bigint` | string | signed decimal integer, no leading zeros, no `-0` (`/^(0\|-?[1-9][0-9]*)$/`) | `min`, `max` |
| `decimal` | string | fixed-scale decimal, exactly `scale` fractional digits, single canonical zero, `-0` normalized to `0` | `scale` (**required**), `precision`, `min`, `max` |
| `bytes` | string | canonical base64 (RFC 4648 standard alphabet, fixed padding) | `maxLength` (decoded byte length) |
| `identity` | string | non-empty key-hash string | *(none)* |

`bigint` is an arbitrary-precision signed integer for finance-grade counters and ids; `decimal` is exact fixed-point (never a float); `bytes` is opaque binary. `integer` is bounded to the JS safe-integer range — use `bigint` beyond it. `identity` holds a key hash (the id of a signing key); the group's identity provider is its default association. Equality (`=` / `!=`) is defined against other identity values and against `string` key-hash columns; ordering and `LIKE` are not. A projection renders it as a numeric id referencing a shared keys table (see [rdb_adapter](../rdb_adapter)).

### Constraints and the per-type allowlist

`min` / `max` are **canonical strings** (so bigint / decimal bounds are exact) and are inclusive. `constraints` is validated with a strict per-type allowlist: **any constraint key that does not apply to the column's type is a hard reject** (there is no silent, ignored option — this prevents schema fungibility). `decimal` requires `scale >= 0`; if `precision` is present it must be `>= scale`; `min` must be `<= max`; and a column `default` must itself satisfy the type and constraints.

### Reject, never round

Value validation is a synchronous Layer-1 write-time gate (`columnValueValid`): a value that is non-canonical, out of range, or (for `decimal`) carries more fractional digits than the column scale is **hard-rejected at write time — never rounded or coerced**. Comparisons and ordering on `integer` / `float` / `bigint` / `decimal` are numeric (bigint via `BigInt`, decimal via scaled-integer), not lexical; `bytes` supports equality only. `add` / `sub` / `mul` are exact on `integer`, `bigint`, and `decimal` (operands must share a type family).

`like` (`{ p: 'like', value, pattern }`, in restrictions and queries) is SQL `LIKE` over strings: `%` matches any run of characters (including none), `_` matches exactly one Unicode code point, and `\` makes the next character literal (`'100\%'`). Matching is case-sensitive and covers the whole value, so a pattern without wildcards is an equality test. The pattern may be a literal or a column; a literal pattern ending in a lone `\` fails validation, and a malformed pattern read from a column matches nothing.

## Files

A catalog `FILES` definition (see [rdb_lang](../rdb_lang#catalog-files)) gives every database that deploys it two objects, computed like groups from the database id and the definition hash (`deriveFilesSeed`, `instantiateFiles`): an **RBlobStore** (`hhs/rblob_store_v1`) for the bytes and an **RFileMap** (`hhs/rfile_map_v1`) for the files at their paths. Both are bound to one member group, and name its identity table and a write predicate:

```sql
FILES media
  USING IDENTITIES user.identities
  ALLOW WRITE IF EXISTS (user.caps WHERE user.caps.label = 'writer' AND user.caps.grantee = $author)
```

- **Access.** Every op is signed. A writer's key comes from the identity table, and `canWrite` holds, at the group version the op observes: the latest signed `ref-advance` of the group in its past, or the group's genesis. So a key the genesis rows admit writes right away, and writers append a ref-advance when the group has moved. Admission is checked when an op is validated; a key that loses access later can still append at a position from before (no view-time voiding).
- **RBlobStore.** A file is an upload chain: a signed `file` header (`size`, `first` link, `fileHash`), then 128 KiB `chunk` ops, each on the one before it, each carrying the link of the next. `fileHash = H("hhs3-blob-file-v1" || u64be(size) || first)` commits to every byte, and each chunk is checked on arrival against its predecessor alone. A file is complete once its last chunk arrives; `putFile` resumes an interrupted chain and skips files the store has. Uploads spread over six lanes for parallelism.
- **RFileMap.** Elements `(section, owner, path, fileHash)` with add/remove semantics. `remove` is a barrier, with RSet's rule: an element is present at `(at, from)` when the latest ops on it in the past of `at` are adds, and no remove of it visible from `from` is concurrent with `at`. Two branches that each remove an element and add it back keep it at their merge. `common` is shared by every writer; `key` elements belong to their owner, who must author them. Several hashes at one path coexist; a replace is a remove plus an add. Paths follow portable rules (NFC, no `\ : * ? " < > |`, no reserved Windows names, 1024 bytes, 32 segments). The map never waits on the store: an element can arrive before its bytes.
- **Membership.** `getMemberFiles()` lists the `FILES` members; groups and `FILES` share one namespace per database, with the same tie-break for concurrent names. The `RDb` creates both objects after their group and syncs them with the rest; `catalogStatus` lists them under `files`.

A `FILES` definition is immutable: a release can add new ones, never change or remove one. It is checked when it is added, against its group's schema at the group's version in that release: the identity table is an `IDENTITY PROVIDER`, and every table `canWrite` reads exists, with its `WHERE` columns `PUB`. Later releases are not checked against it, since concurrent releases deployed together would bypass any such check anyway. A group change that removes what a `FILES` reads leaves it **read-only**: at the group versions without it, no key resolves or `canWrite` is false (never an error), so reads keep working, writes and ref-advances are refused, and mounts report `writable: false` and keep local changes waiting. Publish a new `FILES` to take its place. [rdb_projection](../rdb_projection#file-mounts) mounts them as folders.

## Further reading

- [CAPABILITIES.md](./CAPABILITIES.md) — capabilities from ordinary rows and at-use `exists` predicates
- [VOID_SEMANTICS.md](./VOID_SEMANTICS.md) — cycles, negation, and well-founded entry-voiding verdicts
- [INCREMENTAL_DELTA_BOUND.md](./INCREMENTAL_DELTA_BOUND.md) — computing sound causal bounds for incremental group deltas
- [mvt](../mvt) — Monotone View Types and the State-Observation-as-Data (SOaD) architecture
- [rdb_lang](../rdb_lang) — C-SQL grammar, binding, execution, and reverse rendering

**HIPs:** [2](../../hips/0002-rpack-rhost.md), [3](../../hips/0003-schema-composability.md), [7](../../hips/0007-ideal-concurrency.md), [8](../../hips/0008-rset-gated-ref-advances.md), [11](../../hips/0011-single-pass-widening-bound.md), [12](../../hips/0012-mvt-bound-walk.md), [14](../../hips/0014-observer-frame-ref.md), [21](../../hips/0021-exists-where-or.md), [29](../../hips/0029-checkpoint-consistency.md), [39](../../hips/0039-item-level-diffs.md)
