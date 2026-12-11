# Rdb — A Causal/Relational Database

Rdb is a relational database for local-first and peer-to-peer applications, built on [Monotone View Types](../mvt) (MVTs). Every participant holds a complete replica, reads and writes locally with zero coordination, and synchronizes asynchronously over the open Internet — converging deterministically even when peers are slow, offline, or adversarial.

In a conventional database, a central server orders transactions and enforces access control. In Rdb, **the schema itself is the authority**: causal history, cryptographic authorship, and permission rules travel with the data, so every replica independently verifies every operation and arrives at the exact same state.

## Why a Causal/Relational Database?

- **Transparency, correctness, and a minimal trusted computing base** — When all governing invariants and access rules live in the schema and are checked against a cryptographically verified causal log, the database itself guarantees that state transitions are valid. This shrinks the trusted computing base from the entire application stack down to the database and its schema, making system behavior auditable and letting independent UIs, user-generated interfaces, CLI tools, and AI agents safely operate on the same live data without trusting each other's code.
- **Beyond eventual consistency: coherent state & modular composition** — Ordinary eventual consistency guarantees that replicas converge, not that merged operations still make sense together. Because Rdb explicitly tracks *observations* of state, whenever eventual-consistency reconciliation alters an observed slice of history (for example, a concurrent capability revocation or row deletion), the engine automatically recomputes any downstream state that depended on it and notifies the application through **co-transactional** event channels. Two things follow directly:
  - **Coherent views without coordination** — By pushing application state and invariants into the database and listening to co-transactional channels for backdated revisions, an app can present an internally consistent view of state even in a fully offline-capable, coordination-free environment.
  - **Data-level integration without APIs** — Explicit state observations act as clean, unidirectional links between software modules, offering a data-centric alternative to service APIs: composing independent schemas and table groups within a database today (`BIND`), and extending to **inter-database links** across separate databases and authority domains *(planned)*.

## How It Works

Rdb organizes data into tables, typed columns, and foreign keys like a traditional relational database, while encoding *how and under what authority every state change happened* directly in the database. Three mechanisms make causal history self-verifying:

- **Content-addressed history DAGs** — Schemas, catalogs, table groups, and databases are identified by the cryptographic hash of their creation operations. As they mutate, operations form an append-only, hash-linked directed acyclic graph (DAG). Integrity is end-to-end verifiable, and any version of an object is simply a frontier set of hashes.
- **Cryptographic identities & permissions-as-data** — Operations are signed (`Ed25519`, post-quantum `ML-DSA`, or a hybrid requiring both). An identity is a public key, and its ID is the key's hash. There is no external access-control server or privileged ACL metadata: capabilities and roles are ordinary rows in tables, checked directly by schema predicates.
- **Observation-as-data (causal transparency)** — Traditional databases hide what a transaction "saw" inside ephemeral server locks and snapshots. Rdb records cross-object dependencies and schema upgrades *explicitly as data* in the causal log ([State-Observation-as-Data](../mvt#composability-soad-architecture)), making every dependency inspectable, verifiable, and replayable on any machine.

## Core Concepts

Rdb is driven through **C-SQL** (*Causal SQL*, implemented in [rdb_lang](../rdb_lang)), a SQL dialect extended with causal primitives for history inspection, authorship, versioned views, declarative permission gates, and modular composition.

### Relational and causal duality: `SELECT` and `LOG`

Every table group can be inspected along two complementary dimensions:

- **`SELECT`** reads the **relational** dimension — the live rows materialized at a view.
- **`LOG`** reads the **causal** dimension — the DAG operations that produced those rows and whether each operation is currently active (`OK`) or discarded by reconciliation (`Cancelled`).

```tsql
SELECT title, rowAuthor FROM doc.pages WHERE deleted = FALSE ORDER BY title LIMIT 10;

LOG doc LIMIT 20;
EXPLAIN LOG doc LIMIT 20;  -- includes structured reasons for Cancelled operations
```

### Authority and time-travel: `BY`, `AT`, and `FROM`

Write statements (`INSERT`, `UPDATE`, `DELETE`, `BUNDLE`, `UPDATE REF`) carry a cryptographic signature when authored with **`BY`**:

```tsql
INSERT INTO doc.pages (title, deleted) VALUES ('Design notes', FALSE) BY $alice;
UPDATE doc.pages SET title = 'Final notes' WHERE rowId = #8f2a BY $alice;
```

Every signed write is verified against the group's **identity provider** (a designated table mapping key IDs to public keys), and schema rules refer to the signer as `$author`.

Because peers write offline and sync later, causal history branches and merges. Reading state in Rdb is scoped by *two* versions (both default to the current frontier when omitted):

- **`AT`** selects the causal version you want to inspect.
- **`FROM`** selects the later horizon *from which* you inspect it, folding in any concurrent *barrier* operations (such as deletes, capability revocations, or schema updates) that became visible by `FROM`.

```tsql
-- Read the rows as of #a233, accounting for concurrent barriers known at #2fsc
SELECT title, rowAuthor FROM doc.pages AT #a233 FROM #2fsc;

-- Pin both SELECT and LOG to the same causal view for the session
SET VIEW AT {#h1, #h2} FROM LATEST;
```

### Schemas, gates, and composition: `ALLOW` and `BIND`

A **schema** defines tables, typed columns (`string`, `integer`, `float`, `boolean`, `json`, exact `bigint` and `decimal`, `bytes`, `identity`), foreign keys (`REFERENCES`), and **`ALLOW` gates** (`INSERT`, `UPDATE`, `DELETE`, or `ALL`). Gates express permissions as positive existence predicates (`IF EXISTS (...)`) over live rows.

Schemas are instantiated as **table groups** inside a **catalog**. A table group is the unit of multi-table atomicity (`BUNDLE`), consistent snapshots, and modular composition. Using **`BIND`**, one group can reference another — letting independent schemas share an identity and capability system without coupling their definitions (adapted from [`examples/editor_with_attachs.sql`](./examples/editor_with_attachs.sql)):

```tsql
CREATE SCHEMA $admin:hhs/user VERSION '1.0.0' AS (
  TABLE identities (
    keyId string PUB READONLY,
    publicKey string PUB READONLY,
    name string NULL PUB
  ) IDENTITY PROVIDER,

  TABLE caps (
    label string PUB READONLY,
    grantee identity PUB READONLY
  ) CONCURRENT DELETES
    ALLOW INSERT IF EXISTS (caps AS c WHERE c.label = 'manager' AND c.grantee = $author)
    ALLOW DELETE IF caps.grantee = $author
                 OR EXISTS (caps AS c WHERE c.label = 'manager' AND c.grantee = $author)
);

CREATE SCHEMA $admin:hhs/doc VERSION '1.0.0' AS (
  TABLE pages (
    title string,
    deleted boolean
  ) ALLOW INSERT IF EXISTS (user.caps WHERE user.caps.label = 'writer' AND user.caps.grantee = $author)
    ALLOW UPDATE IF EXISTS (user.caps WHERE user.caps.label = 'writer' AND user.caps.grantee = $author)
    ALLOW DELETE IF FALSE
);

CREATE CATALOG $admin:editor VERSION '1.0.0'
  PARAMS (:admin identity)
AS (
  TABLEGROUP user USING SCHEMA $admin:hhs/user AT LATEST
    USING IDENTITIES identities
    WITH ROWS (
      identities (keyId = :admin, publicKey = publicKey(:admin), name = 'Admin'),
      caps (label = 'manager', grantee = :admin)
    ),
  TABLEGROUP doc USING SCHEMA $admin:hhs/doc AT LATEST
    BIND user => user
    USING IDENTITIES user.identities
    ALLOW UPDATE REF user IF EXISTS (user.caps WHERE user.caps.grantee = $author),
  FILES attachs
    USING IDENTITIES user.identities
    ALLOW WRITE IF EXISTS (user.caps WHERE user.caps.label = 'writer' AND user.caps.grantee = $author)
) BY $admin;
```

Notice **`FILES attachs`** at the end of the catalog: alongside relational table groups, a catalog can declare content-addressed file stores governed by the exact same identity provider and capability tables, which can be queried from C-SQL (`PUT`, `GET`, `LIST`) or mounted directly as local folders.

### Explicit state observation: `UPDATE REF`

When `doc` binds `user`, `doc` never implicitly peeks at whatever state `user` happens to hold on the local device — doing so would cause replicas that synced at different moments to disagree on whether an operation was valid. Instead, `doc` records which version of `user` it has observed via **`UPDATE REF`**:

```tsql
UPDATE REF user TO LATEST ON doc BY $admin;
```

`UPDATE REF` appends a forward-only, signed barrier operation to `doc`'s own DAG (guarded by `ALLOW UPDATE REF`, and issued automatically after local writes in the interactive REPL). Meanwhile, the observed `user` group remains completely unaware of its observers, keeping dependencies acyclic and reusable across applications.

### Co-transactions: putting it all together

Combining content-addressed DAGs, signed `BY` writes, `ALLOW ... IF EXISTS` gates, `AT`/`FROM` views, and `UPDATE REF` observations yields Rdb's core concurrency model: **co-transactions**.

When an application writes a row, Rdb validates it optimistically against the local replica (signatures, foreign keys, schema types, and `ALLOW` gates) and applies it immediately — no locks, no coordinator. Later, when peers synchronize, each operation is re-evaluated *at* the causal version where it was authored, *from* the merged frontier. Any operation whose precondition fails in that revised view — an insert whose capability was concurrently revoked, a write whose foreign-key target was concurrently deleted, or a row violating a concurrently deployed rule — is deterministically cancelled on every replica.

Here is how co-transactional revocation plays out in the `rdb` REPL on [`examples/editor.sql`](./examples/editor.sql). First, `$admin` registers `$santi` in `user.identities` (the REPL automatically advances `doc`'s reference to `user`):

```tsql
INSERT INTO user.identities (keyId, publicKey, name) VALUES ($santi, publicKey($santi), 'Santi');
-- inserted osPHT/Qq (niR/TD+S)
-- updated ref on doc to #0XQOqMlp
```

Without a `writer` capability row in `user.caps`, the schema gate immediately rejects `$santi`'s write:

```tsql
INSERT INTO doc.pages (title, deleted) VALUES ('No dice', FALSE) BY $santi;
```

```text
<input>:1:1: error VALIDATION_REJECTED: row envelope rejected
(object A0bzGQCM55iFHvguG0VHNRB73xtHcJ8o0Xl98n3lTJc=):
pages insert on row 'oITlMHy/egymP9j7nhQhCVRNR+u20bvMIvQ9K8T5I/o=' does not satisfy
ALLOW insert IF EXISTS (user.caps WHERE user.caps.label = 'writer' AND user.caps.grantee = $author)
```

`$admin` grants `$santi` the `writer` capability, allowing `$santi` to insert two pages (`'hi'` at `#0XQ3qXkC`, followed by `'bye'` at `#HhtcgvFn`):

```tsql
INSERT INTO user.caps (grantee, label) VALUES ($santi, 'writer') BY $admin;
-- inserted PNOfPL/+ (atbLbavD)
-- updated ref on doc to #FN7PWhKt

INSERT INTO doc.pages (title, deleted) VALUES ('hi', FALSE) BY $santi;
-- inserted NNXMJ00Z (0XQ3qXkC)

INSERT INTO doc.pages (title, deleted) VALUES ('bye', FALSE) BY $santi;
-- inserted WqSuhMmR (HhtcgvFn)
```

Now `$admin` deletes `$santi`'s `writer` capability. Advancing `doc`'s reference *after* both inserts (`#OBXGt1O5`) does not rewrite earlier history — `$santi` held the capability when both pages were written, so both remain live:

```tsql
DELETE FROM user.caps WHERE rowId = #PNO BY $admin;
-- deleted PNOfPL/+ (AkpW2DhH)
-- updated ref on doc to #OBXGt1O5

SELECT * FROM doc.pages;
```

```text
rowId    | rowAuthor | title | deleted
---------+-----------+-------+--------
NNXMJ00Z | $santi    | hi    | false
WqSuhMmR | $santi    | bye   | false
```

Inspecting `doc`'s causal log shows the history up to `#OBXGt1O5`, with `#0XQ3qXkC` as the version immediately after the first page insert (`'hi'`) and before the second (`#HhtcgvFn`, `'bye'`):

```tsql
LOG doc;
```

```text
hash      | prev      | op                                | status
----------+-----------+-----------------------------------+-------
#A0bzGQCM | -         | -- TABLEGROUP doc USING SCHEMA... |
#0XQOqMlp | #A0bzGQCM | UPDATE REF #p0N+nsa85uTC7o93fh... | OK
#FN7PWhKt | #0XQOqMlp | UPDATE REF #p0N+nsa85uTC7o93fh... | OK
#0XQ3qXkC | #FN7PWhKt | INSERT INTO pages (uuid, title... | OK
#HhtcgvFn | #0XQ3qXkC | INSERT INTO pages (uuid, title... | OK
#OBXGt1O5 | #HhtcgvFn | UPDATE REF #p0N+nsa85uTC7o93fh... | OK
```

Suppose instead that `$admin`'s revocation happened *concurrently* with `$santi`'s second insert. Using `AT #0XQ3` places an observation of the latest `user` state right after `#0XQ3qXkC`, branching concurrently with `#HhtcgvFn`:

```tsql
UPDATE REF user TO LATEST ON doc AT #0XQ3 BY $admin;
-- updated ref user on A0bzGQCM (R1tDyESK)

SELECT * FROM doc.pages;
```

```text
rowId    | rowAuthor | title | deleted
---------+-----------+-------+--------
NNXMJ00Z | $santi    | hi    | false
```

Re-evaluated at `#HhtcgvFn` *from* the new frontier, the second insert sees the concurrent revocation barrier, fails its `ALLOW INSERT` gate, and is cancelled — while the earlier `'hi'` page remains untouched:

```tsql
LOG doc;
```

```text
hash      | prev      | op                                | status
----------+-----------+-----------------------------------+----------
#A0bzGQCM | -         | -- TABLEGROUP doc USING SCHEMA... |
#0XQOqMlp | #A0bzGQCM | UPDATE REF #p0N+nsa85uTC7o93fh... | OK
#FN7PWhKt | #0XQOqMlp | UPDATE REF #p0N+nsa85uTC7o93fh... | OK
#0XQ3qXkC | #FN7PWhKt | INSERT INTO pages (uuid, title... | OK
#HhtcgvFn | #0XQ3qXkC | INSERT INTO pages (uuid, title... | Cancelled
#OBXGt1O5 | #HhtcgvFn | UPDATE REF #p0N+nsa85uTC7o93fh... | OK
#R1tDyESK | #0XQ3qXkC | UPDATE REF #p0N+nsa85uTC7o93fh... | OK
```

## Tradeoffs and Mitigations

- **Schemas are more expressive — and more complex** — Designing schemas that encode causal authority and concurrency rules takes more care than plain SQL DDL.
  *Mitigation:* Declarative **C-SQL** gates and composable `BIND` modules keep common capability patterns concise, [`rpack`](../rpack) computes schema migrations automatically from declarative target files, and procedural extensions to C-SQL are planned for richer invariants (WIP).
- **Time-traveling engine overhead & smaller native query surface** — Resolving version-scoped views (`AT` / `FROM`) over a causal DAG is slower and supports fewer query features than a traditional single-state relational engine.
  *Mitigation:* **Bi-directional projections** ([`rdb_projection`](../rdb_projection) and [`rdb_adapter`](../rdb_adapter)) keep the current live state materialized in a standard local **SQLite**, **IndexedDB**, or in-memory database, and mount catalog `FILES` as ordinary local directories ([`rdb_files_node`](../rdb_files_node), [`rdb_files_web`](../rdb_files_web)). Applications can use native SQL on SQLite, or program against [`rdb_adapter`](../rdb_adapter)'s **portable reactive query and write layer** (with React bindings in [`rdb_react`](../rdb_react)) so the same UI and data-access code runs unchanged across Node/desktop and the browser.
- **Decentralized application upgrades** — Participants do not go online or update their apps in lockstep, so neither the developer nor an instance admin can force every device onto an incompatible schema at once.
  *Mitigation:* Upgrades separate three decisions across three independent parties (see [`rpack`](../rpack)): the **application developer** publishes a new signed schema/catalog release alongside a new app release; the **instance admin** chooses when to migrate a specific database instance to that version (**deploy**); and **each participant** still chooses when to upgrade the app on their own device (**adopt**). Compatible patch and minor changes flow within the current major version, while a breaking major migration is held locally on older app builds (`upgradeRequired` in [`rhost`](../rhost)) — keeping each device's data on a shape its installed software understands until the user upgrades.
- **Strict finality still requires coordination** — Per the CALM theorem, there is no free lunch: optimistic co-transactions mean an uncoordinated view can be revised when a concurrent barrier arrives from an offline peer.
  *Mitigation:* Projection event streams surface rejected or cancelled operations to the application, and opt-in coordination add-ons (WIP) will support anchoring irrevocable checkpoints where strict finality is required.

## Using Rdb

To experiment with C-SQL immediately with zero setup, open the [live browser REPL demo](https://www.hyperhyperspace.org/db-demo/) ([`rdb_repl_web`](../rdb_repl_web)).

### Installing the tools

Rdb's CLI tools require **Node.js 22.14.0+** (or 23.6.0+ / 24 LTS). Install them from npm:

```bash
npm install -g @hhs3/rdb_tools
```

This makes four commands available: **`rdb`**, **`rpack`**, **`rhost`**, and **`rkeys`**, documented in full in [`rdb_tools`](../rdb_tools#install), which also shows how to run them with `npx` or pin them in an app's repository.

To work on Rdb itself, build and link the tools from the monorepo root instead:

```bash
npm install
npm run build
npm link --workspace=@hhs3/rdb_tools
```

### Interactive C-SQL, sync, and projection (`rdb` & `rkeys`)

Download [`examples/editor_with_attachs.sql`](./examples/editor_with_attachs.sql) as of the latest release, which matches the tools from npm (in a checkout of the monorepo, use the one in `modules/rdb/examples/`), create signing keys in your keystore (`~/.rdb/keys.json` by default), run the script into a new SQLite-backed workspace, and open the interactive REPL:

```bash
curl -O https://raw.githubusercontent.com/hyperhyperspace/hhs3-ts/v0.1.0/modules/rdb/examples/editor_with_attachs.sql

rkeys create admin
rkeys create santi

rdb demo.db -k -f editor_with_attachs.sql
rdb demo.db
```

Inside the REPL, explore the database, project it bi-directionally to a plain SQLite file, mount its `FILES` store as a local folder, or sync over the mesh:

```text
-- Inspect databases, member tables, and catalog release status
\dbs
\use database app
\dt
\catalog

-- Materialize live SQLite tables & ingest local SQL edits
\project start app as admin to ./app.sqlite
\project files 1 attachs to ./attachs

-- Share 'app' over the peer-to-peer mesh
\sync start app as admin
```

While the projection is active, `./app.sqlite` exposes standard SQLite tables (`user_identities`, `user_caps`, `doc_pages`, `doc_blocks`, etc.) that any SQLite client or library can query and edit directly — local SQL `INSERT` / `UPDATE` / `DELETE` statements are captured, signed as `admin`, and ingested back into Rdb automatically. On a second replica, `\sync fetch #<database-id> as santi` pulls and tracks the database live over the network (pass `{"scope":"localhost"}` to test between processes on one machine).

### Packaging releases and running hosts (`rpack` & `rhost`)

Beyond interactive exploration, two tools manage the full lifecycle of an Rdb-backed application:

- **[`rpack`](../rpack)** — Manages versioning for reusable schemas and application catalogs (`rpack init`, `rpack new 1.0.0`, `rpack build`, `rpack stage`, `rpack release`). You edit declarative schema and catalog definitions as they should look in the target version; `rpack` computes the causal migration steps and outputs signed, offline-verifiable `.rpack` release files to ship with the app.
- **[`rhost`](../rhost)** — The one-stop runtime (both a CLI and an embeddable library for [Node](../rhost_node) and [browsers](../rhost_browser)) for running an Rdb application on a user's device or server. Using the `.rpack` release shipped with the app, `rhost` manages host keys, peer-to-peer mesh networking, replica storage, schema upgrade gating (deploying migrations where authorized and holding breaking major versions until the user updates the app), SQLite/IndexedDB projections, and local file mounts (`rhost init`, `rhost create` / `join`, `rhost start`, `rhost status`).

### Writing app code: portable reactive reads, writes, and React

The modules are published on npm as `@hhs3/<module>`, so an app installs the ones it uses, for example `npm install @hhs3/rdb_react` for the hooks below. An app that depends on one of the SQLite modules also needs the `allowScripts` entry described in the monorepo's [Building](../../README.md#building) section.

Because desktop/server targets project into SQLite while browser tabs project into IndexedDB, [`rdb_adapter`](../rdb_adapter) provides a target-agnostic read/write engine (`QueryEngine` and `RowWriter`) that behaves identically across **SQLite**, **IndexedDB**, and **in-memory** stores — paired with React 18+ hooks in [`rdb_react`](../rdb_react):

- **Reactive queries ([`rdb_adapter`](../rdb_adapter#reactive-queries))** — Chain `selectFrom`, `where`, `orderBy`, cursor pagination (`before` / `after`), and `.col()` cross-table query sets. Active monitors deduplicate automatically and update immediately on local writes, incoming sync applies, and co-transactional cancellations — attaching any ingestion refusals or concurrency void/reinstate `events` directly to the query snapshot.
- **Portable writes ([`rdb_adapter`](../rdb_adapter#writing))** — `RowWriter` (`insert`, `update`, `updateAlways`, `delete`) executes transactional, diff-aware writes using the same column and value shapes returned by queries, automatically recording edits for Rdb signing and ingestion.
- **React bindings ([`rdb_react`](../rdb_react))** — `<ProjectionProvider>`, `useProjection`, `useQuery`, and `useWriter` connect components directly to an `RdbProjection` or standalone `QueryEngine` via `useSyncExternalStore`, with referentially stable row and array snapshots so unaffected components never re-render:

```tsx
import { useProjection, useQuery, useWriter } from '@hhs3/rdb_react';

function PageList() {
  const source = useProjection();
  const writer = useWriter();

  const pages = source
    .selectFrom('doc_pages')
    .select('title', 'author_key_id')
    .where('deleted = FALSE')
    .orderBy('title', 'asc')
    .limit(50);

  const authors = source
    .selectFrom('user_identities')
    .select('key_id', 'name')
    .where('key_id IN :keys', { keys: pages.col('author_key_id') });

  const { data, events, loading } = useQuery({ pages, authors });
  if (loading) return null;

  const createPage = () => writer.insert('doc_pages', { title: 'Untitled', deleted: false });
  // render data.pages, data.authors, and surface any co-transactional events...
}
```

## Ecosystem & Further Reading

- **Engine internals & theory**
  - [INTERNALS.md](./INTERNALS.md) — MVT building blocks (`RSchema`, `RCatalog`, `RTableGroup`, `RTable`, `RDb`, `RDeployGate`, `RBlobStore`, `RFileMap`), identity bootstrap rules, two-step writes, three-channel deltas, Release/Deploy/Adopt mechanics, schema incarnations, NULL/default rules, canonical column types, and `FILES` storage internals.
  - [CAPABILITIES.md](./CAPABILITIES.md) — Modeling grant, delegation, and revocation with ordinary rows and at-use `EXISTS` predicates.
  - [VOID_SEMANTICS.md](./VOID_SEMANTICS.md) — Resolving cyclic dependencies and negation in entry-voiding verdicts.
  - [INCREMENTAL_DELTA_BOUND.md](./INCREMENTAL_DELTA_BOUND.md) — Computing sound causal bounds for incremental group deltas.
  - [mvt](../mvt) — Monotone View Types and the State-Observation-as-Data (SOaD) architecture.
- **Language, projections & application tooling**
  - [rdb_lang](../rdb_lang) — Complete C-SQL syntax, scoping rules, expressions, and reverse rendering.
  - [rdb_tools](../rdb_tools) — CLI reference for `rdb`, `rpack`, `rhost`, and `rkeys`.
  - [rdb_projection](../rdb_projection) & [rdb_adapter](../rdb_adapter) — Bidirectional relational projections, reactive live queries ([rdb_react](../rdb_react)), targets for [SQLite](../rdb_adapter_sqlite) and [IndexedDB](../rdb_adapter_idb), and folder mounts ([rdb_files_node](../rdb_files_node), [rdb_files_web](../rdb_files_web)).
  - [rpack](../rpack) & [rhost](../rhost) — Catalog release packaging and turnkey host management for [Node](../rhost_node) and [browsers](../rhost_browser).

### Running engine tests

From `modules/rdb` (after building from the monorepo root):

```bash
npm test
```
