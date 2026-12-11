# C-SQL — Causal SQL for Rdb

**C-SQL** (*Causal SQL*) is the query, schema, and history language of [Rdb](../rdb). It keeps the familiar surface of relational SQL — tables, typed columns, foreign keys, `INSERT`, `UPDATE`, `DELETE`, and `SELECT` — while making cryptographic authorship, causal DAG history, permission gates, and modular cross-group composition first-class parts of the language.

For the internal compiler pipeline (`parseScript` → `bind` → `execute`), `LangBindContext` host resolvers, IR lowering, and reverse-rendering/dump APIs of `@hhs3/rdb_lang`, see [IMPLEMENTATION.md](./IMPLEMENTATION.md).

## C-SQL in 30 Seconds

```tsql
-- 1. Define a schema whose write permissions are ordinary rows in a bound group
CREATE SCHEMA $me:shop VERSION '1.0.0' AS (
  TABLE products (
    sku   string(64) PUB READONLY,
    name  string,
    price decimal(10, 2) DEFAULT '0.00'
  ) ALLOW INSERT IF EXISTS (users.caps WHERE label = 'writer' AND grantee = $author)
);

-- 2. Sign a write with a cryptographic identity
INSERT INTO shop_prod.products (sku, name, price)
VALUES ('W-01', 'Widget', '19.99') BY $alice;

-- 3. Query live relational rows, or inspect the causal DAG that produced them
SELECT sku, name, price FROM shop_prod.products WHERE name LIKE 'Wid%' ORDER BY sku;
LOG shop_prod LIMIT 10;

-- 4. Time-travel: inspect state AT an earlier version as seen FROM a later horizon
SELECT sku, name FROM shop_prod.products AT #a233 FROM #2fsc;
```

## Statement Quick Reference

| Category | Statement | Purpose |
|---|---|---|
| **Schemas** | [`CREATE SCHEMA`](#create-schema-and-alter-schema) | Define tables, typed columns, foreign keys, identity providers, and `ALLOW` gates |
| | [`ALTER SCHEMA`](#create-schema-and-alter-schema) | Evolve a schema (add/drop tables or columns, update FKs, rules, or flags) |
| **Catalogs & Databases** | [`CREATE CATALOG`](#create-catalog-and-alter-catalog) | Publish the initial signed release of table groups, bindings, and `FILES` stores |
| | [`ALTER CATALOG`](#create-catalog-and-alter-catalog) | Publish a new catalog release (bump schema versions, add groups or `FILES`) |
| | [`IMPORT SCHEMA`](#reusable-schemas-table-maps-and-import-schema) | Import a standalone schema pack inside an [`rpack`](../rpack) catalog source file |
| | [`CREATE DATABASE`](#databases-create-database-update-catalog-and-use-database) | Instantiate a database from a catalog release and supply deploy `:params` |
| | [`UPDATE CATALOG`](#databases-create-database-update-catalog-and-use-database) | Deploy a newer (or concurrent) catalog release onto an existing database |
| | [`USE DATABASE`](#databases-create-database-update-catalog-and-use-database) | Set the active session database for unqualified group names |
| **Observations** | [`UPDATE REF`](#advancing-observations-update-ref) | Advance the version of a bound foreign group observed by a table group |
| **Data Writes** | [`INSERT`](#data-manipulation-insert-update-delete-bundle) | Insert a new row (optionally signed with `BY` and placed with `AT`) |
| | [`UPDATE`](#data-manipulation-insert-update-delete-bundle) | Update columns on an existing row targeted by `WHERE rowId = #prefix` |
| | [`DELETE`](#data-manipulation-insert-update-delete-bundle) | Permanently delete a row targeted by `WHERE rowId = #prefix` |
| | [`BUNDLE`](#data-manipulation-insert-update-delete-bundle) | Execute multiple `INSERT` / `UPDATE` / `DELETE` writes atomically on one group |
| **Queries & History** | [`SELECT`](#queries-views-and-causal-history) | Query live rows (`WHERE`, `ORDER BY`, `LIMIT` / `OFFSET`, `AT` / `FROM`) |
| | [`SET VIEW`](#queries-views-and-causal-history) | Pin the default session `AT` / `FROM` causal horizon for reads |
| | [`[EXPLAIN] LOG`](#queries-views-and-causal-history) | Inspect paginated DAG operations, `OK`/`Cancelled` verdicts, and cancellation reasons |
| **Files** | [`PUT`](#working-with-files-put-get-list) | Upload a local file, UTF-8 string, or base64 payload into a `FILES` store |
| | [`GET`](#working-with-files-put-get-list) | Read a file from a `FILES` store inline or save it to a local path |
| | [`LIST`](#working-with-files-put-get-list) | List paths, owners, sizes, hashes, and completion status in a `FILES` store |

---

## Foundations: Names, Shared Clauses, and Authorship

### Identifiers, qualification, and quoting

Tables are addressed as `db.group.table`, `group.table`, or `table` (when a default group is active); table groups are addressed as `db.group` or `group`, and `FILES` stores as `db.files` or `files`:

- An explicit `db.` qualifier always resolves unambiguously.
- When a current database is set (`USE DATABASE` or `CREATE DATABASE`), bare `group` names resolve strictly within that database (naming a group that exists only in another database produces an error suggesting the qualified form).
- With no current database set, a bare `group` resolves if and only if a single workspace database has a group by that name.
- `LOG a.b` resolves automatically when exactly one interpretation (`db.group` or `group.table`) matches.

Keywords in C-SQL are case-insensitive (`SELECT` and `select` mean the same; `ALL CAPS` is idiomatic). An identifier that collides with a reserved keyword (`identity`, `table`, `note`, ...) is escaped with double quotes (`"identity"`), doubling `"` inside quotes (`""`). Each segment of a qualified name is quoted individually: `users."identity".keyId`. Quoted tokens are always identifiers — `"length"(x)` is not the `length` function and `"string"` is not a column type. Several statement words (`FILES`, `WRITE`, `PUT`, `GET`, `LIST`, `FILE`, `B64`, `IN`, `KEY`, `COMMON`, `HASH`, `ALGORITHM`, `CONSTANT`, `IMPORT`, `ESCAPE`, `length`) are contextual rather than reserved, so they remain valid unquoted identifiers elsewhere.

### Hashes, variables, parameters, and constants

- **Hash prefixes (`#prefix`)** — Identify DAG versions (`AT #0XQ3`), objects (`ON #a1b2`), row IDs (`WHERE rowId = #8f2a` or foreign-key values in `INSERT`), and signing keys (`BY #c0ffee`). Prefixes expand against the relevant scope and reject ambiguous or unknown matches.
- **Variables (`$name`, `$author`, `$me`)** — `$name` names an identity in the host session or keystore (`BY $alice`, `VALUES ($bob)`), resolving to its key-id hash string in value position; `publicKey($alice)` returns its canonical serialized public key. Inside schema rules and gates, `$author` refers to the operation's signer. In value position on authored statements, both `$author` and `$me` resolve to the statement's effective author (on anonymous groups `$me` still names the session identity, while `$author` is an error).
- **Parameters (`:param`)** — Declared with `PARAMS` on a catalog (supplied at `CREATE DATABASE` / `UPDATE CATALOG` deploy time for genesis `WITH ROWS`) or on a schema (supplied per table group via `WITH PARAMS` for reuse across groups).
- **Script constants (`CONSTANT`)** — Declare a compile-time literal once and reuse it across `WITH PARAMS`, `WITH ROWS`, and `ALLOW` rules in the same script (cannot share a name with any declared `:param`):

```tsql
CONSTANT :default_max_len = 1000;
```

### Authorship (`BY`)

Statements that append signed entries — `INSERT`, `UPDATE`, `DELETE`, `BUNDLE`, `UPDATE REF`, `ALTER SCHEMA`, `CREATE CATALOG`, `ALTER CATALOG`, `UPDATE CATALOG`, and `CREATE DATABASE` (for the group deploys it performs) — choose their signing identity in order:

1. An explicit trailing **`BY`** clause (`BY $alice` or `BY #c0ffee`), written before any trailing `AT` clause;
2. Otherwise the host session's default author, if one is selected.

```tsql
INSERT INTO users.caps (label, grantee) VALUES ('writer', $bob) BY $alice;
UPDATE docs.pages SET title = 'Revised' WHERE rowId = #ab12 BY #c0ffee AT LATEST;
DELETE FROM scratch.notes WHERE rowId = #ab12 BY NOBODY;  -- explicitly unsigned
```

- **`NOBODY`** forces an unsigned operation even when the session has a default author (an identity literally named `nobody` is still written `$nobody`).
- `CREATE CATALOG` is always signed, and the key that signs it is the catalog's author; `ALTER CATALOG` has to be signed by that author, and by nobody else; `CREATE SCHEMA` and `ALTER SCHEMA` are always signed, by any key (the key that signs the create is the schema's author, and an `ALTER SCHEMA` by a key that the name it alters is not under is a fork, which needs `FORK TO`); `UPDATE CATALOG` requires a database creator when the database declares `CREATORS`.
- **Anonymous table groups**: A `TABLEGROUP` without `USING IDENTITIES` cannot verify signatures and rejects signed row writes and ref updates. On such groups, C-SQL omits the session default author automatically, accepts `BY NOBODY`, and rejects `BY $name` / `BY #keyid` as well as any rule referencing `$author`.

### Causal versions (`AT` and `FROM`)

A version expression is `LATEST` (the current frontier), a single hash `#prefix`, or a frontier set `{#h1, #h2}` (which may also name session version aliases):

- **On writes (`INSERT`, `UPDATE`, `DELETE`, `BUNDLE`, `UPDATE REF`, `ALTER SCHEMA`, `ALTER CATALOG`)** — Trailing `AT <version>` places the new entry directly after `<version>` in the target DAG (defaulting to `LATEST`), allowing you to author concurrent branches or replay history accurately.
- **On reads (`SELECT`, `LOG`, `SET VIEW`)** — `AT <version>` selects the causal point to inspect, and `FROM <version>` selects the later horizon from which concurrent barriers (deletes, revocations, schema deploys) are observed. Both default to `LATEST`.

---

## Schemas, Types, and Allow Rules

### `CREATE SCHEMA` and `ALTER SCHEMA`

A schema is a standalone, semver-versioned specification for a table group:

```tsql
CREATE SCHEMA $dev:hhs/comments VERSION '1.0.0'
  PARAMS (:write_cap string, :max_len integer DEFAULT 1000)
AS (
  TABLE comments (
    item string READONLY REFERENCES target.subject,
    body string
  ) CONCURRENT DELETES
    ALLOW INSERT IF length(body) <= :max_len
                AND EXISTS (auth.caps WHERE label = :write_cap AND grantee = $author)
);
```

- **`VERSION`** defaults to `'0.0.1'` on `CREATE SCHEMA`. Every `ALTER SCHEMA` advances the semver above all versions at `AT` (defaulting to the next patch bump); when concurrent schema updates touch the same slot, the higher semver wins.
- **The key in the name** is the schema's author, who signs the create. A `BY` may repeat it (`$name`, `#keyIdPrefix`, or `$me`), before `AS` or after the body, and has to name the same key. A schema takes no `CREATORS`: any key may add an entry under a name of its own, and what an entry proves is its signer.
- **Schema `PARAMS`** let multiple groups in a catalog share one schema while configuring per-group literals (such as capability labels or size limits) via `WITH PARAMS`. Parameters added later via `ALTER SCHEMA` must specify a `DEFAULT`.
- **Table options**:
  - `CONCURRENT DELETES` (or `NO CONCURRENT DELETES`): controls whether a delete acts as a barrier across concurrent branches.
  - `IDENTITY PROVIDER [(keyIdCol, publicKeyCol)]`: marks the table that maps key IDs to public keys (defaults to `(keyId, publicKey)` when column names match).
  - `ALLOW <op> IF <predicate>`: row-level permission gates.

`ALTER SCHEMA` migrates an existing schema:

```tsql
ALTER SCHEMA $me:shop VERSION '1.1.0' AS (
  ADD TABLE tags (name string(32) PUB READONLY) ALLOW ALL IF TRUE,
  ADD COLUMN products.memo string NULL,
  DROP COLUMN products.legacyCode,
  DROP TABLE old_promos,
  SET CONCURRENT DELETES products TRUE,
  SET FKS products (categoryRef REFERENCES categories),
  SET ALLOW RULES products (
    ALLOW INSERT IF EXISTS (users.caps WHERE label = 'writer' AND grantee = $author),
    ALLOW UPDATE IF rowAuthor = $author
  )
) NOTE 'add tags and memo' BY $dev;
```

**Names.** The name of a schema or a catalog is a key and a path: `$mb:comms/chat`. The path is what the create stores, with `/` between its segments, and the key is the one that signs. Nothing is under a key that the key did not sign, so a name cannot be taken.

- **A name always says whose it is.** The key is written wherever a schema or a catalog is created or referred to: `CREATE SCHEMA $mb:comms/chat`, `USING SCHEMA $mb:comms/chat`, `UPDATE CATALOG $dev:editor TO '1.1.0' ON prod`. A name with no key is an error that says so.
- **The key is written by a name or by its id.** `$mb` is a key by the name the reader has for it: a label of the keystore, a session alias, or one of the publishers a host gives the session (see [`rpack`](../rpack)'s `publishers.json`). `#9c1fQe2a` is a key by the start of its id, which needs no name: it is matched among the keys that have the path. A statement may write a short id, and what is compiled, and decompiled, has the whole one.
- **`$me` is the session's identity.** `CREATE SCHEMA $me:shop` is signed by whoever runs it.
- **`BY` is optional where a statement writes under a name.** A create, a `FORK TO`, an `ALTER SCHEMA` of a name and an `ALTER CATALOG` are signed by the key of that name. A `BY` that is there has to name the same key, and `BY NOBODY` is refused.
- **A schema object can have several names:** its own, and one for each fork that lives in it. `LATEST` on a name is the latest of that name, and an `ALTER SCHEMA` with no `AT` is written on the name it alters. A reference by hash (`#schemaId`) means the whole object: its `LATEST` is every head, whoever signed it.

**Forks.** A fork is the same path under another key: `$sb:comms/chat` is `sb`'s fork of `$mb:comms/chat`, and it lives in the schema object that `mb` created. An `ALTER SCHEMA` signed by a key that the name it alters is not under is a fork, and has to say so with `FORK TO <name>`. The key in `FORK TO` signs the entry. A fork may also take another path (`FORK TO $sb:support/chat`), and the author may fork their own schema that way. Once the fork exists, its key alters it by its own name, with no `FORK TO`.

`BASE <version>` names a version at or below the entry, as `AT` does, by hash (`#prefix`, or `{#a, #b}` for several heads): from this entry on, the schema is the state at the base plus the entry's rules, and the other entries below it count for nothing. That is how a fork moves to a newer version of the schema it forked. With a base and no rules, the entry merges the fork back: the schema is the base's again. With no `AT`, an entry goes on what it continues: the name it alters, the fork it extends, and its base.

```tsql
-- sb's fork of mb's chat: signed by $sb, the key in FORK TO
ALTER SCHEMA $mb:comms/chat FORK TO $sb:comms/chat AS (
  ADD COLUMN messages.flagged boolean DEFAULT false
);

-- the fork written again, on a newer $mb:comms/chat (#9c1fQe is its 1.2.2)
ALTER SCHEMA $mb:comms/chat FORK TO $sb:comms/chat BASE #9c1fQe AS (
  ADD COLUMN messages.flagged boolean DEFAULT false
);

-- sb goes on with its own name
ALTER SCHEMA $sb:comms/chat AS (ADD COLUMN messages.starred boolean DEFAULT false);

-- merged back
ALTER SCHEMA $sb:comms/chat BASE #9c1fQe;
```

**`RESTORE`** is the opposite of `DROP`. `RESTORE TABLE t` and `RESTORE COLUMN t.c` bring the table or column back as it was, with the rows and values it held, where an `ADD` after a `DROP` makes a new, empty one. It undoes a drop in the schema's own past, and in an entry with a `BASE` it names what may come back: nothing the fork dropped or reset returns unless a `RESTORE` says so, and never in a merge. A column that is not `NULL` and has no `DEFAULT` takes `BACKFILL <value>`, which the rows written while it was gone read. A backfill is not a default: an `INSERT` still has to give the column.

```tsql
ALTER SCHEMA $mb:comms/chat FORK TO $sb:comms/chat BASE #9c1fQe AS (
  RESTORE COLUMN messages.kind BACKFILL 'text',
  RESTORE TABLE reactions
);
```

### Column types, literals, and constraints

| Type | Syntax & Parameters | Constraints | Value Literal Form |
|---|---|---|---|
| `string` | `string` or `string(maxLength)` | `maxLength` | `'Widget'` (`''` escapes `'`; `\n`, `\r`, `\t`, `\\`) |
| `integer` | `integer` (JS safe integer) | `MIN n`, `MAX n` | `42`, `-7` |
| `float` | `float` (finite IEEE-754) | — | `3.14`, `-1.5e-3` |
| `boolean` | `boolean` | — | `TRUE`, `FALSE` |
| `json` | `json` (non-null JSON literal) | — | `JSON '{"tags": ["a"]}'`, `[1, 2, TRUE]`, or scalar literal |
| `bigint` | `bigint` (arbitrary-precision int) | `MIN 'n'`, `MAX 'n'` | Quoted exact decimal string: `'9007199254740993'` |
| `decimal` | `decimal(p, s)` or `decimal(*, s)` | `precision`, `scale`, `MIN`, `MAX` | Quoted exact fixed-scale string: `'19.99'` |
| `bytes` | `bytes` or `bytes(maxLength)` | `maxLength` (decoded bytes) | Canonical base64 string: `'aGVsbG8='` |
| `identity` | `identity` (signing key hash) | — | `$alice` or `#keyIdPrefix` |

Column modifiers:

- **`NULL`** — Marks the column nullable (columns are non-nullable by default).
- **`DEFAULT <value>`** — Supplies the value when `INSERT` omits the column (must satisfy the column's type and constraints).
- **`PUB`** — Indexes the column's values so `EXISTS (... WHERE col = ...)` predicates can query it.
- **`READONLY`** — Fixes the column's value at `INSERT`; `UPDATE` cannot modify or clear it.
- **Reject, never round** — `bigint` and `decimal` values and `MIN`/`MAX` bounds are written as quoted strings to preserve exact precision. Values with excess fractional digits, non-canonical encodings, out-of-range numbers, `null` inside `json` (use column-level `NULL` instead), or constraints inapplicable to the column's type (`MIN` on `string`) are **hard-rejected, never rounded or coerced**.

```tsql
CREATE SCHEMA $me:ledger_schema AS (
  TABLE entries (
    id      string(64) READONLY,
    amount  decimal(18, 2) MIN '0.00' MAX '1000000.00',
    seq     bigint MIN '0',
    payload bytes(4096) NULL,
    meta    json DEFAULT JSON '{"v": 1}'
  )
);
```

### Foreign keys and identity providers

Mark a column with `REFERENCES <table>` (intra-group) or `REFERENCES <binding>.<table>` (cross-group, targeting a bound and observed foreign group):

```tsql
CREATE SCHEMA $me:shop AS (
  TABLE orders (code string PUB) ALLOW ALL IF TRUE,
  TABLE lines (
    orderRef string REFERENCES orders,
    buyerRef string REFERENCES users.identities,
    qty      integer
  ) ALLOW ALL IF TRUE
);

-- Insert FK values using a #prefix of the target row's rowId:
INSERT INTO shop_prod.lines (orderRef, buyerRef, qty) VALUES (#a1b2c3, #osPHT, 2);
```

Deploying a new or retargeted FK via `SET FKS` never fails on existing data: the deploy automatically deletes rows live at its parents whose values do not reference a live target row (see [Schema evolution and incarnations](../rdb/INTERNALS.md#schema-evolution-and-incarnations)).

To enable cryptographic authorship, mark a key-lookup table with **`IDENTITY PROVIDER`** and reference it from a catalog group with **`USING IDENTITIES`**:

```tsql
TABLE identities (
  keyId     string PUB READONLY,
  publicKey string PUB READONLY,
  name      string NULL PUB
) IDENTITY PROVIDER
```

### Table allow rules (`ALLOW ... IF`)

Allow rules are positive gates (`INSERT`, `UPDATE`, `DELETE`, or `ALL`): an operation is valid only when its predicate evaluates to true.

```tsql
ALLOW INSERT IF EXISTS (grants
  WHERE grantee = $author
    AND label IN ('writer', 'manager')
    AND grants.resource IN (docs.resource, '*'))
```

- **Defaults when omitted** — `INSERT` defaults to allowed (`TRUE`). On a group with `USING IDENTITIES`, `UPDATE` and `DELETE` default to `rowAuthor = $author` (only the row's creator may edit or delete it); on an anonymous group, they default to allowed. Write `ALLOW ALL IF TRUE` to open all operations, or `ALLOW DELETE IF FALSE` to forbid deletes. Do not combine `ALLOW ALL` with operation-specific rules on the same table.
- **Column scoping in rules and `EXISTS` filters**:
  - Outside `EXISTS`, bare column names resolve when they belong to the gated table; `$author` names the signer, and `rowAuthor` names the existing row's creator on `UPDATE` / `DELETE`.
  - Inside `EXISTS (targetTable WHERE filter)`, two tables are in scope — `targetTable` and the gated table:
    - A bare name must belong to *exactly one* of the two tables (if only the gated table has it, it acts as a correlated value; if both have it, C-SQL asks you to qualify `targetTable.col` vs. `gatedTable.col`, as with `grants.resource` and `docs.resource` above).
    - When `targetTable` is in a bound foreign group (`users.caps`), any column name colliding with the gated table must be qualified; other bare names resolve to the foreign table.
    - Self-referential `EXISTS` (querying the gated table itself) requires an alias — `EXISTS (caps AS c WHERE c.label = 'manager' AND c.grantee = $author)` — and every column inside its filter must be qualified.

---

## Catalogs, Composition, and Databases

### `CREATE CATALOG` and `ALTER CATALOG`

A catalog is a developer-signed DAG of semver releases describing which table groups and file stores make up a database:

```tsql
CREATE CATALOG $dev:store VERSION '1.0.0'
  PARAMS (:admin identity)
AS (
  TABLEGROUP users USING SCHEMA $dev:users_schema AT LATEST
    USING IDENTITIES identities
    WITH ROWS (
      identities (keyId = :admin, publicKey = publicKey(:admin), name = 'Admin'),
      caps (label = 'manager', grantee = :admin)
    ),
  TABLEGROUP shop_prod USING SCHEMA $dev:shop AT LATEST
    BIND users => users
    USING IDENTITIES users.identities
    ALLOW UPDATE REF users IF EXISTS (users.caps WHERE users.caps.grantee = $author)
    ALLOW DEPLOY IF EXISTS (users.caps WHERE label = 'deployer' AND grantee = $author)
) NOTE 'initial release' BY $dev;
```

The key in the catalog's name is its author, who signs the create. A `BY` may repeat it, before `AS` or after the body, and has to name the same key. A catalog takes no `CREATORS`: it has one author, and only that key releases it.

`ALTER CATALOG` publishes a new release relative to its parent release(s) at `AT` (hashes `{#r1, #r2}` or `LATEST`, never a version string; merge releases must `UPDATE SCHEMA` every group their parents disagree on):

```tsql
ALTER CATALOG $dev:store VERSION '1.1.0'
  PARAMS (:support identity)
AS (
  UPDATE SCHEMA $dev:shop TO LATEST ON shop_prod,
  ADD TABLEGROUP comments USING SCHEMA $dev:hhs/comments AT LATEST
    BIND target => shop_prod (subject => products),
         auth   => users
    USING IDENTITIES auth.identities
    WITH PARAMS (:write_cap = 'writer', :max_len = 500)
) NOTE 'add product comments' BY $dev;
```

### Reusable schemas, table maps, and `IMPORT SCHEMA`

- **Binding table maps (`BIND alias => group (schemaTable => actualTable)`)** — A reusable schema like `hhs/comments` can refer to `target.subject` without knowing an application's table names; the catalog maps `subject => products` when binding `target => shop_prod`. Multiple aliases may bind the same target group (sharing one observation).
- **Group `WITH PARAMS`** — Supplies literal values for a schema's `PARAMS`, either at `TABLEGROUP` creation or when advancing the schema in `ALTER CATALOG` (`UPDATE SCHEMA ... TO ... ON group WITH PARAMS (...)`).
- **Source-mode `IMPORT SCHEMA`** — Inside [`rpack`](../rpack)'s `target-catalog.sql` source files, standalone schema packs are imported with `IMPORT SCHEMA $mb:hhs/comments VERSION '1.1.0';` (or multiple comma-separated versions while upstream branches are unmerged), optionally followed by an `ALTER SCHEMA ... FORK TO <name>` that states how the catalog's fork of it differs. A schema repository's `target-schema.sql` takes the same two statements to release a fork.

### Group gates (`ALLOW DEPLOY IF` and `ALLOW UPDATE REF ... IF`)

Declared on `TABLEGROUP` / `ADD TABLEGROUP` in a catalog, group gates run in object context (`$author` is available; there is no subject row, and every unqualified table name refers to the group's own schema):

- **`ALLOW DEPLOY IF <predicate>`** — Controls who may deploy new schema versions to the group. When omitted on a database with `CREATORS`, only those database creators may deploy.
- **`ALLOW UPDATE REF <binding> IF <predicate>`** — Controls who may advance the group's observed version of `<binding>` via `UPDATE REF`. Predicates reading `<binding>` evaluate against the version *being imported*, and if `<binding>` also provides the group's `USING IDENTITIES`, the author's signature verifies against that imported version too — allowing a newly registered user to sign the observation that brings their own registration in. Observation gates across bindings must not form a dependency cycle.

### Catalog FILES

A `FILES` item in `CREATE CATALOG` (or `ADD FILES` in `ALTER CATALOG`) declares a replicated file store (backed by an `RBlobStore` and `RFileMap`; see [Files](../rdb/INTERNALS.md#files)) bound to one table group:

```tsql
FILES media
  USING IDENTITIES user.identities
  ALLOW WRITE IF EXISTS (user.caps WHERE user.caps.label = 'writer' AND user.caps.grantee = $author)
```

- Without an explicit `BIND`, the binding alias is taken from the qualifier of `USING IDENTITIES` (add `BIND u => #hash` only when a merge created ambiguous group names).
- Every table read by `ALLOW WRITE IF` must belong to that bound group and filter only on `PUB` columns. Even `ALLOW WRITE IF TRUE` requires the writer's key to exist in the `USING IDENTITIES` table because all file operations are signed.
- `FILES` definitions are immutable once released; to change rules later, publish a new `FILES` store under a new name. If a subsequent schema update on the bound group drops a table or column read by `ALLOW WRITE IF`, the `FILES` store gracefully becomes read-only.

### Databases: `CREATE DATABASE`, `UPDATE CATALOG`, and `USE DATABASE`

```tsql
CREATE DATABASE store_prod USING CATALOG $dev:store AT '1.0.0'
  CREATORS ($admin)
  WITH PARAMS (:admin = $admin)
  BY $admin;

UPDATE CATALOG $dev:store TO '1.1.0' ON store_prod
  WITH PARAMS (:support = $bob)
  BY $admin;

USE DATABASE store_prod;
```

- **`CREATE DATABASE`** names the catalog with its key, as every statement does (`$dev:store`: the admin's key creates the database, and the catalog is the developer's). An admin with no name for the developer's key writes the start of its id: `#9c1f:store`. It instantiates the member groups of the selected catalog release (`'1.0.0'`, `#hash`, or `LATEST`), fills genesis rows from `WITH PARAMS`, records optional `CREATORS`, and makes the new database the session's current database. Pass `SEED 'fixed-seed'` (also supported on `CREATE CATALOG`) when deterministic object IDs are needed for tests or clones.
- **`UPDATE CATALOG <catalog> TO <release> ON <db>`** names the database's own catalog, so its path is enough. It deploys a newer release (creating added groups and advancing schema pins, bound groups first) or merges a release concurrent with one already deployed.

### Advancing observations: `UPDATE REF`

```tsql
UPDATE REF users TO LATEST ON store_prod.shop_prod BY $admin;
```

Moves `shop_prod`'s observed version of its `users` binding forward (`LATEST`, `#hash`, or `{#h1, #h2}`). Signed when the binding's `ALLOW UPDATE REF` gate references `$author`.

---

## Data Manipulation (`INSERT`, `UPDATE`, `DELETE`, `BUNDLE`)

```tsql
INSERT INTO shop_prod.products (sku, name, memo) VALUES ('A-1', 'Widget', NULL) BY $alice;

UPDATE shop_prod.products SET name = 'Widget Pro' WHERE rowId = #8f2a BY $alice;

DELETE FROM shop_prod.products WHERE rowId = #8f2a BY $alice;

BUNDLE ON shop_prod (
  INSERT INTO products (sku, name) VALUES ('B-1', 'Gadget');
  UPDATE products SET memo = 'paired with B-1' WHERE rowId = #8f2a;
) BY $alice;
```

- **Deterministic row IDs (`uuid`)** — `uuid` is a reserved pseudo-column on `INSERT` (`INSERT INTO products (uuid, sku, name) VALUES ('fixed-uuid', 'A-1', 'Widget')`). When omitted, the host generates a fresh UUID.
- **Targeting rows (`rowId = #prefix`)** — `UPDATE` and `DELETE` target a single row by a hash prefix of its `rowId`.
- **`NULL` vs. `DEFAULT`** — Omitting a column in `INSERT` applies its schema `DEFAULT` (or `NULL` if nullable with no default). Writing an explicit `NULL` in `INSERT` or `UPDATE ... SET col = NULL` sets a nullable column to `NULL`, overriding any `DEFAULT` (see [Nulls and defaults](../rdb/INTERNALS.md#nulls-and-defaults)). `NULL` is rejected in `uuid`, `rowId`, `:param`, `WITH ROWS`, and `DEFAULT`.
- **Atomic multi-row writes (`BUNDLE`)** — Groups multiple `INSERT`, `UPDATE`, and `DELETE` statements on one table group into a single signed DAG entry. Place `BY` and `AT` on the outer `BUNDLE`, never on the inner statements.

---

## Queries, Views, and Causal History

```tsql
SELECT sku, name FROM shop_prod.products
  WHERE memo IS NULL AND name LIKE 'Wid%'
  ORDER BY sku ASC
  LIMIT 20 OFFSET 0;

-- Scope a single query or log inspection to a specific causal view
SELECT sku, name FROM shop_prod.products AT #a233 FROM #2fsc;

-- Or pin the session's default view for subsequent SELECT and LOG statements
SET VIEW AT {#h1, #h2} FROM LATEST;

LOG shop_prod LIMIT 20;
EXPLAIN LOG shop_prod LIMIT 20;  -- adds structured cancellation reasons for Cancelled ops
```

- **`SELECT`** is read-only and supports `*` or a column list, `WHERE`, multi-column `ORDER BY [ASC | DESC]`, `LIMIT`, `OFFSET`, and `AT` / `FROM`.
- **`LOG`** inspects the causal history of a schema, catalog, table group, table, or database. On groups and tables, void-checkable entries show `OK` or `Cancelled`, and **`EXPLAIN LOG`** adds a `reason` column explaining why cancelled operations were voided.

---

## Working with Files (`PUT`, `GET`, `LIST`)

Inspect and manipulate catalog `FILES` stores directly from C-SQL scripts or the REPL:

```tsql
-- Upload from a local file, UTF-8 string, or base64 literal
PUT FILE 'assets/logo.png' INTO media AT 'brand/logo.png' BY $alice;
PUT STRING 'Hello, world!\n' INTO media AT 'notes/hello.txt' IN KEY BY $alice;
PUT B64 'aGVsbG8=' INTO app.media AT 'bin/hello';

-- Read inline (UTF-8 text or base64 up to 1 MiB) or write to a local file
GET 'notes/hello.txt' FROM media IN KEY $alice;
GET 'brand/logo.png' FROM media AS B64;
GET 'brand/logo.png' FROM media TO 'downloads/logo.png';

-- List files (optionally filtered by whole-segment path prefix or section)
LIST FROM media;
LIST 'notes' FROM media IN KEY $alice;
```

- **Sections (`IN COMMON` vs. `IN KEY`)** — Each `FILES` store has a shared `COMMON` section (the default) and per-identity `KEY` sections (`IN KEY` writes to the signer's section; `GET` / `LIST` accept `IN KEY [$name | #prefix]`, defaulting to the current author).
- **Resumable, content-addressed uploads** — Every `PUT` is signed (never `BY NOBODY`) and checked against `ALLOW WRITE IF` before uploading bytes. Duplicate files are skipped, interrupted uploads by the same author resume automatically, and writing to an existing path in a section replaces the previous entry. When multiple concurrent hashes exist at one path, `GET ... HASH 'prefix'` selects between them.
- `PUT FILE` and `GET ... TO` use the host's local filesystem adapter (resolved relative to the working directory in the `rdb` CLI); `PUT STRING`, `PUT B64`, inline `GET`, and `LIST` work in any host, including browsers.

---

## Expressions and Grammar Reference

Conditions (`WHERE`, `ALLOW ... IF`, `ALLOW DEPLOY IF`, `ALLOW UPDATE REF ... IF`, `ALLOW WRITE IF`) and scalar operands share a single precedence hierarchy (loosest to tightest):

```ebnf
condition  = or ;
or         = and { "OR" and } ;
and        = not { "AND" not } ;
not        = "NOT" not | compare ;
compare    = sum [ cmp_op sum | "LIKE" sum [ "ESCAPE" string ] | "IS" [ "NOT" ] "NULL" ] ;
cmp_op     = "=" | "!=" | "<" | "<=" | ">" | ">=" ;
sum        = product { ( "+" | "-" ) product } ;
product    = unary { "*" unary } ;
unary      = "-" literal_number | primary ;
primary    = "(" condition ")"
           | "EXISTS" "(" table [ "AS" alias ] "WHERE" filter ")"
           | "length" "(" sum ")"
           | column | literal | variable | hash | "publicKey" "(" value ")" | json ;

filter     = conj { "OR" conj } ;
conj       = term { "AND" term } ;
term       = "(" filter ")"
           | column "=" value | value "=" column
           | column "IN" "(" value { "," value } ")" ;
value      = literal | variable | column ;   (* literal, $author/:param, or gated-table column *)
```

Key evaluation rules:

- **Two-valued logic & `NULL`** — Conditions must be boolean predicates (a bare column like `WHERE name` or comparing booleans like `a = (b > 1)` is an error). Any comparison (`=`, `!=`, `<`, ...) against a column with no value evaluates to `FALSE` — and because C-SQL uses **two-valued** boolean logic (not SQL's three-valued `UNKNOWN`), `NOT (a = 1)` is **`TRUE`** when `a` is `NULL`.
- **`IS [NOT] NULL`** — Available in `SELECT ... WHERE` only (rejected in `ALLOW` rules and `EXISTS` filters; `col = NULL` is always rejected with a hint to use `IS NULL`). `rowAuthor IS NULL` matches anonymous rows.
- **Arithmetic & `length`** — `+`, `-`, and `*` are exact and left-associative on `integer`, `bigint`, and `decimal` (operands must share a type family). Unary `-` applies only to numeric literals (`-5`; write `0 - x` to negate an expression). `length(x)` returns the string length in UTF-16 code units.
- **`LIKE` pattern matching** — Available in both `SELECT ... WHERE` and `ALLOW` rules. Case-sensitive, whole-string match: `%` matches zero or more characters, `_` matches one Unicode code point, and `\` escapes the next character (`'100\%'`; write `'100!%' ESCAPE '!'` for a custom escape character on literal patterns, or `ESCAPE ''` for none). Patterns ending in a trailing escape are rejected.
- **`EXISTS` filters** — `EXISTS (table WHERE filter)` checks whether at least one live row in `table` matches `filter`. Because `EXISTS` resolves through exact-value `PUB` column indexes, its `WHERE` filter is restricted to `=` and `IN (...)` combined with `AND`, `OR`, and parentheses (`!=`, `<`, `LIKE`, `NOT`, `IS NULL`, and nested `EXISTS` are rejected inside `filter`). A single `AND` conjunction may constrain each target column at most once.

---

## Companion Docs

- [IMPLEMENTATION.md](./IMPLEMENTATION.md) — `@hhs3/rdb_lang` pipeline, `LangBindContext`, IR lowering, reverse rendering, and dump modes
- [rdb](../rdb) — Causal/Relational concepts, architecture, and engine [INTERNALS.md](../rdb/INTERNALS.md)
- [rpack](../rpack) — Declarative schema and catalog release packaging
- [rdb_tools](../rdb_tools) — Interactive `rdb` REPL (`\help commands` prints the built-in C-SQL quick reference)

**HIPs:** [3](../../hips/0003-schema-composability.md), [4](../../hips/0004-import-patches.md), [14](../../hips/0014-observer-frame-ref.md), [21](../../hips/0021-exists-where-or.md), [34](../../hips/0034-schema-authority-and-forks.md), [36](../../hips/0036-merging-back-forks.md), [37](../../hips/0037-catalogs-signed-by-their-author.md), [38](../../hips/0038-names-rooted-at-keys.md)
