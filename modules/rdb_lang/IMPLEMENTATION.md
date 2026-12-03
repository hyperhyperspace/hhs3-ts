# `@hhs3/rdb_lang` — Implementation & Library Reference

This document describes the architecture, host boundary, payload lowering rules, reverse renderer, and diagnostic types of the `@hhs3/rdb_lang` package. For the C-SQL language introduction, syntax guide, and statement reference, see [README.md](./README.md).

## Scope

`@hhs3/rdb_lang` parses C-SQL text, binds names and session values through caller-provided resolvers, compiles statements into [Rdb](../rdb) payloads, executes local DDL/DML/query/history/file statements against resolved Rdb objects, and reverse-renders Rdb payloads and DAG histories back into C-SQL.

It deliberately owns **no** persistence, SQLite/IndexedDB files, workspace root-name storage, keystore files, networking/sync, REPL loops, terminal formatting, or CLI flags — those live in [`rdb_runtime`](../rdb_runtime), [`rdb_repl`](../rdb_repl), [`rdb_tools`](../rdb_tools), and [`rpack`](../rpack).

## Execution Pipeline & AST Spans

```typescript
parseScript(sql, options?)
  -> bind(statement, bindContext)
  -> execute(boundStatement)
```

- **Execution plans for host-managed state** — Creation statements (`CREATE SCHEMA`, `CREATE CATALOG`, `CREATE DATABASE`) compile to create plans rather than mutating a store directly; the host decides when to call `RContext.createObject(plan.payload)`. A `create-database` plan also carries `afterCreate(object)`, which the host invokes on the newly created `RDb` to instantiate its member table groups and deploy any whose release version exceeds their genesis pin. `USE DATABASE` and `SET VIEW` likewise return `use-database` and `set-view` results that the host applies to its session state.
- **Source mode (`catalogVersionOptional`)** — `parseScript(sql, { catalogVersionOptional: true })` enables the source mode used by [`rpack`](../rpack) on a catalog repository's `target-catalog.sql`:
  - `CREATE CATALOG` may omit `VERSION`, in which case the binder pulls the version from `LangBindContext.defaultCatalogVersion()` (reporting a bind error if neither supplies one).
  - `IMPORT SCHEMA name VERSION '<semver>' [, ...]` is accepted (outside source mode, `IMPORT SCHEMA` is rejected at parse time).
  - The interactive REPL never enables `catalogVersionOptional`.
- **AST spans for in-place source editing** — Every AST node carries `span` (`start` and `end` UTF-16 offsets, plus start `line` and `column`). To let release tools edit source files surgically without reformatting untouched text:
  - `CreateSchemaStatement` and `CreateCatalogStatement` carry `body`, spanning from `AS` through the closing `)`.
  - `TableDecl` carries `body`, spanning its parenthesized column list.
  - `CreateCatalogStatement` carries `versionSpan` (when `VERSION` is present), spanning from `VERSION` through the semver string literal.
  - `ImportSchemaStatement` carries `versionsSpan`, spanning from `VERSION` through the last version literal.

## Host Binding Boundary (`LangBindContext`)

All host-owned state enters the binder through `LangBindContext`:

- **Workspace object resolution** — Resolvers for schemas, catalogs, databases, table groups (`group` / `db.group`), tables (`[[db.]group.]table`), file stores (`files` / `db.files`), and `LOG` targets (`resolveSchema`, `resolveCatalog`, `resolveDatabase`, `resolveGroup`, `resolveTable`, ...).
- **Session defaults** — Current database for bare group names (`resolveDefaultDatabase`) and current group for bare table names (`resolveDefaultGroup`).
- **Deploy labels in `LOG`** — Labels annotating group schema deploys in `LOG` output from the owning database (`resolveDeployLabels`; `deployLabelsFor(db, groupId)` computes them).
- **Version & hash-prefix resolution** — `#prefix` expansion inside `AT {…}`, `rowId = #prefix`, and `REFERENCES` columns; bare identifiers inside `AT {…}` resolve through session version aliases.
- **Scoped aliases & variables** — Session-scoped aliases (`key`, `schema`, `catalog`, `group`, `db`, `version` — managed in the REPL via `\alias`), `$name` identity variables (resolved via alias first, then keystore label), `$me` and `$author` session variables.
- **Key & signature resolution** — Keystore public-key lookup for `CREATORS (#prefix)` and key-id literals (`resolvePublicKey`), default session author (`currentAuthor`), and explicit `BY` author unlocking/signing (`resolveAuthor`).
- **Local files** — `localFiles` hooks used by `PUT FILE` and `GET ... TO` (hosts without filesystem access omit this and still support `PUT STRING`, `PUT B64`, inline `GET`, and `LIST`).
- **Deterministic vs. fresh IDs** — Seed and UUID generators (`createUuid`, etc.) used whenever a statement omits an explicit `SEED '...'` or `uuid` pseudo-column.

## IR & Payload Lowering

- **Row correlation in `ALLOW` predicates** — Surface syntax correlates to the gated row by qualifying with the gated table's name (`docs.resource`); the compiler lowers those references to `$row.<column>` in the Rdb predicate payload. Quoted strings in `ALLOW` rules may not start with `$` because payload strings starting with `$` encode terms (`$author`, `$row.<col>`). Queries have no `$` payload terms, so `SELECT ... WHERE tag = '$x'` is a plain string comparison.
- **Operand functions** — Arithmetic operators (`+`, `-`, `*`) and `length(x)` lower to the `add`, `sub`, `mul`, and `len` operand functions in Rdb payloads. Unary minus never enters the AST as an operator: the parser folds `-` into numeric literals and rejects unary minus on general expressions (write `0 - x`).
- **`LIKE` escape normalization** — `LIKE pattern ESCAPE 'c'` (on literal patterns) is rewritten at compile time to Rdb's canonical `\`-escaped pattern form (`'100!%' ESCAPE '!'` compiles to `'100\%'`), and `ESCAPE ''` escapes any literal `\` in the pattern so nothing acts as an escape at evaluation time.
- **`EXISTS` filter trees (`where`)** — Inside `EXISTS (table WHERE filter)`, a conjunction of equalities lowers to one leaf object `{ column: value, ... }`. `OR` and `IN` lower to `$or` groups (`a = 1 OR a = 2` and `a IN (1, 2)` produce the exact same payload, which reverse-renders as `IN`), and a conjunction containing a group lowers to `$and`. Unparenthesized chains (`A AND B AND C`) flatten into one group, while explicit parentheses (`(A AND B) AND C`) preserve their nesting.
- **Index lookup cost of `DEFAULT` under `OR`** — Each equality in an `EXISTS` filter executes as an index lookup on `PUB` columns. A row that never wrote a column holds the schema `DEFAULT` without appearing in that column's value index. Alongside another equality in an `AND`, comparing against the default value costs nothing because the sibling equality narrows the candidate set; under an `OR`, nothing narrows it, so `role = 'member' OR ...` (where `'member'` is the column's default) scans live rows of the table until one matches.

## Reverse Rendering & Dumps

Reverse-rendering helpers turn Rdb payloads and DAG histories back into C-SQL text:

- **Statement & payload renderers** — `renderCreateSchema`, `renderSchemaUpdate`, `renderCreateCatalog`, `renderAlterCatalog` (each `changes` entry renders literally as `UPDATE SCHEMA s TO {#v} ON group [WITH PARAMS ...]`, `ADD TABLEGROUP`, or `ADD FILES`, with an explicit hash-set `AT`), `renderCreateDatabase`, `renderUpdateCatalog`, `renderUseDatabase`, `renderRowOp`, `renderRefOp`, `renderBundle`, and `renderOp`.
- **Piecewise renderers** — `renderMigrationRule`, `renderTableDef`, `renderTableOptions`, `renderColumnDef`, `renderPredicate`, `renderLiteral`, and `renderIdent` (which double-quotes identifier parts iff they collide with keywords). JSON arrays and objects render as `JSON '...'`.
- **Source-form renderers (`reverse/source.ts`)** — The inverse of source mode, producing `target-catalog.sql` files for [`rpack`](../rpack): omits `VERSION`, `AT`, and `BY`, renders schemas and bindings by name, and formats keys via a label callback (`$dev`, or `publicKey('...')` when unlabeled). `renderSourceSchema`, `renderSourceTable`, `renderSourceGroup` (also supporting `keyword: 'ADD TABLEGROUP'` and a rendered `pin` for release plans), `renderSourceParam(s)`, `renderSourceCreators`, and `renderSourceCatalog` operate on plain `Source*` descriptions rather than DAG payloads. Parsing and binding the rendered source reproduces the identical schema creates and group definitions (`[CLANG10]`).
- **Non-statement DAG entries** — Entries that have no standalone C-SQL statement render as `--` SQL comments:
  - Group genesis: `-- TABLEGROUP doc USING SCHEMA ... (created by its database)`
  - Group schema deploy: `-- deploy hhs:doc TO {#v} (editor 1.1.0)` (annotated when `deployLabels` are provided)
  - Implied catalog schema declaration: `-- declare schemas {#s1, #s2}`

### Whole-object dumps (`dumpSchema`, `dumpCatalog`, `dumpGroup`, `dumpDatabase`)

- **`dumpCatalog(catalog, { loadSchema })`** emits referenced schemas first, then `CREATE CATALOG`, then every release as `ALTER CATALOG` in topological order. Implied `declare` entries are omitted (a release parented on a `declare` renders at the `declare`'s insertion point, and replaying regenerates the `declare`). Replaying re-signs every entry with the developer's deterministic keys, reproducing the exact entry hashes.
- **`dumpDatabase(db, { mode, loadSchema, loadGroup })`** emits the catalog dump, `CREATE DATABASE`, `USE DATABASE`, and — in `full` mode — member group histories split into rounds at their deploys: each round contains the operations causally after a release's deploys and follows the corresponding `UPDATE CATALOG`. Group deploys and planner-generated ref-advances are regenerated on replay and omitted from the script (a deploy to a schema version not pinned by any deployed release cannot be replayed and renders as a warning comment).

Dump profiles (`mode`):

- **`full` (default, clone)** — Includes `SEED`, the `uuid` insert pseudo-column, and `#hash` references so replaying reproduces stable object and row IDs. Row writes and group-scoped ops render with member names (`INSERT INTO shop_prod.products`, `ON shop_prod`) inside the dump's `USE DATABASE` (a standalone `dumpGroup` renders `ON #groupId` / `BUNDLE ON #groupId`).
- **`schema` (bootstrap)** — Omits `SEED`, `uuid`, and row/ref history; uses names for catalogs, schemas, and bindings; deploys are represented solely by `CREATE DATABASE` and `UPDATE CATALOG`. Schema migrations retain their causal `AT`.

**Alias mode (`aliasMode: true` in `RenderOptions`, used by `\dump` in `rdb_tools`)** — Emits `\alias` preamble lines (with full target hashes) immediately before the first statement that references each alias, then renders readable names in `BY $name`, `CREATORS ($name, ...)`, `AT {schema_ver1}`, release selectors, `WITH ROWS` (`$name` / `publicKey($name)`), and object references. Version aliases are allocated lazily per owning DAG (`{objectName}_ver{N}`). Keys are always aliased for portable replay even when a local keystore label exists; `rowId` prefixes stay unchanged. With `aliasMode: false` (default), dumps emit raw `#hash` references.

Generated scripts never rely on workspace-wide name uniqueness: they always select their database via `USE DATABASE` or use explicit hashes, and unknown payloads render as stable SQL comments rather than being dropped.

## Diagnostics

Syntax, binding, compilation, and execution mistakes return `{ ok: false, diagnostics }` rather than throwing wherever possible. Each `Diagnostic` carries a machine-readable `code`, human-readable `message`, `severity`, and `span` (`start`, `end`, `line`, `column`). Underlying Rdb or DAG validation/storage errors are caught and surfaced as execution diagnostics.

### Tests

From `modules/rdb_lang` (after building from the monorepo root):

```bash
npm test
```

**HIPs:** [3](../../hips/0003-schema-composability.md), [4](../../hips/0004-import-patches.md), [14](../../hips/0014-observer-frame-ref.md), [21](../../hips/0021-exists-where-or.md)
