# Implementing HIP-39: item-level diffs in rpack

- **Status:** implemented 2026-12-13, committed in `41a68b5`. This file is `plans/item-level-diffs.md`, the name HIP plans take (`plans/checkpoint-consistency.md` was HIP-29's). Step 0 copies it into the clone, and from then on the clone's copy is the one kept up to date.
- **Written:** 2026-12-13, against `b979d2b`, hhs3-ts `main`, two commits ahead of `origin/main`. Line numbers are from that commit.
- **Reviewed:** 2026-12-13, by an independent review in two rounds, both folded in the same day (see *Review*). The first found gaps in how items are built and rules filed when hand rules bring a table back, in the reset hint, in the preview's checks and in the exports. The second found implementation traps in the format check, the pseudo-code and the fork writer.
- **Design:** HIP-39, *Item-level diffs in rpack*, the draft revised on 2026-12-13 after its two critiques and the response. It is untracked in hhs3-ts. Step 0 copies it into the clone.
- **Modules:** rdb (`rschema/validate.ts`, `validate_ops.ts`, `rschema.ts`, `interfaces.ts`, tests, `INTERNALS.md`); rpack (`schema_diff.ts`, `catalog_diff.ts`, `draft.ts`, `schema_pack.ts`, `source.ts`, `format_draft.ts`, `write_source.ts`, `fork.ts`, `commands.ts`, `index.ts`, three new files, tests, `README.md`, `IMPLEMENTATION.md`); `hips/0039-item-level-diffs.md` and `hips/README.md`.
- **Where:** a local clone, `/Users/santi/Hyper/hhs3-ts-rpack-diffs`. Nothing is committed (decided 2026-12-13). The work stays in the clone's working tree for you to review and commit. hhs3-ts is not touched.
- **Not here:** the editor's move onto the new API, HIP-39's *Changes* 8, in memoblocks. It gets its own plan (decided 2026-12-13).

## Context

rpack compares a released schema or catalog (the **base**) with an edited one (the **desired** model) and writes the update between them, or says why there is none. A visual editor, `@memoblocks/editor`, now calls that code after every edit, and four things get in its way:

- one refused column hides every other change (`rpack/src/schema_diff.ts:159`), and a refused param hides every table (`draft.ts:285`, `schema_pack.ts:696`);
- a refusal is a sentence, with nothing that says which table or column it is about;
- messages name `target-catalog.sql`, `upgrade-manual.sql` and `rpack.json`, which the editor doesn't have;
- the steps around the diff are written three times, in `draft.ts`, in `schema_pack.ts` and in the editor, and the editor's copy has drifted.

HIP-39 makes the diff answer for every item, gives every refusal and warning a code and a subject, takes file names out of the messages, and puts the steps around the diff in two functions. It lets a caller allow a reset by item, and rpack writes the reset's rules. rdb gains two checks.

This plan implements HIP-39's *Changes* 1 to 7 in six steps. Each step leaves the suites of rdb, rpack and rdb_tools green.

| Step | What | HIP-39 *Changes* |
|---|---|---|
| 0 | the clone, its own install, a baseline | |
| 1 | rdb: the preview refuses what the write refuses; a column an identity provider names can't be dropped | 1 |
| 2 | subjects, codes and refusal types; the locator takes a subject | 2 |
| 3 | the catalog diff in the model's words; warnings as values | 4 |
| 4 | the schema diff answers per item; `diffSchema` and `previewSchemaUpdate`; both drafts on them | 3 and 5 |
| 5 | resets allowed by item; the full reset hint; the fork writer | 6 |
| 6 | docs, and HIP-39's header | 7 |

The HIP's changes 3 and 5 land together as step 4. The drafts read the table diff's refusals and hints directly. Changing the diff without moving the drafts in the same step would break the CLI test of the reset hint (`[RDB_TOOLS58]`, `rdb_tools/test/rpack_tests.ts:384`).

When it is done, the command line reads as before, with three differences: it shows every refusal of a schema at once, a reset's hint lists every rule the reset needs, and the count line and the major-bump warning count items rather than rules.

## Words used here

- **Migration rule:** one step of a schema update, such as `add-column` or `set-fks`. A `set-…` rule replaces the table's whole setting.
- **Hand rule:** a rule the developer writes in `upgrade-manual.sql`. Hand rules run first.
- **Table diff:** `diffTables` (`schema_diff.ts:119`). It writes the rules from one table set to another in five phases: add columns, add tables, set settings, drop tables, drop columns.
- **Rule check:** rdb's `applyMigrationRules` (`rdb/src/rschema/validate_ops.ts:322`). For each rule in order it runs the rule's own check, then checks that the rule applies to the tables as the rules before it left them. It does no I/O. It stops at the first rule it refuses, and gives its position and the reason.
- **Preview:** `RSchema.previewUpdate` (`rdb/src/rschema/rschema.ts:247`): the update as the schema object would take it, without writing it.
- **Item:** a table, a column, a schema param, or one of a table's four settings (foreign keys, restrictions, concurrent deletes, identity provider). The diff gives each one a status, its rules, whether it is breaking, and at most one refusal. HIP-39 calls these entries. The code says items, because "entry" already means an entry of a schema's DAG there.
- **Subject:** a value that names an item, or a part of a catalog, such as `{ kind: 'column', schema: 'todo', table: 'tasks', column: 'done' }`. A **code** names the rule that refused, such as `column-redefined`.
- **Reset:** dropping a column or a table and adding it again in one update. It comes back empty.
- **Allowed reset** (`mayReset`): a list of subjects. rpack writes a reset only for a listed item that would otherwise be refused.

## Decisions

The HIP leaves these to the implementation. Each one has a recommendation. Change any of them on review.

1. **The reset hint holds what `upgrade-manual.sql` needs: the clearing rules and the drop, not the add.** The diff then adds the column back from `target-catalog.sql`, as it does today. For `orders.customer`, which has a foreign key:

   ```
   to reset the column, add to upgrade-manual.sql:
     ALTER SCHEMA $dev:shop AS (
       SET FKS orders (),
       DROP COLUMN orders.customer
     );
   ```

   - A column that nothing names keeps today's single line, which `[RDB_TOOLS58]` checks.
   - Why not the add too: an `ADD COLUMN` in `upgrade-manual.sql` would fix the column's new definition there. A later edit of the column in `target-catalog.sql` would then be refused as a redefinition.
   - The case this leaves: a table whose every column is redefined. Following each column's hint drops them all before any comes back, and rdb refuses the drop of the table's last column. The developer then moves one column's `ADD COLUMN` before the last drop, or resets the table. Resets that rpack writes don't have this problem, because it writes each add right after its drop.
2. **Which reset a hint gives.**
   - A column that can't be reset alone gets its table's hint. That is a column that is its table's only column, or that the table's identity provider names. The hint then resets the table: the clearing rules of the tables that name it, then `DROP TABLE`. rdb would refuse a drop of the column.
   - A column whose new definition is required and has no default still gets its own reset. The hint adds that the new definition needs a DEFAULT, or NULL, for the rows already there. This is the ordinary case: `title string` becoming `title integer` is one. It never turns into a table reset, which would empty the table.
3. **The refusals that carry a reason from rdb keep today's form**, `ALTER SCHEMA <name>: <rdb's reason>`. These are `hand-rule-refused`, `update-refused`, and the two new ones, `reset-refused` and `rule-refused`.
4. **rdb's new refusal** reads `column 'identities.publicKey' is named by the table's identity provider`.
5. **A refusal is placed where it is today.** A removed schema param is placed at its schema, and a removed catalog param, group or FILES at the catalog. `parents-clash` stays unplaced. A schema repository's `update-refused` gains its schema's place, which a catalog's already has.
6. **The count line counts items.** `reset N tables` and `reset N columns` are new phrases, after the added ones. An item whose status is `unchanged` is not counted. Schema params are not counted, as today. A restored table or column counts once, as restored. A step with no items (an entry on an imported schema) is still counted by its rules.
7. **Item order** is: the schema's params (the base's by name, then the new ones by name), then the tables by name. For each table: its own item, then its four settings (foreign keys, restrictions, concurrent deletes, identity provider), then its columns by name. The diff's refusals and the breaking warning follow this order, which reproduces today's order of refusals.
8. **A schema repository's reset hint names the schema as `$<key>:<path>`.** Its `upgrade-manual.sql` only reads that form. Today the hint writes the bare path (*Found while reading*).
9. **Names.** The types are `SchemaSide`, `SchemaItem`, `ItemDef`, `ItemStatus`, `SchemaDiff`, `SchemaUpdate`, `SchemaUpdateStep` and `ResetRule`. There are three new files: `subject.ts` for the subjects and the types of refusals and warnings, `schema_reset.ts` for resets, and `draft_hints.ts` for the hints, places and texts the drafts add.
10. **`unitKey` goes.** The locator keys its units by `subjectKey`. `hintReadOnlyFiles` (`catalog_diff.ts:249-263`) moves to `draft_hints.ts`, so that neither diff file names a file.
11. **The two new reset refusals:**
    - `reset-only-column` reads `<schema> <table>.<column>: its definition changes, and it is the table's only column`;
    - `reset-id-provider-column` reads `<schema> <table>.<column>: its definition changes, and the table's identity provider names it`.

    Both carry the hint `reset the table`, which holds for any caller.

## Step 0: the clone

```sh
cd /Users/santi/Hyper
git clone /Users/santi/Hyper/hhs3-ts hhs3-ts-rpack-diffs   # local: main at b979d2b, with the two commits not on origin
cd hhs3-ts-rpack-diffs
git switch -c rpack-diffs                                    # so that your commits go on a branch
cp ../hhs3-ts/hips/0039-item-level-diffs.md hips/
git -C ../hhs3-ts diff -- hips/README.md | git apply         # HIP-39's row in the index, and nothing else
cp ../hhs3-ts/plans/item-level-diffs.md plans/
npm install          # its own node_modules: without it, @hhs3/* resolves to hhs3-ts through ../node_modules
npm prefix           # must print /Users/santi/Hyper/hhs3-ts-rpack-diffs
ls -l node_modules/@hhs3/rpack                               # must point to ../../modules/rpack
npm run build
npm test             # the baseline, about 10 minutes
```

- The two critiques and the response stay in hhs3-ts. Reviews are not committed.
- Don't run npm in `/Users/santi/Hyper` while working here. Its postinstall rewrites hhs3-ts's `package-lock.json`.
- Record each suite's count. rdb, rpack and rdb_tools are the suites this plan changes. The HIP counted 57 rpack tests. The runner's own count is the baseline.
- Before this work is merged into hhs3-ts, remove hhs3-ts's untracked copies of HIP-39 and this plan, and its uncommitted HIP-39 row in `hips/README.md`. Otherwise git refuses to overwrite them.

## Step 1: rdb (HIP *Changes* 1)

**Today.**
- `previewUpdate` (`rschema.ts:247-255`) runs `updateProblem` (`validate_ops.ts:121`). That checks the version against the schema's, the base, new params that are already declared, and whether the rules apply. It skips the format check that the write runs first (`validate.ts:837-864`), both its strict `json.checkFormat` and the checks after it.
- So the preview accepts updates that the write refuses: a required column with no default, a param whose default is not of its type, a fork name that is not well formed, an update with nothing in it, a field the format doesn't list, a value over a size cap.
- It throws on a version that is not a semver (`compareSemver`, `validate_ops.ts:128`). It also throws on a base that is not in the schema's history: `resolveWithUpdate` (`rschema.ts:251`) runs after `updateProblem` has refused.
- `updateContent` (`rschema.ts:236-245`) drops `options.name` and `options.note`, so the preview never sees them.
- The `drop-column` case of `applyRule` (`validate_ops.ts:450-483`) never reads `def.idProvider`. Dropping `identities.publicKey` and adding it back as a nullable integer passes the rule check, the preview and the write.

**Change.**
1. `validate.ts`: a new `schemaUpdateFormatProblem(update)` runs the write's whole format check on an update's unsigned fields, in the write's order and with its messages:
   - `json.checkFormat` with `schemaUpdateFormat` (`payload.ts:544-555`), less its `action`, `author`, `authorKey` and `signature`. The check is strict (`json/src/format.ts:216-222`). It refuses a field the format doesn't list, such as a resolved column's `backfill`, an array or a string over its cap (`MAX_MIGRATION_RULES`, `MAX_NOTE_LENGTH` and the rest), and a number outside the Int32 range. Its message is the write's, `schema-update payload format is invalid`;
   - then the checks of `:840-862`: the semver, `validateSchemaParams(params, true)`, the fork name, a non-empty base, a non-empty update, and each rule's `validateMigrationRule`.

   It reads six fields, `version`, `migration`, `params`, `base`, `name` and `note`, and checks an object it builds from them alone, so either caller may pass what it has. A field that is absent stays out of that object: a key that is present with the value `undefined` fails the check (`format.ts:204`). `validateRSchemaPayloadFormat` keeps its `json.checkFormat` of the signed payload, then passes that payload to the new function.
2. `rschema.ts`, `previewUpdate`, in the write's order:
   - the format check, on the update with its name and its note. Each goes in only when there is one, as `updateSchema` adds them (`:182-184`), and the name only when it differs from `getName()`. If the check refuses, the result is `{ view: <the schema at at>, refused, returning: [] }`;
   - then `updateProblem`, unchanged. With a valid semver it never throws. It checks the version before the base, as the write does (`validate_ops.ts:127-143`);
   - when the update has a base that `baseProblem` (`resolve.ts:390`) refuses, the result is the schema at `at`, `updateProblem`'s refusal and an empty `returning`, with nothing resolved;
   - otherwise the result is as today.
3. `validate_ops.ts`, the `drop-column` case: right after the check for the last column, it refuses a column that `def.idProvider` names as `keyIdColumn` or `publicKeyColumn` (decision 4).
4. `interfaces.ts`, the comment on `UpdatePreview` (`:38-48`): the refusal is in the write's words. When the update is malformed or its base is not in the history, `view` is the schema as it is and `returning` is empty.

**Tests.**
- `[RSCHEMA17]`, in `rschema_tests.ts` after `[RSCHEMA16]`: the preview refuses what the write refuses, without throwing. The cases are:
  - `ADD COLUMN orders.m string`, required with no default;
  - a new param `limit integer` with the default `'abc'`;
  - the fork name `bad:fork`;
  - the version `1.0`;
  - a base that is not in the history;
  - an update with no rules, no params and no base;
  - an `add-column` whose definition carries `backfill`, and one whose `maxLength` is above the Int32 range;
  - a note longer than `MAX_NOTE_LENGTH`;
  - a version that is not above the schema's, together with a base that is not in the history. The refusal is the version's, as the write gives it.

  For each, the view's versions are the schema's current ones and `returning` is empty. The same update, signed and passed to `validatePayload`, fails with the same text in `why.reason`. A valid update next to them is not refused.
- `[RSCHEMA18]`: a column that a table's identity provider names can't be dropped. `applyMigrationRules` refuses a drop of `keyId` and a drop of `publicKey`, also when the drop is followed by an add of `publicKey` as a nullable integer. The preview refuses the same drop. A drop of the table's `name` column still passes.

**Docs.** `rdb/INTERNALS.md:112`: the preview refuses what the write refuses, in its words and in its order, and shows the schema as it is when the update is malformed or its base is wrong. In *Schema evolution* (`:75`), one sentence: a column that an identity provider names can't be dropped, so the way to change it is to reset the table. HIP-39 goes on the HIPs line (`:208`).

## Step 2: subjects, codes and the locator (HIP *Changes* 2)

**Change.**
- New `rpack/src/subject.ts`:
  - the `Subject` type, with the HIP's ten kinds (*Subjects and codes*), and `TableSetting`;
  - `subjectKey(subject)`: `JSON.stringify` of the kind and the names, in a fixed order per kind. Equal subjects give equal keys and no others do, whatever the names hold, including spaces and empty strings;
  - `Refusal` (moved from `schema_diff.ts:31`, unchanged, with its importers `catalog_diff.ts:24`, `draft.ts:18`, `schema_pack.ts:43` and `fork.ts:38`), `Warning = { message }`, `DiffRefusal = Refusal & { code, subject }`, `DiffWarning = Warning & { code, subject }`, and the `RefusalCode` and `WarningCode` unions with the HIP's 27 refusal codes and 2 warning codes.
- `source.ts`: `Locator` becomes `(subject: Subject) => Where | undefined` (`:78`).
  - One helper in `source.ts` builds a locator from a file and its units, keyed by `subjectKey`. It looks a table setting up at its table, and a group param at its group.
  - `locatorOf` (`:661-685`) and `readSchemaSource` (`schema_pack.ts:168-189`) both build theirs with it, so a schema repository places a setting's refusal at its table too.
  - `unitKey` (`:80-89`) goes, and so does its export (`index.ts:49`).
- Callers move from `unitKey.x(...)` to subjects: `draft.ts:157, 172, 241, 268, 284, 300-301`, `schema_pack.ts:659, 694-695, 715-716`, `catalog_diff.ts:61, 80, 101, 127, 136, 150, 165`.

Nothing a user sees changes in this step.

**Tests.** `[RPACK58]`, in `diff_tests.ts`:
- `subjectKey` is equal for equal subjects;
- it differs for two columns whose names differ only in where a space falls, and for an empty table name next to an empty column name;
- both locators, a catalog's and a schema repository's, place a table setting at its table.

`[RPACK08]` (`source_tests.ts:36`) calls `read.locate({ kind: 'table', schema: '$dev:hhs/doc', table: 'pages' })`.

## Step 3: the catalog diff (HIP *Changes* 4)

**Change.**
- `catalog_diff.ts`:
  - every refusal is a `DiffRefusal`, with the code and subject of HIP-39's table (*Subjects and codes*, from `catalog-name-changed` to `group-params-without-move`);
  - the messages change as in *Messages and hints*: `the catalog is named 'x', but the releases are of 'y'`, `… only its author releases a catalog`, `the parents can't be written as one catalog: …`, `param :x is removed, and params can't be removed`, `group x is removed, and groups can't be removed`, `FILES x is removed, and FILES can't be removed`;
  - the hints that hold for any caller stay;
  - `CatalogDiff.warnings` becomes `DiffWarning[]`: `files-becomes-read-only` with its FILES as subject, `reference-without-table-map` with its group;
  - `hintReadOnlyFiles` and `FILES_MISFIT` move to `draft_hints.ts`, and the `SOURCE_FILE` import goes;
  - the header comment (`:1-13`) speaks of the base and the desired model, not of `target-catalog.sql`.
- New `draft_hints.ts`, `withFileHint(refusal)`, adds the hints that name a file:
  - `catalog-author-changed`: `rpack.json's key is another one`;
  - `group-removed`: `put its TABLEGROUP back in target-catalog.sql`;
  - `files-removed`: `put its FILES back in target-catalog.sql`.

  Every other refusal keeps the diff's own hint. `draft.ts:364` pushes the catalog diff's refusals through it.
- A draft's warnings become `Warning[]`, as HIP-39 says (*Subjects and codes*). The types are `ReleaseDraft.warnings` (`draft.ts:56`), `SchemaReleaseDraft.warnings` (`schema_pack.ts:407`) and `ImportPlan.warnings` (`fork.ts:81`). The writers are `draft.ts:110, 374, 377-383`, `schema_pack.ts:573, 602, 749, 754` and `fork.ts:307, 314`. The readers print `.message`: `format_draft.ts:146-148, 244, 326`, `schema_pack.ts:852-854, 892`, `commands.ts:744-746, 1497`.

**Tests.** `[RPACK59]`, in `diff_tests.ts`, on the catalog of `[RPACK07]`:
- each refusal and each warning of `diffCatalog` has a code and a subject;
- no message contains `.sql` or `rpack.json`;
- `formatStatus` and `formatDraft` print `put its TABLEGROUP back in target-catalog.sql` for a removed group and `put its FILES back in target-catalog.sql` for a removed FILES;
- the read-only warning has its FILES as its subject.

Existing tests that change are listed in *Existing tests that change*.

## Step 4: the schema diff and the two drafts (HIP *Changes* 3 and 5)

### The table diff and the params diff, inside rpack

- `diffTables` (`schema_diff.ts:119-218`) stays exported from the file and leaves `index.ts`. Its refusals become `DiffRefusal`s:
  - `table-id-provider-changed`, on the table's identity-provider setting;
  - `column-redefined` and `column-needs-default`, on the column.

  The messages stay as they are. The two hints that name `upgrade-manual.sql` (`:136`, `:146`) move to `draft_hints.ts`, while `give it a DEFAULT, or make it NULL` stays. The early return at `:159` goes, and a refused new column gets no `add-column` rule. The five phases are otherwise untouched.
- `diffSchemaParams` (`:230-271`) leaves `index.ts`. Its refusals get the codes `schema-param-removed`, `schema-param-redefined` and `schema-param-needs-default`. Each is placed at its param, or else at its schema.
- `isBreaking` (`:226`) leaves `index.ts`, and the items use it. The `UPGRADE_MANUAL_FILE` import (`:28`) goes, and the header comment (`:1-21`) speaks of the base, the hand rules and the desired model, not of files.

### `diffSchema` (new, exported)

```ts
diffSchema(name: string, base: SchemaSide, desired: SchemaSide,
           options?: { handRules?: SourceRule[]; mayReset?: Subject[]; restorable?: Restorable; locate?: Locator }): SchemaDiff
// SchemaSide = { tables: Map<string, TableDef>; params?: Map<string, SchemaParamDecl> }
// SchemaDiff = { schema: string; desired: Map<string, TableDef>; items: SchemaItem[]; refusals: DiffRefusal[]; update?: SchemaUpdate }
// SchemaUpdate = { rules: SourceRule[]; params: SchemaParamDecl[] }
```

```
params   = diffSchemaParams(name, base.params, desired.params, locate)    # never stops what follows
typeOf   = a param's type in the base, else in the desired model          # a new param refused for its default doesn't also fail its rules
tables   = copy of base.tables
check handRules on tables (rule check, typeOf, restorable)
    refused at i: return the params' items, with refusals = the params' refusals
                  + hand-rule-refused at handRules[i].where                           # no table items
resets   = decideResets(name, base.tables, tables, desired.tables, mayReset)          # step 5; none in this step
check the resets' rules on tables
    refused at i: return the params' items, with refusals = the params' refusals
                  + reset-refused on the item of rule i                               # step 5
diff     = diffTables(name, tables, desired.tables, locate)               # no early return
items    = params' items + one item per table, setting and column         # statuses below
file every hand rule, reset rule and diff rule under one item             # filing below
put each refusal on its item, when the item exists                        # a reset's refusal takes the place of column-redefined
refusals = the items' refusals in item order (decision 7), then the refusals that have no item
if refusals is empty:
    check diff.rules on tables
        refused at i: rule-refused, on the item of diff.rules[i] and in refusals
update   = when refusals is still empty: { hand rules + reset rules + diff rules, params.added }
```

- Every refusal the diff makes is placed through `locate`, when it is given, the reset refusals and `reset-refused` included.
- A hand rule keeps its `where`, so `build/update.sql` keeps its `-- upgrade-manual.sql:<line>` comments.
- The result keeps the desired tables, which the preview checks against.

### Items

```ts
type ItemStatus = 'unchanged' | 'added' | 'changed' | 'dropped' | 'reset';
type SchemaItem = {
    subject: Subject;      // schema-param, table, table-setting or column
    status: ItemStatus;
    base?: ItemDef;        // its definition in the base: SchemaParamDecl, TableDef, ColumnDef,
    desired?: ItemDef;     //   or a setting's value (FKs, Restriction[], boolean, IdProvider | null)
    rules: SourceRule[];   // what the update does for it; for showing only, when anything is refused
    breaking: boolean;
    refusal?: DiffRefusal;
};
```

- **The status comes from the base and the desired model**, and from what the update drops: a hand `drop-table` or `drop-column` of something the base has, or (step 5) a reset that runs. It never comes from the tables as the hand rules leave them.
  - A table: `added` when only the desired model has it, `dropped` when only the base has it, `reset` when both have it and the update drops it, and otherwise `unchanged`.
  - A column of a table that both models have and that is not reset: `added`, `dropped`, `reset` (both have it and the update drops it), `changed` (two definitions), or `unchanged`.
  - A setting of such a table: `changed` or `unchanged`, by `sameFks`, `sameRestrictions`, `sameConcurrentDeletes` and `sameIdProvider` (`model.ts:111-130`).
  - A param: `added`, `dropped`, `changed` or `unchanged`.
  - A column that a hand rule drops, and whose add the diff then refuses, is `reset`, with the refusal. The status says what the edit does, and the refusal says why it can't happen. A refused new column is `added` in the same way.
- **Columns and settings get items only in a table that both models have and that is not reset.** A table or column that only a hand rule makes, and that the desired model lacks, gets an `unchanged` item that carries both of its rules.
- **A refusal whose item doesn't exist stays in `refusals`, on no item.** Only hand rules make one. A hand rule restores a table, or drops it and adds it again. The desired model then changes the table in a way the table diff refuses. That table has no column items, because only the desired model has it, or because the update resets it. The update is withheld, as for any refusal. The editor passes no hand rules, so it never meets this case.
- **Breaking:** one of the item's rules is a `drop-table`, a `drop-column` or a `set-…` on a table the base has (today's test, `draft.ts:351`), or the item is a setting whose status is `changed`.
- **The diff writes no rule for an item it refuses**: a refused new column gets no `add-column`. Hand rules filed under the item stay. An item whose rule rdb refuses keeps its rules.

### Filing

Every rule of the update goes under exactly one item. "A table with inner items" means a table that both models have and that the update doesn't drop.

1. A rule that adds, drops or restores a table goes under the table's item. So does every rule on a table without inner items: one that is added, dropped or reset, or that only a hand rule makes.
2. In a table with inner items, `add-column`, `drop-column` and `restore-column` go under the column's item.
3. Any other `set-…` rule goes under its setting's item.
4. (Step 5) A reset's own rules go under the reset item: its clearing rules, its drop and its add. This holds also when one of them is on a table that is itself reset, and it wins over rule 1.
5. (Step 5) The table diff's `set-…` that puts a cleared setting back also goes under the reset item. That applies only when its table has inner items, and the base and the desired model have that setting the same. On a reset table, the setting is part of the table's new definition, and rule 1 files it there.
6. (Step 5) When two resets need the same clearing rule, it is written once, under the first reset in the order the resets are written. The rule that puts the setting back goes with it.

### `previewSchemaUpdate` (new, exported)

```ts
previewSchemaUpdate(diff: SchemaDiff, target: { object: RSchema; at: Version; version: string }): Promise<SchemaUpdateStep>
// SchemaUpdateStep = { kind: 'refused'; refusals: DiffRefusal[] } | { kind: 'unchanged' }
//                  | { kind: 'ready'; update: SchemaUpdate; version: string; view: RSchemaView }
```

- If the diff has refusals, the result is `refused`, with them.
- If the update has no rules and no params, it is `unchanged`.
- Otherwise it calls `object.previewUpdate(rules, { version, at, params })`. If that refuses, the result is `refused`, with one `update-refused` on `{ kind: 'schema', schema: diff.schema }` (decision 3).
- If the preview's tables differ from `diff.desired` (`tableDifferences`), it throws: that is a bug in rpack, as `draft.ts:336` says today. Otherwise the result is `ready`.

### The drafts

- **`draft.ts`, a catalog's own schemas** (`:284-352`; the checks at `:257-282` stay):
  - call `diffSchema(name, baseSchema, wanted, { handRules, restorable: restorable.get(name), locate: source.locate })`;
  - refused: push each refusal through `withFileHint`, then go on to the next schema;
  - no rules and no params: today's path (`:308-315`). The draft checks this itself, because its version check depends on it;
  - the version checks stay as they are (`:317-326`);
  - call `previewSchemaUpdate(diff, { object: baseSchema.object, at: versionOf(...baseSchema.at), version: stepVersion })`. A refusal is pushed with the schema's place;
  - the author check stays (`:339-342`);
  - the step is pushed with `items: diff.items`. `SchemaStep`'s update variant (`:27-39`) gains `items?: SchemaItem[]`, which an imported schema's step lacks;
  - the breaking warning names each breaking item once, through `describeItem` in `draft_hints.ts`. A table or a column reads `resets …` when its status is `reset`, and `drops …` otherwise. An `unchanged` or `added` item is breaking only through a drop: a column that only a hand rule adds is one such item. A setting reads `changes the foreign keys of t`, `changes the restrictions of t` or `changes the concurrent deletes of t`. `describeBreaking` (`:413-422`) goes.
- **`schema_pack.ts`, `draftSchemaRelease`** (`:694-750`):
  - the same `diffSchema` call, with its refusals and hints;
  - then `previewSchemaUpdate`. `unchanged` is today's "nothing to release" (`:724-728`). `refused` is pushed with the schema's place (decision 5). `ready` sets `plan.rules` and `plan.params`;
  - the warning comes from the items, and the second `describeBreaking` (`:765-774`) goes.
- **Hints in this step.** `withFileHint` writes today's one-line hints for `column-redefined` and `table-id-provider-changed`, with the name that `upgrade-manual.sql` writes (decision 8). Step 5 completes them.

### Formatting and exports

- `format_draft.ts`:
  - a new `refusalLines(refusal)` prints the message with its place, then every line of the hint, indented. `formatDraft` (`:133-138`), `formatStatus` (`:315-320`) and `formatSchemaDraft` (`schema_pack.ts:840-846`) use it;
  - `statusSummary` (`:183`) counts a step's items when it has them (decision 6). It skips schema params, as today. An item with a restore rule counts as restored and as nothing else. A step with no items is counted by its rules, as today.
- `index.ts:56`:
  - in: `diffSchema`, `previewSchemaUpdate`, `localReferences`, `subjectKey`, and the types `SchemaDiff`, `SchemaSide`, `SchemaItem`, `ItemDef`, `ItemStatus`, `SchemaUpdate`, `SchemaUpdateStep`, `Subject`, `TableSetting`, `Refusal`, `DiffRefusal`, `Warning`, `DiffWarning`, `RefusalCode` and `WarningCode`. `SchemaSide` and `ItemDef` are exported for callers to type their own values. The build would emit them without that, as it emits `commands.ts`'s `type Unlock` (`dist/commands.d.ts:21`);
  - out: `diffTables`, `diffSchemaParams`, `isBreaking` and `SchemaLocator`.

  `@hhs3/rpack` 0.1.0 is published, so this changes what its next release exports. In the dev workspace, only memoblocks' `state_draft.ts` imports the names that go.

**Tests.**
- `[RPACK60]`, in `diff_tests.ts`, every item answers:
  - HIP-39's example (part 1). `tasks.owner` is added and refused with `column-needs-default`, with no rules. `tags.color` is added with its `add-column`, not breaking. `comments` is added, not breaking. `drafts` is dropped and breaking. Every other item is unchanged, and the result has no update;
  - a refused param beside a new column: both are reported;
  - two new tables that reference each other: both are added, their `set-fks` are under their own items, and nothing is breaking;
  - a new required column with a foreign key: the column is refused, its `set-fks` is under the foreign-keys item, and there is no update;
  - a hand `DROP COLUMN` of an unchanged column: the item is `reset`, with the hand rule (with its `where`) and the diff's add;
  - a column that only a hand rule adds: `unchanged`, with both rules, and breaking. Its warning text is `drops column …`;
  - every refusal has a code and a subject, and no message contains `.sql` or `rpack.json`.
- `[RPACK61]`, the rule check and hand rules, on a schema made in a scratch runtime:
  - a model built in memory in which a table's new restriction reads a column of another table that is not `PUB`. The table diff refuses nothing, rdb's check refuses its `set-restrictions`, the restrictions item gets `rule-refused`, and there is no update;
  - a refused hand rule gives `hand-rule-refused` at its place, the params' items, and no table items;
  - a `RESTORE COLUMN` among the hand rules, with the schema's `restorable`, brings its column back, and the update is offered;
  - a hand `RESTORE TABLE` of a table an earlier release dropped, whose column the desired model redefines. The refusal is in `refusals`, on no item, and there is no update;
  - a hand `RESTORE TABLE` of a table that is live: its rule is under the table's item, and the preview refuses it, as rdb does.
- `[RPACK62]`, `previewSchemaUpdate` on a schema made in a scratch runtime (as `fixtures.ts`'s `schemaView` does):
  - a refused diff gives `refused`;
  - no rules gives `unchanged`;
  - an accepted diff gives `ready`, and the view's tables equal the desired ones;
  - a version that is not above the schema's, and the version `1.0`, give `update-refused` on the schema, without throwing.
- `[RPACK63]`, in `release_tests.ts`, the drafts:
  - a catalog whose schema has a refused param and a refused column shows both in `rpack status`;
  - two new tables that reference each other count as `added 2 tables`;
  - a hand-written reset counts as `reset 1 column`;
  - a new schema param is not counted;
  - a hand-written reset of a column with a foreign key (`SET FKS` and `DROP COLUMN` in `upgrade-manual.sql`), in a minor release, gives one warning that says `resets column …` once;
  - a schema repository shows the same refusals, places a setting's refusal at its table, and its reset hint writes `$<key>:<path>`.

## Step 5: resets (HIP *Changes* 6)

### Deciding, before any rule is written (`schema_reset.ts`)

The decision reads the tables as the hand rules leave them (`working`) and the desired tables.
- `mayReset` only matches an item that exists. That is a table that both models have and that no hand rule drops, or a column of such a table. Every other subject on the list is ignored.
- It is matched by table, and by table and column. The schema a subject names is not read, and two subjects that differ only in their schema count once.
- The resets' subjects, and the refusals they give, are built with the diff's own name, so that they match the items.

1. **A listed column is reset when `working` and the desired model both have it, with two definitions.** Three cases are refused where they stand, and no rule is written:
   - the desired column is required and has no default: `column-needs-default`;
   - it is its table's only column in `working`: `reset-only-column` (decision 11);
   - the table's identity provider names it: `reset-id-provider-column` (decision 11).
2. **A listed table is reset when both have it and something in it is still refused.** That is: its identity provider changes, a column is redefined and not reset (whether its reset was refused or never allowed), or a new column is required and has no default.
3. **A table's reset takes the place of what is inside it.** The resets and refusals of its columns are dropped.

The decision about one column is exported inside rpack, for the hint (decision 2).

### Writing, `resetRules` (exported)

`resetRules(schema, tables, desired, resets)` returns `ResetRule[]`. Each entry is `{ rule, item, role: 'clear' | 'drop' | 'add' }`, and its `item` is a subject under `schema`. `resetRules` and `ResetRule` are exported from `index.ts`. The resets are ordered columns first, by table and then column, then tables by name.

- **Clearing rules, at most one per table and setting, sorted by table:**
  - a reset column: its table's `set-fks` without the column's key; and `set-restrictions` on each table, without the restrictions that read the column;
  - a reset table: `set-fks` and `set-restrictions` on every other table that names it, without what names it. Other reset tables are included.
  - "Reads the column" is exactly what rdb's check of the drop looks for (`validate_ops.ts:457-479`): the column's own foreign key; a restriction of its table that uses it as a field of the row (`collectRowFieldRefs`); and a restriction of any table with an unqualified `EXISTS` over its table that compares it (`collectExistsAtoms`, `splitTableRef`, `whereEqualities`).
  - "Names the table" is what `referenceTo` (`validate_ops.ts:371-386`) looks for: a local foreign key to it, or an unqualified `EXISTS` over it. An `EXISTS` over a bound name, such as `users.people`, is left alone.
- For each column: its `drop-column`, then right away its `add-column` as the desired table has it.
- For each table: its `drop-table`. The table diff adds it again.

### In `diffSchema` and in the hint

- Step 4's two step-5 lines are filled in: the resets' rules are applied after the hand rules, and checked. Filing rules 4 to 6 apply. A reset's refusal takes the place of the table diff's `column-redefined` on its column.
- `withFileHint` writes the full reset from `resetRules(name, working, desired, [subject])`, leaving out the `add` rules (decision 1). The drafts pass it the tables as the hand rules leave them, from the same rule check `diffSchema` runs, through a helper of `schema_diff.ts` that the package doesn't export. Decision 2 says which reset a hint gives, and what it adds for a required column with no default.
- **Rendering.** One rule keeps today's single line. Several put the statement over several lines, one rule to a line. Each rule renders with `renderMigrationRule`, and a rule over several lines, such as `SET ALLOW RULES`, has its continuation lines indented with it. An empty `SET ALLOW RULES` prints as `SET ALLOW RULES t ()`. Rendered as it is today, it spans a blank line, which parses (`rdb_lang/src/syntax/parser.ts:1260`) but reads badly.

### The fork writer

`synthesizeFork` (`write_source.ts:484-532`) gets its rules from a new `forkRules(upstream, target)`:
- it collects every column that the target redefines, in a table both have;
- a column that can't be reset alone throws a `WriteSourceError` that names it. That is its table's only column, a column the identity provider names, or a required column with no default, as after a parent release that reset its whole table. Today such a source is written, then refused when it is read;
- it calls `resetRules` once, for all the columns, so that two resets in one table share their clearing rules;
- then comes the table diff from the result to the target, which puts back what was cleared, and the rest;
- last, it runs the rule check over all of its rules on the upstream tables. When the check refuses one, it throws a `WriteSourceError` with rdb's reason.
  - Why: a schema repository writes a new version on two fork releases from their merge (`commands.ts:1236-1272`). The merge resolves each part separately, so it can reach a state that no rules reach. For example, one release resets `caps.label` without `PUB`, and the other adds an `EXISTS` that compares `caps.label`.
  - Today the source is written anyway, reading it back fails, and the user sees "the target-schema.sql written for the merge of … doesn't give it (a bug in rpack)" (`:1272`). With the check, they see "The merge of … can't be written as one target-schema.sql" (`:1255`).

The bare `DROP COLUMN` and `ADD COLUMN` (`:504-511`) and the removal of the reset columns from both sides (`:515-525`) go. The drop keeps its comment `-- column t.c was reset in a parent release`. The identity-provider check (`:485-496`) stays.

**Tests.** A new `rpack/test/reset_tests.ts`, added to `run_tests.ts`:
- `[RPACK64]`, resets one at a time, each on a schema made in a scratch runtime. For each case that is accepted, the result's rules are checked and `previewSchemaUpdate` is `ready`, with the desired tables. The cases are:
  - each row of HIP-39's table in part 4: a column with a foreign key; a column that its table's restriction reads; a column that another table's `EXISTS` reads; a table that another table's foreign key and `EXISTS` name;
  - a table's only column, refused as `reset-only-column`;
  - a column the identity provider names, refused as `reset-id-provider-column`;
  - a reset to a required column with no default, refused as `column-needs-default`;
  - an allowed reset that isn't needed, and one whose column is set back to what it was: no rule;
  - a developer's own `DROP` of an unchanged column, which still runs;
  - a `mayReset` subject that names the schema by another name, which still resets. Two subjects for one column, under the old name and the new one, give one reset.
- `[RPACK65]`, resets together:
  - every column of a two-column table, in one update;
  - a column and its table both allowed, where the column's reset is enough: only the column's rules;
  - the same, with something else in the table refused: only the table's rules;
  - two columns of one table with a foreign key each: one clearing rule, and one rule that puts both back, under the first column;
  - a reset whose desired table drops the column's foreign key: the foreign-keys item is `changed` and breaking, with no rule under it;
  - a reset that leaves a restriction reading a column that is no longer `PUB`: `rule-refused` on the column, and no update;
  - two reset tables that reference each other. Each one's clearing rule is under the reset that needs it. Each one's rebuilt foreign keys are under its own item.
- `[RPACK66]`, a reset deployed. These are built as the response's probes K3 and K5 were: a scratch `RdbRuntime`, C-SQL to create the schema, the catalog, the database and the rows, then the update from `diffSchema` rendered as an `ALTER SCHEMA`, an `ALTER CATALOG … UPDATE SCHEMA … TO LATEST`, and an `UPDATE CATALOG … ON <db>`. The probes may still be in `/private/tmp/claude-501/s/341164743297/scratchpad/rpack-note/probe_critiques.mjs`. The cases are:
  - a table's reset, where rows of another table of the same group reference it: those rows stay;
  - the same with a table of another group that binds this one: its rows stay, a new row that names an old id is refused, and one that names a row added after the reset is accepted;
  - a column's reset: every row stays, and the column is empty;
  - every column of a table reset: the rows stay, with no values.
- `[RPACK67]`, in `write_source_tests.ts`, the fork written for columns that a parent release reset:
  - a column with a foreign key that a restriction also reads: its rules (`forkRules`) pass the rule check on the upstream tables and reach the target;
  - two columns of one table with a foreign key each: one clearing rule;
  - a column that can't be reset alone: a `WriteSourceError` that names it;
  - a target that no rules reach, where a table's restriction compares a column that is not `PUB`: a `WriteSourceError` with rdb's reason.
- `[RPACK68]`, in `release_tests.ts`, the command line:
  - for a column with a foreign key, the reset's hint has both lines;
  - pasted into `upgrade-manual.sql`, the hint builds;
  - in a minor release, the warning names the reset once;
  - a table's only column gets its table's hint;
  - a redefined column whose new definition is required with no default gets its own reset, and the note that it needs a DEFAULT or NULL.

  `[RDB_TOOLS58]`'s one-line hint still holds.

## Step 6: docs and the HIP (HIP *Changes* 7)

- `rpack/README.md`:
  - *The developer writes the catalog as it should be* (`:39-74`). In the reset paragraph (`:66`), the hint gives every line of a reset, with what has to be cleared first, and a column that the identity provider names is reset with its table. In the warning paragraph (`:72`), the warning names each breaking item once;
  - a new section, *Comparing two models from another program*, that stands on its own. It covers:
    - the items and their statuses, codes and subjects, and `subjectKey`;
    - why an update is offered only when nothing is refused, and the rule check;
    - `previewSchemaUpdate`'s three results;
    - `mayReset`: allowing is not ordering, the smallest reset runs, and what a reset clears and loses, including the rows that a catalog's `WITH ROWS` gave a reset table;
    - `resetRules`, and the catalog diff's codes;
    - a short TypeScript example;
  - HIP-39 goes on the HIPs line (`:419`).
- `rpack/IMPLEMENTATION.md`:
  - *How a draft is built* (`:88-127`): the two functions in the draft's flow, the items and how rules are filed, the rule check, resets and their rules, and the hints the drafts add;
  - *Warnings, which still release* (`:113-120`): per item;
  - *Where the code lives* (`:439`): the three new files.
- `hips/0039-item-level-diffs.md`:
  - its *Changes* 5 says "`fork.ts` keeps calling the table diff". It is `write_source.ts`'s fork writer that does, and step 5 moves it onto a reset's rules. Correct that line;
  - two gaps the review found are in the HIP too. *Entries* gains step 4's rule for a refusal whose item doesn't exist. *Which rule goes under which entry* splits its rule 4 the way step 4's filing rules 4 and 5 do;
  - once you have committed, set *Status* to `implemented`, *Implemented in* to the commit, *Code references* to that tree, and the index row to `implemented`.
- On your go-ahead, after the commit: fold what the two critiques and the response still hold into the HIP, and delete them, after the check `hips/0001-hips.md:114` asks for. They were never in git, so this can't be undone.

## New tests

| Test | File | Step | What |
|---|---|---|---|
| `[RSCHEMA17]` | `rdb/test/rschema_tests.ts` | 1 | the preview refuses what the write refuses, in its words and its order, without throwing |
| `[RSCHEMA18]` | `rdb/test/rschema_tests.ts` | 1 | a column an identity provider names can't be dropped |
| `[RPACK58]` | `rpack/test/diff_tests.ts` | 2 | `subjectKey`; both locators place a setting at its table |
| `[RPACK59]` | `rpack/test/diff_tests.ts` | 3 | the catalog diff's codes, subjects, file-free messages and printed hints |
| `[RPACK60]` | `rpack/test/diff_tests.ts` | 4 | every item answers |
| `[RPACK61]` | `rpack/test/diff_tests.ts` | 4 | the rule check, hand rules, restores, and a refusal with no item |
| `[RPACK62]` | `rpack/test/diff_tests.ts` | 4 | `previewSchemaUpdate`'s three results |
| `[RPACK63]` | `rpack/test/release_tests.ts` | 4 | both drafts: refusals at once, counts, the warning, the schema repository's place and hint |
| `[RPACK64]` to `[RPACK66]` | `rpack/test/reset_tests.ts` | 5 | resets one at a time, together, and deployed |
| `[RPACK67]` | `rpack/test/write_source_tests.ts` | 5 | the fork writer's resets |
| `[RPACK68]` | `rpack/test/release_tests.ts` | 5 | the full reset hint, pasted and built |

Each new test is first seen to fail on the code without its change. Switch the change off, run the one test by name, put the change back and `cmp` the file.

## Existing tests that change

| Test | Where | Step | Change |
|---|---|---|---|
| `[RPACK08]` | `source_tests.ts:36` | 2 | `locate` takes a subject |
| `[RPACK07]` | `diff_tests.ts:183`, `:185` | 3 | `group notes is removed`; `param :moderator is removed` |
| `[RPACK14]` | `diff_tests.ts:284` | 3 | `FILES attachments is removed` |
| `[RPACK16]` | `diff_tests.ts:301`, `:313` | 3 | the warning read as `.message`; `FILES media is removed, and FILES can't be removed` |
| tests that read a draft's warnings | `diff_tests.ts`, `release_tests.ts`, `composability_tests.ts`, `fork_package_tests.ts` | 3 | `w` becomes `w.message` |
| `[RPACK06]` | `diff_tests.ts:37-47`, `:103-110` | 4 | `reach` goes through `diffSchema`, with every rule sequence unchanged. The two hint checks become code and subject checks: `column-redefined` on `t.n`, `column-needs-default` on `t.m`, `table-id-provider-changed` on the `ids` identity-provider setting |
| `[RPACK10]` | `release_tests.ts:59-95`, `:146-148` | 4 | 2.0.0's count line becomes `reset 1 column, dropped 1 table, set 1 group`. The test's own copy of the count (`statusCounts`) gives way to that line |

Any other change of outcome is a stop.

## Verification

- **After each step:**
  - build what changed, since dependents load `dist`: `npm run build --workspace=modules/rdb` in step 1, and `--workspace=modules/rpack` in the later ones;
  - type-check `src` with `npx tsc -p tsconfig.json --noEmit`. Type-check the tests with a temporary config inside the module, deleted afterwards: `{ "extends": "./tsconfig.json", "compilerOptions": { "rootDir": ".", "noEmit": true }, "include": ["src/**/*", "test/**/*"] }`. A type error in a test otherwise dies at load with no message;
  - run the suites: rdb (in step 1), rpack and rdb_tools. A single test runs with `node --import ../../register.mjs ./test/run_tests.ts '[RPACK60]'` from the module, and rpack also needs `TS_NODE_PROJECT=./tsconfig.test.json`.
- **After step 4**, every rule sequence that `[RPACK06]` expects is unchanged, now read through `diffSchema`: a diff with no refusal is today's diff.
- **After step 5**, by hand, in the scratchpad, with the clone's `node modules/rdb_tools/dist/bin/rpack.js` and a throwaway keystore (`RDB_HOME=$(mktemp -d)`):
  - release a catalog whose table has a column with a foreign key;
  - change the column's type in the next version: `rpack status` shows the refusal and the two-line hint;
  - paste the hint into `upgrade-manual.sql`: `rpack build` writes an `update.sql` with the clear, the drop, the add and the foreign key put back.
- **At the end:**
  - `npm run build` and `npm test` in the clone, with every suite at its baseline count plus the new tests;
  - `grep -n "\.sql\|rpack\.json\|SOURCE_FILE\|UPGRADE_MANUAL_FILE" modules/rpack/src/schema_diff.ts modules/rpack/src/catalog_diff.ts modules/rpack/src/schema_reset.ts` prints nothing;
  - `git -C /Users/santi/Hyper/hhs3-ts status --short` shows what it showed before step 0.

## Stop and report

**The guardrail: if any conceptual problem with the plan turns up, stop and report back** (your rule, 2026-12-13).
- A conceptual problem is anything that shows the plan, or HIP-39 as the plan reads it, to be wrong, incomplete or self-contradictory, as opposed to a plain bug in new code.
- Don't decide it alone, don't patch around it, and don't go on to the next step until you have answered.

These are cases that count, and the list is not complete. Stop, report, and wait if any of them turns up:
- a rule sequence that an existing test expects changes. A diff with no refusal has to be today's diff;
- an existing test changes outcome, other than those in *Existing tests that change*;
- a rule that can't be filed under exactly one item, or an item that would need two refusals;
- rdb's rule check refuses a reset's rule in a case where HIP-39 says the reset works, or accepts one it says rdb refuses;
- a deploy deletes rows that HIP-39 says stay, or keeps values it says go;
- the preview's new check refuses an update that the write accepts, or gives a different first refusal;
- a case the HIP and the decisions above don't settle;
- something that blocks a step without touching the design, such as the clone's `npm install` failing.

These are fixed in place and listed in the report: bugs in new code, the expected texts above, and line drift.

## Not in this plan

- **The editor**, HIP-39's *Changes* 8, which gets its own plan. It imports `diffTables`, `diffSchemaParams` and `isBreaking`, and reads `CatalogDiff.warnings` as strings (`memoblocks/src/session/state_draft.ts:27-30`, `:1115-1129`, `:1320`, `:1621`). So this work goes into hhs3-ts together with the editor's move: the editor links hhs3-ts's modules through the dev workspace. Its *Reset this table* button also has to say what a table reset loses, and on a group's identity table that is every key in it.
- **HIP-39's open questions:** whether a refused `rpack status` prints a count line; whether a `set-…` that only loosens a rule is breaking; restores allowed by item; a printed warning for `WITH ROWS`.
- **The editor's sentinel pins** for `diffCatalog` (the first critique's §9.4).

## Found while reading

- **HIP-39's *Changes* 5 names the wrong file.** It says "`fork.ts` keeps calling the table diff". `fork.ts` never calls it. The fork writer, `synthesizeFork` in `write_source.ts:526`, does. Step 6 corrects the HIP.
- **A schema repository's reset hint can't be followed.** `draftSchemaRelease` diffs with `schema` set to `rpack.json`'s name, a bare path (`schema_pack.ts:714`). So the hint says `ALTER SCHEMA thing AS (DROP COLUMN …)`, which the repository's `upgrade-manual.sql` refuses: "ALTER SCHEMA names the repository's schema, $dev:thing" (`schema_pack.ts:680-682`). Decision 8 fixes it.

## Review

An independent review of this plan, on 2026-12-13, in two rounds, both folded in the same day. Each of their points was first checked against the code.

**First round.**

| Point | Taken | Where |
|---|---|---|
| A table that hand rules restore, or drop and add again, and that the desired model then edits in a way the table diff refuses, had no item for the refusal. The update would have been offered | yes | step 4: *Items* (a refusal with no item) and the pseudo-code (`refusals` holds every refusal). Step 5: *Deciding* (`mayReset` matches existing items only). Step 6 for the HIP |
| Filing rule 1 had lost "a rule that adds, drops or restores a table", so a hand `RESTORE TABLE` of a live table had no item | yes | step 4, *Filing* 1 |
| "An item the diff refuses has no rules" contradicts filing hand rules under it | yes, as wording | step 4, *Items* |
| A column that a hand rule drops, and whose add is refused, shows `reset` | no | the status says what the edit does, and the refusal why it can't. The HIP gives a refused new column `added` in the same way (step 4, *Items*) |
| Two reset tables that reference each other: one's rebuilt foreign keys were filed under the other's reset | yes | step 4, *Filing* 4 and 5. Step 6 for the HIP |
| The hint for a redefined column whose new definition is required with no default was unsettled | yes | decision 2 |
| A `mayReset` subject under an old schema name | yes | step 5, *Deciding* |
| The preview checked the base before the version, and skipped the strict `json.checkFormat` | yes | step 1 |
| `resetRules` was missing from `index.ts` | yes | step 5, *Writing* |
| `SchemaSide` and `ItemDef` must be exported or `tsc` fails | the export yes, the reason no | step 4, *Formatting and exports*. The build emits a local type that an exported function uses, as it emits `commands.ts`'s `type Unlock` (`dist/commands.d.ts:21`) |
| `describeItem` for `unchanged` and `added` items; schema params and restores in the count line; one locator helper; the schema repository's preview refusal placed; one `resetRules` call per fork; the hint's rendering; messages for the two reset refusals; `[RPACK10]`'s line | yes | decisions 6 and 11; steps 2, 4 and 5; *Existing tests that change* |

**Second round.** It found the revised plan sound, and every point was taken:

| Point | Where |
|---|---|
| The unsigned format also leaves out `action`. The new check builds its own object from the six fields, so the signed payload's extra fields don't fail it. An absent name or note stays out of that object, since a key present as `undefined` fails | step 1, *Change* 1 and 2 |
| The early returns keep the params' refusals. A `rule-refused` from the last check goes into `refusals`. Every refusal is placed through `locate` | step 4, the pseudo-code |
| The fork writer checks its rules, so an inconsistent fork merge says it can't be written, not "a bug in rpack" | step 5, *The fork writer*; `[RPACK67]` |
| `resetRules`'s schema argument was missing in the hint's call | step 5, *In `diffSchema` and in the hint* |

## Progress

- **Step 0**, 2026-12-13: done. The clone is at `b979d2b`, on the branch `rpack-diffs`, with its own `npm install`. `npm run build` takes 22 s. The baseline `npm test` passes every suite, and the counts of the suites this plan touches are rdb 471, rpack 57, rdb_tools 90, rdb_lang 183, rdb_runtime 26 and rhost 34.
- **Step 1**, 2026-12-13: done as planned. `[RSCHEMA17]` and `[RSCHEMA18]` pass, and each fails with its change switched off: without the preview's format check, a required column with no default is not refused; without the drop check, `keyId` drops. `INTERNALS.md` also gains a paragraph, *What a drop refuses*, since no doc listed those refusals. Suites: rdb 473, rdb_lang 183, rdb_runtime 26, rpack 57, rdb_tools 90.
- **Step 2**, 2026-12-13: done as planned. `[RPACK58]` is new. Without step 2 it can't run at all, since `subjectKey` doesn't exist. Suites: rpack 58, rdb_tools 90.
- **Step 3**, 2026-12-13: done as planned. `[RPACK59]` fails with the draft's file hints switched off. Suites: rpack 59, rdb_tools 90.
- **Step 4**, 2026-12-13: done as planned. Every rule sequence that `[RPACK06]` expects holds through `diffSchema`. `[RPACK60]` to `[RPACK63]` are new, and each fails with the behavior it covers switched off: a refused new column getting its rule, the final rule check, the `unchanged` result, and the schema repository's `$<key>:<path>`. Suites: rpack 63, rdb_tools 90.
- **Step 5**, 2026-12-13: done as planned, with two additions.
  - The fork writer's rule check needs the types of the schema's params, since rdb refuses a restriction that reads a param it doesn't know. So `synthesizeFork` and `forkRules` take the schema's params, which their three callers pass (`write_source.ts`, twice, and `commands.ts`). A fork doesn't change its params.
  - `diffSchema` throws a plain "a bug in rpack" error for a reset rule whose item doesn't exist, instead of a `TypeError`. `[RPACK65]`'s switch-off reached that case.
  - `[RPACK64]` to `[RPACK68]` are new, and each fails with the behavior it covers switched off. Suites: rpack 68, rdb_tools 90.
- **Step 6**, 2026-12-13: the docs and HIP-39's text are done. The HIP's header waits for your commit.
- **Verification**, 2026-12-13:
  - `npm run build` and the full `npm test` pass in every suite (44). rdb has 473 tests (471 plus 2) and rpack 68 (57 plus 11). Every other suite matches the baseline: rdb_lang 183, rdb_runtime 26, rhost 34, rdb_tools 90, and the rest.
  - The three diff files and `subject.ts` name no file.
  - The hand check passes. With the clone's `rpack` and a throwaway keystore, a catalog's column with a foreign key is redefined. `rpack status` shows the refusal and the two-line hint. Pasted into `upgrade-manual.sql`, the hint builds an `update.sql` with the clear, the drop, the add, and the foreign key put back.
  - hhs3-ts is as it was, apart from its copy of this plan.
  - No conceptual problem turned up, so the guardrail did not stop the work.
- **Reviews of the implementation**, 2026-12-13. There were two independent reviews, and three changes came out of them.
  - **The diff checks each new param as the write does.** It runs rdb's `validateSchemaParams` after its own check that a default is there. A refusal is `schema-param-refused`, a 28th refusal code, on the param's item and in rdb's words.
    - The response to the second critique had declined this, on the grounds that each caller checks its own model. That holds for a catalog, whose reader builds its schemas. A schema repository's reader compiles its params without checking their defaults, though. So `rpack status` there showed the preview's refusal at the `CREATE SCHEMA` line. It now shows the diff's, at the param's declaration.
    - HIP-39, the README and IMPLEMENTATION.md say so. The README now also says that both models are taken as valid.
  - **The reset hint quotes a table named like a keyword** in an empty `SET ALLOW RULES`. The fork writer prints that empty form too, through one `renderRule` in `write_source.ts`.
  - **`resetRules` takes any list of resets.** It drops repeated entries, and the columns of tables it resets.
  - `[RPACK69]` to `[RPACK72]` are new. Each fails with its change switched off, and each part of `[RPACK71]` fails on its own.
  - `npm run build` and the full `npm test` pass in all 44 suites. rpack has 72 tests, and every other suite matches the run before.
  - **Not taken from the reviews:**
    - The preview checks the base a second time, only when the update has one. Avoiding that would change `updateProblem`, which the write also uses.
    - The strict format check of the update as a whole stays with the preview.
    - The count line still skips a column that only hand rules add and drop, by decision 6. The major-bump warning still names it.
- **Commit**, 2026-12-13: committed as `41a68b5`. HIP-39's header and its index row name that commit. Its code references stay at `b979d2b`, the tree it changes, because its line numbers are to that tree (`schema_diff.ts:159`, for one, is the early return the HIP removes). Step 6 had said to point them at the new tree.
