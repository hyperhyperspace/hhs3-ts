# HIP-39: Item-level diffs in rpack

- **Type:** design
- **Status:** implemented
- **Modules:** rpack, rdb
- **Requires:** —
- **Superseded by:** —
- **Implemented in:** `41a68b5`
- **Code references:** to the tree at `b979d2b`, which this HIP changes

## Summary

rpack compares a released schema with an edited one and writes the update between them, or says why there is none. It was built for a command line, where a developer edits a file and runs a command. A visual editor, `@memoblocks/editor`, now calls the same code after every edit, and four things get in its way. One refused column hides every other change. A refusal is a sentence, with nothing that says which table or column it is about. Messages name files that the editor does not have. And the steps around the diff are written three times, twice in rpack and once in the editor, where they have drifted. This HIP makes the diff answer for every table, column, setting and param, gives each refusal and warning a code and a subject, takes file names out of the messages, and puts the steps around the diff in two functions that rpack's drafts and the editor all call. A caller can also allow an item to be reset, and rpack writes the rules for it. rdb gains two checks that this needs: its preview refuses what the write would refuse, and a column that a table's identity provider names can no longer be dropped. The command line reads as before, except that it shows every refusal of a schema at once and its hint for a reset is complete.

## Why

- **One refusal hides everything else.** A released schema has the tables `tasks`, `tags` and `drafts`. The edit gives `tasks` a required column with no default, gives `tags` a nullable column, adds a table, and removes `drafts`. The diff returns one refusal, for the required column, and no rules (`rpack/src/schema_diff.ts:159`). Nothing says that the other three changes are fine, or that one of them is breaking. In rpack's drafts a refused param does the same to every table (`rpack/src/draft.ts:285`, `rpack/src/schema_pack.ts:696`).
- **A refusal is a sentence.** It is a message, sometimes a hint, and sometimes a place in a source file (`schema_diff.ts:31`). A caller that compares two models in memory has no file, so the table and the column are in the text and nowhere else.
- **Messages name files.** "add to upgrade-manual.sql: …" (`schema_diff.ts:136`, `:146`), "group chat is missing from target-catalog.sql" (`rpack/src/catalog_diff.ts:89`), "rpack.json's key is another one" (`:67`), and four more (`:64`, `:73`, `:78`, `:116`).
- **The steps around the diff are written three times.**

  | Step | A catalog's own schema (`draft.ts`) | A schema repository (`schema_pack.ts`) | The editor |
  |---|---|---|---|
  | diff the params | `:284` | `:695` | yes |
  | apply the developer's own rules to the base | `:293` | `:708` | no |
  | diff the tables | `:299` | `:714` | yes |
  | ask rdb to preview the update | `:328` | `:732` | yes |
  | check that the preview has the edited tables | `:335` | `:739` | no |
  | say which rules are breaking | `:351`: breaking rules on tables the base has | `:747`: the same | any breaking rule |

  The first two columns are the same code, down to a second copy of the function that words a breaking rule (`draft.ts:413`, `schema_pack.ts:765`). The editor's column is written by hand (`StateDraft.recompute`), and its last row has drifted. Two new tables that reference each other are an additive change. The diff adds both and then sets their foreign keys in rules of their own, so the editor's test calls the change breaking and suggests a major version. rpack's test does not.
- **A reset is out of the editor's reach, and rpack's hint for it is incomplete.** A released column whose type changes cannot be changed in place. rpack's way on is a reset: the developer writes `DROP COLUMN` in `upgrade-manual.sql`, and the diff adds the column again with its new definition. The editor has no such file, so it offers one way on: save the schema as a new one at `1.0.0`, which no catalog or database of the old one follows. The reset also takes more than one line when something names the column. rdb refuses to drop a column that has a foreign key or that a restriction reads (`rdb/src/rschema/validate_ops.ts:457`–`:478`), and a table that another table references (`:439`). rpack's hint names only the `DROP`, so a developer who follows it gets a second refusal. The fork that rpack writes for a column that a parent release reset has the same gap. It starts with a bare `DROP COLUMN` (`rpack/src/write_source.ts:508`), which rdb refuses when the column has a foreign key.
- **rdb's preview accepts updates that the write refuses.** An update that adds a required column with no default is not refused by `previewUpdate`, and is refused when written: "adding non-nullable column 'm' without default is not allowed". The same goes for a new param whose default is not of its type. A version that is not a semver, such as `1.0`, makes the preview throw where the write refuses. The preview checks that the rules apply to the schema (`validate_ops.ts:298`) and skips the format check that the write runs first (`rdb/src/rschema/validate.ts:837`–`:864`). Little of this reaches rpack's command line, which checks the version itself and reads its params from a file it has checked. An editor passes on what its user typed.
- **rdb accepts a drop that leaves a table it would not create.** A table's identity provider names two of its columns, which must be strings, `PUB` and `READONLY` (`validate.ts:642`). The provider is fixed when the table is added (`rdb/src/rschema/resolve.ts:640`), and the check of a `DROP COLUMN` does not look at it (`validate_ops.ts:450`–`:483`). Dropping `identities.publicKey` and adding it again as a nullable integer is accepted by the preview and by the write, and the provider then names a column that cannot hold a key. A developer can write this in `upgrade-manual.sql` today. A reset that rpack writes would do it at a click.

## The proposal

This section is the whole proposal. The sections after it are detail.

Six words first.

- **Base**: the released schema or catalog that an edit starts from.
- **Desired**: the edited one, as the next release should leave it.
- **Migration rule**: one step of a schema update, such as `ADD COLUMN` or `DROP TABLE`.
- **Refusal**: why there is no update: a column that cannot change in place, a group that cannot be removed.
- **Item**: one thing the diff compares by name: a table, a column, a param, or one of a table's four settings. The settings are its foreign keys, its restrictions (the `ALLOW … IF` rules), its concurrent deletes and its identity provider. A table with an identity provider holds the keys of a group's users, and the provider names the two columns that hold them.
- **Reset**: dropping a column or a table and adding it again in one update. It comes back empty, with its new definition.

### 1. Every item gets an answer

```sql
-- base: the schema todo, as released at 1.0.0
TABLE tasks (title string, done boolean),
TABLE tags (name string),
TABLE drafts (body string)

-- desired
TABLE tasks (title string, done boolean, owner string),       -- owner is new and required, with no default
TABLE tags (name string, color string NULL),                  -- color is new and nullable
TABLE comments (task string REFERENCES tasks, body string)    -- comments is new, and drafts is gone
```

Today the diff of these two is one refusal and nothing else. Proposed, it has an entry for every item:

| Item | Status | What the update does for it | Breaking | Refusal |
|---|---|---|---|---|
| column `tasks.owner` | added | | | `column-needs-default` |
| column `tags.color` | added | `ADD COLUMN tags.color string NULL` | no | |
| table `comments` | added | `ADD TABLE comments (…)` | no | |
| table `drafts` | dropped | `DROP TABLE drafts` | yes | |
| every other item | unchanged | | | |

- **An editor draws its screen from the entries.** `owner` gets an error on its own row, `color` and `comments` show as new, `drafts` shows as removed, and "this release is breaking" is true because one entry says so.
- **The update is offered only when nothing is refused.** The rules that are left can depend on the item that was refused. Had `tasks.owner` come with a foreign key, the rule that sets the foreign key would still be there, and it cannot run without the column. So the rules of a refused diff are for showing what each item would do. They are not a smaller update.
- **A refused param no longer hides the tables.** Params get entries like everything else.

### 2. A refusal says what it is about

The edit turns `tasks.done` from a boolean into a string, which a released column cannot do in place.

```
today      { message: "todo tasks.done: its definition changes, and a column can't be redefined in place",
             hint:    "to reset the column, add to upgrade-manual.sql:  ALTER SCHEMA todo AS (DROP COLUMN tasks.done);" }

proposed   { code:    'column-redefined',
             subject: { kind: 'column', schema: 'todo', table: 'tasks', column: 'done' },
             message: "todo tasks.done: its definition changes, and a column can't be redefined in place" }
```

- **The code says which rule refused, and the subject says what.** No caller reads the sentence to find the column.
- **The subject names the item in the model, and `todo` is the name the caller gave.** Which schema object that is stays with the caller. An editor with two drafts called `todo` keeps each result with its draft.
- **The message says what is wrong with the model, and names no file.** It is the same for every caller.
- **What to do about it is the caller's to say.** rpack's command line adds today's hint, with the file name. The editor puts two buttons on the column's row: *Reset this column (its values are lost)* and *Save as a new schema*.
- **Warnings get the same.** "FILES attachments becomes read-only" is a value with a code and the FILES as its subject, where today it is a bare string.

### 3. The steps around the diff are two functions

```ts
// 1. The diff. No I/O, and fast enough to run while a form is open.
const diff = diffSchema('todo', base, desired, { handRules, mayReset });
diff.items       // one entry per table, column, setting and param
diff.refusals    // every refusal, each with its code and subject
diff.update      // the rules and the new params. Absent when anything is refused

// 2. The preview. It asks the schema object itself, as the write would.
const step = await previewSchemaUpdate(diff, { object, at, version });
step.kind        // 'refused', 'unchanged' (nothing to sign) or 'ready'
step.refusals    // when refused: the diff's, or what rdb refuses
step.view        // when ready: the schema as the update would leave it
```

| Caller | Calls | Keeps for itself |
|---|---|---|
| rpack, drafting a catalog's release | both, in a row | where the base comes from, the version checks, imports and forks, hints that name files |
| rpack, drafting a schema repository's release | both, in a row | the same |
| the editor, while a form is open | the first | |
| the editor, after each edit | the first, then the second | which version to suggest, and its buttons |

- **`handRules` are the rules a developer writes in `upgrade-manual.sql`.** They run before the diff's own. The editor passes none. rpack's drafts pass two more things with them: what a `RESTORE` written there may bring back, and where each item is in the source file.
- **rdb checks every rule the first function offers.** The first function applies the whole update with rdb's own rule check, which needs no I/O. A rule that rdb refuses is a refusal on its item, so an update that is offered is one whose rules apply.
- **The second takes the first's result**, so it cannot be handed other rules, and a result that was never previewed cannot pass for one that was. It asks about what only the schema object knows, such as its versions.
- **The version is the caller's.** rpack is told it (`rpack new 1.1.0`). The editor reads off the first result whether anything is breaking, suggests `2.0.0` or `1.0.1`, and calls the second with it.
- **Two new tables that reference each other are not breaking**, for every caller, because the test is in one place.

### 4. A reset is allowed by item, and rpack writes it

`orders.customer` is released as a required column with a foreign key. The edit makes it nullable, which a column cannot do in place. The user clicks *Reset this column*, and the editor says so:

```ts
diffSchema('shop', base, desired, {
    mayReset: [{ kind: 'column', schema: 'shop', table: 'orders', column: 'customer' }],
});
```

```sql
ALTER SCHEMA shop AS (
  SET FKS orders (),                                -- written for the reset: a column with a foreign key can't be dropped
  DROP COLUMN orders.customer,                      -- the reset
  ADD COLUMN orders.customer string NULL,           -- the column as edited
  SET FKS orders (customer REFERENCES customers)    -- the foreign key, put back
);
```

The column's entry says `reset`, lists these rules, and is breaking.

| The item to reset | What rpack clears before the drop | What is lost |
|---|---|---|
| a column | its foreign key, and the restrictions that read it, in its table and in others | the column's values. Every row stays |
| a table | the foreign keys and restrictions of other tables that name it | the table's rows. Rows elsewhere that pointed at them stay, in its group and in others, as after any delete |
| a table's only column, or a column that its identity provider names | nothing: it is refused, and the refusal says to reset the table | |

- **The diff puts back what the desired schema still has.** A foreign key or a restriction that is cleared and put back in one update deletes no row.
- **Allowing a reset is not ordering one.** rpack uses it only for an item it would otherwise refuse. If the user sets the column back to what it was, the reset does nothing, and no values are lost for a column that did not change. The list is the caller's. The editor keeps it on its draft, which ends when its release is saved.
- **The smallest reset that is allowed runs.** When a column and its table are both allowed, the column's reset runs if it is enough. If something else in the table is still refused, the table's reset runs in its place.
- **rdb still judges the result.** The rules rpack writes go through the same checks as a developer's own, and then through the preview.
- **`upgrade-manual.sql` stays as it is.** A developer's own `DROP` there always runs. rpack's hint for a reset now prints every line the reset needs, from the same code.

**Warning: a reset table also loses the rows its catalog gave it, in every database.** A catalog can fill a group's tables when a database is created (`WITH ROWS`), for instance with the first `admin` capability.

- A reset of such a table deletes those rows in each database that deploys the update.
- A database created afterwards gets the table empty too.
- The catalog goes on listing the rows, and nothing refuses or warns: not rdb, and not rpack.
- If the table's own rule needs one of those rows to allow an insert, nobody can put it back.

A hand-written `DROP TABLE` does all of this today. A reset from a button makes it one click, so the editor's button has to say it. A column's reset keeps the rows and empties the column in them.

### 5. The catalog diff, in the same words

```
today      { message: "group chat is missing from target-catalog.sql; groups can't be removed",
             hint:    "put its TABLEGROUP back" }

proposed   { code:    'group-removed',
             subject: { kind: 'group', group: 'chat' },
             message: "group chat is removed, and groups can't be removed" }
rpack adds   hint:    "put its TABLEGROUP back in target-catalog.sql"
```

The catalog diff already reports everything at once: a redefined group is refused, and the new groups, the groups that move and the new params are in the same result. So it gets codes, subjects and file-free messages, and nothing else.

### 6. Two checks in rdb

```
today      previewUpdate([ADD COLUMN a.m string])     not refused. The write then refuses it
           previewUpdate([…], { version: '1.0' })      throws
proposed   previewUpdate([ADD COLUMN a.m string])     refused: "schema-update migration rule 0 is invalid:
                                                       adding non-nullable column 'm' without default is not allowed"
           previewUpdate([…], { version: '1.0' })      refused: "schema-update version '1.0' is not a semver"

today      DROP COLUMN identities.publicKey            accepted, though the table's identity provider names the column
proposed   DROP COLUMN identities.publicKey            refused
```

- **The preview runs the write's whole format check**, from the version to each rule. It returns a refusal where it used to throw.
- **A column that a table's identity provider names cannot be dropped.** The provider is fixed for as long as the table lives, so the way to change such a column is to reset the table.

### What stays the same

- The rules an update is made of, and their order. A diff with no refusal gives today's rules.
- What is refused in place, and which rules count as breaking.
- `upgrade-manual.sql`, and what a developer writes in it. The one exception is the drop that rdb newly refuses (part 6).
- What a draft, a release and a release file are.
- Reverting or renaming an item of an editor's working copy. That is the editor's own code.

### Decisions this proposal embeds

1. The diff answers for every item, and does not stop at the first refusal.
2. An update is offered only when nothing is refused, after every rule in it has passed rdb's rule check and every new param rdb's check of a param. The rules listed under a refused diff's entries are for showing.
3. Every refusal and warning that a diff makes has a code and a subject. A subject carries every name that identifies it in the model, the schema's included. It carries no hash: which object the model is of is the caller's to keep.
4. A diff's messages name no file. A hint that names a file or a button is the caller's.
5. There are two functions: a diff that does no I/O, and a preview that takes the diff's result.
6. A caller allows a reset by naming the item. rpack writes the rules, and uses them only where it would otherwise refuse. A table's reset takes the place of the resets of its columns.
7. rpack says whether each item's change is breaking. It suggests no version.
8. rdb's preview refuses what the write would refuse, and does not throw for it.
9. rdb refuses to drop a column that a table's identity provider names.

## Design

### Background: how a schema's update is drafted today

- **A model** is a schema or a catalog as plain data: a map of tables, a map of params, a map of groups. rpack reads one from a source file. The editor builds one from its forms.
- **A migration rule** is one of nine: `add-table`, `drop-table`, `add-column`, `drop-column`, `set-fks`, `set-restrictions`, `set-concurrent-deletes`, `restore-table` and `restore-column`. A `set-…` rule replaces the table's whole setting.
- **A restriction** is one `ALLOW <operation> IF <predicate>` of a table.
- **A hand rule** is a migration rule the developer writes in `upgrade-manual.sql`. rpack applies the hand rules to the base tables first, and diffs the result against the desired tables. The diff's rules follow the hand rules in the update.
- **The table diff** makes its rules in five phases: columns are added, then tables, then settings are set, then tables are dropped, then columns (`schema_diff.ts:1`). Everything is added before anything refers to it.
- **A column added after a drop is a new column.** It has a new incarnation and none of the old values. rdb accepts it under the old name, in the same update or a later one.
- **rdb's rule check** takes a list of rules and a set of tables in memory. For each rule in order it runs the rule's own check, then checks that the rule applies to the tables as the rules before it left them. It does no I/O. It stops at the first rule it refuses, and gives that rule's position and the reason. rpack's drafts already run the hand rules through it.
- **The preview** is `previewUpdate` on the schema object: the update as the schema would take it, without writing it. It returns the schema that would result, and why the update would be refused, when it would.
- **An identity provider** is a table that holds the keys of a group's users. Its definition names the two columns that hold a key's id and the key. It is set when the table is added, and no rule changes it.
- **`WITH ROWS`**, in a catalog, gives a group's tables their first rows. They are written when a database is created, and no restriction is asked about them.
- **A schema step** is what a release signs for one schema: its rules, its new params and its version (`SchemaStep` in `draft.ts`).
- **Breaking**, in rpack, is a rule that drops something or sets a setting, on a table the base has (`draft.ts:351`). rpack warns when a release with such a rule is not a major bump.

### The two functions

```
diffSchema(name, base, desired, { handRules, mayReset, restorable, locate }):
    entries  = one per param                             # a new one rdb refuses: schema-param-refused. Never stops what follows
    tables   = base's tables
    apply handRules to tables                            # rdb refuses one: hand-rule-refused, and no table entries
    resets   = the resets to run                         # see Resets. Decided before a rule is written
    rules    = the resets' rules
    apply them to tables                                 # rdb refuses one: reset-refused, and no table entries
    rules   += the table diff of tables against desired  # the five phases. A refusal stops nothing
    entries += one per table, column and setting         # see Entries
    file each rule under one entry                       # see Which rule goes under which entry
    if no entry is refused:
        apply the table diff's rules to tables           # rdb refuses one: rule-refused on its entry
    refusals = the ones above, and the entries'
    update   = hand rules + rules, and the new params    # only when refusals is empty
    return { schema: name, desired's tables, items: entries, refusals, update }

previewSchemaUpdate(diff, { object, at, version }):
    if diff has refusals:                          return refused, with them
    if diff.update has no rules and no params:     return unchanged           # nothing to sign
    preview = object.previewUpdate(update's rules, { version, at, params })
    if preview is refused:                         return refused, with one refusal in rdb's words
    if preview's tables differ from diff's desired tables: throw              # a bug in rpack
    return ready, with { update, version, view: preview's }
```

- **The first function reads nothing but its arguments.** Today's table diff of 40 tables of 15 columns, 10 of them with a new column, took 0.45 ms on a laptop. The rule check adds one pass over the update's rules.
- **"Apply" is rdb's rule check.** The hand rules, the resets' rules and the table diff's rules all go through it, in the update's order. So every rule of an update that is offered has been applied to the base's tables.
- **The last check runs only when no entry is refused.** Beside a refusal, the rules that are left may not apply, and that is already known.
- **`base` and `desired` are each a map of tables and a map of params**, and both are taken as valid schemas. A released schema is one, and an editor checks its own model. The diff does not check the models, but it checks what the update carries, as the write does: each rule with rdb's rule check, and each new param with rdb's check of a param. A model that is wrong in a way a rule shows ends as `rule-refused` on that item. An example is a restriction that reads a column the edit made no longer `PUB`. A new param whose default rdb refuses, such as `:limit integer DEFAULT 'abc'`, ends as `schema-param-refused` on the param. A catalog's reader refuses such a param before any diff runs, but a schema repository's reader doesn't.
- **A hand rule comes with its place in `upgrade-manual.sql`.** The place stays on the rule in the update, and `rpack build` writes it beside the rule.
- **`restorable` is what a `RESTORE` among the hand rules may bring back.** The caller reads it from the schema object, which is I/O, and passes it in. The editor passes none.
- **`locate` gives a subject's place in a source file.** The editor passes none.
- **`name` is what the messages and the subjects call the schema.** The diff is given no schema object and looks nothing up by the name. The caller knows which object it diffed, and keeps the result with it.
- **When a hand rule is refused, the tables the diff would start from are not known**, so the result has the params' entries and that refusal. The same holds when rdb refuses a rule that a reset wrote.
- **The second function's result is one of three**: refused, unchanged or ready. Unchanged is not a refusal. A catalog's draft keeps the schema where it is, and a schema repository's draft says there is nothing to release (`schema_pack.ts:724`). Each keeps its own answer.
- **A version that is not a semver, or not above the schema's, is refused by the preview**, as `update-refused`. rpack's drafts check theirs before they call. An editor passes what its user typed.

### Entries

An entry has the item's subject, its status, its definition in the base and in the desired model, its rules, whether it is breaking, and its refusal if it has one. An entry has at most one refusal.

The status comes from the base and the desired model, and from what the update drops. It does not come from the tables as the hand rules and the resets leave them. The rules do: they are what takes those tables to the desired ones.

| Item | Status | Its rules | Refused when |
|---|---|---|---|
| a table only the desired model has | added | `add-table`. On a cycle of new tables, also the `set-fks` and `set-restrictions` that follow | never |
| a table only the base has | dropped | `drop-table`. On a cycle of dropped tables, also the rules that clear their references first | never |
| a table both have | reset when the update drops it, otherwise unchanged | for a reset: see *Resets* | |
| a column only the desired table has | added | `add-column` | it is required and has no default: `column-needs-default` |
| a column only the base table has | dropped | `drop-column` | never |
| a column both have | reset when the update drops it. Otherwise unchanged with one definition, and changed with two | for a reset: see *Resets* | it has two definitions and is not reset: `column-redefined`, or one of the three refusals of *Resets* |
| a table's foreign keys, restrictions or concurrent deletes | unchanged or changed | `set-fks`, `set-restrictions`, `set-concurrent-deletes` | never |
| a table's identity provider | unchanged or changed | none | it changes and the table is not reset: `table-id-provider-changed` |
| a param | unchanged, added, changed or dropped | none: a new param is declared in the update | it is dropped, changed, or added with no default |

- **"The update drops it"** covers both ways: a hand rule that drops the table or the column, and a reset that is allowed and used.
- **Columns and settings have entries only in a table that both models have and that is not reset.** For a table that is added, dropped or reset, the table's entry speaks for all of it.
- **A table that both have gets an entry too**, `unchanged`. What changes inside it is in the entries of its columns and settings.
- **A table or column that only a hand rule makes**, and that the desired model lacks, is `unchanged` as well: it is absent before and after. Its entry carries the rule that adds it and the rule that drops it.
- **Breaking.** An entry is breaking in two cases. One of its rules is a drop or a `set-…` on a table the base has: this is today's test in rpack's drafts, said per item. Or it is a setting whose status is `changed`: a reset's clearing rule can already have made the change, and then no rule is under the setting.
- **The diff writes no rule for an entry it refuses.** A refused new column gets no `add-column`. Hand rules filed under the entry stay, and an entry whose rule rdb refuses keeps its rules, for showing.
- **A refusal whose entry doesn't exist stays in the list of refusals, on no entry.** Only hand rules make one: a table they restore, or drop and add again, that the desired model then changes in a way the table diff refuses. Such a table has no column entries, since only the desired model has it, or the update resets it. The update is withheld, as for any refusal, and an editor, which passes no hand rules, never meets one.

### Which rule goes under which entry

Every rule of the update is under exactly one entry.

1. A rule that adds, drops or restores a table, and any rule on a table that is added, dropped or reset, goes under that table's entry.
2. Any other rule that names a column goes under that column's entry.
3. Any other `set-…` rule goes under that setting's entry.
4. One exception, for a reset that rpack writes: the rules that clear a setting for it go under the reset item's entry, also when they are on a table that is itself reset. So does the rule that puts the setting back, when the setting is the same in the base and in the desired model and its table keeps its entries. On a reset table the setting is part of the table's new definition, and rule 1 files it there.
5. When two resets need the same clearing rule, there is one rule. It goes under the first of them in the order the resets are written, and the rule that puts the setting back goes with it.

Hand rules are filed by the first three. Rules 4 and 5 keep a setting that did not change from showing as a breaking change of its own.

### Resets

`mayReset` lists columns and tables. A table's entry is matched by its table, and a column's by its table and its column. The schema an entry names is not read: the diff is of one schema, and an editor's user can rename a draft after allowing a reset in it.

Which resets run is decided first, from the tables as the hand rules leave them and from the desired tables. No rule is written until that is settled.

1. **A column in the list is reset when both have it with two definitions.** Three cases are refused where they stand, with no rule written:
   - the desired column is required and has no default: `column-needs-default`. The rows that stay would have no value.
   - it is the table's only column: `reset-only-column`. rdb refuses to drop a table's last column.
   - the table's identity provider names it: `reset-id-provider-column`. rdb refuses that drop too (part 6 of the proposal).

   The last two say to reset the table. rpack decides all three from the tables, and reads no message of rdb's for it.
2. **A table in the list is reset when both have it and something in it is still refused**: its identity provider changes, a column is redefined and not reset, a column's reset is refused, or a new column is required with no default.
3. **A table's reset takes the place of what is inside it.** The resets and the refusals of its columns are dropped, and no rule is written for them.

Every other entry of the list is ignored. So the smallest reset that is allowed is the one that runs.

The rules are then written in this order:

- **The clearing rules, at most one per table and setting.** `set-fks` on a reset column's table, without that column's key. `set-restrictions` on each table with a restriction that reads a reset column, without those restrictions. `set-fks` and `set-restrictions` on every other table that names a reset table, without what names it.
- **For each column**: `drop-column`, and right after it `add-column` as the desired table has it. With each add right after its drop, every column of a table can be reset in one update, and the table is never left with no column.
- **For each table**: `drop-table`. The table diff adds it again as the desired model has it.

The table diff does the rest. It sets every setting that now differs from the desired one, which puts back what was cleared and is still wanted.

- **What reads a column is what rdb's check of the drop looks for** (`rdb/src/rschema/validate_ops.ts:457`–`:478`): the column's own foreign key, a restriction of its table that uses the column as a field of the row, and a restriction of any table with an `EXISTS` over the column's table that compares the column. An `EXISTS` over a bound name, such as `users.people`, is over another group's table and is left alone.
- **rdb judges the rules.** They are applied as hand rules are. If rdb refuses one, the refusal is `reset-refused`, with rdb's reason. Its subject is the reset item that the rule is filed under.
- **What a deploy does with a foreign key that is cleared and put back.** A deploy compares the schema before and after the whole update. Such a key is the same before and after, so the deploy adopts nothing and deletes no row for it (`fkAdoptionKills` in `rdb/src/rtable_group/group.ts`).
- **What a deploy does with rows that pointed into a reset table.** They stay, and each still holds the id of the row it pointed at. This is the same for a table of the same group and for a table of another group that binds this one. Such a row can still be edited. A new row cannot name the old id, and can name a row added after the reset. This was tried with the reset deployed after those rows were written. A row written at the same time on another replica was not tried.
- **What a deploy does with `WITH ROWS`.** The rows a catalog gave a reset table are deleted with the rest, in each database that deploys the update, and a database created afterwards has the table empty too. The catalog's release that moves the group to the new schema is accepted, also when the reset gave the column a type that the listed value does not fit. If the table's own insert rule needs one of those rows, the insert of a replacement is refused. A column's reset keeps the rows and empties the column in them.
- **The same rules, for the hint and for a fork.** The function that writes a reset's rules is exported. rpack's command line prints them in its hint. The fork that rpack writes for a column that a parent release reset uses them in place of its bare `DROP COLUMN`.

### Subjects and codes

```ts
type Subject =
    | { kind: 'catalog' }
    | { kind: 'param'; param: string }                          // a catalog's param
    | { kind: 'group'; group: string }
    | { kind: 'group-param'; group: string; param: string }     // a value in a group's WITH PARAMS
    | { kind: 'files'; files: string }
    | { kind: 'schema'; schema: string }
    | { kind: 'schema-param'; schema: string; param: string }
    | { kind: 'table'; schema: string; table: string }
    | { kind: 'table-setting'; schema: string; table: string; setting: 'fks' | 'restrictions' | 'concurrent-deletes' | 'id-provider' }
    | { kind: 'column'; schema: string; table: string; column: string };
```

- These are the units rpack already locates in a source file (`unitKey` in `rpack/src/source.ts:80`), as values, with two added: a table's setting and a group's param.
- A subject carries the schema's name. A catalog's draft diffs several schemas and collects their refusals in one list. The names in that list are distinct: rpack's reader refuses a source that defines a schema twice (`rpack/src/source.ts:532`).
- A subject names an item in one model. It does not say which schema object or catalog object the model is of, and a name is not enough to tell: an editor's user can give two drafts the same one. A caller that holds several results keeps each with an id of its own.
- A locator takes a subject and gives a place in a source file. A table's setting is found at its table, and a group's param at its group, as today. A removed param, group or FILES is not in the file, so it is found at its schema or at the catalog, also as today.
- `subjectKey(subject)` gives a string that is equal for equal subjects and for no others, whatever the names contain. A caller keeps the entries of one result in a map by it. An editor's names can hold a space or be empty while they are typed.
- A refusal keeps `where`, its place in a source file, beside its subject.

There are two types of refusal, and two of warning.

```ts
type Refusal     = { message: string; hint?: string; where?: Where };      // as today
type DiffRefusal = Refusal & { code: RefusalCode; subject: Subject };
type Warning     = { message: string };
type DiffWarning = Warning & { code: WarningCode; subject: Subject };
```

- The three diff functions return `DiffRefusal` and `DiffWarning`. A caller of theirs always has a code and a subject, and never has to ask whether one is there.
- The drafts' own refusals and warnings, about files, versions and keys, are plain ones. A draft's lists hold both kinds, as lists of `Refusal` and of `Warning`. They never reach the editor.

| Code | Subject | Where it is made today |
|---|---|---|
| `schema-param-removed` | schema-param | `schema_diff.ts:245` |
| `schema-param-redefined` | schema-param | `:252` |
| `schema-param-needs-default` | schema-param | `:262` |
| `schema-param-refused`: rdb refuses a new param, as the write would | schema-param | new |
| `table-id-provider-changed` | table-setting | `:135` |
| `column-redefined` | column | `:145` |
| `column-needs-default` | column | `:152` |
| `reset-only-column` | column | new |
| `reset-id-provider-column` | column | new |
| `reset-refused`: rdb refuses a rule a reset wrote | column or table | new |
| `rule-refused`: rdb refuses a rule the table diff wrote | the item of the rule's entry | new |
| `hand-rule-refused` | schema | `draft.ts:295`, `schema_pack.ts:710` |
| `update-refused`: the preview refuses the update | schema | `draft.ts:332`, `schema_pack.ts:736` |
| `catalog-name-changed` | catalog | `catalog_diff.ts:64` |
| `catalog-author-changed` | catalog | `:67` |
| `catalog-seed-changed` | catalog | `:71` |
| `catalog-hash-algorithm-changed` | catalog | `:72` |
| `parents-clash` | catalog | `:73` |
| `param-removed` | param | `:78` |
| `param-retyped` | param | `:80` |
| `group-removed` | group | `:89` |
| `group-redefined` | group | `:99` |
| `files-removed` | files | `:116` |
| `files-redefined` | files | `:125` |
| `schema-unused` | schema | `:136` |
| `files-read-only-redefined` | files | `:148` |
| `group-param-removed` | group-param | `:179` |
| `group-params-without-move` | group | `:195` |
| `files-becomes-read-only` (a warning) | files | `:112` |
| `reference-without-table-map` (a warning) | group | `:216` |

### Messages and hints

- A message says what is wrong with the model.
- A hint that is true for every caller stays where the refusal is made: "give it a DEFAULT, or make it NULL", "a different definition needs a new group, with a new name". The two refusals of a column's reset that point to its table have one too: "reset the table".
- A hint that names a file, or a way of editing one, is added by the caller. rpack's two drafts add theirs from the code and the subject, in one place.

| Code | Today | Proposed message | The hint rpack adds |
|---|---|---|---|
| `column-redefined`, `table-id-provider-changed` | the hint names `upgrade-manual.sql` and one `DROP` | unchanged | the same line, with every rule the reset needs |
| `catalog-name-changed` | "target-catalog.sql creates catalog 'x', but the releases are of 'y'" | "the catalog is named 'x', but the releases are of 'y'" | |
| `catalog-author-changed` | "… only its author releases a catalog: rpack.json's key is another one" | "… only its author releases a catalog" | "rpack.json's key is another one" |
| `parents-clash` | "the parents can't be written as one target-catalog.sql: …" | "the parents can't be written as one catalog: …" | |
| `param-removed` | "param :x is missing from target-catalog.sql; params can't be removed" | "param :x is removed, and params can't be removed" | |
| `group-removed` | "group x is missing from target-catalog.sql; groups can't be removed" | "group x is removed, and groups can't be removed" | "put its TABLEGROUP back in target-catalog.sql" |
| `files-removed` | "FILES x is missing from target-catalog.sql; FILES can't be removed" | "FILES x is removed, and FILES can't be removed" | "put its FILES back in target-catalog.sql" |

### The catalog diff

- Its result keeps its shape: the groups and FILES to add, the groups that move, the new params.
- Each refusal gets its code and subject. Each warning becomes a value with a code, a subject and a message.
- A caller that wants a row per group reads it off the result. A group to add is added. A group with a refusal on it is refused, and the function that names the fields that changed is already exported. A removed group, FILES or param is a refusal with its subject, which is enough to keep its row on screen.

### rdb: two checks

**The preview runs the write's format check.** Before it checks that the rules apply, `previewUpdate` checks what the write checks first:

- the version is a semver;
- each new param is well formed, and its default is of its type;
- a fork's name is well formed;
- the update changes something: it has a rule, a new param or a base;
- each rule passes its own check.

It reports the first failure in the words the write uses, and it refuses nothing that the write accepts. When this check fails, or when rdb refuses the update's base, the preview returns the refusal with the schema as it is. Today it throws in two of those cases: a version that is not a semver, and a base that is not in the schema's history. Every other refusal comes back as today, with the schema as the update would leave it.

**A drop of a column that an identity provider names is refused.** The check of a `drop-column` gains one case, beside the ones for a foreign key and for a restriction. It applies to a hand rule and to a rule rpack writes alike. rdb runs this check on every update it validates, so an update written before this change that drops such a column would be refused by a replica that receives it afterwards.

## Why it is sound

- **A diff with no refusal is today's diff.** The five phases are untouched, and the entries are built in the same walk that makes the rules. In a copy of rpack whose table diff had its early return removed, and where a refused new column got no rule, all 57 of rpack's tests passed unchanged.
- **A refused diff offers no update.** The rules left beside a refusal may not apply. With a refused new column that has a foreign key, the `set-fks` that is left fails: "FK column 'a.owner' does not exist". With one that a restriction reads, the `set-restrictions` fails the same way.
- **A reset's rules were tried against rdb**, in a schema released for real. A bare drop was refused for a column with a foreign key, for a column its table's restriction reads, for a column another table's `EXISTS` reads, and for a table another table references. With the clearing rule in front, each update was accepted by the preview, and the schema that resulted had exactly the desired tables.
- **Every column of a table can be reset.** For a table with two columns, both redefined, the two drops in a row were refused at the second, as the table's last column. With each add right after its drop the update was accepted. After its deploy the table's row was still there, with no values.
- **A reset deletes only what it says.** In a database with rows, after the deploy of a table's reset, the table was empty and both rows of the table that referenced it were still there. After a column's reset, both rows were there and the column read NULL. The same held for a table of another group that binds the reset one. Its rows stayed with the old ids. A new row naming an old id was refused, and one naming a row added after the reset was accepted.
- **What a reset costs a catalog's `WITH ROWS` was tried too**, and it is why the proposal carries a warning. After a table's reset, the row the catalog had given the table was gone from the deployed database and from one created afterwards. Where the table's insert rule needed that row, the insert of a new one was refused.
- **An update that is offered has had every rule applied.** A model was built in memory in which a reset left a restriction reading a column that was no longer `PUB`. Today's diff gave it no refusal, and rdb's rule check refused the fourth rule of its update. With that check in the first function, the same model gets a refusal on the column and no update.
- **An unused permission changes nothing.** A reset runs only for an item that would be refused. A dropped and re-added column that did not change would lose its values for nothing, and that update is never written.
- **rdb has the last word three times**: on every rule of the update in the first function, in the preview, and at the write.
- **The preview's new check is the write's own.** It can only refuse an update the write refuses.
- **The drop that rdb newly refuses leaves a table rdb would not create.** Today the rule check, the preview and the write all accept a drop of `identities.publicKey` followed by an add of it as a nullable integer. The check that a new schema's tables pass says of the table that results: "idProvider column 'publicKey' must be string-typed".

## Changes

`@hhs3/rpack` is published, and this changes what it exports. `SchemaDiff`, `CatalogDiff` and `Locator` change, and `DiffRefusal` and `DiffWarning` are new. `SchemaLocator`, `diffTables`, `diffSchemaParams` and `isBreaking` are no longer exported, so `diffSchema` is the one way to ask. The editor is the one caller outside this repository, and it moves in the same pass.

1. **rdb.** `rschema/validate.ts`: the format check of an update becomes a function of its own. `rschema/rschema.ts`: `previewUpdate` runs it, and returns a refusal where it threw. `rschema/validate_ops.ts`: a `drop-column` of a column that the table's identity provider names is refused.
2. **Subjects and codes.** `rpack/src`: the `Subject` type and `subjectKey`, `DiffRefusal` and `DiffWarning`. `source.ts`: a locator takes a subject.
3. **The schema diff.** `schema_diff.ts`: entries, no early return, rdb's rule check (`applyMigrationRules`) over the whole update and rdb's check of each new param (`validateSchemaParams`), `diffSchema` and `previewSchemaUpdate`. `diffTables` and `diffSchemaParams` stay as its two parts, inside rpack.
4. **The catalog diff.** `catalog_diff.ts`: codes, subjects, the messages above, warnings as values.
5. **The drafts.** `draft.ts` and `schema_pack.ts` call the two functions, and add their hints and places in one new file. A schema step keeps its entries, and two texts are made from them:
   - the warning for a breaking change that is not a major bump names each breaking entry once ("resets column orders.customer"). Made from the rules, it would say twice that the foreign keys of `orders` change, for a key that a reset clears and puts back.
   - the count line of `rpack status` counts entries, for the same reason.

   The second copy of `describeBreaking` goes. The fork writer in `write_source.ts` keeps calling the table diff, inside rpack. Step 6 gives its resets a reset's rules.
6. **Resets.** `schema_diff.ts`: `mayReset`, the three refusals of a column's reset, and the exported function that writes a reset's rules. The command line's hint prints those rules. `write_source.ts`: the fork written for a column that a parent release reset (`synthesizeFork`) uses them.
7. **The docs.** `rpack/README.md` (*The developer writes the catalog as it should be*) and `rpack/IMPLEMENTATION.md` (*How a draft is built*) take over the description, with a section on calling the diff from another program.
8. **The editor**, in its own repository.
   - `StateDraft.recompute` calls the two functions. Its own walk over tables and columns (`computeSchemaChangeSummary`) and its own test of breaking go.
   - The resets a user allowed are a list of subjects on the draft. That is a new field of the stored draft, read as empty when it is absent. A rename of a table or a column renames it in the list. The list goes with the draft when its release is saved.
   - One function turns a subject into the editor's own diagnostic, so its components keep one shape. It adds the draft's id, which the editor's diagnostics carry today (`targetId`): the object's hash for a released schema, and the editor's own id for a new one. That id tells two drafts with one name apart.
   - The rows, their errors and the two buttons are drawn from the entries, keyed by `subjectKey`. The button that resets a table states the warning of part 4.
   - The scratch schema that the editor builds after each edit, for the checks of a new schema, stays as it is.

Steps 1, 2 and 4 stand on their own. Step 5 needs step 3. Step 6 comes last and can land apart from the rest. Until it does, a redefined column is refused as today, and the status `reset` comes only from a hand rule.

## Tests

- **Today's rules.** Every expectation of the existing diff tests holds unchanged.
- **Every item answers.** The example in part 1: one refusal, and the other three entries with their rules. A refused param beside a new column: both are reported.
- **A new param that rdb refuses.** A default not of its type, a default that starts with `$`, a decimal param and a name rdb refuses are each refused on their own param, in rdb's words, and the update is withheld. A missing default keeps `schema-param-needs-default`. In a schema repository, `rpack status` places the refusal at the param's declaration.
- **A cycle of new tables.** Both are added, their foreign keys are under their own entries, and nothing is breaking.
- **No update beside a refusal.** A new required column with a foreign key: the column is refused, the foreign key's rule is listed under its entry, and the result has no update.
- **The rule check.** A model in which a reset leaves a restriction reading a column that is no longer `PUB`: `rule-refused` on the column, and no update. A `RESTORE` among the hand rules brings its column back, as today.
- **Resets, one at a time.** Each row of the table in part 4, with the rules checked and the preview's tables equal to the desired ones. A table's only column, refused. A column that the identity provider names, refused. A reset to a required column with no default, refused. A reset that is allowed and not needed, with no rule written. A developer's own `DROP` of an unchanged column, which still runs. A reset list whose entries name the schema as it was called before a rename: the reset runs.
- **Resets, together.** Every column of a two-column table, in one update. A column and its table both allowed, where the column's reset is enough. The same two allowed where something else in the table is refused: only the table's rules are written. Two columns of one table with a foreign key each: one clearing rule and one rule that puts both keys back, under the first column's entry. A reset whose desired table no longer has the column's foreign key: the setting's entry is changed and breaking, with no rule under it.
- **A deploy.** A table's reset in a database with rows that reference it: those rows stay. The same with the rows in a table of another group: they stay, and a new row that names an old id is refused. A column's reset: every row stays, and the column is empty. Every column of a table reset: the rows stay, with no values.
- **A column under a dropped name.** A column added under a name that an earlier release dropped is added, with no refusal.
- **Codes and subjects.** Every refusal and warning of the three diff functions has both, and no message from them contains `.sql` or `rpack.json`. Two subjects whose names differ only in where a space falls have different keys.
- **The command line.** `rpack status` and `rpack build` print today's hints for a missing group and a missing FILES. For a column with a foreign key, the reset's hint has both lines. A schema with a refused param and a refused column shows both. A reset of a column with a foreign key, in a release that is not a major bump: the warning names the reset once. The fork written for a reset column that has a foreign key applies.
- **The drafts.** Both pass their suites on the two functions.
- **rdb.** The preview refuses a required column with no default, a param whose default is not of its type, a fork name that is not well formed, a version that is not a semver and a base outside the schema's history, each in the write's words and without throwing. A drop of a column that an identity provider names is refused, in a hand rule too.

## Considered and not taken

- **A second function beside the table diff that inspects items.** rpack would have two functions that classify the same tables and columns, and they would have to agree. That is the copy this HIP takes out of the editor, moved into rpack.
- **A function that checks one candidate column.** The whole diff takes half a millisecond, so a form can diff the model with the candidate in it.
- **Offering the rules that are left when something is refused**, as a smaller update. They may depend on the refused item, and then they do not apply.
- **An option that picks the wording**, for a command line or for a model. The diff would know who calls it, and each new caller would be a new value. A message is the same for all of them, and a hint is not the diff's.
- **A flag on an added column or table whose name an earlier release used**, saying it needs a restore. rdb accepts it: it is a new, empty column. A restore is asked only of a fork's entry that discards earlier entries, and for those the preview already lists what would come back.
- **A suggested version in the result.** rpack never chooses a version. The editor maps breaking to a major bump for a schema, and a new group to a minor bump for a catalog, and that mapping is its own. With entries it can also tell an addition from no change, if it wants a minor bump for one.
- **Functions in rpack that revert or rename an item of a working copy.** Nothing in rpack would call them: its working copy is a text file. A revert is an assignment once each entry carries the base definition. A rename reaches a catalog's `WITH ROWS`, its table maps and gates, and the restrictions of other schemas, and only the editor knows which of those are open.
- **A function in rdb that rewrites a name inside a predicate.** The editor has one, written on rdb's exported types. It moves to rdb, beside the functions that read a predicate, when a second caller appears.
- **A second catalog diff that classifies every group and FILES.** The catalog diff already reports everything at once, and the classification is a grouping of its result.
- **One function with an optional preview.** A result that was never previewed would have the type of one that was.
- **Fork options on the second function**, a name and a base. rpack's forks keep their own path through the table diff and the preview. The editor checks a fork's name itself.
- **Checking the two models inside the diff.** Each caller already checks its own, by its own means. The diff checks only what the update carries: its rules and its new params.
- **The position of the refused rule in rdb's own "not applicable" refusal.** The first function runs the same check, and gets the position and the reason from it. An update that reaches the preview has passed it.
- **Resets in a HIP of their own.** The statuses and the filing of rules are designed around them, and without them the editor's only way past a redefined column is a new schema. They are a step of their own in *Changes*, the last one.
- **The editor keeping `DROP` rules of its own.** A bare drop is refused whenever something names the column or the table, and what has to be cleared first is rdb's rule. A drop left in the draft after the user undoes the edit would empty a column that did not change.
- **A reset that always runs when it is listed.** That is what a hand rule is, and a developer writes one on purpose. An editor's list outlives the edit that asked for it.
- **Tying an allowed reset to the definition it was allowed for**, so that a later change of the same column needs a new click. The editor's list lives on a draft, and the draft ends when its release is saved. Within one draft, a reset loses the same values whatever the new definition is.
- **Counting a drop as breaking only when the base has the column.** A column that a hand rule adds and the diff drops would then not be breaking. Today's test asks about the table, and this HIP keeps it.
- **The schema object's hash in a subject**, so that two schemas with one name are told apart. It would not tell a schema from its fork: a fork is written into the schema object it forks, under another name, so the two have one hash. The catalog diff names schemas that the same release is about to create, and those have no hash yet. And the diff is given no object, so a caller would pass the hash in only to read it back. The caller keeps each result with its own id.
- **Checks on a schema's author and hash algorithm inside the diff.** rpack's two drafts differ there: a catalog's draft refuses another author, and a schema repository's draft writes a fork under one.

## Open questions

1. **What `rpack status` prints for a refused draft.** It prints the refusals and nothing else. With entries it could also print its count line, of the changes that are fine.
2. **Every `set-…` rule is breaking**, also one that only loosens a restriction. The entries make this visible per item, and nothing here changes it.
3. **Restores for an editor.** A fork's entry that brings back what it discards needs a `RESTORE` by name. The editor writes no such entry today. If it comes to, allowing a restore by item could work as allowing a reset does.
4. **A printed warning for `WITH ROWS`.** Part 4 states the loss, and the editor's button says it. rpack could also warn when a release resets or drops a table that a group's `WITH ROWS` fill. A catalog's draft has what that takes when the schema's step is in the same release. For a group that moves over releases made earlier, or over an imported schema's, it would have to compare the table at the two versions. Whether rdb should check `WITH ROWS` again when a group moves is a question for rdb, outside this HIP.
