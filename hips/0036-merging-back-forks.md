# HIP-36: Getting a fork back to a mergeable state

- **Type:** design
- **Status:** implemented
- **Modules:** rdb, rdb_lang, rdb_runtime, rpack
- **Requires:** HIP-34
- **Superseded by:** —
- **Implemented in:** `8c2a6e8`
- **Code references:** to the tree at `95fd20b`

## Summary

HIP-34 makes a merge valid only when the fork's schema already has everything upstream has, so that a merge changes no data upstream knows. A fork that dropped or reset something of upstream's is then stuck, because HIP-34 gives it no way to put that back. This HIP gives the way: `RESTORE`. A fork restores a table or column it had dropped, and it comes back with the values it held. Restoring a required column takes a backfill, the value that the rows written without one read. A backfill is not a default: from then on an insert must supply the column, on the fork and after the merge. The merge installs upstream's schema and nothing else, and the backfill keeps working for the rows the fork left behind. rpack reports at every release whether the fork is mergeable and what is missing.

## Why

- **A fork that removed something cannot merge.** HIP-34 refuses any entry with a base that brings a table or column back, so the fork can neither merge nor repair itself.
- **Adding the column again is not putting it back.** A column added after a drop is a new column: it has a new incarnation and none of the old values (`rdb/src/rschema/incarnation.ts`). A merge would then swap it for upstream's original, which holds nothing written since. The fork needs upstream's own column back.
- **A required column has nothing to give the rows written meanwhile.** A column that is not null and has no default must be in every row (`rdb/src/rtable/validate_ops.ts:55`). For a column added later, rdb's answer is a default (`rdb/src/rschema/validate.ts:773`). Upstream's column has none, and the merged schema must be upstream's.

## The proposal

This section is the whole proposal. The sections after it are detail.

### 1. The way back is the fork's own releases

```sql
-- release 4: the fork drops a column that upstream requires
ALTER SCHEMA mb:chat FORK TO sb:chat AS (
  DROP COLUMN messages.kind,
  ADD COLUMN messages.flagged boolean DEFAULT false
);

-- release 5: the fork restores it, with a backfill for the rows that have no value
ALTER SCHEMA mb:chat FORK TO sb:chat AS (
  RESTORE COLUMN messages.kind BACKFILL 'text',
  ADD COLUMN messages.flagged boolean DEFAULT false
);

-- release 6: the ALTER SCHEMA is gone. The merge is valid, and installs upstream's schema
```

The merge itself says nothing: release 6 has no statement for the schema. Going from release 4 straight to release 6 is refused, and rpack says what is missing. Every change to data happens in a release of the fork, with its own draft and its own deploy.

### 2. Restoring keeps the values

`RESTORE` is the opposite of `DROP`. What it names comes back as upstream's own table or column, with what it held. Nothing comes back unless the fork says so.

| The fork had | To put it back | What the rows hold then |
|---|---|---|
| dropped a table | `RESTORE TABLE` | the rows it held |
| dropped or reset a column that is nullable or has a default | `RESTORE COLUMN` | what it held. Rows written meanwhile read NULL or the default |
| dropped or reset a required column | `RESTORE COLUMN ... BACKFILL <value>` | what it held. Rows written meanwhile read the backfill |
| changed a foreign key | set it back | rows that break it are deleted at that release's deploy, as today |

- What devices outside the fork wrote meanwhile comes back too.
- What the fork wrote to a column it had reset is hidden from that release on.

### 3. The backfill is for the rows the fork left without a value

| | A row written without the column | A new insert without the column |
|---|---|---|
| On the fork, while the column is dropped | accepted | accepted |
| On the fork, once the column is restored | reads the backfill | refused |
| After the merge | reads the backfill | refused |

- **It is not a default.** It changes nothing about the column's definition, which is upstream's from release 5 on.
- **It covers devices that are behind.** A device still on release 4 keeps sending rows without the column. They are valid where they were written, and they read the backfill.
- **It survives the merge.** The merge discards the fork's entries, and the backfill keeps working, because it is about rows that are already written. So the merged schema is exactly upstream's.
- **It is never taken away.** No moment comes when every row is known to have a value.

### 4. rpack says where the fork stands, at every release

```
fork sb:chat on mb:chat 1.2.2
  mergeable: no
    messages.kind      dropped. Upstream requires it: RESTORE COLUMN messages.kind BACKFILL <value>
    messages.thread    foreign key changed. Setting it back deletes the rows that break it
  a merge would hide
    messages.flagged   the fork's own column
```

### What stays the same

- HIP-34's rule that a merge needs a mergeable fork and changes no data upstream knows, with no exception. A merge back is still an entry with a base and no rules.
- HIP-34's forks, bases and discarding.
- The check that every insert supplies its required columns.

### Decisions this proposal embeds

1. A fork gets back by restoring upstream's own table or column, with its values. Adding a new one in its place does not count.
2. Nothing comes back unless the fork restores it by name.
3. A required column is restored only with a backfill, which the fork chooses.
4. A backfill is read by rows that have no value. It is not a default, and an insert never relies on it.
5. A backfill outlives the entry that gave it. It is the one thing a discarded entry still counts for.
6. The merge stays a release of its own, after the one that restores.

## Design

### `restore-table` and `restore-column`

- Two new migration rules. `restore-table` names a table. `restore-column` names a table and a column, and may carry a backfill value.
- In C-SQL: `RESTORE TABLE <table>` and `RESTORE COLUMN <table>.<column> [BACKFILL <literal>]`, inside `ALTER SCHEMA`.
- A restore is valid in an entry with a base, for a table or column that the entry brings back. It writes no definition: what comes back is what the base has, under its own incarnation.
- A backfill is needed when the column is not nullable and has no default, and is refused otherwise. The value must satisfy the column's type and constraints, as a default must (`rdb/src/rschema/validate.ts:602`).

### The backfill

- It has a slot of its own for the column.
- It reaches only the column it was written over: it counts only when the column's live add is at or below the entry that wrote it. So it never applies to a column that was reset later, or beside it.
- **It survives discarding.** HIP-34 says a discarded entry counts for nothing. Its backfills are the exception: they stay in effect at every version above. A backfill says what rows already written read, and discarding a schema entry does not unwrite them.
- Two backfills for one column resolve as any slot does: the causally later one, then the higher version.
- **Reading.** The resolved definition carries the backfill beside the default. Where a missing value reads the default today (`rdb/src/rtable/view.ts`, `rdb/src/rtable_group/predicates.ts`), it reads the default and then the backfill. Both come from the resolved schema, so no new source is read.
- **Inserting.** The check on inserts (`rdb/src/rtable/validate_ops.ts:54`) does not read backfills. A column with a backfill and no default is still required.

### Rules on entries with a base

They replace HIP-34's rule 6. Its rule 7, and what it calls a merge back, stay as they are.

- **Nothing comes back unasked.** An entry with a base may bring back a table or column only when it has a restore rule for it. Something comes back when it is live in the entry's resulting state and a drop of it, at or below the entry, live or discarded, does not causally precede its live add.
- **No row may lack a value it needs.** An entry with a base is not valid when its resulting state has a required column that rows may lack and that no backfill covers. Rows may lack it when it came back, in this entry or in one below.
- **A merge back** (a base and no rules) still brings nothing back and adopts no foreign key. It needs no backfill of its own, because the fork's survives it.

### What comes back

In HIP-34 a discarded entry counts for nothing, its drops included. So what comes back is live under upstream's own incarnation, and shows everything written under it:

- what was there before the fork's deploy, and
- what devices that had not applied the fork wrote since.

A row with no value in a column that comes back reads NULL, the default or the backfill.

A deploy that brings back an incarnation with its data is possible today, without a fork. Two lines add an identical table, one of them then drops it, and a group deploys the drop before it deploys the other line, whose add wins when its version is higher (`rdb/src/rschema/resolve.ts`).

### Foreign key adoption

A deploy deletes the rows that break a foreign key it adopts, and it takes a table or column that the deploy creates to be empty (`rdb/src/rtable_group/group.ts:948`). A table or column that comes back is not empty.

- Its foreign keys count as adopted, so a row that comes back and whose target is gone is deleted.
- It counts as a target that holds rows, so the rows that point at it stay.
- The deleted rows are still fixed when the deploy is appended.

### rpack

- The fork's source says `RESTORE` where it said `DROP`. A release whose source merely stops dropping something is refused, and rpack names the `RESTORE` it needs.
- rpack writes the restore rule in the release that brings the thing back. The line may stay in the source after that, and then it changes nothing.
- The draft of that release says what comes back, what the rows written meanwhile will read, and which rows a returning foreign key deletes.
- A release whose source drops the `ALTER SCHEMA` is a merge. rpack refuses it when the fork is not mergeable, and names what is missing. Otherwise it writes the merge entry, with no rules.
- After the merge, later releases write no entry for the schema, as in HIP-34.
- Every draft carries the report in part 4.

## Why it is sound

- **A merge changes no data and no rule.** It is valid only over a state that already has upstream's tables, columns and foreign keys, unchanged. It brings nothing back and deletes nothing, and the schema it installs is upstream's.
- **Nothing comes back by accident.** A table or column returns only in an entry that restores it by name.
- **No row lacks a value it needs.** A required column is restored only with a backfill, and a backfill cannot be lost, since it survives discarding and no rule removes it.
- **A row is never let in on the strength of a backfill.** Inserts are checked against the definition alone.
- **A group that skips a release is safe.** Nothing is recorded at a deploy. A group that deploys from release 4 straight to the merge resolves the merged schema, and the backfill is in effect in it.
- **It fits HIP-35.** A discarded entry is still below the entries written on top of it, so HIP-35 embeds it, and every replica that has the merge has the entry that gave the backfill.
- **The delta bound's assumptions hold** as far as they did (A4 in `rdb/INCREMENTAL_DELTA_BOUND.md`). The proof has not been read again for an incarnation that comes back (open question 1).

## Changes

1. **Restoring.** `rdb/src/rschema`: `payload.ts` and `validate.ts` (the two rules), `validate_ops.ts` (the rules on entries with a base). `rdb/src/rtable_group/group.ts`: foreign key adoption. Every other reader that takes a created table or column to be empty (open question 1). `rdb_lang`: `RESTORE TABLE` and `RESTORE COLUMN`.
2. **The backfill.** `rdb/src/rschema/resolve.ts`: its slot, and that it survives discarding. `rdb/src/rtable/view.ts` and `rdb/src/rtable_group/predicates.ts`: a missing value reads the default and then the backfill. `rdb_lang`: `BACKFILL`.
3. **rpack.** The entries it writes, the report, and the refusals.

Step 1 stands without step 2 for tables and for columns that are nullable or have a default. Until step 2 lands, a required column cannot be restored.

## Tests

- **Restoring.** A fork entry that brings back a table or a column without a restore rule is refused. With one, a table, a nullable column and a defaulted column come back. A required column is refused without a backfill and accepted with one. A backfill on a column that is nullable or has a default is refused.
- **The backfill.** It leaves the definition, the incarnation and the values as they were. A row with no value reads it, and a row with a value reads its value. An insert that leaves the column out is refused. It is still read above an entry that discards the one that wrote it. It does not reach a column that is reset later or beside it.
- **Merging.** A merge back is refused while anything upstream has is missing, and accepted after. After the merge the resolved definitions equal upstream's.
- **Group.** After the deploy a table that came back shows its old rows, and a column shows its old values and what a device outside the fork wrote meanwhile. A row that came back and whose target is gone is deleted, and rows that point at a table that came back stay. A row with no value reads the backfill before and after the merge, and so does a row that arrives after the merge from a device still on release 4. A group that deploys from release 4 straight to the merge reads the same.
- **rpack.** The three releases in part 1, end to end, with the rows checked at each. The refusal of a release that stops dropping without a `RESTORE`. The refusal of a merge from release 4. The report for a mergeable and an unmergeable fork.

## Considered and not taken

- **Bringing a column back by no longer dropping it**, with the value given by a rule of its own, `FILL <column> WITH <value>`. An earlier draft of this HIP. A line deleted from the source brought data back without anyone saying so, and the value sat apart from the step that needs it.
- **`ADD COLUMN ... RESTORE`.** `ADD COLUMN` after a drop means a new, empty column today, and a restore does not restate the definition: it is upstream's.
- **`DEFAULT` as the word for the backfill.** A default lets an insert leave the column out. A backfill does not.
- **A default set in place, which the merge keeps.** An earlier draft of this HIP. Reading needed no change at all, but the merged group kept a default that upstream's column lacks, so an insert without the column went on being accepted after the merge, and the merged schema was not upstream's.
- **A real default on the fork that the merge turns into a backfill.** Inserts on the fork could then leave the column out until the merge. It needs a second rule, a merge that changes what inserts must supply, and an exception to "a mergeable fork has upstream's columns unchanged".
- **A value kept by the table group.** An earlier draft of this HIP: the deploy recorded what rows without a value read. Reading then had a new source, the group's deploy history, and a deploy had to record from every schema entry it took in.
- **A merge entry that carries the backfill.** It keeps "a discarded entry counts for nothing" free of exceptions, but then a merge back has rules, rpack has to copy the backfills into it, and the group never reads as being on the schema's own line again.
- **Hiding a column in place of dropping it.** An earlier draft of this HIP: the column stayed in force while applications under the fork did not see it, and inserts wrote a fixed value. It was a second way to say "drop" with different rules.
- **A merge that brings things back itself.** An earlier draft of this HIP. With the fork restoring first, the merge is one simple rule and every change to data is a fork release that can be looked at on its own.
- **Counting a column added again as upstream's.** The fork's `ADD COLUMN` after a drop is a new incarnation. Treating it as mergeable would swap columns at the merge and hide everything written since.
- **Coming back empty**, **deleting the rows that lack a required value**, or **letting the column read NULL in them.** The first two lose data. The third makes every reader that trusts the definition wrong.

## Open questions

1. **Readers of data that comes back.** Foreign key adoption is the one place found that takes a created table or column to be empty. Not yet traced: the projection in `rdb_runtime`, which re-materializes a reincarnated table or column (`rdb/src/rschema/delta.ts`) but may take a plainly added column to be empty, and the delta bound's proof.
2. **Restoring without a base.** A schema's author who dropped a column by mistake could restore it with its values the same way, which is not possible today. It needs a restore that cancels a drop in its own line, and this HIP defines a restore only in an entry with a base.
3. **A backfill on a foreign key column or a public column.** A backfilled row has no written value. Whether a backfill that names a row satisfies a foreign key, and whether a filter on a public column finds backfilled rows, is not checked. A column added with a default has the same questions today.
4. **Restoring and merging in one release.** The rules allow a release that writes both entries. Keeping them apart is a choice for the developer's sake, and rpack could offer both in one with `--force`.
5. **Carrying data across a type change.** A fork that reset a column loses sight of its own values when it restores upstream's. Nothing here helps it copy them across first.
6. **The same hole without a fork.** Two lines add an identical table, one drops a required column, and the drop loses. No entry with a base is involved, so no rule here sees it.
