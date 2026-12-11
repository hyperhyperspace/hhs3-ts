# HIP-34: Schema authority at the table group, and forks that merge back

- **Type:** design
- **Status:** implemented
- **Modules:** rdb, rdb_lang, rdb_runtime, rpack, rdb_tools
- **Requires:** —
- **Superseded by:** —
- **Implemented in:** `8c2a6e8`
- **Code references:** to the tree at `bead0eb`

## Summary

A schema is signed by its author, from its create on, and is no longer copied: every catalog and database uses the author's own schema object, so the same schema has the same id everywhere and every entry says who wrote it. Anyone may add a signed entry to a schema, and an entry binds nobody. A table group runs only what its own authority deploys, and that authority is the group's existing `canDeploy`. A fork is a set of entries with a name and a signer, inside the upstream schema's history. A catalog can fork an imported schema at any release and keep its data, follow upstream while forked, and, when the fork only added things, merge back, after which upstream alone decides the schema. Merging back a fork that dropped or reset something is HIP-36. rpack stops creating and signing imported schemas again, and the registry ties a schema name to its id and to the key that signs its releases.

## Why

A schema names its creators, and only they can extend it (`rdb/src/rschema/validate_ops.ts:87`). To let an application change a schema it imports, rpack makes every catalog the creator of a private copy: it creates the schema again under the catalog's key and signs every upstream step again (`rpack/src/source.ts:121`, `rpack/src/produce.ts:113`). Three problems follow.

- **The same schema has many ids.** The creators are part of a schema's id, so `mb:chat` is a different object under every signing key, with identical content. A table group shared by two catalogs cannot exist, because the two cannot name one schema.
- **The schema's author signs nothing.** A schema pack holds no key and no signature, and nothing ties the name `mb:chat` to memoblocks. In `chat_server-1.0.0` the `mb:chat` object lists the memoblocks key only because that catalog happens to be signed with it.
- **A fork cannot end.** Local changes win over upstream through a reserved version range (major 1000 and above, HIP-4). Every local write keeps winning on its slot forever, including the writes that undo it, so a catalog that returns to upstream still hides upstream's later changes until it writes another entry.

## The proposal

This section is the whole proposal. The sections after it are detail.

### 1. One schema object, each entry signed by whoever wrote it

Every schema entry is signed `BY` its author, the create included. `CREATORS` goes away on schemas. Three things change.

- **The create is signed.** Today it is not (`rdb/src/rschema/validate_ops.ts:47`), so anyone can make a schema object that lists someone else's key as its creator.
- **rpack stops copying.** A catalog that imports `mb:chat` uses the object memoblocks created, with memoblocks' signature on every entry.
- **Anyone may add an entry**, signed with their own key. An entry binds nobody until a table group's authority deploys it (part 2). A schema has one author key.

```
today      catalog A   CREATE SCHEMA mb:chat CREATORS (<A's key>) ...    not signed   id Xa
           catalog B   CREATE SCHEMA mb:chat CREATORS (<B's key>) ...    not signed   id Xb
proposed   both        CREATE SCHEMA mb:chat BY <memoblocks' key> ...    signed       id X
```

- `mb:chat` has one id, whoever uses it. Two catalogs that import it name the same object and the same entries.
- **Provenance is in the history.** From a group's pinned version, any replica can tell whose entries are in effect: "`mb:user` 1.0.0, all by its author", or "`sb:chat` 1.2.3, a fork of `mb:chat` 1.2.2 signed by this catalog's key". The signatures travel with the entries, also when an application's pack embeds them.

### 2. A table group has one authority

A table group already says who may deploy to it: `canDeploy`, written `ALLOW DEPLOY IF` in the catalog's group definition and fixed when the group is created. When the definition leaves it out, it is the database's creators.

That rule is the only authority over the group's schema. Whoever may deploy decides which version the group runs: upstream's, a fork, or several forks together. There is no second gate, and nothing above the group deploys to it. The table group, the catalog and the database do not change in this HIP.

| Question | Today | Proposed |
|---|---|---|
| Who may write a schema entry? | The schema's creators | Anyone, signed with their own key |
| Which versions may a group take? | Entries the schema's creators signed | Whatever its authority deploys |
| Who is the group's authority? | `canDeploy` | `canDeploy`, unchanged |
| Which version does a database run? | The catalog release's pin | Unchanged |
| When does a device take it? | Adoption, by catalog release | Unchanged |

The chain for a new upstream version is today's:

1. The schema's author publishes `mb:chat` 1.2.2.
2. The application's developer imports it and releases the catalog, which pins the group to 1.2.2.
3. The group's authority deploys it. `UPDATE CATALOG` does this for every group of the database, and each group checks its own `canDeploy`.
4. Devices adopt by catalog release.

What keeps a database on its catalog is step 4, which exists today (`rdb/src/rdb/adoption.ts`). A device takes a group to a version only when a catalog release that the database deployed pins it. A deploy to any other version is valid, and it waits on every device until that device's policy admits it.

**The catalog still pins a version for each group, and the pin grants nothing.** It is the set of group versions the application was built for. The catalog checks that the set fits together, cross-group references included (`rdb/src/rcatalog/validate_ops.ts`), and that is how a developer picks versions that work with each other. Three things read the pin: a new database starts its groups there, `UPDATE CATALOG` deploys to it, and devices adopt by it. The group decides, and the catalog coordinates.

A database that shares a group with another will bind the existing group by its hash, and will not create it. It then lives with what that group's authority deploys. Its catalog would still pin the version its application was built for, and its author would move that pin in a new release once the group's authority has moved. Sharing is not designed here, and nothing here stands in its way.

### 3. A fork is a set of entries with a name and a signer

An entry may carry a fork's name, such as `sb:chat`. A **fork** is the entries with one name and one signer. It lives in the same schema object as upstream, as a branch lives in a repository.

- **Ownership is per fork.** Only its signer can add to a fork, since another key's entries are another fork. Each owner keeps updating their own.
- **The name is a label.** It states the fork's intent, and it lets an entry be shown again as the statement that wrote it. Nothing resolves by it, since references are hashes.
- **A fork usually has a new name and a new key.** It may have only one of them: a schema that moves to a new key is a fork that keeps the name, and an author may fork their own schema under a new name.
- **Several forks can run together.** A group's authority may deploy two forks at once. They combine as concurrent schema updates do today, slot by slot.

An entry may also name a **base**: a version at or below it. It means "from here the schema is the state at my base, plus my rules". Everything else below the entry is discarded and never competes again.

The developer's source gains the fork's name:

```sql
IMPORT SCHEMA mb:chat VERSION '1.2.2';

ALTER SCHEMA mb:chat FORK TO sb:chat AS (
  ADD COLUMN messages.flagged boolean DEFAULT false
);
```

What rpack writes for it changes:

```sql
-- before (HIP-4): upstream signed again, the local change in the 1000+ range
ALTER SCHEMA mb:chat VERSION '1.2.2' AS ( ... );     -- imported, signed by the catalog key
ALTER SCHEMA mb:chat VERSION '1001.2.0' AS (         -- local patch for catalog 1.2.0
  ADD COLUMN messages.flagged boolean DEFAULT false
);

-- after: upstream's entries untouched, one entry for the local change, signed by the catalog key
ALTER SCHEMA mb:chat FORK TO sb:chat VERSION '1.2.3' BASE {#9c1f} AS (   -- base: mb:chat 1.2.2
  ADD COLUMN messages.flagged boolean DEFAULT false
);
```

One catalog, signed by the key sb, over five releases: adopting as it is, forking, following upstream while forked, and merging back.

| Catalog | The source says | Entry rpack writes, signed by sb | Group's pin | Schema in effect |
|---|---|---|---|---|
| 1.0.0 | import 1.1.0 | none | {1.1.0} | `mb:chat` 1.1.0 |
| 1.1.0 | import 1.1.0, `ALTER ... FORK TO` | F1 = `sb:chat` 1.1.1: the rules, on top of 1.1.0 | {F1} | `sb:chat` 1.1.1, on `mb:chat` 1.1.0 |
| 1.2.0 | import 1.2.2, `ALTER ... FORK TO` | F2 = `sb:chat` 1.2.3: base 1.2.2, the rules. F1 is discarded | {F2} | `sb:chat` 1.2.3, on `mb:chat` 1.2.2 |
| 1.3.0 | import 1.2.2, `ALTER` removed | R: base 1.2.2, no rules. F2 is discarded | {R} | `mb:chat` 1.2.2 |
| 1.4.0 | import 1.3.0 | none | {R, 1.3.0} | `mb:chat` 1.3.0 |

- **No reserved version range.** The fork's rules win because the entry comes after its base, not because of its number. A fork's numbers continue upstream's, and its name and signer tell the two apart: `sb:chat` 1.2.3 and `mb:chat` 1.2.3 are different entries.
- **Forking needs no decision up front.** Release 1.0.0 adopts upstream untouched, and 1.1.0 forks the same group with its data in place.
- **The fork ends.** R discards the fork's entries, so only upstream's are in effect. After R, the pin `{R, 1.3.0}` resolves to exactly the schema of `mb:chat` 1.3.0, as in a group that never forked, and needs no entry from the catalog. Today the same source needs a new patch at every upstream release that touches a slot the fork ever wrote.
- **Nothing is voided.** At every version below R the fork still applies, so a view of an older position reads what it always read. R is a later entry that sets the definitions to those of its base, as an update that undid each of the fork's rules would.
- **A merge needs a mergeable fork.** A merge is valid only when the fork's schema already has every table, column and foreign key that upstream has, unchanged. So a merge changes no data upstream knows: it hides what the fork added, and upstream's permission rules are back. A fork that dropped or reset something has to put it back first. HIP-36 gives it the ways to, and until then such a fork stays a fork.
- **Forks nest.** A base can be another fork's version: `tc:chat` builds on `sb:chat` 1.2.3, which builds on `mb:chat` 1.2.2. Merging back returns to the line below.

### 4. rpack and the registry

| | Today | Proposed |
|---|---|---|
| Schema repository | No key | `key`: the schema's author, who signs every entry |
| Schema pack | Unsigned steps, hashed by rpack | The schema's own signed entries |
| Import into a catalog | Create a copy, sign every step with the catalog key | Install the entries as they are |
| Local change | A patch entry in the 1000+ range | One fork entry with a base, signed by the catalog key |
| Registry | Any pack can take a schema name | A name keeps its schema id and the key that signs its releases |

No pack carries a signature of its own. An entry's signature covers its place in the history, so the signature on a version's top entry covers everything below it: signing the head is signing the version. A signature over the pack would add nothing, and it would be lost as soon as the entries are installed, or embedded in an application's pack beside entries by other authors.

### What stays the same

- The table group, the catalog and the database: `canDeploy`, catalog releases, `UPDATE CATALOG`, adoption and the deploy gate.
- The signature on every schema update, bound to its position.
- A group follows one schema object and only moves forward along it.
- How schema entries merge: per slot, the causally later write wins.
- Version numbers: they rise along every path of a schema's history, forks included.
- `target-schema.sql`, and `target-catalog.sql` apart from the fork's name.

### Decisions this proposal embeds

1. Every schema entry is signed by its author, the create included. `CREATORS` goes away on schemas. A schema has one author key, and a new key means a new schema or a fork that keeps the name.
2. A table group has one authority, its `canDeploy`. It decides which schema version the group runs, forks included. There is no second gate and no approval.
3. What keeps a database on its catalog is adoption, unchanged: a device follows a group only to versions that a deployed catalog release pins.
4. A fork lives in the upstream schema's own history, as the entries with one name and one signer. It is not a new schema object, and its name is a label.
5. Several forks can be deployed together. They combine as concurrent schema updates do today.
6. A merge is valid only when the fork already has everything upstream has, so a merge changes no data upstream knows. Putting back what a fork dropped or reset is HIP-36's subject.
7. Which schema entries a replica stores is HIP-35's subject. Until it lands a schema syncs whole, so a peer can add entries that every replica stores and no group runs.
8. A schema pack ships the schema's signed entries. No pack carries a signature of its own, and rpack's step hashes go away.
9. A fork shares upstream's version numbers, and its name and signer tell them apart.
10. Every schema id changes, and every id built on one, with no compatibility path. Nothing is deployed.

## Design

### Schema entries

| Payload | Removed | Added |
|---|---|---|
| `CreateRSchemaPayload` | `creators` | `author`, `authorKey`, `signature` |
| `SchemaUpdatePayload` | — | `authorKey`, `name?: string`, and `base?: json.Set`, a version of this schema |

Every entry carries its author's public key in `authorKey`, which must hash to `author`. So an entry verifies on its own, with no key list to look in.

The create is signed at the empty position, as a catalog's genesis is (`mvt/src/authorship.ts`). Its signer is the schema's **author**.

An update's **line** is its name together with its signer. An update with no `name` has the schema's name. The schema's **own line** is the schema's name with its author, and every other line is a fork. A `name` equal to the schema's is left out, which keeps one payload for one meaning.

An update at position `at` is valid when:

1. Its signature verifies with `authorKey`.
2. Its version is above every version at `at`, as today.
3. `base`, when present, is a non-empty minimal cover, every entry of it is at or below `at`, and it is not `at` itself. An entry directly on top of its base needs no `base`.
4. Its rules apply, in order, to the state at `base` when it has one, and to the state at `at` otherwise.
5. It changes something: it has rules, new parameters or a `base`. An entry with a `base` and no rules is a merge back.
6. If it has a base, it brings nothing back. It is not valid when a table or column is live in its resulting state and a drop of it, at or below the entry, does not causally precede its live add. Such a table or column would return holding old data, and a returning column would be missing from the rows written meanwhile. HIP-36 lifts this for a fork entry, never for a merge back.
7. If it is a merge back, it also adopts no foreign key: every foreign key in its resulting state is already in the state it is written on. A fork that changed a foreign key sets it back in an entry of its own, and the rows that break it are deleted at that deploy, in plain sight.

No rule depends on who signs. The check that the author is a creator (`rdb/src/rschema/validate_ops.ts:87`) is removed, and a line needs no check: an entry is on a line because it carries that name and that key's signature.

### Resolving a schema

An entry with a base **discards** the entries strictly below it that are not at or below its base.

- **Live entries.** Walk the entries with a base from the top of the position down. Such an entry is in effect unless one already in effect discards it. An entry is live unless an entry in effect discards it.
- **Resolution.** Only live entries write slots. The rules of an entry with a base are ordinary writes at that entry. Everything else in `resolveSchemaState` is as today, so the schema is still a function of the position alone.
- **Several forks.** Forks written apart are concurrent, and combine as concurrent entries do today: per slot the causally later write wins, then the higher version, then the entry hash. An entry with a base that is written on top of another fork, and leaves it out of its base, discards it. That is how a fork is dropped from a group that ran it.
- **Incarnations.** A discarded entry counts for nothing, its drops included: the drop generation of a birth write counts the live tombstones that causally precede it. Two things follow. A version with no live fork entry resolves exactly as upstream's own version does, incarnation ids included. And a fork that is written again on a new base keeps the incarnations it had, so its own columns keep their data from one release to the next.
- **Provenance.** `RSchemaView` reports the schema's author and the live entries that write something, lowest first, each with its line and its version. A version is the schema's own line when all of them are on it. Whether it is also a published release is the registry's to say, by the entry hash.

What a merge back does, by what the fork had done:

| The fork had | After the merge back |
|---|---|
| added a column or a table | it is hidden, and its data stays in the history |
| changed permission rules or concurrent deletes | upstream's values, from the merge on |
| changed a foreign key | the merge is refused until the fork has upstream's again (rule 7 above) |
| deployed a foreign key that deleted rows | the rows stay deleted |
| left a table or column alone | unchanged, data kept |
| dropped or reset a table or column of upstream's | the merge is refused (rule 6 above) |

Two readers assume a slot changes only where a new entry writes it, and both must also count the slots written by entries a new entry discards:

- `slotsWrittenBetween` (`rdb/src/rschema/resolve.ts:268`), which the touch rule uses through `schemaSlotsBetween` (`rdb/src/rtable_group/group.ts:439`).
- The schema delta's candidate tables (`rdb/src/rschema/delta.ts`).

### Table groups, catalogs and databases

Their payloads and their validation do not change.

- **A deploy** is valid when `canDeploy` accepts its author, as today (`rdb/src/rtable_group/payload.ts:121`). The version it names may now hold entries by any key.
- **`UPDATE CATALOG`** stays what it is (`rdb/src/rdb/catalog_update.ts`): the group deploys, each checked by its own group, and then the database's `update-catalog` entry. That entry records which release the database follows. It moves no group.
- **Adoption** reads that record (`rdb/src/rdb/adoption.ts`). It admits, into each group's deploy gate, the versions pinned by the deployed releases in the device's range. A synced deploy to any other version waits. So a deploy outside the catalog is valid, and it is held at every device until that device's policy admits its version.

### C-SQL

- `CREATE SCHEMA` loses `CREATORS` and becomes a signed statement: it takes `BY` and chooses its signing identity as the other signed statements do.
- `ALTER SCHEMA <name> [FORK TO <fork name>] [VERSION '<v>'] [BASE <version>] ... AS (...)`. `BASE` takes a version as `AT` does. `FORK TO` puts the entry on that fork, under the signer's key.
- The language asks for `FORK TO` whenever the signer is not the schema's author, so nobody forks by accident. `FORK TO` with the schema's own name keeps the name.
- Reverse rendering shows an entry with its `FORK TO` and its signer, so the statement that wrote an entry can be read back from it.
- The runtime's suggestion for a rejected `ALTER SCHEMA` (`rdb_runtime/src/session/authz_suggest.ts:402`) changes: the statement is refused only when the signer is not the author and it has no `FORK TO`, and the suggestion is to add one.

### rpack

- **Schema repositories** set `key` in `rpack.json`. It is the schema's author: `rpack release` signs the create and each new entry with it. `target-schema.sql` names no signer.
- **A schema release file** carries the schema object as a catalog release file carries it:

  ```
  { format: 2,
    manifest: { kind: 'schema', name, schema, version, release, parents, note? },
    objects:  [ { id, create, entries: [ { hash, prevs, payload } ] } ] }
  ```

  `release` is an entry hash. `steps`, `schemaStepHash` and the mapping between steps and entries are removed. `rpack.json` locks entry hashes under `released` and `imports`.
- **`rpack verify`** installs the object in a fresh replica, which checks every signature, and checks the manifest. The manifest's name is the released entry's name, and `verify` reports its signer.
- **`rpack publish`** refuses a release whose schema id or signer differs from the name's other releases, as it refuses another catalog id today. `index.json` lists both. With `--force` it takes the new signer, which is how a schema moves to a new key.
- **`rpack import`** verifies the pack, vendors it, and locks the entry hash, the schema id and the signer. A later import of the same name under another id or signer is refused without `--force`.
- **A release that imports a schema** installs its entries as they are. Then, for each imported schema:
  - The pin never moves back, so it starts as the parents' pin together with the imported versions.
  - With no `ALTER SCHEMA`, that pin is kept when its definitions are those of the imported versions alone. Otherwise rpack writes an entry on top of it with the imported versions as its base and no rules, and pins that entry.
  - With an `ALTER SCHEMA`, rpack writes one fork entry on top of it, with the imported versions as its base, the statement's rules and its `FORK TO` name, and pins that entry. The base is left out when it is the whole position. rpack writes nothing when the pin already has those definitions and that name.
  - The entries rpack writes are signed with the release's key. `FORK TO` is required on an `ALTER SCHEMA` of an imported schema, whatever the key: a catalog never extends an imported schema's own line.
  - The entry's version is the next patch above the highest version at its position. Tools show a fork entry by its name, its version and its base, as "`sb:chat` 1.2.3, on `mb:chat` 1.2.2".
  - The draft reports what the move drops or resets, from the two resolved states, and still warns when a newly imported version changes a slot the local rules also write. It refuses a release whose source would bring back something the fork had dropped or reset, and names it.
- **Removed:** creating imported schemas again and signing their steps, the checks that the release key is a schema creator (`rpack/src/draft.ts:327`, `:626`), and the patch version range.

### The registry

`mb:user` and `mb:chat` are created and released again under the memoblocks key, and `chat_server` is released again on them. The registry's rule that the prefix names who signs becomes checkable per name: a name keeps its schema id and the key that signs its releases. For `mb:chat` that key is the schema's author. A schema that moves to a new key is released as a fork that keeps the name, and the registry takes the new key with `--force`. Tying a whole prefix to a key is still future work.

## Why it is sound

- **The group's authority gains a choice, and devices keep theirs.** Today `canDeploy` moves a group among the entries its schema's creators signed. After this change it moves the group to any version. A device still takes a group only to versions pinned by releases its database deployed, so no device that keeps the default policy applies a deploy outside the catalog. A deployer can already hold devices back the same way, by deploying a release outside their range.
- **Groups stay autonomous.** A deploy is checked against the deploy, the group's create payload and the schema object, as today.
- **The delta bound's assumptions hold.** Deploys are never void and stay monotone, the schema at a version does not depend on a horizon, and the rows a deploy deletes are fixed when it is appended (A4 and A5 in `rdb/INCREMENTAL_DELTA_BOUND.md`). A merge back is a deploy that changes definitions, as any deploy does, and it brings no incarnation back (rule 6).
- **Discarding is not voiding.** Voiding lets later or concurrent entries change the verdict on an entry already in the past. An entry here is discarded only by an entry above it, so whether it counts at a version is decided by that version's own history. A4 says the schema fold has no liveness filter. It now has one, and A4's wording changes, but the filter reads nothing outside the position, which is what the bound relies on.
- **Nothing comes back.** An entry with a base cannot bring back a table or column that a discarded entry had dropped. A merge back also adopts no foreign key. So no merge makes old data reappear, deletes a row, or leaves a row without a value its schema requires.
- **Provenance cannot be claimed falsely.** Every entry verifies against its author's key, the create included, so the first version's tables are the author's too. A version reports as the schema's own line only when the author signed every live entry that writes something. A fork's name is a label and proves nothing: what an entry proves is its signer.
- **An entry nobody deployed changes no view.** A view reads the entries at or below a pinned version. An entry outside every pin costs storage until HIP-35, and nothing else.
- **Liveness is well defined.** An entry only discards entries below it, so walking down from the top decides every entry once.

## Changes

In the order they land. The first step changes every id.

1. **Schema entries signed by any key.**
   - `rdb/src/rschema`: `payload.ts` (the signed create, `authorKey`), `validate.ts`, `validate_ops.ts`, `rschema.ts`, `view.ts`, `interfaces.ts`.
   - `rdb_lang`: `BY` in place of `CREATORS` on `CREATE SCHEMA`, in the parser, binder, compiler and reverse rendering. `rdb_runtime`: `authz_suggest.ts`.
   - rpack keeps working on HIP-4's entries in this step: it imports the author's object as it is and signs its patches with the catalog key.
2. **Fork entries: a name and a base.** `rdb/src/rschema`: `payload.ts`, `validate_ops.ts`, `resolve.ts`, `delta.ts`, `view.ts`. `rdb_lang`: `FORK TO` and `BASE`, in the parser, binder, compiler and reverse rendering.
3. **rpack.** `format.ts`, `schema_pack.ts`, `verify.ts`, `source.ts`, `draft.ts`, `produce.ts`, `released.ts`, `model.ts`, `format_draft.ts`, `write_source.ts`, `registry.ts`, `commands.ts`, `keys.ts`. `rdb_tools`: the `rpack` command.
4. **The registry and the docs.** The memoblocks packs are released again. The module docs take over the description. HIP-4 becomes superseded, and so do sections 4.2 to 4.4 of HIP-3.

HIP-32 also changes every id. Landing step 1 together with it breaks ids once.

## Tests

- **Schema.** A create with a wrong signature is refused. An update by any key verifies with its own key. `base` validation. Resolution over one line, a merge back, a second fork after a merge back, a fork of a fork, two forks written apart, and one fork dropped by an entry written on top of both. The provenance report at each of those versions. A fork entry renders back to its `ALTER SCHEMA ... FORK TO`. A vector for each row of the merge-back table, with incarnation ids. After a merge back the resolved state equals upstream's, incarnation ids included. A fork that resets a column keeps that column's incarnation when it is written again on a new base. An entry with a base that would bring back a dropped or reset table or column is refused. A merge back over a fork that had changed a foreign key is refused, and accepted after a fork entry sets it back.
- **Group and database.** A deploy to a version that holds a fork entry is accepted when `canDeploy` accepts the deployer and refused when it does not. A device holds a deploy to a version no deployed release pins, and applies it once the version is admitted.
- **Delta and projection.** A merge back reports the fork's own tables and columns as dropped, and the projection removes them. The touch rule sees a slot that changed only because its writer was discarded.
- **rpack.** The five-release table in part 3, end to end, with the group's rows and the provenance report checked at each step. Two catalogs that import one schema hold the same id and the same entries. A pack with a wrongly signed entry fails `verify` and `import`. `publish` refuses another schema id or another signer under a name, and takes a new signer with `--force`. An `ALTER SCHEMA` of an imported schema without `FORK TO` is refused, also when the release key is the schema's author.

## Considered and not taken

- **Keep creators as the only writers, and let catalogs adopt the author's schema object as it is.** One id everywhere and nothing else to change, but a catalog could then never change the schema of a group it already has. That is too hard a choice to ask of an application developer up front.
- **A second gate on the group, with a signed approval on every deploy.** An earlier draft of this HIP, under the names `schemaKeys`, `canAlter` and `canApprove`. It split one role in two. Whoever may deploy to a group decides its schema, and a database already follows its catalog through adoption, which holds back a version no release pins. The gate repeated that check inside validation, and it cost a new kind of signature, new fields on the group, the deploy and the catalog change, and a second rule to rotate.
- **One owner for the whole schema, changing at a fork entry.** An earlier draft of this HIP, with a rule that an entry without a name is signed by the current owner. Ownership is per fork. A fork is the entries of one name and one signer, so no rule is needed, and two forks can be live at once.
- **A fork as a new schema object that the group moves to.** Each object would keep its creators as its only writers and sync whole, so HIP-35 would not be needed. It is not taken for two reasons.
  - A group follows one schema history. Its schema ref is fixed at creation and read in seven files of `rdb/src`, a deploy is a move forward along that one history (`rdb/src/rtable_group/validate_ops.ts:601`, A5), and a catalog's group definition fixes the same ref (`rdb/src/rcatalog/validate_ops.ts:684`).
  - Two release lines deployed at once merge as the union of two versions of one history. Versions of two objects have no such merge.
- **Letting a merge bring back what a fork dropped or reset, in this HIP.** What comes back, and what the rows written meanwhile read, is a design of its own (HIP-36). Rule 6 keeps this HIP sound without it, and keeps every group out of a state that HIP-36 would have to repair.
- **Unsigned schema entries, with the author's signature on the pack.** An earlier draft of this HIP. The signature is lost once the entries are installed or embedded in another pack, so a replica could not tell whose schema it runs.
- **Keep `creators`, as the list of keys whose entries are the schema's own line.** The list has no access to grant any more, and it never proved who wrote the create. A signed create does both jobs with one key. One key per author is enough for now: a new key means a new schema, or a fork that keeps the name.
- **No name in a fork's entries, with the signer alone marking the fork.** An earlier draft of this HIP. A name states the fork's intent, and with the name in the payload an entry can be shown again as the statement that wrote it. Without one, a key could not fork its own schema.
- **A fork's name that must differ from the schema's own.** It would rule out the move to a new key. The name is a label, so rdb checks only that it is a valid schema name.
- **A version range or a version space of their own for forks.** A range is HIP-4's 1000+ tier again. A separate space breaks the rule that versions rise along every path, which validation relies on (`rdb/src/rschema/validate_ops.ts:94`). The fork's name and signer do the job.
- **Sign schema packs and keep the private copy.** It is the smallest change and gives provenance, but the ids still differ per signer and a fork still cannot end.
- **Mark the fork as resolved on the deploy, not in a schema entry.** It would make the schema depend on more than the pinned version, which the catalog's checks and the delta bound rely on.
- **Make the 1000+ range a rule of rdb.** It keeps the fork winning forever, which is the problem.
- **Adopt upstream's minor versions automatically.** There is no path for a new version to reach a database except through a deploy by the group's authority. It would also let the schema's author change permission rules in every database that follows.
- **A switch between following upstream and pinning it.** A version reaches a group only when its authority deploys it, so there is nothing to switch.
- **Among concurrent entries with a base, the highest wins whole.** It gives one coherent local difference, but it silently drops a hotfix release deployed beside a newer line, and it would stop two forks from running together. This HIP keeps today's rule for concurrent lines: both contribute, slot by slot.

## Open questions

1. **Forks at other levels.** A database leaves its catalog's release line when its groups' authority deploys a version no release pins. That is valid under this HIP. What is missing is on the device: an adoption policy that admits such a version. A catalog continued by another key has no path at all, since a database is bound to one catalog and a catalog to its creators.
2. **Shared groups.** A database that shares a group binds it by its hash and does not create it, and the group's own authority deploys to it. The binding database's catalog pins the version its application was built for, and never deploys it. The direction being worked out, none of it part of this HIP:
   - **A database update would depend on its groups.** Today `update-catalog` depends only on the catalog release (`rdb/src/rdb/rdb.ts:497`). It would also name, for each member group, a position where the group already runs the pinned version. A database then cannot follow a release ahead of a group it does not control.
   - **The deploy gate would be fed from the catalog.** Today a device's gate admits the versions pinned by releases its database has deployed (`rdb/src/rdb/adoption.ts`), so a deploy waits for `update-catalog`. With the dependency above, each would wait for the other. Admitting the versions pinned by the catalog's releases in the device's range breaks that cycle.
   - **A dependent that is not ready holds back by itself.** Its devices do not apply the deploy until its own catalog pins that version. The group's authority does not wait for it, and cannot know who is ready, since catalogs do not observe each other.
   - **A dependent that cannot follow** needs a group of its own, which is a fork at the group level (question 1). A schema fork does not help it, since the group still runs one version.
   - **A range on the binding** could let compatible updates through without a release from each dependent.
3. **Published forks.** A fork that others import works in this model, since a base can be a fork's version. The registry would list the fork's name on the same schema id, under the fork's signer. rpack cannot author one yet: a schema repository holds a single `CREATE SCHEMA` and cannot import a schema (`rpack/src/schema_pack.ts:72`).
4. **Parameters in an entry with a base.** HIP-4 forbade them in patches because a declared parameter could never be removed. A discarded entry's parameters are gone, so the restriction could be lifted.
