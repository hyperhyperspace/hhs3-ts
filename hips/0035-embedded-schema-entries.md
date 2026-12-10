# HIP-35: Schema entries embedded in the entries that pin them

- **Type:** design
- **Status:** draft
- **Modules:** rdb, mvt, sync, rpack, rdb_lang
- **Requires:** —
- **Superseded by:** —
- **Implemented in:** —
- **Code references:** to the tree at `95fd20b`

## Summary

A schema stops being synced as an object of its own. The entries that pin a schema version embed the schema entries that version needs: a catalog's create, a catalog release, and a table group's deploy. A replica that receives one checks its author, saves the embedded entries to the schema's DAG, and then validates it as today. So a replica stores a schema entry only when the creators of a catalog it follows, or the authority of a group it follows, pinned a version that includes it. This closes the gap HIP-34 leaves open, where anyone may add an entry to a schema and every replica would store it. The schema object and the sync protocol do not change.

## Why

HIP-34 lets anyone add a signed entry to a schema. Such an entry binds nobody until a group's authority deploys it, but every replica would still store it:

- A database opens a sync session for each schema its catalog and groups use (`rdb/src/rdb/rdb.ts:779`).
- A session fetches every entry a peer advertises (`sync/src/synchronizer.ts:556`), and after HIP-34 a schema accepts any entry with a valid signature.

So one peer could fill the schema of every replica it syncs with. HIP-34 records this as its decision 7.

HIP-34 also gives a schema one id for every application. Sessions are opened per object id, so the session for `mb:chat` would use a topic shared by every database that uses it.

Both problems come from syncing a schema apart from the entries that say which of its versions matter.

## The proposal

This section is the whole proposal. The sections after it are detail.

### 1. The entries that pin a schema version embed its entries

Three kinds of entry pin a schema version. This HIP calls them **pinning entries**.

| Pinning entry | It is an entry of | The version it pins | Who can write it |
|---|---|---|---|
| Catalog create | a catalog | the first version of each group it defines | the catalog's creators |
| Catalog release | a catalog | the version of each group it adds or moves | the catalog's creators |
| Deploy | a table group | the version the group moves to | whoever the group's `canDeploy` accepts |

Each gains a field, `schemaEntries`, with the schema entries its version needs. A replica saves them to the schema's DAG when the pinning entry arrives.

```
A group runs mb:chat 1.1.0. Its authority deploys 1.2.3.

today      deploy { version: {1.2.3}, author, signature, ... }
           The replica holds the deploy until the schema's own sync session has brought 1.2.3.

proposed   deploy { version: {1.2.3}, author, signature, ...,
                    schemaEntries: [ 1.2.0, 1.2.1, 1.2.2, 1.2.3 ] }
           The replica saves the four entries to the schema's DAG, then validates the deploy.
```

A group's own create is not a pinning entry. Each device computes it from the catalog, so the catalog entry that defines the group has already delivered the group's first version.

### 2. A pinning entry embeds exactly what is new to its own history

**A pinning entry embeds the schema entries at or below the version it pins, except those at or below a version that an earlier entry of the same catalog, or of the same group, already pinned.**

- **Nothing is skipped.** In the example nobody ever deployed 1.2.0, 1.2.1 or 1.2.2. The deploy to 1.2.3 embeds all four entries, since 1.2.3 cannot be saved without the entries below it.
- **Nothing is repeated along one history.** A replica applies a pinning entry only after the entries below it, and each of those delivered its own part. So the replica already holds everything the rule leaves out.
- **The first pin of a schema embeds the schema's create.** That is how a replica comes to have the schema object.
- **The list is exact and has one order.** An entry with a missing, extra or misplaced schema entry is invalid on every replica, whatever schema entries that replica happens to hold.

The catalog of HIP-34's example, over its five releases:

| Catalog | The group's pin | The release embeds |
|---|---|---|
| 1.0.0, the create | {1.1.0} | `mb:chat`'s create and every entry up to 1.1.0 |
| 1.1.0 | {F1}, the fork on 1.1.0 | F1 |
| 1.2.0 | {F2}, the fork on 1.2.2 | upstream's entries above 1.1.0 up to 1.2.2, and F2 |
| 1.3.0 | {R}, the merge | R |
| 1.4.0 | {R, 1.3.0} | upstream's entries above 1.2.2 up to 1.3.0 |

The deploy that takes the group to each release embeds the same entries as the release, because the group's history has pinned the same versions. So a schema entry is stored up to three times: in the schema's DAG, in the catalog, and in each group that ran it. Schema entries are small: all of `mb:chat` 1.0.0 is about 2 KB.

### 3. A replica saves them when the pinning entry arrives, after checking its author

Saving comes before the replica waits for anything else the entry depends on. What it checks first reads only the pinning entry and the history below it:

| Pinning entry | Checked before its schema entries are saved |
|---|---|
| Catalog create | It hashes to the catalog id the database names, and one of the creators it lists signed it |
| Catalog release | One of the catalog's creators signed it |
| Deploy | Its signature verifies, and the group's `canDeploy` accepts its author at the deploy's position |

- **Only an accepted author gets schema entries stored.** A forged release or deploy is rejected before anything is saved.
- **The schema still checks every entry.** Each embedded entry goes through the schema's own validation as it is saved. The schema's DAG holds only what it would have accepted from sync.
- **A deploy the device holds back still delivers.** A deploy to a version the device has not adopted waits, as today. Its schema entries are saved first, so they are there when the device's policy admits the version.
- **Local writes are unchanged.** A developer still writes schema entries straight into the local schema, before any release pins them.

### 4. Schemas are not synced

| | Today | Proposed |
|---|---|---|
| How a device learns that a schema exists | The catalog's first pins, and `declare` entries | The pinning entry that embeds its create |
| The schema's create | Fetched from peers by its id | Embedded |
| The schema's entries | A sync session per schema, which follows every peer | Embedded |
| A release or deploy that arrives before its schema entries | Waits for the schema's session | Cannot happen |
| `declare` entries in a catalog | Required before a release that uses a new schema | Removed |

An entry that someone adds to a schema and nobody pins stays on the replica where it was written. There is no session to offer it, and no topic to offer it on.

### What stays the same

- The schema object: its id, its DAG, and how its entries are validated and resolved. HIP-34's changes to it are independent of this HIP.
- The sync protocol: its messages, its sessions, and how an entry waits for what it depends on. The synchronizer gains one call to the object, before it checks an entry's dependencies.
- Who has authority: a catalog's creators over its releases, `canDeploy` over a group.
- What a release and a deploy mean, adoption, and the deploy gate.
- C-SQL. No statement changes. The field is filled when a release or a deploy is written, from the writer's own schema.
- Release files. They still list the schemas beside the catalog (open question 3).

### Decisions this proposal embeds

1. Schema entries travel inside the entries that pin them, and a schema has no sync session.
2. The catalog embeds too, not only deploys. A group's create is computed from the catalog, and a catalog entry is validated against the schemas at the versions it pins, so a device needs them before any group exists.
3. Deploys embed as well, although today the catalog's copy always arrives first: a device applies a deploy only to a version that a deployed release pins, and that release has delivered it. Embedding in the deploy lets a deploy outside the catalog, which HIP-34 makes valid, deliver its own version.
4. A pinning entry embeds exactly what is new to its own history, in one order. A list that is merely sufficient is not accepted.
5. A replica saves embedded entries before it waits for the entry's dependencies, and after it has checked the entry's author.
6. A deploy that a device holds back still gets its schema entries stored on that device.
7. A schema entry is stored in the schema's DAG and again in every pinning entry that embedded it.
8. `declare` entries are removed from catalogs.
9. Every catalog id changes, and every deploy, with no compatibility path. Nothing is deployed.

## Design

### Background

- **Schema, entry, version.** A schema is an object with its own DAG of entries: a create and updates. A **version** is a set of entry hashes, and it stands for those entries and every entry below them. "At or below a version" means in that set or reachable from it through predecessors.
- **Pin.** To pin a version is to name it as the version a group runs. A catalog's create and its releases pin a version for each group they define or move. A deploy pins the version its group moves to.
- **Catalog.** A developer's object: a create, which is also the first release, followed by releases. Every entry is signed by one of the creators the create lists. A release's parents are the latest releases below it.
- **Table group.** Its create is not sent between devices. Each device computes it from the catalog release that defines the group (`rdb/src/rdb/instantiate.ts`). A **deploy** is the group's entry that moves it to a new schema version, and the group's `canDeploy` says who may write one.
- **Adoption and the deploy gate.** A device applies a synced deploy only to a version it has adopted. By default it adopts the versions pinned by the catalog releases its database has deployed, within the device's adoption range (`rdb/src/rdb/adoption.ts`). Until then the deploy waits.
- **Dependencies.** An entry can name entries of other objects that must be present before it is validated. The synchronizer holds it until they are (`sync/src/synchronizer.ts:1267`). Today a release and a deploy name the schema hashes they pin this way, and nothing but the schema's own session brings them.

### The flow

```
write(e, at position p):                      # on the author's replica
    for each schema S that e pins, at version T:
        B = what the entries below p already pin for S
        e.schemaEntries for S = the entries at or below T and not at or below B, predecessors first

receive(e, at position p):                    # sync, an object created from a fetched create, a release file being installed
    wait for e's predecessors                 # as today
    if e is a pinning entry:                  # the save step
        check e's author                      # "The author check"
        check the list is what e must embed   # "What an entry must embed"
        for each embedded entry, in order:    # "Saving"
            skip it if the schema holds it
            otherwise the schema validates it and appends it
        a failure of any of these rejects e
    wait for e's dependencies                 # as today: the deploy gate, bound groups
    validate e                                # as today, plus the two checks above
    append e
```

### The field

- A deploy gains `schemaEntries?: { prevs, payload }[]`, for the group's schema.
- A catalog create and a catalog release gain `schemaEntries?: { [schema id]: { prevs, payload }[] }`, since they can pin several schemas.
- `prevs` is the schema entry's predecessors and `payload` is its payload, verbatim, with its signature. The entry's hash is not recorded. The replica computes it.
- The field is left out when the list is empty, which keeps one payload for one meaning.
- The list is bounded, as every list in a payload is. The bound is open question 2.
- An embedded payload sits three or four levels deeper than it does in the schema. Payloads may nest 128 levels (`json/src/normalize.ts:54`), and a schema payload nests far less, since its expressions are capped at 16 (`rdb/src/rschema/validate.ts:28`).

### What an entry must embed

For a pinning entry at position `p`, and each schema it pins:

- **T** is the version it pins. A catalog entry that pins several versions of one schema, for several groups, takes them together.
- **B** is what its own history already pinned:
  - for a deploy, the group's schema version at `p`: the version in the group's create, together with every deploy at or below `p`;
  - for a catalog entry, the versions that the catalog entries below `p` pin for that schema. It is empty for the create, and for a schema the catalog has not used before.
- **The entry embeds every schema entry at or below T that is not at or below B.** When B is empty that includes the schema's create.
- **The order** puts every entry after its predecessors. Among the entries whose predecessors are already placed, the lowest hash goes first.

A catalog's pins only move forward (`rdb/src/rcatalog/validate_ops.ts:699`), so B for a catalog entry is what its parents' states pin.

A replica checks the list from the list itself and the schema history at B, which it holds:

1. No embedded entry is at or below B.
2. Each embedded entry's predecessors are earlier in the list, or at or below B.
3. Each hash of T is in the list, or at or below B.
4. Every embedded entry is at or below T.
5. The order is the one above.

The check never asks whether the replica happens to hold an entry for some other reason. A list that leaves out an entry is refused even on a replica that holds that entry, so every replica gives the same answer.

Embedding follows predecessors, not what is in effect. A fork entry that HIP-34 calls discarded is still below the entries written on top of it, and it is embedded like any other.

### The author check

The checks in part 3 of the proposal. Each is already part of the entry's validation today:

- A catalog's create payload is fetched by the catalog id that the database's create names, and its hash is checked against that id. The create is signed at the empty position by one of the creators it lists.
- A release is signed by one of those creators.
- A deploy's signature is verified with a key from the group's identity provider or from the keys the group embeds, and `canDeploy` is evaluated for that author at the deploy's position. A group with no `canDeploy` accepts any deploy, and so any deploy to it may deliver schema entries. That is the group's own setting.

Today a deploy's validation reads the schema at the target version before it checks the signature (`rdb/src/rtable_group/validate_ops.ts:701`, then `:712` and `:720`). The signature and `canDeploy` read only the deploy and the group at the deploy's position, so they move in front.

### Saving

- For each embedded entry, in order: if the schema holds it, skip it. Otherwise the schema validates it at its predecessors and appends it, exactly as the synchronizer does for an entry it received.
- When the schema object is missing, the first embedded entry is its create, and the object is created from it. Its hash must be the schema id the pinning entry names.
- An embedded entry the schema refuses makes the pinning entry invalid.
- Saves to one schema run one at a time. Two pinning entries with the same schema entries can arrive at once, in the sessions of the catalog and of a group.
- Entries saved for a pinning entry that later fails validation for another reason stay in the schema. An accepted author vouched for them, and they change no view.

### Where the save step runs

- **Sync.** Once an entry's predecessors are present, and before its dependencies are checked. It runs once per entry. A failure rejects the entry, and a throw defers it, as a throw from validation does today.
- **An object created from a fetched create payload.** Before its creation dependencies are checked. This is how a device that joins a database gets the schemas its catalog starts from.
- **A release file being installed.** Before each catalog entry is validated.
- **A local write.** Nothing is saved: the author filled the list from its own schema.

The dependencies a release and a deploy declare do not change. They still name the schema hashes they pin, and the save step is what now makes those hashes present.

Validation of a pinning entry includes the author check and the list check, so an entry's validity does not depend on the save step having run.

### The database's reconcile pass

The pass that keeps a database's objects present and syncing (`rdb/src/rdb/rdb.ts`) no longer fetches a schema's create, waits for a schema to advance, or opens a session for a schema. A schema object appears when a pinning entry is saved. The pass still creates each group's deploy gate from the group's schema id.

### `declare` entries

A `declare` entry names schemas that later releases will use, so that a database fetches them before the release that needs them is validated (`rdb/src/rcatalog/payload.ts`). With embedding, the release that first uses a schema carries its create.

- The entry kind is removed, with the rule that a release may only use a schema that the create pins or an entry below declares.
- "The schemas a catalog uses at a version" becomes the schemas its releases at or below that version pin. C-SQL's dump reads that list (`rdb_lang/src/reverse/dump.ts:206`).

## Why it is sound

- **A replica always holds what a pinning entry leaves out.** It appends an entry only after the entries below it in the same catalog or group. Each of those saved what it embedded, and together they cover everything at or below B. For a group, the version in its create is covered by the catalog entry that defined the group, and the group is still created only once that version is present.
- **Validity is the same on every replica.** The author check reads the pinning entry and the history below it. The list check reads the list and the schema history at B. Neither reads anything a replica holds for another reason.
- **Nothing reaches a schema without an author its catalog or group accepts.** The author check runs before any entry is saved, and it is the check validation makes. Those authors can make replicas store data anyway, in the catalog or in the group itself.
- **The schema is still its own judge.** Every entry enters its DAG through its own validation, whether it was embedded or written locally.
- **No view changes.** A view reads a schema at a pinned version. Embedded copies are read only by the save step.
- **The deploy gate keeps working.** Admitting a version reads the schema entries of that version (`rdb/src/rdeploy_gate/rdeploy_gate.ts:170`). They are present: the release that made the device adopt the version embedded them, and so did the deploy that is waiting.
- **A crash between saving and appending loses nothing.** The pinning entry arrives again, and saving skips what the schema already holds.
- **Nothing needs the schema's own session.** Every reader of a schema reads it at a version that a catalog entry or a deploy pinned, and that entry delivered it.

## Changes

In the order they land. Step 2 changes every catalog id, and step 3 every deploy.

1. **The save step.**
   - `mvt/src/mvt.ts`: an optional `saveEmbedded(payload, at)` on `RObject`, and its counterpart for a create payload on `RObjectFactory`, beside `extractForeignDeps` and `extractCreationForeignDeps`.
   - `sync/src/synchronizer.ts`: the call, before the dependency check, once per entry.
   - `rdb/src/rschema/embedded.ts`, new: build the list for a version and a base, check a list, save a list.
2. **Catalogs.** `rdb/src/rcatalog`: `payload.ts` (the field, `declare` removed), `rcatalog.ts` (`create`, `release` and `publishRelease` fill the field, and the save step), `validate.ts`, `validate_ops.ts`, `resolve.ts`, `interfaces.ts`.
3. **Table groups.** `rdb/src/rtable_group`: `payload.ts`, `group.ts` (`prepareDeploy` fills the field, and the save step), `validate_ops.ts` (`validateDeploy`: the author check in front, the list check).
4. **The database.** `rdb/src/rdb/rdb.ts`: the reconcile pass and the creation of an object from a fetched create payload.
5. **Tools.** `rpack/src/install.ts` runs the save step, and `rpack/src/verify.ts` stops counting `declare` entries. `rdb_lang/src/exec/execute.ts`, `reverse/dump.ts` and `reverse/render.ts` lose `declare`.
6. **Vectors and docs.** The golden vectors of catalogs, deploys and instantiation. The module docs take over the description: `rdb/README.md`, `sync/README.md` and `sync/SPECS.md` section 5, `rpack/IMPLEMENTATION.md`.

HIP-32 and step 1 of HIP-34 also change every id. Landing steps 2 and 3 with them breaks ids once.

## Tests

- **Catalog.** A create that pins a schema embeds the schema's create and its history. A replica with no schema objects creates the catalog from that payload and ends with each schema at its pinned version. Each release of the five-release table embeds what the table says. A release with a missing entry, an extra entry, an entry its history already pinned, or the wrong order is refused, also on a replica that already holds every schema entry. A release that uses a new schema is accepted with no `declare` before it.
- **Table group.** A deploy across versions nobody deployed embeds all of them. Two deploys written at one position each embed the difference from that position, and the second to arrive skips what the first saved. A deploy with a bad signature, or one `canDeploy` refuses, is rejected and saves nothing. A deploy to a version the device has not adopted saves its entries and waits.
- **Database.** A device that joins with no schema objects ends with every group at its version, and it never opens a session for a schema. A peer adds an entry to a schema on its own replica, and no other replica stores it. A database update that adds a group delivers that group's schema through the release.
- **Sync.** The save step runs once per entry, after its predecessors and before its dependencies. A failure rejects the entry and a throw defers it.
- **Tools.** A release file installs into an empty replica. A release that introduces a schema writes no `declare`.
- **Vectors.** The embedded list of a create, a release and a deploy, with its order.

## Considered and not taken

- **Sync a schema by reference.** HIP-34's earlier draft: the schema keeps its session, and the session fetches only entries at or below a hash that a checked release or deploy names. It stores each entry once. It is not taken for three reasons.
  - The entry that names the hashes has never been applied, since an applied one already has what it depends on. It waits, unvalidated, in the sync session of another object. The schema's session would have to read other sessions' waiting entries, check them in part, and keep a set of wanted hashes shared between sessions.
  - The synchronizer keeps any header a peer sends with a correct hash (`sync/src/synchronizer.ts:758`). A session that must take nothing else would also have to check that each header descends from what it asked for.
  - The schema's topic would still be shared by every database that uses the schema.

  Embedding needs the early author check from that design, and nothing else from it.
- **Only the catalog embeds.** It is enough today, by decision 3. It is not taken because a deploy outside the catalog would then have no way to deliver its version, and HIP-34 puts the authority over a group's schema in the group. The cost of keeping deploys in is one more copy of each entry.
- **Save when the pinning entry is validated**, after its dependencies. A deploy the device holds back would then deliver nothing. A policy that adopts a version from outside the catalog needs the schema entries first, because admitting a version reads them.
- **Validate against the embedded entries without saving them, and save on append.** It would store nothing for a pinning entry that turns out invalid. It needs schema resolution over a DAG plus loose entries, and what it avoids storing came from an accepted author.
- **Accept any list that is sufficient.** Whether a list is sufficient depends on what a replica happens to hold, so two replicas could disagree on an entry's validity.
- **Keep the schema's session as a fallback.** It brings back the problem this HIP removes.
- **Keep `declare`.** Nothing would read it.
- **Embed in a group's create.** The create is computed from the catalog on each device, and the schema's history would become part of the group's id. The catalog entry that defines the group already delivers that version.

## Open questions

1. **A group bound from another database.** HIP-34's direction for shared groups has a database bind an existing group by its hash, so the group's create is fetched from peers and not computed. The binding catalog would pin a version for that group, and by the rule here its entry embeds that version's whole history, which covers the version in the group's create. This holds only if a binding catalog always pins a version for the groups it binds.
2. **The bound on the list.** The first pin of a schema embeds its whole history in one entry. That is about 2 KB for `mb:chat` today, and it grows with every release of the schema. Which bound, and what a catalog does with a schema whose history exceeds it, is not decided.
3. **Release files.** A release file lists each schema as an object beside the catalog (`rpack/src/format.ts`). Installing it saves the schemas first, so the catalog's embedded entries are all skipped. The schemas could leave the file. HIP-34 changes the same format, so this is left to be settled with it.
4. **Stored entries are never removed.** A schema keeps every entry that was ever saved, including those of a deploy no device adopted. Nothing here removes them.
