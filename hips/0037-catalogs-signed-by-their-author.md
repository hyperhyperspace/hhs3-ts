# HIP-37: Catalogs signed by their author

- **Type:** design
- **Status:** implemented
- **Modules:** rdb, rdb_lang, rdb_runtime, rpack, rdb_tools
- **Requires:** HIP-34
- **Superseded by:** —
- **Implemented in:** `593a7b6`
- **Code references:** to the tree at `bb7da93`

## Summary

A catalog is signed by its author, named with `BY`, as a schema is since HIP-34. `CREATORS` goes away on catalogs. Unlike a schema, a catalog stays closed: only its author adds a release. The application's creator therefore still bounds what any database of the application can run. A database's creators choose among the author's releases, and a device adopts only those. A catalog is not forked in place. A catalog has one signer for now. How more than one key can release, and what happens when the author's key is lost, wait for delegation.

## Why

- **Schemas and catalogs disagree.** Since HIP-34 a schema says `BY`, and a catalog still says `CREATORS` (`rdb/src/rcatalog/payload.ts`).
- **A name needs one key.** HIP-38 roots a name at the key that signs it. A list of creators has no root.

## The proposal

This section is the whole proposal. The sections after it are detail.

### 1. A catalog is signed by its author

```
today      CREATE CATALOG editor CREATORS ($dev) AS ( ... )
proposed   CREATE CATALOG editor BY $dev AS ( ... )
```

The key that signs the genesis is the catalog's author. With HIP-38 the catalog is `$dev:editor`: the key is written in the name, and `BY` is no longer needed.

### 2. Only the author releases

A schema is open since HIP-34: anyone may add an entry to it. A catalog is not.

| Question | Today | Proposed |
|---|---|---|
| Who may write a release? | The catalog's creators | The catalog's author |
| Which releases may a database take? | The creators' | The author's |
| Who chooses among them? | The database's creators | Unchanged |
| When does a device take one? | Adoption, by deployed release | Unchanged |

That keeps one chain of trust, rooted at the application's creator:

1. The author releases the catalog. Each release pins a version of every schema it uses.
2. A database's creators deploy one of those releases.
3. Devices adopt by the releases their database deployed.

- **The application's creator bounds every database.** A database's creators decide when a release is deployed. They cannot run one the author did not sign.
- **This is what makes open schemas safe.** A schema entry by another key, a fork, reaches a database only when a release of the author pins it. The author chose it, and the application's software was built for it.

### 3. A catalog is not forked in place

A schema fork lives in the schema it forks, so a table group can move onto it. A catalog has no such thing.

- **An application forked by someone else is another catalog**, with its own id and its own databases. No existing database moves to it.
- **A database's admin does not change their own database** beyond choosing among the author's releases. This closes HIP-34's first open question: there is no instance-level fork.
- **The author can still fork the schemas the application imports**, as HIP-34 and HIP-36 describe.

### What stays the same

- What a release is, and how releases merge.
- Database creators, and `UPDATE CATALOG` signed by one of them, forward only.
- Adoption by deployed release, and each group's `canDeploy`.

### Decisions this proposal embeds

1. A catalog has one author and one signer, named with `BY`. `CREATORS` is removed from catalogs and kept on databases. A second signer waits for delegation.
2. Only the author's releases are valid.
3. A database's creators choose among the author's releases, and devices adopt as today.
4. A catalog is not forked in place.

## Design

### Catalog entries

- **`create`** drops `creators` and gains `authorKey`, the author's public key. `author` is the catalog's author. It is still signed at the empty position.
- **`release`** and **`declare`** are valid only when the author signs them, checked against the key in the genesis (`rdb/src/rcatalog/validate_ops.ts:140` checks the creators today).
- A `declare` entry names schemas that later releases will use, so that a database fetches them before the release that needs them is validated. A release may use only a schema that the genesis pins or an entry below it declares. This HIP does not touch it. HIP-35 removes it.

### C-SQL

- `CREATE CATALOG <name> BY <author>`. `CREATORS` on it is a diagnostic that names `BY`, as on `CREATE SCHEMA`.
- `ALTER CATALOG` has to be signed by the catalog's author (`rdb_lang/src/bind/bind.ts:339` asks for one of its creators today).
- `CREATE DATABASE ... CREATORS (...)` is unchanged.

### rpack

- A catalog's source says `CREATE CATALOG <name> BY $key`, or leaves `BY` out: the repository's key signs.
- The check that a catalog's creators never change (`rpack/src/catalog_diff.ts:60`) becomes the check that the repository's key is the catalog's author.
- `rpack verify` and `rpack inspect` show the catalog's author.

## Why it is sound

Every rule here is today's rule with the creators reduced to one key. A release that validates today under a catalog with one creator validates after, and nothing that was refused becomes valid.

## Changes

Every catalog id changes, since the genesis payload changes. Landing this with HIP-38 breaks ids once.

1. **The catalog.** `rdb/src/rcatalog`: `payload.ts`, `validate.ts`, `validate_ops.ts`, `rcatalog.ts`, `resolve.ts`, `view.ts`, `interfaces.ts`.
2. **C-SQL.** `rdb_lang`: `BY` in place of `CREATORS` on `CREATE CATALOG`, in the parser, binder, compiler and reverse rendering. `rdb_runtime`: `authz_suggest.ts`.
3. **rpack.** `model.ts`, `source.ts`, `catalog_diff.ts`, `produce.ts`, `verify.ts`, `inspect.ts`. `rdb_tools`: the skeleton `rpack init` writes.
4. **The docs.** The module docs take over the description.

## Tests

- A genesis with a wrong signature is refused. A release or a `declare` signed by another key is refused.
- `CREATE CATALOG ... BY` round-trips through reverse rendering, and `CREATORS` on it is a diagnostic.
- A catalog repository whose key is not the catalog's author is refused.

## Considered and not taken

- **Releases by any key, with the database's creators deciding.** An earlier draft of this HIP, which also let a catalog be forked in place. A database's creators could then deploy a release the application's creator never made, and every device would take it. A device adopts by a semver range, which says nothing about a release by someone else, and its software was built for the author's releases only. The catalog would also replicate anyone's entries.
- **Forking a catalog in place**, so that an existing database could move to another party's line. It needs the rule above.
- **Keeping `CREATORS` as it is.** A name needs one key at its root (HIP-38).
- **A fixed list of co-signers in the genesis**, with the first key rooting the name. It is `CREATORS` under another word, and delegation will replace it.

## Open questions

1. **Delegation, and a lost key.** A schema whose key is lost goes on as a fork under a new key, because the application's creator can pin it. A catalog cannot: with its key gone, no release can ever follow, and its databases cannot move. Until there is delegation, a catalog's key has to be kept as carefully as that implies. Delegation is a grant from the owner's key that lets another key sign. Taking a grant back is the hard part: a check that depends on whether a replica has seen the revocation is not something every replica decides alike, so it needs a barrier or a checkpoint (HIP-15).
2. **Starting an application from someone else's.** A fork of an application is a new catalog. Whether a tool should start one from another catalog's release is open.
