# HIP-38: Names rooted at keys

- **Type:** design
- **Status:** draft
- **Modules:** rdb, rdb_lang, rdb_runtime, rdb_repl, rpack, rhost, rdb_tools
- **Requires:** HIP-34, HIP-37
- **Superseded by:** —
- **Implemented in:** —
- **Code references:** file names in the working tree on top of `bb7da93`, where this HIP is implemented and not yet committed

## Summary

The name of a schema or a catalog becomes a key and a path: `$mb:comms/chat` is the schema `comms/chat` of the key the reader calls `mb`. The key is always written, as a name or as the start of its id, and it is the key that signs, so a name is checked against signatures where today's prefix is free text. Names for keys are the reader's own: a developer keeps a file of them, and so does each repository, and nothing else names a key. A pack carries no names and a registry suggests none. A registry files packages under key ids, so publishing cannot collide with anyone. A fork is a name under another key, and forks become packages that can be published and imported.

## Why

- **A name proves nothing.** The `mb:` in `mb:chat` claims an owner, and nothing ties it to a key. A registry holds a name to the first signer published under it and takes another with `--force`, so whoever can write to a registry can take a name.
- **A name is not a package.** A schema and its forks share one schema id by design (HIP-34). What tells them apart is the name together with the signer, and only a lock and a registry's rule connect the two.
- **A fork cannot be published.** A schema repository releases a schema's own entries, and two catalogs cannot share a fork.
- **A source does not travel.** If a name's owner is looked up on the machine that reads it, the same file means different things on different machines.

## The proposal

This section is the whole proposal. The sections after it are detail.

### 1. A name is a key and a path

| | Before | After |
|---|---|---|
| A schema's create | name `mb:chat`, signed by any key | path `comms/chat`, signed by K: it is `K:comms/chat` |
| A fork's entry | name `sb:chat`, signed by K2 | signed by K2 under a path: it is `K2:comms/chat` |
| A catalog's genesis | name `editor`, signed by K | path `editor`, signed by K: it is `K:editor` |
| What the left side is | text the author chose | the key that signs |
| What proves the owner | nothing | the signature |

- A payload stores the path. The key is the one that signs it.
- A path's segments are separated by `/`.
- A fork is a name under another key: the same path, or another one.

### 2. A name always says whose it is

```sql
-- before
CREATE SCHEMA mb:chat BY $mb AS ( ... );
CREATE CATALOG app BY $dev AS ( TABLEGROUP chat USING SCHEMA mb:chat );
UPDATE CATALOG app TO '1.1.0' ON prod;

-- after
CREATE SCHEMA $mb:comms/chat AS ( ... );
CREATE CATALOG $dev:app AS ( TABLEGROUP chat USING SCHEMA $mb:comms/chat );
UPDATE CATALOG $dev:app TO '1.1.0' ON prod;
```

- **The key is written in every name of a schema or a catalog**, where it is created and wherever it is referred to. There are no bare names and no exceptions.
- **It is written one of two ways:** by a name the reader has for the key, `$mb:comms/chat`, or by its id, `#9c1fQe2a:comms/chat`. An id may be shortened to its start when a statement is written. What is compiled, and what is decompiled, has the whole id.
- **`$me` is the session's own identity.** `CREATE SCHEMA $me:shop` is a script that whoever runs it signs.
- **`BY` is optional.** The key of the name a statement writes to is the key that signs it. A `BY` that is there has to name the same key.
- **`LATEST` on a name is that name's entries only.** `$mb:comms/chat` is what mb released, and a fork of it is reached under its own name.

### 3. Names for keys are the reader's own

A developer chooses what to call a key. There are three places a name can come from, and no others:

| Where | What it holds | Managed with |
|---|---|---|
| The keystore | the keys a developer holds, each by its label | `rkeys` |
| `publishers.json` beside the keystore | the developer's names for other people's keys | `rkeys publisher add\|remove\|list` |
| `publishers.json` in a repository, beside `rpack.json` | every name the repository's sources use, with its key id, the repository's own key included. It is committed | `rpack publisher add\|remove\|list` |

```
$ rkeys publisher add bob '#9c1fQe2a…'        # once, for you
$ rpack import bob:comms/chat
Add bob (publisher of comms/chat) to this project's publishers? y/n
```

- **Adding a name is something a developer does.** A name nobody added is an error that says how to add it. A key id comes from its owner, or is read off a registry's listing.
- **A repository is self-contained.** Its sources mean the same keys for everyone who builds it, because the names they use are in its own file. A source that uses a name only the developer has is refused.
- **Inside a repository its names win.** When the developer calls another key by the same name, the repository's meaning is used there, with a warning that names both keys.
- **A pack carries no names, and a registry suggests none.** A release file holds key ids and paths. Whoever reads it sees their own names, or the start of an id.
- **Whether a key really is Bob's is another question**, for an identity service this HIP does not define. Fetching a pack already chose a key: packages are filed by key.

### 4. A registry files packages under key ids

```
before     <registry>/mb/chat/mb_chat-1.2.2-91e03d12.rpack
after      <registry>/9c1f…e2a0/comms/chat/a1b2…77c0/chat-1.2.2-91e03d12.rpack     key id / path / object id
           <registry>/4e12…77b3/comms/chat/a1b2…77c0/chat-1.2.3-00873647.rpack     another key's fork: the same object
           <registry>/index.json                                                   made from the files
```

- **Publishing cannot collide.** A key's folder is its id. The rule that a name keeps its signer, and the `--force` that overrode it, are gone.
- **Every file under a key is signed by it.** One that is not is left out of the index, as a misplaced file is.
- **The last folder is the object's id.** A key and a path may hold more than one object, and each has its folder. When a name matches several, the tools list them and take the start of the id after the name: `bob:comms/chat#a1b2`.
- **A developer never reads a key id in a path.** `rpack list` shows a registry by name, and `rpack inspect` and `rpack verify` take a name and a version in place of a file.

### 5. A group names the schema it runs

```sql
IMPORT SCHEMA $mb:comms/chat VERSION '1.2.2';
ALTER SCHEMA $mb:comms/chat FORK TO $dev:app/chat AS (
  ADD COLUMN messages.flagged boolean DEFAULT false
);

CREATE CATALOG $dev:app AS (
  TABLEGROUP staff USING SCHEMA $dev:app/chat,       -- the catalog's fork
  TABLEGROUP lobby USING SCHEMA $mb:comms/chat       -- what was imported
);
```

- Before, a group named the import and ran the catalog's fork of it. Now `$mb:comms/chat` is what mb released, and the fork has a name of its own, under the catalog's key.
- **Forking an import moves no group.** Only the groups that name the fork run it.
- **A pin goes with a name.** Each name a catalog imports or makes has its own pin, and a group takes the pin of the name it uses, so two groups on one schema object can follow different release schedules.

### 6. A fork is a package like any other

```sql
-- target-schema.sql of sb's repository, which releases $sb:comms/chat
IMPORT SCHEMA $mb:comms/chat VERSION '1.2.2';
ALTER SCHEMA $mb:comms/chat FORK TO $sb:comms/chat AS (
  ADD COLUMN messages.flagged boolean DEFAULT false
);
```

- **Making one.** A schema repository's source may import a schema and alter it, as a catalog's does. Each release is the fork's entry, at the folder's version, and its package is filed under the repository's key with the id of the schema it forks.
- **Following upstream.** Importing a newer version puts the same rules on it.
- **Importing one.** `IMPORT SCHEMA $sb:comms/chat` gives a catalog the schema object mb created, at sb's entry. A group moves from `$mb:comms/chat` to it and keeps its rows. A catalog may import both, and may fork the fork.
- **A changed key is a new name.** A lost key is not repaired in place: the owner releases under a new key, which is a fork that keeps the path, and whoever used the old name moves their name for it.

### What stays the same

- A fork lives in the schema object it forks, with the same id.
- References by hash, and group, table and database names.
- A catalog's lock: the schema id and the entry of each imported version.
- A catalog has one author, who alone releases it (HIP-37).

### Decisions this proposal embeds

1. A name is a key and a path. A payload stores the path, and the signer is the key.
2. Every name of a schema or a catalog carries its key, with no exception, `UPDATE CATALOG` included.
3. The key is `$name`, `$me`, or `#id`. A short id is accepted when writing, and the whole id is what is compiled and decompiled.
4. `BY` is optional on a statement that writes under a name, and inferred from it.
5. `LATEST` on a name is that name's entries.
6. Names for keys are the reader's, kept in `publishers.json` beside the keystore and in each repository. Nothing suggests a name: no pack and no registry carries any.
7. Inside a repository its names win, with a warning on a clash. An import asks before adding a name to the repository.
8. A registry files packages under a key id, a path and an object id.
9. In a catalog's source a group names the schema it runs, and a pin goes with a name.
10. A fork can be released by a schema repository and imported by a catalog.

## Design

### Names in payloads

- A schema's create and a catalog's genesis store the path. A fork entry stores a `name` only when its path differs from the schema's.
- A path is one or more segments separated by `/`. The `:` that separated segments before is gone, and the lexer explains it when it meets the old form.
- The full name of an entry is its signer and its path. `RSchema.getLines()` lists the names a schema has entries under, and `getLineVersion()` says where one is.

### Writing and resolving a name

- `$label:path` and `#keyid:path` are each one token (`rdb_lang/src/syntax/lexer.ts`). A bare word in the place of a schema or a catalog is a session's alias or a full id, and otherwise an error that says a name has an owner.
- At a create, a `FORK TO` or an import, a name with no key is a parse error.
- The signer of a statement that writes under a name is the key of that name: a create, a `FORK TO`, an `ALTER SCHEMA` of a name, and an `ALTER CATALOG`. `BY NOBODY` on such a statement is refused.
- `#prefix:path` is matched among the keys that have the path. It needs no keystore entry.
- An `ALTER SCHEMA` with no `AT` is written on what it continues: the latest of the name it alters, the latest of the fork it extends, and its `BASE`.
- Reverse rendering writes `$name:path` where the reader has a name and aliases are asked for, and `#<whole id>:path` otherwise. A create is rendered with its key in the name and no `BY`.
- With no identity selected, `$me` has no value. The REPL's offer to sign with a key of the keystore covers this case: it finds the key that `$me` could stand for (`rdb_runtime/src/session/authz_suggest.ts`).

### Publishers

- `publishers.json` is a JSON object of names and key ids, one per line. A name is an identifier, and not `me`, `author` or `nobody`. A key has one name in a file.
- A developer's file sits beside the keystore, so every tool that is told which keystore to use (`--keystore`, `RDB_KEYSTORE`, an app's `keystore`) has the names that go with it. It holds other people's keys: a name there that is a label of the keystore for another key is an error.
- A repository's file sits beside `rpack.json`. `rpack init` records the repository's own key in it under its label, so `$dev` in its sources is one key for everyone.
- Lookup (`rpack/src/keys.ts`): the repository's names, then the developer's, then the keystore's labels. A key is shown by the first name found for it, in the same order.
- `rpack` checks, before it reads a source, that every `$name` in it is the repository's, in names and in values.
- `rpack publisher add <name>` with no key id takes a name the developer already has. With a key id it takes the id, whole or by its start among the keys the developer, the repository and the registry know.
- `rpack import` under a name the repository lacks asks `Add bob (publisher of comms/chat) to this project's publishers? y/n`. A "no" fails the import, and so does having nobody to ask. `--yes` answers for a script.
- The key that signs a repository's releases is found in the keystore by its id. `rpack.json` names it as the repository does, and the keystore may hold it under another label.
- A key the repository names and the keystore lacks is known by its id. Its public key, where a source needs one, comes from what the key signed: the repository's releases and its imports.
- `rpack stage` signs a first release with a stand-in key. There, a name the staging keystore has means the stand-in, whatever the repository's file says.
- `rdb` and `rhost` go by the same names: the repository's when started inside one, as a staged app is, and otherwise the developer's (`rdb_tools/src/rpack/publishers_file.ts`).

### The registry

- The layout is `<key id>/<path>/<object id>/<last segment>-<version>-<tag>.rpack`, for schemas and catalogs. Both ids are in lowercase hex, which is safe as a folder name on a file system that ignores case.
- `buildRegistryIndex` lists packages by key, path and object, and leaves out with a warning a file that is not where its signer, its path and its object place it. Index format 3 lists packages as an array, since a name is no longer a unique key.
- `rpack publish` writes under the folder of each release's signer. A version at another hash in that folder is refused without `--force`, which is a re-release. Another object under the name has its own folder: a re-released first version, which is a new object, stands beside the old one, and the publish says the name is now of two.
- On a command line the `$` may be left out, `rpack import mb:comms/chat`, since a shell expands it.
- `rpack list` prints a registry's keys with what each publishes, the packages of one key, or the releases of one package. `rpack inspect` and `rpack verify` take `<key>:<path> [<version>]` in place of a file.
- `HttpRegistry` lists folders from the index, as before.

### rpack

- A repository keeps a name as text, the way its sources write it: `$mb:comms/chat`, or `#<whole key id>:comms/chat` where the repository has no name for the key.
- `rpack.json` locks an import under its name: the schema id and the entry of each imported version. A file in `imports/` is named with the name, `mb_comms_chat-1.2.2-91e03d12.rpack`.
- The catalog model (`rpack/src/model.ts`) has an import and the catalog's fork of it as two names of one object. A group keeps the name its source gives. A name is planned on its own (`rpack/src/fork.ts`), with the pins of the groups that run it.
- A group may move between names of one schema object: from an import to the catalog's fork, back, or to a published fork.
- A fork's repository (`rpack/src/schema_pack.ts`) is a schema repository that imports. Its releases are the entries of the schema object that are not its imports'. A new version folder starts from the source the previous one was released with, since a fork's source is its rules.
- `rpack verify`, `rpack inspect` and the build's fork report show names with keys: `$sb:comms/chat 1.2.3, on $mb:comms/chat 1.2.2`.

### rhost

- `rhost init --catalog <key>:<name>` resolves the key as `rpack import` does. On a device with no names, the key is written by the start of its id.
- `update --pull` reads the folder of its catalog: the author's key, the path and the catalog's id, all from the release file it has.
- A host user who deploys by hand names the catalog's developer the same way: `UPDATE CATALOG #9c1f:editor TO '1.1.0' ON app`, or by the catalog's hash.

## Why it is sound

- **A name cannot be taken.** A file is under a key only if the key signed it, and a name means a key only because the reader's own file says so.
- **Nobody else's names reach a reader.** A pack has none, a registry has none, and a repository's are in a file the reader can see and that is under version control.
- **Builds are reproducible.** A repository's names are in `publishers.json` with their keys, and its lock holds the schema id and entries.
- **Forks keep their data.** A new key or a new name is a fork in the same object, so a table group moves to it by a deploy.
- **Nothing depends on a registrar.** A name is a key and a path wherever it is read.

## Changes

Every schema and catalog id changes, since the names in their creates change. Landing this with HIP-37 breaks ids once.

1. **Names.** `rdb`: paths, the names a schema has, `LATEST` per name. `rdb_lang`: the name token, the mandatory key, the inferred signer, reverse rendering. `rdb_runtime`: resolving a name in a workspace, and the names a session takes.
2. **Publishers.** `rpack`: `project.ts`, `keys.ts`, `commands.ts`. `rdb_tools`: `rpack publisher`, `rkeys publisher`, the import prompt.
3. **The registry.** `rpack`: `registry.ts`, `http_registry.ts`. `rdb_tools`: `rpack list`, `inspect` and `verify` by name, `rhost init --catalog` and `update --pull`.
4. **Catalogs and fork packages.** `rpack`: `model.ts`, `source.ts`, `released.ts`, `draft.ts`, `fork.ts`, `schema_pack.ts`.
5. **The registry's packs and the docs.** The memoblocks packs are released again under its key. Every name in the docs and the tests is written again.

## Tests

- **Names.** `$mb:comms/chat` and `#9c1f:comms/chat` are each one token. A name with no key is refused where it creates and where it refers. A create is signed by the key in its name, and a `BY` that disagrees is refused. Two keys that each create `chat` have two names.
- **Publishers.** A key the developer does not hold is named by hand, added to a repository when an import needs it, and the release ships its schema as signed. The import refuses with nobody to ask and on a "no". A repository's names win on another machine, with a warning. The signing key is found by its id under another label. A source that uses a name only the developer has is refused.
- **Registry.** A release is published under its signer's key id. A file in another key's folder is left out of the index. An import by `#prefix` needs no name. A re-released first version stands beside the old one.
- **What a developer sees.** `rpack list` shows a registry by the reader's names. `rpack inspect` and `rpack verify` find a release by name and version. A release file has nobody's names in it.
- **Catalogs.** A fork moves only the groups that name it, each name follows upstream on its own, and a fork no group names is refused.
- **Fork packages.** A schema repository that imports and alters releases a fork, which `rpack inspect` shows on its base, and follows upstream. A catalog moves a group to a published fork, has a group on each, forks the fork, and merges back to it.

## Considered and not taken

- **Bare names under the signer's key.** An earlier draft. A name then meant different things to different signers, and `UPDATE CATALOG` needed an exception.
- **Names kept in the keystore.** An earlier draft. The keystore holds sealed key pairs: it has nowhere to keep a name for a key its owner does not hold, and giving it one would change the format of a security-sensitive file for an address book.
- **A registry that suggests names** (`names.json`), accepted on first use. It put someone else's names in front of a developer. A developer who wants a name adds it.
- **Names carried in a pack**, shown with a mark. The same objection, and a pack's manifest is not signed.
- **A declaration of names at the top of a C-SQL file.** A header that binds can shadow the reader's own names. Outside a repository a source writes a key it does not hold by its id.
- **One object per name, enforced.** A registry would refuse a second object under a key's path. Each such rule hides that a name is not an identity.
- **Registry folders named by labels.** The first key under a label would have it, and merging two registries would mean renaming folders.
- **Dropping `FORK TO`**, since the signer already says whose fork it is. An `ALTER SCHEMA` under the wrong key would then fork silently.

## Open questions

1. **Two groups on one name at different versions.** A pin is per group in rdb. A source names a schema once, with one set of versions, so two groups that use the same name get the same pin.
2. **More than one signer for a name.** A name has one key. HIP-37's first open question is the same one, and it is sharper for a catalog, whose key cannot be replaced.
3. **Identity.** Whether a key is who its owner says is for a service outside this HIP. When there is one, it can also help a reader interpret the keys in a pack.
4. **A device's names.** An application could ship the names it was built with, so a person never sees a key id. Nothing does that yet.
5. **A repository's own names by id.** A source that writes the repository's own key as `#keyid:` is not read by `rpack`, which signs with stand-ins while it evaluates a source.
6. **Re-release and `set base` in a fork's repository.** They go through the same code as a schema's, and are not tested for forks.
