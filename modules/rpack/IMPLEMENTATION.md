# rpack implementation

How the design in [README.md](./README.md) is carried out: the files a repository holds, the way a release is derived and checked, the two `.rpack` files, how an import and its fork are placed, and where the code lives. Read the README first. Each section here starts from the decision it is implementing.

The `rpack` and `rhost` commands live in [rdb_tools](../rdb_tools). The libraries are browser-safe; the command line is the Node front end.

## The catalog repository

One catalog, one repository, every release present as a file. `rpack` walks up from the current directory, or from `-C`, until it finds `rpack.json`. A command about one version runs anywhere under `work/<version>/`.

```json
{
  "name": "editor",
  "key": "dev",
  "registry": "../registry",
  "imports": {
    "$mb:hhs/comments": {
      "schema": "<schema id>",
      "versions": { "1.1.0": "<entry hash>" }
    }
  },
  "released": {
    "1.5.0": "editor-1.5.0-3f9a1c2e",
    "2.0.0": "editor-2.0.0-8b21d0aa"
  }
}
```

`key` names the key that signs the repository's releases, as the repository's `publishers.json` names it. `registry` is optional and is resolved relative to the repository. `imports` holds each vendored schema, under the name its sources write, to its id, and locks each imported version to its entry. The key that signs an import is the key of its name. `released` maps a folder name to the release file it produced, without the `.rpack` suffix. Any other field is refused, so a typo does not pass for a setting. `kind` is omitted for a catalog; a schema repository sets `"kind": "schema"`. Both have a `key`.

`publishers.json`, beside `rpack.json`, is the names the repository's sources give to keys:

```json
{
  "dev": "<key id>",
  "mb": "<key id>"
}
```

A name is an identifier, and a key has one name in a file. `rpack init` writes the repository's own key there under its keystore label, `rpack import` adds the name of an import's publisher once it is confirmed, and `rpack publisher add|remove|list` edits it. A developer has a file of the same format beside their keystore (`~/.rdb/publishers.json`, following `--keystore` and `RDB_KEYSTORE`), for their own names of other people's keys, which `rkeys publisher` edits.

`KeyDirectory` (`keys.ts`) is the names a command goes by: the repository's, then the developer's, then the keystore's labels. `get(label)` is what a name means and `byId(keyId)` what a key is called, each the first found in that order. A name the repository gives to another key than the developer does is the repository's, and `warnings` says so. `held(keyId)` is the keystore's record of a key, with the label it has there: releases are signed by the key `publishers.json` gives `key`, unlocked under whatever label the keystore holds it. A key the repository names and the keystore lacks is known by its id; its public key, where a source writes one, is taken from what the key signed, the repository's releases and its imports (`publicKeysIn`). Before a source is read, `checkNames` refuses a `$name` that is not the repository's. A source is evaluated in a scratch runtime that holds a stand-in for each key (`createStandIns`), so nothing real is signed. A name that gives its key by its id, whole or by its start, the repository's own key included, means that key's stand-in there: `readSource` hands the runtime the mapping as `source.key`, which the runtime applies to a create's signer and to the names an import and a group give.

A work folder is named after its version, `2.0.0`, or `2.0.0-8b21` when two releases share a version. Renaming one is `git mv`.

```json
{ "base": ["editor-2.0.0-8b21d0aa", "editor-1.5.1-c09e77f1"], "note": "tags, and the 1.5.1 fix" }
```

`base` is the parents, `[]` for the first release. `note`, when present, is the release's note, a non-empty string. `rpack` writes one parent per line and keeps the note when it rewrites `base`.

`.released/` holds `target-catalog.sql`, `upgrade-manual.sql`, and the `update.sql` that was signed. Comparing the working files to it, and `version.json`'s base and note to the release, is how `rpack` tells whether a folder still makes its release. `build/` and `stage/` are outputs and are gitignored.

A release is named by version, by version and tag (`2.0.0-8b21`), by catalog name, or by `#hash`. Several parents are written `a + b`, as one argument or several.

```
rpack [-C <dir>] [--keystore <path>] <command>
  init [--schema] <name> [--key <label>]
  new <version> [--base <release> [+ <release>]...]
  set base <release> [+ <release>]... [--force]
  import <key>:<path>[#<schema id>] [<version>] [--registry <dir|url>] [--force] [--yes]
  publisher add <name> [<key id>] [--registry <dir|url>]
  publisher remove <name>
  publisher list
  status
  build
  stage [--passphrase-stdin]
  release [--passphrase-stdin] [--force] [--yes]
  publish [<version>] [--registry <dir>] [--force]
  index [--registry <dir>]
  log
  list [<key> | <key>:<path>] [--registry <dir|url>]
  verify (<file> | <key>:<path> [<version>] [--registry <dir|url>])
  inspect (<file> | <key>:<path> [<version>] [--registry <dir|url>])
  export <store.db> <catalog> [<version>] [--out <dir>]
```

`init` makes the current folder a repository. `new`, `publish`, `publisher` and `log` run anywhere in it. `set base`, `import`, `status`, `build`, `stage`, and `release` run inside a version folder. `list`, `verify`, `inspect` and `export` need no repository. `status` and `build` exit 1 on a refusal. `verify` prints the summary, or the problems, and exits 1. `export` writes a release made by hand in the `rdb` REPL to `<dir>/<name>-<version>-<tag>.rpack`, defaulting to `./releases`. A name on a command line is a key and a path, `mb:hhs/comments`: the `$` may be left out, since a shell would expand it, and `#9c1f:hhs/comments` gives the key by the start of its id.

`rpack new` refuses an existing folder, a version already released, and a version that is not above every parent. The default parents are the releases below this version that are not in the past of another release. `--base` names them explicitly, which is how a lower release is left out on purpose. The draft then warns about those left-out releases.

`rpack status` prints the catalog, the version, the parents, and `Released as <name>` when the folder has been released, adding `changed since release` when the folder would no longer produce that file. Then a count of the draft's rules: tables, columns, restrictions, groups, parameters. A refusal replaces the count. A source error still prints the header, then `Error assembling <version>` and the file and line.

`rpack build` writes an accepted draft to `build/update.sql` and prints `Generated build/update.sql`. The file's header says the statements are generated. In a released folder it also says whether that text is the `update.sql` the release was made with, and whether the note differs. A refusal names the fix: a redefined column needs a reset in `upgrade-manual.sql`; a group or a `FILES` cannot change or disappear, with the read-only exception below. A refused or failed build removes the `build/update.sql` an earlier build left, and prints `Removed the earlier build/update.sql`.

`rpack release` on a terminal prints the status count, then a `Warning:` block, then asks `Release <catalog>-<version>?`. `n` writes nothing. Without a terminal it does not ask. A released folder refuses without `--force`. The passphrase comes from the terminal, or from `--passphrase-stdin` for the whole line.

## How a draft is built

The draft has to be the unique alters from the named parents to `target-catalog.sql`, and it has to be something Rdb will accept. `rpack build` and `rpack release` both build it. Nothing is signed until `release`.

The parents' release files are installed into an in-memory replica. The state the diff starts from is their merge: each schema at the union of the parents' pins, and the groups folded from both sides. `upgrade-manual.sql` is compiled against those views and applied first. Whatever remains between that result and `target-catalog.sql` becomes migration rules and a catalog release.

Tables and columns match by name. A new table is `add-table`, a missing one `drop-table`, and the same for columns. Foreign keys, restrictions, and concurrent deletes each become one `set-*` rule when their effective values differ. A column whose definition changed is refused, and so is a flipped identity-provider flag. The reset belongs in `upgrade-manual.sql`, as the README describes.

The generated rules of one schema update run in five phases, each sorted by table and column, after the hand-written rules:

1. `add-column`.
2. `add-table`, ordered so a new table follows the new tables its foreign keys and `EXISTS` atoms name. A table on a cycle is added without those references, and phase 3 sets them.
3. `set-fks`, `set-restrictions`, `set-concurrent-deletes`, plus the settings phase 2 deferred. Dropped tables that reference each other have those references cleared here.
4. `drop-table`, referencing tables first.
5. `drop-column`.

Everything is added before anything refers to it, and after phase 3 nothing that stays refers to what phases 4 and 5 remove.

Both drafts, a catalog's and a schema repository's, take these steps through two functions of `schema_diff.ts`, which the README's *Comparing two models from another program* describes from the outside:

- `diffSchema` applies the hand rules to the parents' tables with Rdb's `applyMigrationRules`, then the rules of any reset the caller allows (`schema_reset.ts`, which a draft never passes), then runs the table diff, which stops at no refusal.
- It gives every table, column, setting and param an item, with a status taken from the parents and `target-catalog.sql` and from what the update drops, never from the tables as the hand rules leave them.
- Every rule goes under one item. A rule that adds, drops or restores a table goes under the table, and so does any rule of a table without column and setting items. A column's rule goes under the column, and any other `set-…` under its setting. A reset's own rules go under the reset item, and so does the rule that puts back a setting it cleared, when the parents have that setting as `target-catalog.sql` does.
- It checks each new param with Rdb's `validateSchemaParams`, as the write checks the update's params, so a param Rdb refuses is a refusal on its item. A schema repository's reader compiles its params without that check; a catalog's builds its schemas, which runs it.
- When nothing is refused, it applies the table diff's rules with the same rule check, so a rule Rdb refuses is a refusal on its item, and an update that is offered has had every rule applied.
- `previewSchemaUpdate` previews the update on the schema object. Rdb refuses there in the write's words. The tables the preview leaves have to equal `target-catalog.sql`.

A draft checks its own versions before it previews, and adds the hints that name its files (`draft_hints.ts`): the reset a refused column needs, printed with every rule it takes, and where a removed group or `FILES` goes back.

Groups match by name. A new group is added after the groups it binds. A group whose definition changed, or that disappeared, is refused. `tableMaps` are part of the definition. Parameter values are not: they are revised on the change that moves the group's schema pin.

Pins: a schema this release updates is pinned at the new update, a new schema at its create, and any other schema at the minimal cover of its parents' pins. A group whose pin in any parent differs from its schema's pin gets a change. That is every group the parents disagree on, which a catalog merge requires.

Catalog parameters: new ones are declared on the release. A removed or retyped parameter is refused.

A schema this release creates or changes takes the `VERSION` stated in `target-catalog.sql`, or the release's version when the schema states none. The stated version of a changed schema must be above the versions at the parents. An unchanged schema may state only a version it has. Outside `rpack` the clause may be omitted: a create defaults to `0.0.1`, an update to the next patch.

Warnings, which still release:

- A breaking item when the bump is not major: a table or column dropped or reset, or a setting changed, each named once.
- New parameters, which a deploy then needs values for.
- Lower releases outside the new release's past.
- A `FILES` that becomes read-only (below).
- A newly imported version that changes a slot the fork also writes, and what a move of an imported schema drops or resets (see [Forks of an import](#forks-of-an-import)).
- A new `alias.table` reference that binds by name because the group has no table mapping for it.

A released folder is drafted in a scratch replica of every release file except its own release and the releases built on it. Otherwise the draft would find its own version already present. A folder still makes its release when the draft has the same parents and the same `update.sql` bytes as `.released/`, and the same note.

Before signing, the release is installed into a fresh replica from the file's bytes, and the model read back from it must equal `target-catalog.sql`. A release that introduces schemas is preceded by a signed `declare` entry naming them, so a replica learns the new schema ids from the catalog before the release that pins them has to validate.

`build/update.sql` renders pins as `LATEST`, the way `target-catalog.sql` writes them.

### Where the starting source comes from

`rpack new` and `rpack set base` write `target-catalog.sql` by editing the highest-version parent's released source until it describes the parents' merged model. An unchanged stretch is kept verbatim, comments included. A changed table, column, option, parameter, or group is replaced by its rendered source. A new schema is inserted before `CREATE CATALOG`. A unit that is gone is removed with its separator and the comment lines directly above it. A `CREATE CATALOG` `VERSION` equal to a parent's version is removed, so the folder does not claim to be a parent. Schema `VERSION`s are left for the author to edit. Reading the result back must give the merged model.

`set base` refuses when the folder has work that a fresh write would lose: a non-empty `upgrade-manual.sql` or `test-data.sql`, a `target-catalog.sql` whose model differs from the base, or a `staging.json` that differs from the base's copy. `--force` discards that work. In a released folder a new base is a pending re-release.

A release that has no work folder, such as one written by `rpack export`, is rendered from scratch when a folder is later started from it.

### Making a release again

`rpack release --force` is how a file that has not been shared is replaced. When the folder still makes the release — same parents, same `update.sql`, same note — there is nothing to do. A new note alone is a change.

The new release is drafted as if the old one had never been made: every release file except the one replaced and its dependents. That set is what `releases/` will hold afterwards. No other file carries the replaced release in its past, or it would be a dependent too.

Each released dependent is then made, by version, from its own folder's working files and note, on its `base` with the replaced names mapped to the new ones. A dependent ends at its own `target-catalog.sql`, so a change the re-release introduced that the dependent's source does not have is undone there, and shows up in its warnings. A dependent whose files changed since its own release ships those changes too, and the preview says so. A dependent that does not build fails the whole re-release.

A catalog release's hash covers its signature, so only the signed release tells whether anything changed. A re-release therefore asks for the passphrase first, then makes the release and its dependents, and compares each hash with the release it replaces. When every one comes out the same — a source rewritten in a newer syntax, or an `update.sql` an older `rpack` rendered differently — nothing is replaced and nothing is asked: each folder's `.released/` is written again, so `status` and `build` read the folder as released.

Otherwise, on a terminal, the preview lists each replacement, its count and warnings, and the unreleased folders built on them, then asks once. A release that came out the same is shown as unchanged and is not replaced. The line about starting a new catalog shows only when the first release itself changed: its hash is the catalog's id. A no writes nothing. Without a terminal, a re-release that has dependents needs `--yes`, and is refused before the passphrase.

Writes, in order: the new release files; each folder's `.released/`; the dependents' `version.json`; the `version.json` of each unreleased folder on a replaced release, repointed, and listed so the author can check it; `rpack.json`; and last, removal of the replaced files.

## The catalog release file

The file is what a device installs, possibly as the first thing it has, with no keys and no network. It therefore contains the release and every catalog and schema entry in its past, signatures as they were made. Consecutive files overlap. Git's delta compression is what keeps the repository small; a device that skipped ahead still holds a complete past in the one file it copied.

```json
{
  "format": 1,
  "manifest": {
    "name": "editor",
    "catalog": "<catalog id>",
    "version": "1.2.0",
    "release": "<release hash>",
    "parents": ["<release hash>"],
    "note": "..."
  },
  "objects": [
    {
      "id": "<object id>",
      "create": { },
      "entries": [ { "hash": "<hash>", "prevs": ["<hash>"], "payload": { } } ]
    }
  ]
}
```

`format` is `2`. A reader rejects any other, a file of the earlier format included: schema entries are signed by their authors now, so every id changed. Keys are sorted at every level, with a two-space indent and a trailing newline, so the same release always gives the same bytes and a diff between two files stays readable. Parsing accepts any layout. `objects` holds the schemas sorted by id, then the catalog. Inside an object, entries are in canonical topological order: repeatedly the smallest hash whose predecessors are already written. `prevs` and `parents` are sorted. `note` is present only when the release has one.

Payloads are verbatim. `rpack` does not re-sign. Every entry carries `author` and `signature` inside the payload, a schema's create and updates included, and a schema entry also carries the key it was signed with. Entry metadata is not exported, because the hash covers the payload and the predecessors only, and these objects do not use metadata.

Export takes the catalog entries in the release's causal past. For each schema that past pins, it takes the entries at or below the union of those pins. A schema that is declared and not yet pinned ships its create only. Schema work that was never released stays out.

Install is the synchronizer's apply sequence without the network. A missing root is created after checking that the factory computes the recorded id. Each missing entry has its hash recomputed from the payload and predecessors, then `validatePayload`, then `applyPayload`. A mismatch is rejected before the DAG is touched. Entries already present are skipped, so installing twice does nothing. A catalog needs its schemas present first.

`verify` checks the format, installs into a fresh in-memory replica, checks that the manifest's catalog, version, parents, and note match what was installed, and summarizes the release. That replica uses SHA-256, so a catalog with another hash algorithm cannot be verified yet. The summary shows a schema by the name it is under there: `$mb:hhs/comments 1.1.0` on the schema's own, and a fork by its name, its version and what it is on, `$dev:blog/comments 1.1.1, on $mb:hhs/comments 1.1.0` (`schema_line.ts`). A key is shown by the reader's name for it (`ReportOptions.labels`), and by the start of its id when there is none: a file carries no names. An entry with a base and no rules reads as its base.

`inspect` lists what a file holds (`inspect.ts`). The rows are read from the file: for each schema, its create and its entries with the version, the name each is under (its signer and its path), the base and the note each payload states. Then the file is installed as `verify` installs it, and each schema says where the file ships it and which entries are discarded there (`liveEntryHashes`). A file that does not verify is still listed, with the problem and nothing said of what is in effect. Both commands take a file, or a name and a version, which `readReleaseNamed` finds in the registry.

The tag in the file name is the first eight hex digits of the release hash. Hashes are standard base64, and `/` and `+` are not safe in file names.

## Staging

Staging exists so each upgrade is applied to the rows the previous releases left behind, in the shape those releases had. `rpack stage` builds an ordinary rhost application in the version folder.

It builds in `.stage.building/` and swaps that in for `stage/`, so a failed stage leaves the previous application, or nothing. The result:

```
stage/
  app.json  keys.json  catalogs/
  hosts/default/
    host.json  rdb/replica.rdb  db/data.sqlite
```

The releases in the staged folder's past are taken in version order, then hash. Versions increase along every path, so a merge's parents are both deployed before it. Two releases with one version are refused, since an application ships one file per catalog. A released folder that still makes its release ends on that file. Any other folder replays its parents and then the release as it would be signed now. The planned file stays inside the staging application.

Each step ships the file, deploys it through rhost, and runs that release's `test-data.sql`, found by the folder `rpack.json` records. A release with no folder adds no rows. Only `INSERT`, `UPDATE`, `DELETE`, and `BUNDLE` are accepted, and a refused row names its file and line. In the rows, `$labels` are stand-in keys. Reference auto-update is on, so a new identity reaches the groups bound to it before they check its signature.

`stage/keys.json` holds one stand-in per `$label` the samples use, plus `admin`, each with an empty passphrase. The host signs as `admin`. Before the first release the stand-ins are the creators, so no developer passphrase is needed. The repository's key has a stand-in then too, which signs the release. A key with a stand-in means it by its id as by its name, so a source may write `#9c1f:editor` for `$dev:editor`: the repository's names for those keys are set aside, with their ids (`repoKeys`, `KeyDirectory`). Such a key is named as its stand-in is, too, so a schema the real key signed, imported, has the name the source gives it, and the check after signing finds it there (`KeyDirectory.labels`). A draft with refusals stops the stage.

`staging.json` is strict, and it follows the same split as a real application:

```json
{
  "mesh": { "scope": "localhost", "transports": { "ws": { "listen": "ws://127.0.0.1:7400" } } },
  "allow": ["user.identities.keyId"],
  "projection": { "path": "db/data.sqlite" },
  "autoDeploy": "none",
  "params": { "moderator": "$alice" }
}
```

`mesh` is written to `host.json` and defaults to `{ "scope": "localhost" }`. The other fields go to `app.json`. `autoDeploy` defaults to `none`. An identity parameter left out of `params` defaults to `$me`, the staging admin. Any other missing parameter is an error, and so is a name the staged release does not declare.

After the last deploy, rpack projects once and prints a row summary: per table, rows gone, changed, and back; a dropped table's rows counted from the schema as it was before the drop; operations voided or reinstated, with their reasons. New groups are reported as created. A deploy problem fails the stage.

```
rhost --app work/2.0.0/stage status
sqlite3 work/2.0.0/stage/hosts/default/db/data.sqlite
rdb work/2.0.0/stage/hosts/default/rdb/replica.rdb --keystore work/2.0.0/stage/keys.json
```

## Schema repositories

A shared schema needs a history that is not any one catalog's, and a file an application can vendor and check. A schema repository is that history, signed by the schema's author.

```
comments/
  rpack.json          { "kind": "schema", "name": "hhs/comments", "key": "alice", "released": { ... } }
  publishers.json     { "alice": "<key id>" }
  releases/           hhs_comments-1.0.0-4a19b20c.rpack
  work/1.0.0/
    version.json
    target-schema.sql
    upgrade-manual.sql
    .released/  build/
```

`target-schema.sql` is a single `CREATE SCHEMA` whose name matches `rpack.json`, with no `BY`. Its key is `rpack.json`'s, written `$<key>`, `$me`, or by its id, whole or by its start. `rpack new` in a schema repository writes the merged `CREATE SCHEMA` into that file. A version that produces neither migration rules nor new parameter declarations is refused, including a merge that adds neither.

A release is an entry of the schema, signed with `key`. The first release is the schema's create, so the key that signs it is the schema's author and the release's hash is the schema's id. Every other release is a `schema-update` at its parents. `ReleasedSchemas` installs the files in `releases/` into one in-memory replica, which holds the schema with every released entry: each entry is a release, and the entries below it are its parents. The draft tries a create in a scratch replica under a throwaway key, and an update with `previewUpdate`, so what the schema would refuse is refused before any signing. `upgrade-manual.sql` may say `RESTORE TABLE` or `RESTORE COLUMN ... [BACKFILL value]` to undo a drop in the schema's own line: the diff cannot infer one, and adds a new column in its place.

A key that is not the schema's author still signs its update, as any key may. The release is then a fork that keeps the schema's name, and `release` says so. That is how a schema moves to a new key.

A released folder is drafted as a catalog's is: among the releases without its own and the ones built on it. An entry is signed, so its hash is known only once it is made. The folder still makes its release when the base, the note and `update.sql` are the released ones; comments, layout and the spelling of a rule do not count. `status` says `changed since release` and `build` names `rpack release --force` when it differs.

`rpack release --force` in a released schema folder follows the rules of [Making a release again](#making-a-release-again): the new release is drafted without the old one and its dependents, each released dependent is made again from its own folder on the remapped base, one that has no folder or does not build fails the whole re-release, and the old files are removed last. The key is unlocked and every release is made before anything is written. A release that comes out with the hash of the one it replaces replaces nothing: a signature over the same content under the same key is the same. Re-releasing the first version makes a new create, and with it a new schema under the name. Without a terminal, a re-release that has dependents needs `--yes`.

A re-release reaches only this repository. The preview and the result end with a warning about the copies others took: a registry that holds the old file, a catalog that imported it, and a catalog released on it. `rpack publish --force` and `rpack import --force` replace the first two, and the catalog is then re-released and published with `--force` (see [The registry](#the-registry)).

A schema `.rpack` file has `manifest.kind` set to `"schema"` and carries the schema as a catalog's file carries it: one object, with its create and the entries at or below the release.

```json
{
  "format": 2,
  "manifest": {
    "kind": "schema",
    "name": "hhs/comments",
    "schema": "<schema id>",
    "parents": ["<1.0.0 entry hash>"],
    "release": "<entry hash>",
    "version": "1.1.0",
    "note": "..."
  },
  "objects": [
    {
      "id": "<schema id>",
      "create": { "action": "create", "name": "hhs/comments", "version": "1.0.0", "tables": [], "author": "...", "authorKey": "...", "signature": "..." },
      "entries": [
        { "hash": "<entry hash>", "prevs": ["<schema id>"], "payload": { "action": "schema-update", "version": "1.1.0", "migration": [], "author": "...", "authorKey": "...", "signature": "..." } }
      ]
    }
  ]
}
```

`release` is an entry of the schema, the create for the first release. No file carries a signature of its own. An entry's signature covers its place in the history, so the one on a release covers everything below it, and a signature over the file would be lost as soon as the entries are installed in a catalog. `verify` installs the object in a fresh replica, which recomputes every hash and checks every signature, then checks the manifest against the released entry: its name (the entry's fork name, or the schema's), its version, its predecessors and its note. It reports who signed the release.

In a file name in `releases/`, `/` in the path becomes `_`, so `hhs/comments` at `1.0.0` is `hhs_comments-1.0.0-4a19b20c.rpack`. Lookup uses the manifest, not the file name.

A schema repository whose source imports a schema releases a fork of it (`isForkSource`, `readForkSource`, `draftForkRelease` in `schema_pack.ts`). Its `target-schema.sql` is one `IMPORT SCHEMA` and the `ALTER SCHEMA ... FORK TO $me:<name>` statements on it, `rpack import` runs in it and locks the one schema it forks, and a release is placed by `planImport`, the code that places a catalog's fork of an import, with the repository's earlier releases as the pins. The entry is written at the folder's version, with the fork's path as its `name`. The release file holds the imported schema's create and entries too, so `ReleasedSchemas` counts as the repository's releases the entries that are not in its imports, and a release's parents are the nearest of those below it. A fork's source is its rules, which no release holds as text, so `rpack new` starts a folder on one parent from the source that parent was released with (`forkSourceOn` in `commands.ts`). On several parents it starts as a catalog's folder does: from the highest parent's released source, with its `IMPORT SCHEMA` listing the highest of the versions the parents import, and with its rules kept when they give the parents' merged schema. When they don't, because another parent has rules the highest lacks, its `ALTER SCHEMA` is written again from the merged schema, as `reconcileForks` writes a catalog's fork (`synthesizeFork`), and `rpack new` says so. A rule written again is the difference between two schemas, so it is never a `RESTORE`: the merged schema holds no backfill value, and when a column the merge keeps was dropped by a parent, the build refuses with the `RESTORE COLUMN` to add. A merge that can't be written, such as one that changes the schema's parameters, is refused. `rpack set base` compares a fork folder's source, as text, with the one `rpack new` writes on the current base, and refuses without `--force` when they differ.

## The registry

Publish and pull need a place both tools can read without a service. The registry is a directory:

```
<registry>/
  index.json
  9c1f…e2a0/hhs/comments/a1b2…77c0/comments-1.1.0-91e03d12.rpack     <key id>/<path>/<object id>/
  4e12…77b3/editor/c3d4…19fa/editor-1.0.0-c09e77f1.rpack
```

`rpack` resolves it from `--registry`, then `$HHS_REGISTRY`, then `rpack.json`'s `registry` relative to the repository, then `~/.hhs/registry`. `rhost` uses the flag, then `$HHS_REGISTRY`, then `~/.hhs/registry`. It has no `rpack.json`. Any of them may be a URL, `http://` or `https://`, where the registry is only read: `rpack import`, `rhost init --catalog` and `rhost update --pull`. `rpack publish` and `rpack index` write into a folder, and refuse a URL, saying what named it. `rdb_tools/src/rpack/registry_location.ts` resolves the location for both tools.

`rpack publish` verifies the named release, or every release in `released` when the name is omitted, and copies the file to `<key id>/<path>/<object id>/<last segment>-<version>-<tag>.rpack`: the key that signed the release (a schema's signer, a catalog's author), its path, and the id of its schema or catalog, the ids in lowercase hex (`packageDir`, `registryFileName`). Nothing there can be in another package's way. What it refuses is the same version at another hash in that folder, a re-release: `publish --force` writes the new file and then removes the old one, in that order, and says which. Another object under the same key and path has its own folder: a first release made again, or one key's forks of two schemas that share a path. The publish then says the name is of several objects, and a reader adds the start of the id after the name (`mb:hhs/comments#a1b2`). A fork is filed under its own key, with the id of the schema it forks.

`index.json` lists what the registry holds, so it can be read where a folder can't be listed. `buildRegistryIndex` walks the registry from its root and reads each `.rpack`. A file is listed only where its signer, its path and its object place it. One that doesn't parse or sits elsewhere, another key's folder included, is left out with a warning. The signer is read from the file and not checked: the index decides nothing, and a reader verifies each file it takes. A package is a key, a path, a kind and an object id, and the index lists packages as an array, since a path alone is no longer a key. Each release has its version, hash, parents, file and note. A schema release adds its tables: the create's, then those the entries in the file add, drop and restore, read from the file without resolving the schema. A catalog release adds the schemas it carries, each as a package is listed: the key that created it, its path and its id, read from its create. Format 4 lists them so; format 3 listed them by path, which since HIP-34 names no schema, and a reader refuses it until `rpack index` writes the index again. Packages, and a release's schemas, are ordered by key, path and object, and releases by version then hash, so the same files give the same bytes. `rpack publish` rewrites the index after its writes and removals, and `rpack index [--registry <dir>]` rebuilds it on demand, in a repository or out of one. `parseRegistryIndex` refuses an index whose `file` is not the path the package, version and hash give, so an index can't point a reader anywhere else. `listRegistry` prints the index by name for `rpack list`.

`HttpRegistry` reads a registry at a base URL with plain `GET`s: `index()`, `read(path)` (undefined on a 404), and `list(dir)` answered from the index. Those two are `RegistryReader`, the part of `RpackProject` that `importSchemaFromRegistry` and `resolveCatalogInRegistry` take. `readRelease(name, version?)` fetches a release and refuses a file whose manifest isn't the package, kind, version and hash the index names. It does not verify the content: installing does. A request that gets no response throws with the URL and the reason. Publishing to a URL is not supported.

Given a URL, the tools run on an `HttpRegistry` the code they run on a folder. They fetch every release file of the one package asked for, choose among them, and verify the chosen one; `update --pull` checks descent on the files themselves. The index says which files exist and decides nothing else. Choosing from the index and fetching one file would save requests once a package has many releases, and is not done. The tools give each request 30 seconds. `rhost init --catalog` writes the release it resolved into a temporary file for `initApp`, whether it came from a folder or a URL.

`rpack import` runs in a version folder, a catalog's, or a schema repository's that is to release a fork. It resolves the name's key (`registryName`: a name of the repository's or the developer's, or the start of a key id among the keys the registry has), finds the schema in the registry under that key and path, the highest version when none is named, and refuses a catalog file. It verifies the file and that the key in the name signed it, copies it into `imports/` as `<name>-<version>-<tag>.rpack` with the name's key and path joined by `_` (`mb_hhs_comments-1.1.0-91e03d12.rpack`), records the schema's id under `imports[name]` with the version's entry hash, and inserts or updates `IMPORT SCHEMA` in the source, whichever way the statement there writes the key. A source that doesn't parse is left as it is, since where its import is can't be told: the lock and `imports/` are written all the same, and a warning names the first error and the version the statement should list (`upsertImportStatement`). A name the repository's publishers lack is added once `confirm` says so, and the import fails on a no or with nobody to ask. A name already held to another schema is refused before anything is written; `import --force` takes the new one, which replaces every version of the old. Importing a version that descends from one already listed replaces the ancestor. Importing a concurrent branch lists both versions. A version already locked at another hash is refused before anything is written. `import --force` replaces that version's lock and its copy in `imports/`, which is how a catalog takes a re-released schema. It warns about any other locked copy made on the old history, which needs `import --force` too, and a catalog already released on the old one is then re-released itself. A catalog left on a mix of the two histories does not build, and its re-release writes nothing.

`rhost init --catalog <key>:<name> [--version <v>]` resolves a catalog file the same way, refuses a schema, copies it into `catalogs/`, asks for any parameter the flags leave out, and writes `app.json`. The key is a name of the developer's, or of the repository the app folder is in, or the start of its id, which a device with no names uses. Identity parameters default to `$me`. `rhost init --release <file>` copies the given files and writes no keys.

`rhost update --pull` looks in the folder of the catalog it has, its author's key, its path and its id, all read from the release file in `catalogs/`, for a release that descends from the one installed, copies the newest such file into `catalogs/`, and then runs the update. Without `--major` the candidates stay within the major already shipped.

## Forks of an import

An imported schema's entries are its author's, and a catalog installs them as they are. What the catalog changes in it is a fork: one entry in the same schema object, signed with the release's key, under a name of the catalog's own, with the imported versions as its base. The import and the fork are two names of one object in the catalog's model (`model.ts`: a fork has `of`, the name it is a fork of), and each group keeps the name its source gives it. `fork.ts` places one name in a release, and its header states the rules.

### What the source may say

`IMPORT SCHEMA <name> VERSION '<v1>' [, '<v2>', ...];` stands before `CREATE CATALOG`. The name carries its key, as every name does. Each version is a vendored file. `readSource` installs them in the scratch replica as they are. They have to be releases of one schema, and no listed version may be in the past of another. The view at the listed heads is the upstream state. A source may import a schema and a published fork of it, which are two names of one object.

`ALTER SCHEMA <name> FORK TO <fork> AS (...)` after an import states how the fork differs from that state. It is legal only for an imported name, `FORK TO` is required, and the fork's name is under the repository's key, which signs it. A group that is to run the fork names it, `USING SCHEMA <fork>`, and one that names the import runs the import: forking moves no group, and a fork that no group names is refused. An inline schema is edited in its `CREATE SCHEMA`; a reset of an inline schema goes in `upgrade-manual.sql`, which does not alter an import. The statement takes no `VERSION`, `PARAMS`, `NOTE`, `BY`, `AT` or `BASE`. Several statements on one import name one fork, and their rules run in file order. `readSource` compiles the rules against the upstream state and applies them on top of it under a stand-in key; the result is the fork the catalog wants. The runtime is not shown these statements: it resolves each name a group gives through the pins `readSource` hands it. `SET FOREIGN KEYS` and `SET ALLOW RULES` replace the whole slot of that table on top of upstream.

A `RESTORE` among the rules changes nothing there: on the upstream state nothing is dropped. It says that what an earlier release of the fork dropped or reset is to come back, and the release decides whether anything does. A `BACKFILL` is encoded as a value of upstream's column.

If `ADD COLUMN t.c` fails because `t.c` is already in the upstream tables, the message says to precede it with `DROP COLUMN`, or to remove a redundant `ADD` when upstream has adopted a column the fork used to add.

### How an import is placed

The draft installs the imported files into the released replica (`Released.import`). No release changes: a release reads a schema at the versions it pins, and the new entries are above or beside them. Each name is placed on its own, the import and the fork alike, with the pins the parents have for the groups that now run that name (`pinnedFor` in `draft.ts`). A group may move from one name of a schema object to another, and brings its pin, so its schema never moves back.

- **The position.** A pin never moves back, so the release starts from the minimal cover of the parents' pin and the imported heads. A schema the parents do not have starts from the imported heads.
- **No rules.** The catalog is on the imported versions alone. The position is pinned as it is when no live entry of it lies outside the imported versions' past. Otherwise the release writes an entry on the position with the imported heads as its base and no rules. That is a merge back when the entries left behind are a fork's, and it is also how a catalog leaves an upstream branch its parents were on.
- **Rules.** The release writes the fork's entry on the position: the rules, the fork's path, and the imported heads as its base, left out when they are the whole position. It writes nothing when nothing new is imported and the parents' pin already has that schema under that name.
- **Restores.** `previewUpdate` says what the fork's rules would bring back at the position. Each such table or column needs a `RESTORE` in the source, which the entry then carries; a restore that brings nothing back is left out. With none, the release is refused and names it: a source that stopped dropping something, or a merge of a fork that is not mergeable.
- **The version** is the next patch above the highest version at the position. No range is reserved.
- **The verdict is the schema's.** The entry is tried with `previewUpdate` before anything is signed, so what the schema refuses is refused in the draft, with its reason: a required column restored without a backfill, or a merge that would adopt a foreign key.

The draft also carries, for an imported schema:

- **The report.** Where the fork stands against the imported versions (`reportFork`): what upstream has and the fork lacks or changed, each with the `RESTORE` that puts it back, and the fork's own tables and columns, which a merge would hide. It compares incarnations, so a column the fork reset counts as lacking.
- **What the move loses**, from the parents' state to the new one: tables and columns that are dropped, or reset. It warns when the bump is not major.
- **What comes back**, for each restore the entry carries: what the rows written meanwhile read, and whether a returning foreign key deletes rows.
- **Slots written twice.** The slots the newly imported entries wrote (`slotsWrittenBetween` the parents' pin and the position) that the fork's rules also write. The fork's rule stands, since its entry comes after its base.

`produceRelease` signs the entry with `updateSchema`, passing the name, the base and the release's note, and checks the result by the model: the resolved tables and parameters at the published pin equal `target-catalog.sql`. A resolved column also carries its backfill, which is no part of its definition, so `tablesOf` leaves it out wherever `rpack` compares definitions.

`build/update.sql` lists each import with the entries it is taken at, so a re-imported version makes another release, and shows an entry on an import with its base: `ALTER SCHEMA $mb:hhs/comments FORK TO $dev:blog/comments VERSION '1.1.1' BASE {#9c1f...} AS (   -- base: $mb:hhs/comments 1.1.0`. Names are written as the repository's publishers have them, and a key with no name there by its whole id.

### Merging parents that imported different heads

With one parent, the parent's released `target-catalog.sql` already describes the base, and it is kept verbatim. With several, `writeSource` collects the upstream versions imported for each name, drops any that sit in the past of another, and rewrites the `IMPORT SCHEMA` version list. It then applies the highest parent's `ALTER SCHEMA ... FORK TO` on that new upstream. If the result already matches the merged schema, that `ALTER` is kept verbatim. If it differs, one `ALTER` is synthesized from the upstream tables to the merged tables, under the fork name the text has, or else the one the merged parents are on. A column whose definition differs was reset in a parent, so the synthesized `ALTER` includes `DROP COLUMN` before `ADD COLUMN`, annotated as a reset from a parent. An identity-provider change cannot be expressed as an `ALTER`, and is refused.

## Parameter values

Schema parameters exist so each group carries the literals its rules close over, and so a later release can revise a literal by deploying a newer schema version. The group never reads the catalog to find them.

A schema create may declare up to 64 parameters, `{ name, type, default? }`, omitted from the payload when empty. A parameter on a create may omit `default`; every group using that schema then supplies a value. A parameter on an update must have a `default`, and redeclaring a name is rejected. An update has to change something: a non-empty migration, or at least one new parameter. A default has to match the parameter's type. A string default may not start with `$`, which is reserved for `$author`, `$row`, and `$param`.

In a rule, a comparison or `like` operand lowers `:name` to `{ param: name }`. An `EXISTS` comparison lowers it to the string `$param.<name>`. The table-query operand type is unchanged, so a parameter cannot appear in a query. Names in a create or update have to be declared on the schema at that entry, with a type compatible with the column they are compared to. Concurrent schema branches that declare the same name converge when type and default agree; otherwise the higher schema version wins, then the larger entry hash.

The group's create payload holds the values set at creation. A schema deploy may carry `params`, the values that deploy adds or revises, and its meta lists exactly those names under `param`, next to the `ref` and `barrier` tags, so the fold can use the DAG's indexed covers. A deploy that carries values must move the schema version: the target is at or above the group's current version and different from it. A deploy that repeats the current version stays valid and cannot carry values.

The effective value of a parameter at a view is the group's resolved write, or the schema default when the group has not written it. If neither exists, or the value does not match the type that won, every atom that reads the parameter is false.

The fold is per name, because a later deploy may move the schema and leave `:max_len` as an earlier deploy set it. Causal candidates are the cover of deploys that wrote that name. Concurrent candidates are the deploy barriers that wrote it, concurrent with the position and visible from the view's `from`, the same widening the schema version uses. The create value is the base when nothing has written it. Candidates causally below another are dropped. The rest rank by the schema version the write was aimed at (the highest semver among its target schema entries), then those entries' hashes as a sorted key, then the hash of the write itself: the deploy entry in the group, the release entry in the catalog. A causally later write wins before any of that.

Catalog definitions and changes store the same literals. A change may carry parameters only when it moves the group's schema version, and the folded values plus the schema defaults have to cover every parameter of the target view. At group creation the payload receives the definition's values, not values folded from later releases, so the group id stays fixed. The member's target values are what a merge of the database's maximal deployed releases would resolve. The planner deploys when the group's version is behind that target, carrying the target values that differ from the values resolved at the frontier. A missing group whose target version is already ahead of its definition gets a catch-up deploy with the same difference. A group that has reached the target version and still differs — possible after a full tie — gets no deploy; the next release that moves its version fixes it. `catalogStatus` lists parameters that differ from the target.

In `target-catalog.sql`, `diffCatalog` compares effective values: the explicit value, or the schema default. Writing a value equal to the effective one emits nothing, so stating a default explicitly is quiet, and omitting an entry whose base value equals the default is quiet too. Omitting an entry that changes the effective value is refused, with the hint to write the default's value. A value that differs while the schema pin does not move is refused, because values only change with a version move.

`CONSTANT :name = <literal>` is a literal — string, number, or boolean — from that line on. Declaring it twice is an error. Sharing a name with a catalog parameter or with any schema parameter in the script is an error, so `:name` on the right of `WITH PARAMS` means one thing. Using a catalog parameter there fails with the reason that schema parameters take literals or constants.

`rpack new` renders a group's `WITH PARAMS` from the folded values at the parents, so the new folder starts from the values the group has, not from the values in its original definition.

## Bindings and table maps

Table maps exist so one schema text can be instantiated on tables whose names the schema did not choose, while catalog-authored clauses keep using the names their author wrote.

`tableMaps` on a group definition and on the group create payload is `{ [alias]: { [schemaTable]: foreignTable } }`, omitted when empty, so a group with no renames keeps the bytes it had before the field existed. Every alias is a binding, every inner map is non-empty, and every name is a valid name. An entry that maps a table to itself is rejected. An entry may name a foreign table the schema does not yet reference, as long as that table exists in the bound group.

Schema-originated references resolve through the map: row restrictions, foreign-key liveness, foreign-key adoption on deploy, foreign-key row ids in the runtime, and the projection's cross-group resolver. `USING IDENTITIES`, `ALLOW DEPLOY IF`, and `ALLOW UPDATE REF` resolve the real table name, with no map. Today `ALLOW UPDATE REF <binding>` is checked and evaluated in the observed group's frame: an unqualified table is that group's table, and a qualified `a.t` uses the observed group's own bindings.

Several aliases may share a target group id. The format allows it. The observer keeps one forward-only version reference per observed object, so those aliases share one `ref-advance` stream and one snapshot of that group's tables. All `canObserve` predicates declared for aliases of that id are combined with `and`. An alias with no predicate adds none. Loops that observe bound groups automatically — the catalog planner, the adapter, and the runtime — deduplicate by target group id, so two aliases do not append two barriers. Diagnostics name the aliases joined with `/`.

`groupViewReason` runs when a group is added and when its schema version moves. It checks the map's foreign tables, schema foreign keys and `EXISTS` atoms after the map (table exists, searched columns `PUB` and of a compatible type), catalog clauses by real name, and the group's parameters against the target schema. `existsMatching` returns false when a searched column is absent or not `PUB`, and the predicate's truth view treats that as false, so a concurrent drop fails the rule closed.

## Read-only FILES

A `FILES` definition is immutable, and the bytes already stored under it have to keep their address. `target-catalog.sql` lists the writable ones. When a release drops a table or column a released `FILES` reads, the source cannot name it — reading the missing table fails, and the message says to remove the `FILES` — so the author leaves it out. The draft warns once: `FILES media becomes read-only in 1.1.0`, with the schema fact that caused it. The `FILES` stays in the catalog. Later releases do not warn again. The parents' model, which is what `new` writes and what the source is compared to, omits it. Listed again unchanged, once its tables are back, it is writable again. Its name cannot take a different definition.

At the group versions where the identity table or the write rule's tables are gone, no key resolves or the write rule is false, so reads keep working and writes and reference advances are refused. Mounts report `writable: false` and keep local changes until a key can write again.

## Running a release on a device

This is the device side of the three decisions. Network settings, file-mount layout, and the client protocol in full are in [rhost](../rhost). What follows is the part that decides whether a shipped release is installed, admitted, and deployed.

Commands act on the application in the current folder, or `--app`. From a host folder, a command with no host name acts on that host. `create` and `join` name a new host `default` when none is given. `remove` always takes the name.

```
rhost init (--release <file>... | --catalog <key>:<name> [--version <v>] [--registry <dir|url>]) [--param <name>=<value>]...
rhost create [<host>] [--catalog <c>] [--name <n>] [--key <label>] [--passphrase-env <VAR>] [--mesh <json>|@<file>]
rhost join <database-id> [<host>] [the same host options]
rhost remove <host>
rhost update [<host>] [--pull] [--major] [--registry <dir|url>] [--yes]
rhost deploy [<host>] [--version <v>] [--param <name>=<value>]...
rhost start [<host>]
rhost stop [<host>]
rhost serve [<host>] [--passphrase-stdin]
rhost status [<host>]
rhost events [<host>] [--after <id>]
rhost whoami [<host>]
```

`create` and `join` ask for a key and a network scope when the flags and `app.json` leave them out. The key prompt lists the keystore, with an option to create a key pair. The passphrase source is recorded as `prompt`, or `env:<VAR>` with `--passphrase-env`. Without a terminal, `--key`, a scope, and `--passphrase-env` are required. The public key is stored on `host.json`, so `whoami` and the client read it without the keystore. The host finds the private key by key id, so relabeling it in the keystore changes nothing. The recorded public key has to match. A missing key names the host, the label, the short key id, and the keystore.

`start` unlocks each key once, asks once per key id, and fails before any process starts when a passphrase is wrong. It passes the passphrase over a pipe and returns when each host reports that it is serving. `serve` runs one host in the foreground. A running host holds `hosts/<name>/run/rhost.lock`, logs to `rhost.log`, and listens on `rhost.sock`. `stop` signals the process in the lock. `start` does not create a database. Nothing watches `hosts/` for new folders.

On start, and on `update`: install the shipped release (a no-op when its entries are present), set the adoption range to `<(M+1).0.0` where `M` is the shipped major, adopt, and deploy when the shipped release is above every deployed one, `autoDeploy` allows the bump, the key may deploy, and every newly declared parameter has a value. Otherwise `notDeployed` says why and `missingParams` lists the gaps. A hold is not an error. The host still starts and syncs on the release it has.

`deploy` deploys the shipped release, or the one `--version` names, whatever `autoDeploy` says. It runs in its own process and unlocks the key itself. A running host picks the deploy up. The key must be allowed to deploy. A release at or below one already deployed is refused. A release that is merely concurrent with a deployed one — 1.5.1 beside 2.0.0 — is accepted here, and is not taken automatically, because automatic deploy requires the version to be above every deployed one. New parameters come from `params` or from `--param`, as `$me`, `$<label>`, or a JSON value. On a terminal the missing ones are asked; otherwise the command fails and names the flags. A parameter already set is refused. Nothing is written to `app.json`.

`status` prints deployed releases as `2.0.0 + 1.5.1`, the adoption range, held releases, member groups, and the two flags `upgrade required` and `host behind`. Peers, file mounts, and the last error come from the socket, so they appear while the host is running. A stopped host is computed from the store, and computing it admits nothing: the adoption range is set only in the runtime config. `events` lists rejected and voided writes from the projection. Both `events` and `whoami` work while the host is stopped.

`remove` stops the host and deletes this device's copy. The database lives on in every other replica.

A host's key is the unit of linkability. Separate connections still present one identity while the key is shared, including creator authority and identity rows.

The application reads `db/data.sqlite`. `rhost_client` covers the rest. In process, `me`, `registerKey`, and the event log go through the running projection. `status` and `watchStatus` come from the host. Over the Node socket, `status` is a stopped status from `host.json` when no process is running, and `me` and `registerKey` use the projection file directly, so they work while the host is stopped. Before the first start there is no projection file: events are empty, and `me` and `registerKey` fail. The socket carries `status`, `watchStatus`, and `unwatch`. A closed or slow connection drops its watches. Nothing that signs is on it.

Embedded, `openApp(dir)` from `rhost_node` uses the same folder as the command line. `create` and `join` do not start the host. An embedded host takes the same lock and socket as `serve`, so the command line reaches it and the two do not serve it at once. In the browser, `Rhost.open(config, browserPlatform({ releases, prompt }))` keeps each host's record, replica, projection, and keys in IndexedDB, and file mounts in the origin private file system. `serve(app, host)` is what a tab calls. The tab that gets the Web Lock runs the host. A tab that finds it held stays queued and takes over when the holder closes. A tab that never calls `serve` is only a client, reached through a BroadcastChannel.

`app.json` and `host.json` are strict at every depth. A host value replaces the same key from the application: `scope`, each transport, and the whole `discovery` list. On `internet`, an omitted WebRTC section listens at `wss://signal.mypeer.net:4612` and an omitted tracker is `wss://tracker.mypeer.net:4610`. On `localhost`, an omitted WebSocket listens at `ws://127.0.0.1` on a free port. Two hosts cannot share a WebSocket port. `projection.files` mounts `FILES` members as folders; a mount whose `FILES` is not in the deployed catalog yet stays pending and attaches when a deploy brings it. The path rules and the on-disk layout are in the rhost README.

## Where the code lives

The split follows `mesh`: a browser-safe core, and a package per platform. `rpack` depends on the replica, the language, and Rdb, and on none of sync, mesh, projection, or rhost. `rhost` is what applications embed, and the platform — store, projection target, mesh, keystore, config files, the client listener — is injected.

```
rdb_tools                 bins rdb, rpack, rhost, rkeys; the terminal prompter; staging
  ├─ rdb_repl             \sync and \project call rhost's services
  └─ rhost_node           SQLite stores, keystore, node mesh, lock, run/rhost.sock
       └─ rhost           the application: hosts, the in-process client, the dispatcher
            ├─ rpack      release files, install, the producer
            ├─ rdb_projection
            ├─ sync, mesh
            └─ rhost_client
rhost_client              the client interface and the wire protocol
rhost_client_node         the socket and the projection file
rhost_browser             IndexedDB, browser mesh, origin-private files, Web Lock
rhost_client_browser      other tabs, over a BroadcastChannel
```

The producer is `modules/rpack/src`: `project.ts` (the `rpack.json` and `publishers.json` shapes), `names.ts` (a name as text), `keys.ts` (the names a command goes by, and the stand-ins), `model.ts` (the catalog model), `source.ts` (reading `target-catalog.sql`, including imports and their forks), `fork.ts` (placing an import in a release, and the fork report), `schema_line.ts` (how a schema version is shown), `schema_pack.ts` (schema repositories, and those that release a fork), `released.ts` (the installed release files), `schema_diff.ts` (the schema diff, its items, and the two functions the drafts and other programs call), `schema_reset.ts` (resets allowed by item), `subject.ts` (what a refusal or a warning is about), `catalog_diff.ts`, `draft_hints.ts` (the hints the drafts add, which name files), `draft.ts`, `format_draft.ts`, `produce.ts`, `write_source.ts`, `commands.ts`, `format.ts`, `export.ts`, `install.ts`, `verify.ts`, `inspect.ts`, `registry.ts`, `http_registry.ts`. The file-system project, the publishers file beside the keystore and `stage` are `rdb_tools/src/rpack`. Callers pass an `RpackProject`, a `KeyVault`, and the developer's publishers. A schema repository reads the vault only to release.

```ts
const project = new MemoryProject();
const ctx = { project, vault };
await initProject(project, 'editor', 'dev');
await newVersion(ctx, '1.0.0');
await buildVersion(ctx, '1.0.0');
await releaseVersion(ctx, '1.0.0', (label) => vault.unlock(label, passphrase));
```

`describeFolder` and `produceVersion` are what staging uses: whether a released folder still makes its release, and the folder's release signed without writing it. `exportRelease`, `installRelease`, `verifyRelease`, `parseReleaseFile`, `parseSchemaReleaseFile`, `parseAnyReleaseFile`, and `serializeReleaseFile` are the file format. `publishToRegistry`, `importSchemaFromRegistry`, and `resolveCatalogInRegistry` are the registry.

Schema parameters, table maps, and non-injective bindings live in `rdb` (`rschema`, `rtable_group`, `rcatalog`, `rdb/instantiate.ts`, `rdb/catalog_update.ts`, `rdb/conformance.ts`), are parsed and rendered in `rdb_lang`, and are followed by `rdb_projection` and `rdb_runtime` where a foreign table or an automatic observation is resolved.

After a workspace build, `npm test` in the repository runs the suite. The host tests use the catalog in `modules/rdb/examples/editor.sql`.

