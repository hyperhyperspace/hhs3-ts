# rpack

An application built on [Rdb](../rdb) keeps a full copy of its database on every device. The shape of that database — which tables exist, what a row is allowed to do, which groups a database is made of — changes over the life of the application. The copies do not update together. A device can be offline, an admin can wait, and the software on a device can be a version behind the catalog.

Three decisions have to be made, by three different parties, before a device starts using a new shape:

- The **developer** designs the catalog and publishes versions of it.
- The **admin** of one database decides that this instance will take a published version.
- Each **device** admits a version only when the software it is running can still read the data.

`rpack` is the developer's tool. It turns the catalog the developer wants into a signed release file. `rhost` runs on every device, the admin's included. It installs the releases the application ships, deploys them where that device's key has the authority, syncs, and keeps a local SQL database current for the application to read and write. The mechanics of both tools are in [IMPLEMENTATION.md](./IMPLEMENTATION.md). The host's own surface is in [rhost](../rhost).

## Three decisions, made at different times

A single migration, applied because the developer published it, would change every instance at once. That includes instances whose admin has not accepted the new shape, and devices whose installed software has no code for the new columns and rules. Reading those columns with old code, or enforcing new rules the user interface was not built for, is how a replica corrupts its own view of data it is supposed to keep.

So the three decisions stay separate, and each one is a different verb in [Rdb](../rdb/INTERNALS.md#databases-catalogs-and-releases).

**Release** is the developer's. A catalog is a signed history of versions. Each version records what changed from its parents: group definitions it adds, and the schema version it sets for groups that already exist. Every replica checks that signature from the file itself. The developer can be offline, and the peer that delivered the file is not the authority.

**Deploy** is the admin's. Deploying records, inside that one database, which release the instance is on and the parameter values that release needs. A deploy moves forward only. When two releases are both deployed and neither contains the other — a 2.0.0 and a 1.5.1 fix that branched before it — the instance runs both, written `2.0.0 + 1.5.1`, until some release above both is deployed. Each group then aims at the union of the schema versions those releases name.

**Adopt** is each device's, and it is automatic. A deploy that arrives by sync is applied to a group only after this replica has admitted that schema version. The application decides the range from the release it ships. A build whose newest release is major `M` admits every deployed release below major `M+1`, and holds anything newer. The bound is an upper bound because this build can still read every older release. A range that started at major `M` would hold a 1.x fix the code understands, and the device would refuse data it is able to accept. Updating the application is what raises the ceiling. Until then the data stays on a shape the installed code understands, and the application can ask the person to update.

The admin's device is also just a device. Creating a database makes that host's key a creator, which is who may deploy when a group states no further rule. A group's `ALLOW DEPLOY IF` can name other keys. A host that joined deploys when the database names no creators, or when a group's `ALLOW DEPLOY IF` grants its key. Every other replica receives the new entries by synchronization and admits them when they fall inside its range. For those replicas the release file is what sets the range, and what lets the first start work offline: the file carries the release and its whole past, and installing it checks every signature from the file itself.

## What a release promises

A fix on an older line of the catalog has to be publishable after a newer line exists. 1.5.0 ships, then 2.0.0 on top of it, and then 1.5.1 is parented on 1.5.0. A database that already deployed 2.0.0 can deploy 1.5.1 as well, and then runs `2.0.0 + 1.5.1`. The next release, 2.0.1, takes both as parents, and the instance is a single release again. Where both sides changed the same slot, the higher schema version wins, and equal versions fall to the larger entry hash. The author's numbering is the tie-break.

The rule that makes this work is small. Versions are strict semver, and a release's version is above every parent's. 1.5.1 qualifies because its parent is 1.5.0 and its version is above that parent.

Schemas carry their own versions for this, separate from the catalog's. A schema can be shared by many catalogs, so its history is not the catalog's history. Inside one catalog, a release that changes a schema gives it that release's version, unless the source states a version of its own. A stated version on a schema that actually changed must be above every version that schema already has. An unchanged schema may state only a version it already has.

Two releases can end up with the same version number, for example when two people release at once. The file name carries a tag, the first eight hex digits of the release hash: `editor-2.0.0-8b21d0aa.rpack`. Where a version alone is ambiguous, the tag is part of the name: `2.0.0-8b21`.

Admission is stored in the replica, and it stays. A REPL session that widens the range on the host's store admits that release for the application too.

## The developer writes the catalog as it should be

The alters in a release depend on which parents it has. A merge of 2.0.0 and 1.5.1 produces different alters from a release whose only parent is 2.0.0, even when both are trying to reach the same catalog. The author is in charge of the destination. `rpack` derives the alters.

Each version under way is a folder. `target-catalog.sql` is the catalog as that version should leave it: `CREATE SCHEMA` statements and one `CREATE CATALOG`, with no `ALTER`. `version.json` names the parents. `upgrade-manual.sql` holds the steps the diff has to be told explicitly, almost always a reset. From those, `rpack` writes one schema update per changed schema and one catalog release that pins the new schema versions.

```sql
CREATE SCHEMA $dev:hhs/user AS ( ... );
CREATE SCHEMA $dev:hhs/doc AS ( ... );

CREATE CATALOG $dev:editor PARAMS (:admin identity) AS (
  TABLEGROUP user USING SCHEMA $dev:hhs/user
    USING IDENTITIES identities
    WITH ROWS (
      identities (keyId = :admin, publicKey = publicKey(:admin), name = 'Admin'),
      caps (label = 'manager', grantee = :admin)
    ),
  TABLEGROUP doc USING SCHEMA $dev:hhs/doc
    BIND user => user
    USING IDENTITIES user.identities
);
```

A group may say `AT LATEST`. That means the schema version this release pins. A hash, or a set of versions, would fight that pin, so the source refuses them. A catalog `VERSION`, `NOTE`, or `BY` may be written when it agrees with the release: the folder's version, the note in `version.json`, and the signing key in `rpack.json`. That key is the catalog's author: it signs the first release, and only it can sign another. A repository whose key is a different one is refused when it drafts a release.

Two kinds of edit are refused, because guessing would either destroy data or pretend two groups were one.

**A column redefined in place** — its type, default, nullability, or constraints — and a table's identity-provider flag flipped in place. The migration that changes those is a drop followed by an add, and the drop clears the values. The author says so. `upgrade-manual.sql` drops the column, `target-catalog.sql` describes the column with its new type, and the diff sees it missing and adds it back. Drop plus add in one update is the reset. The refusal's hint gives every line the reset needs: a foreign key on the column, or a restriction that reads it, is cleared before the drop, and the diff puts it back after the add. A column that is its table's only column, or that the table's identity provider names, can't be dropped, so the hint resets the table instead.

**A change to an existing group's bindings, gates, identity provider, or genesis rows.** A group's identity is that definition, together with the database and the parameter values used when it was created. A different definition is a new group.

A catalog parameter can be added. Removing one, or changing its type, is refused: databases that already stored a value would have nowhere to put it. A new parameter has to be given a value at deploy time, or the deploy waits.

Some edits release with a warning. Dropping a table or column, or changing foreign keys, restrictions, or concurrent deletes, without raising the major, is the author telling old software that it can still read this. Restrictions are included because a tighter rule and a looser one look the same to the diff. A new parameter warns because some deploy will have to supply it. A lower release left outside this release's past warns because a database running that lower release will keep running it beside the new one until a later release includes it. The warning names each table, column or setting once, by what the update does to it: `resets column orders.customer`, `changes the foreign keys of orders`.

A `FILES` definition is immutable in the same spirit as a group: a release may add one, and it may not change or remove one. People have stored bytes under it. When a later release drops a table or column that a `FILES` reads, the source can no longer name it, so it is left out. The draft warns that the `FILES` becomes read-only — writes stop, the files remain — and later releases stay quiet about it. Publishing a new `FILES` is how a writable folder comes back. Once the tables exist again, listing the same definition makes it writable again. The name cannot be reused for a different definition.

## One repository, every version

Computing an upgrade path means seeing every release that exists. A catalog therefore has one repository, on a single branch, and the files in it are the whole input, so a release can be rebuilt from the folder alone. An application target — desktop, web, server — has its own repository, with ordinary branches, and keeps a copy of the release files it ships.

```
editor/
  rpack.json              name, signing key, which folder made which release
  publishers.json         the names its sources give to keys, each with its key id
  releases/               the release files, and nothing else
    editor-1.5.0-3f9a1c2e.rpack
    editor-2.0.0-8b21d0aa.rpack
  work/
    2.0.0/
      version.json        parents, and an optional note
      target-catalog.sql
      upgrade-manual.sql  resets the diff must be told
      test-data.sql       rows to insert after deploying this release
      staging.json        how the staging app projects and syncs
      .released/          the inputs and update.sql as signed
      build/              generated; not committed
      stage/              generated; not committed
```

`rpack.json` names the catalog and the signing key, by the name `publishers.json` gives it: `rpack init` records the key there under its keystore label (`~/.rdb/keys.json`, shared with `rdb`), and the keystore is asked for the key by its id, so it may hold it under another label. Its `released` map records which folder produced which file. A folder absent from the map is a version still under way.

A version starts with `rpack new`. The default parents are every release with a lower version that is not already in the past of another release: the frontier just below this number. `target-catalog.sql` starts as the highest parent's released source, with the other parents' changes written in, so a release made from it unchanged only settles the versions the parents disagree on. The version must be above every parent. Several versions can be under way at once, each in its own folder.

```
rpack new 1.5.1                  # parent 1.5.0, even if 2.0.0 already exists
cd work/1.5.1
rpack status                     # version, parents, and what it would sign
rpack build                      # write build/update.sql, or the refusals
rpack release                    # sign, write releases/ and .released/
```

`rpack build` writes the derived statements to `build/update.sql` and prints that it did. A refusal or a failure prints the reason, writes nothing, and removes the `build/update.sql` an earlier build left, so the folder never shows a file this build didn't make. `rpack release` signs that draft, checks the file in a fresh replica, checks that the file reads back as `target-catalog.sql`, and then writes the release file, `.released/`, and the `rpack.json` entry. The working files stay as they are. The same inputs give the same bytes. On a terminal it shows the same summary as `status` and asks before signing.

`rpack set base` moves a folder onto different parents and writes the starting files again. Work already done on the current base stops it, unless `--force` discards that work. `rpack log` shows the history, the lower releases that no higher release includes yet, folders whose files have changed since they were signed, and the versions under way.

### Making a release again

A release that turns out wrong before anyone else has it can be signed again. `rpack release --force` in its folder replaces the file with one made from the working files. Dependents — releases built on it — are made again from their own folders, on the new parent. A dependent that does not build stops the whole re-release, and nothing is written. The writes finish by removing the old files last, so an interrupted run leaves extra files and never a missing release.

A catalog release is only known once it is signed, so a re-release asks for the passphrase and then says what changed. When the release comes out the same, nothing is replaced and nothing is asked; the folder just reads as released again.

A file that was already shared stays a valid release. A replica that has it holds it next to the new file of the same version. Re-releasing is for releases nobody has yet. Re-releasing the first release starts a new catalog: replicas of the old one take none of the new releases.

### Seeing the upgrade against data

`rpack stage`, in a version folder, builds an ordinary one-host application under `stage/` and replays every release in that version's past. Each release is deployed, and then the rows in that release's `test-data.sql` are inserted, so each upgrade meets the rows of the releases before it, written in that release's shape. At the end the database is projected once. `hosts/default/db/data.sqlite` is current without a host running, and the command prints what the last deploy did to the rows.

A folder that still makes its signed release is replayed from that file, and no key is needed. Any other folder replays its parents and then signs the planned release in memory. Nothing is written to `releases/`. Before the first release the creators are stand-in keys, so no passphrase is needed either. `staging.json` carries the host's network settings and the application's `allow`, projection, deploy policy, and parameters. Schema repositories have no groups to deploy, and `stage` refuses there.

Sample rows use `$labels` as stand-in keys. `$admin` is the staging database's admin, and the staging keystore holds those stand-ins with an empty passphrase so the host can run unattended.

## On each device

One application can serve many databases. A forum application may have one database per forum, each with its own admin and its own members. On a device the application is a folder of release files and settings, and each database is a **host** with a folder of its own:

```
my-app/
  app.json                 the same on every device
  catalogs/                the release files this build ships
  hosts/
    default/
      host.json            the database, the key, the network
      rdb/replica.rdb      this host's replica
      db/data.sqlite       the projection the application uses
      run/                 lock, socket, log of the running process
```

Hosts share the shipped releases and the application settings, and nothing at runtime. Each has its own replica, so names stay unique inside a host and removing a host is deleting its folder. Each signs with its own key and syncs on its own connections. A peer met in one host learns nothing about the others through them. With the command line, each host is its own process.

`app.json` is what this build of the software is. `releases` points at the folder of release files, copied from the catalog repository or pulled from the registry. For each catalog the newest file ships, and two files of the same version are an error. That file's major is the newest major this code understands, so each host admits every deployed release below the next major and holds anything newer.

`params` supplies values for creating a database and for parameters later releases declare. `$me` is the host's key, `$<label>` another key in the keystore. `autoDeploy` says when a host that is allowed to deploy should take the shipped release: `minor` (the default) takes patches and minor bumps, `major` takes anything, `none` waits for an explicit deploy. Only a release above every deployed one is deployed automatically. A release that declares a parameter `params` does not set is held too; status names the parameter, and supplying it is a deploy. The value is kept by the database. It is set once.

`allow` is which peers may replicate. Each entry is `everyone` or `group.table.column`, optionally with a condition, and a key is listed when it appears there. A host gives entries only to listed peers, and takes only listed peers into its swarms. The one exception is a host that has just joined: it admits any peer until it finds its own key on the list, and gives entries to none it does not find there. With no `allow`, every peer is accepted. This is part of the application, and a host does not replace it. rhost's [Allow lists](../rhost/README.md#allow-lists) has the whole account.

`projection` is the local SQL file and, when set, the indexes and file mounts this platform uses. `keystore`, when set, is a keystore of the application's own; otherwise keys stay in the user's keystore, and the application folder holds none.

`host.json` is written when the host is created or joined. It records the database, the key this host signs with, and how it meets peers. A joined host adds one thing to it later, once: `listedAt`, where it first found its own key on the `allow` list. One host, one writer: the application's writes, any deploys, and the sync handshake. A host may replace `params`, `autoDeploy`, `projection`, or the network settings. `releases`, `keystore`, and `allow` stay the application's. Both files refuse a field they do not know.

Creating a database deploys the shipped release with this host's key as creator. Joining fetches an existing database. Neither starts the host: a misconfigured device should not create a database by being launched. On start, a host installs the shipped release, admits everything below the next major, deploys when `autoDeploy` and the key's authority and the parameters all agree, then syncs and opens the projection.

Status is how a person tells the two directions of the gate apart.

- **Upgrade required.** A newer major is deployed in this database and this build is holding it. The software needs to be updated before this device can read that shape.
- **Host behind.** This build ships a release the host has not deployed. The reason is one of: `autoDeploy` is `none`, the release is a major and `autoDeploy` is `minor`, this key may not deploy, or a new parameter has no value.

The application itself uses the projection, `db/data.sqlite` unless configured otherwise, with ordinary SQL. Tables are named `<group>_<table>`. Writes are optimistic. The host ingests them, signs them, and replicates them. A write can still fail afterwards: rejected at ingestion when it breaks a rule, or voided later when a concurrent change wins, such as a revoked permission or a deleted parent. The row returns to its replicated state and an event is logged. `upgradeRequired` on the host's status is how the application asks the person to update.

`rhost_client` is the interface for what SQL does not cover: this host's key, registering someone else's public key, the event log, and status. The socket a running host listens on is read-only. Anything that signs, a deploy included, happens in a process that unlocks the key itself. A browser has no folder and no socket; the same `app.json` and the release bytes are handed to the browser platform, which keeps each host in IndexedDB. The tab that holds the lock runs the host.

## Whose a name is

The name of a schema or a catalog is a key and a path: `$dev:hhs/doc`. The key is the one that signs it, so a name cannot be taken, and it is always written. A source writes it one of two ways:

- **By its id**, whole or by its start: `#9c1fQe2a:comms/chat`. That needs nothing.
- **By a name**: `$mb:comms/chat`. A name for a key is whoever reads it's own, and comes from one of three places:

| Where | What it holds | Managed with |
|---|---|---|
| The keystore | the keys you hold, each by its label | `rkeys` |
| `publishers.json` beside the keystore | your names for other people's keys | `rkeys publisher add\|remove\|list` |
| `publishers.json` in the repository | every name its sources use, the repository's own key included | `rpack publisher add\|remove\|list` |

```
rkeys publisher add mb '#9c1fQe2a…'     # your name for a key, kept beside your keystore
rpack publisher add mb                  # the same name for this repository: it is in your file, so no key id is needed
rpack publisher add acme '#4e12'        # or a key id, whole or by its start among the keys the registry has
rpack publisher list
```

- **Nothing else names a key.** A release file holds key ids and paths, and no names. A registry suggests none. Adding a name is something you do, with a key id you got from its owner or read off `rpack list`.
- **A repository's sources use its own names.** `publishers.json` is committed, so `$mb` in a source is the same key for everyone who builds the repository. A source that uses a name only you have is refused, with the command that adds it.
- **Inside a repository its names win.** If you call another key by the same name, the repository's meaning is used there, and the command warns, naming both keys.
- **Reports show your names.** `rpack verify`, `rpack inspect` and `rpack list` show a key by the repository's name for it, then yours, and otherwise by the start of its id.

## Schemas that more than one application can use

Comments, reactions, follows, and users get rewritten in every application if each catalog owns their history. In Rdb a schema is already its own object, pinned by the groups that use it, and every entry of it is signed by whoever wrote it. So a shared schema is signed once, by its author, and every application that uses it holds the same object: the same id and the same entries. An application still has to be able to build without asking the network what the schema is today.

A schema therefore has its own `rpack` repository (`rpack init --schema`), with a key of its own in `rpack.json`. That key is the schema's author: `rpack release` signs the schema's create with it, and every later release as an update on the one before. Its `target-schema.sql` is one `CREATE SCHEMA $me:<path>`, since the repository's key is the signer (`$me` and the key's own name mean the same there). A release file holds the schema with the entries up to that release, as a catalog's file holds the catalog. No file carries a signature of its own: an entry's signature covers its place in the history, so the one on a release covers everything below it. The same commands build them: `new`, `status`, `build`, `release`, `log`, `verify`. `stage` belongs to catalogs, which have groups to deploy.

A catalog takes a published schema with `rpack import mb:hhs/comments` (on a command line the `$` may be left out, since a shell would expand it). That verifies the file, which checks every signature in it and that the key in the name signed it, copies it into `imports/`, and locks it in `rpack.json` under its name: the schema's id, and the entry of the imported version. Then it writes an `IMPORT SCHEMA` line into the version's `target-catalog.sql`. `build` and `release` read that vendored copy alone. The lock is what makes a later build reproduce the same schema when the registry has moved on, and what refuses a later import under the same name that is another schema.

An import under a name the repository does not have yet asks first, `Add mb (publisher of hhs/comments) to this project's publishers? y/n`, and a no fails the import. With no terminal it fails too, and names the command; `--yes` answers for a script. A key with no name at all is imported by its id, `rpack import '#9c1f:hhs/comments'`, and the source then carries the whole id.

```sql
IMPORT SCHEMA $mb:hhs/comments VERSION '1.1.0';
```

A release that imports a schema installs its entries as they are and signs nothing for it. The catalog's groups pin the imported version, and the release file ships the schema's own object. `rpack verify` shows it by name and version, and `build/update.sql` lists each import with the entries it is taken at.

A version alone names no entry: two names in one schema number their entries apart, so `$mb:hhs/comments` 1.1.1 and `$dev:blog/comments` 1.1.1 can be two entries of the same schema. What maps a version to a hash is the entry itself, which carries its version, its path and its signer. `rpack inspect` lists them for any release file, a catalog's or a schema's, given as a file or as a name and a version to find in the registry:

```
schema   #QIqb…, created as $mb:hhs/comments
at       $dev:blog/comments 1.1.1, on $mb:hhs/comments 1.1.0
  1.0.0  $mb:hhs/comments    4a19b20c  the create
  1.1.0  $mb:hhs/comments    91e03d12
  1.0.1  $dev:blog/comments  c7d2e811  discarded
  1.1.1  $dev:blog/comments  5be0a3f4  base 1.1.0, pinned
```

`verify` says whether a file is good. `inspect` says what is in it, and which entries an entry with a base discards.

An import and a schema the catalog creates are two names, and stay two: `$mb:hhs/comments` is its author's, and a `CREATE SCHEMA` in a catalog's source is under the catalog's key. A group does not move from one to the other, since they are different objects.

A schema release that turns out wrong can be made again too. `rpack release --force` in its folder replaces it, and makes the releases built on it again, by the rules a catalog follows. It replaces the files in the schema's own repository and nothing else. A registry that already holds the old file refuses the new one until `rpack publish --force` replaces it. A catalog that imported the old one keeps it until `rpack import --force` replaces its copy and its lock, and a catalog already released on it has to be re-released. `rpack` says so before it asks, and again when it is done. Re-releasing the first version makes a new create, which is a new schema under the same name: a registry files it beside the old one.

`rpack publish` copies a release file into a directory registry. A directory can be copied and read offline, which is the whole distribution mechanism these tools use. The directory is `--registry`, then `$HHS_REGISTRY`, then `registry` in `rpack.json`, then `~/.hhs/registry`. A package is filed under the key that signs it, its path, and the id of its schema or catalog, the ids in hex:

```
<registry>/9c1f…e2a0/hhs/comments/a1b2…77c0/comments-1.1.0-91e03d12.rpack     key id / path / object id
<registry>/index.json
```

- **Publishing cannot collide.** A key's folder is its id, so nobody can publish under someone else's name, and a file that its folder's key did not sign is left out of the index.
- **The same version at another hash is refused**, since that is a re-release: `--force` replaces it.
- **A key and a path may hold more than one object**, each in its own folder: a schema re-released from its first version, or a fork beside another. The publish says when a name is now of two, and a reader then adds the start of the id: `mb:hhs/comments#a1b2`.
- **`rpack list`** shows what a registry holds, by your names: its keys with what each publishes, the packages of one key (`rpack list mb`), or the releases of one package (`rpack list mb:hhs/comments`).
- **`rpack verify` and `rpack inspect`** take a name and a version in place of a file: `rpack inspect mb:hhs/comments 1.1.0`.

A folder can be listed and a URL can't, so `rpack publish` also writes `index.json` at the registry's root: every package, and for each release its version, hash, file, and the tables it holds, or for a catalog the schemas it carries, each by its key, path and id. With that file a registry can be served by any static host and read with `HttpRegistry`, which a browser can use too. The index is made from the release files and is never an authority: a reader checks each file it takes, as before. `rpack index` rebuilds it, after files were moved by hand.

The commands that read a registry take the URL it is served at in place of a folder: `rpack import`, `rhost init --catalog` and `rhost update --pull`, through `--registry`, `$HHS_REGISTRY`, or `registry` in `rpack.json`. They read it the way they read a folder: every release of the package they were asked for, each one verified. `http://` works as well as `https://`, with a warning unless the host is this machine. `rpack publish` and `rpack index` write, so they take a folder and refuse a URL.

An application build picks a catalog up with `rhost init --catalog`, or later with `rhost update --pull`. A pull takes a release that descends from the one already installed. Without `--major` it stays within the major this build already ships, because copying a newer major into `catalogs/` would be claiming the software understands it.

## The same schema, on different tables

A reusable schema cannot know the application's table names. `$mb:hhs/comments` refers to `target.subject` and to `auth.caps`. In this application the subject is `blog.posts`, and a second comment group on the same blog should use `blog.photos`. The catalog binds the schema's aliases when it creates the group, and may rename tables as it does:

```sql
TABLEGROUP post_comments USING SCHEMA $mb:hhs/comments
  BIND target => blog (subject => posts),
       auth   => users
  USING IDENTITIES auth.identities
  WITH PARAMS (:write_cap = 'commenter', :mod_cap = 'manager', :max_len = 1000)
```

The rename applies to references that were written in the schema: foreign keys, and `EXISTS` in the schema's `ALLOW` rules. It applies the same way to the clauses the catalog writes beside the schema, `USING IDENTITIES`, `ALLOW DEPLOY IF` and `ALLOW UPDATE REF`, which name tables as the schema does. A table left out of the parentheses keeps its name, so a real table name still works unless the map renames it: with `posts => articles`, `alias.posts` reads `articles` even if the bound group has a `posts` of its own. A schema update that starts mentioning `alias.table` with no mapping binds by that name, and the draft warns.

Several aliases may bind to the same group. A follows schema has `source` and `target`; both might be the blog. They share one observation of that group. The observed group has one version, and a snapshot of its tables is that one version. Every gate declared on those aliases has to hold. An alias with no gate adds no condition.

The map is fixed when the group is created. It may name a table the schema does not use yet, so a catalog can prepare for a schema upgrade, as long as the table exists in the bound group. An entry that renames a table to itself is omitted: leaving it out already means the name is unchanged.

## Values that differ per group

Two comment groups in one database can share `$mb:hhs/comments` and still disagree about the capability label that allows a write, or about the maximum length of a body. Those values have to live on the group. The group checks its rules on its own, without reading the catalog or the database, including on a replica that has not deployed the catalog entry that set the value.

A schema declares them:

```sql
CREATE SCHEMA $me:hhs/comments VERSION '1.0.0'
  PARAMS (:write_cap string, :mod_cap string, :max_len integer DEFAULT 1000)
AS (
  TABLE comments (
    item string READONLY REFERENCES target.subject,
    body string
  )
    ALLOW insert IF length(body) <= :max_len
                AND EXISTS (auth.caps WHERE label = :write_cap AND grantee = $author)
);
```

A group supplies literals with `WITH PARAMS`. A parameter with no default has to be supplied. A parameter added to a schema that already exists must have a default, because groups created earlier can deploy the new version without mentioning it. An existing parameter stays: it cannot be removed or retyped. Parameters are legal in a table's row rules. Deploy gates, observation gates, file-write gates, and queries do not read them.

The database's own parameters, such as `:admin identity` on `CREATE CATALOG`, are chosen when that database is created — `$me` on the creating host is the usual admin — and they fill genesis rows through `WITH ROWS`. A schema parameter takes a literal. When several groups should share a literal, the script names it once:

```sql
CONSTANT :default_max_len = 1000;
```

A constant is a literal, visible from the line it is declared on, in `WITH PARAMS`, `WITH ROWS`, and literals inside `ALLOW` rules. Its name is its own: not a catalog parameter, and not a parameter of any schema in the script.

A group's values at creation are part of its identity, the same way its genesis rows are. Later releases revise a value by deploying a newer schema version that carries the new literals. The version has to change the schema — a rule, a column, or a new parameter — so there is a real step to deploy onto. A deploy is a barrier: rows concurrent with it are re-checked, and a revised limit or capability label takes part in that re-check. Writing the value without moving the version would revise those rows with no schema step to point at.

A value stays set once written. Deleting `:max_len = 500` from `WITH PARAMS` is refused. Returning to the schema's default means writing the default's value.

When two releases revise the same parameter concurrently, a causally later write wins. Among writes that are concurrent, the one aimed at the higher schema version wins, then the one with the larger schema-entry hash, then the larger hash of the write itself. The fold is per parameter: a later deploy that does not mention `:max_len` leaves the earlier write in place. Status reports parameters whose resolved value differs from the value the deployed releases call for.

`CREATE SCHEMA` needs no `BY`: the key in the schema's name signs it. In a catalog's source that is the catalog's key, and in a schema repository the repository's.

## A fork of someone else's schema

An application often wants one extra column, or a tighter rule, on a schema it shares with other applications. The schema's entries are its author's, and a catalog never adds to that name. What the catalog changes is a fork: an entry in the same schema object, signed by the catalog's key, under a name of the catalog's own.

`target-catalog.sql` states how the fork differs from the imported versions, with an `ALTER SCHEMA` after the import that names the fork with `FORK TO`. The fork's name is under the catalog's key. The statement carries no version, no parameters, no note, no author, and no base. `rpack` chooses those. A group runs the name it gives: `$mb:hhs/comments` is the schema as imported, and `$dev:blog/comments` is the fork.

```sql
IMPORT SCHEMA $mb:hhs/comments VERSION '1.1.0';

ALTER SCHEMA $mb:hhs/comments FORK TO $dev:blog/comments AS (
  ADD COLUMN comments.flagged boolean DEFAULT false,
  SET ALLOW RULES ON comments (
    ALLOW insert IF length(body) <= :max_len
                AND EXISTS (auth.caps WHERE label = :write_cap AND grantee = $author)
  )
);

CREATE CATALOG $dev:blog AS (
  TABLEGROUP post_comments  USING SCHEMA $dev:blog/comments ...,     -- the fork
  TABLEGROUP photo_comments USING SCHEMA $mb:hhs/comments ...        -- what was imported
);
```

`SET ALLOW RULES` and `SET FOREIGN KEYS` replace that table's whole slot, so the fork's text includes every rule and key that should remain. Forking an import moves no group: only the groups that name the fork run it, and a fork that no group names is refused. Each name has its own pin, so the two groups above can follow the schema on different schedules.

The release writes one entry for the fork: its rules, its path, and the next version above the imported one, so `$dev:blog/comments` 1.1.1 on `$mb:hhs/comments` 1.1.0. No version range is reserved. The fork's rules win because its entry comes after the versions it is written on. `rpack verify` and the draft show it as `$dev:blog/comments 1.1.1, on $mb:hhs/comments 1.1.0`.

When the import moves to a newer version, the fork is written again: a new entry with the newly imported version as its **base**. From that entry on the schema is the base plus the fork's rules, and the fork's earlier entry counts for nothing. The draft warns when a newly imported version changes a slot the fork also writes, so the author can see the upstream edit the fork writes over, and it says what the move drops or resets. A column that exists upstream and needs another type is dropped and added again inside the `ALTER`.

A fork declares no parameters. The rules use literals, or a `CONSTANT`. `upgrade-manual.sql` does not alter an imported schema: everything the catalog changes in it is in the `ALTER SCHEMA ... FORK TO`.

### Merging back

Removing the `ALTER SCHEMA` from the source, with its groups naming the import again, ends the fork. The release writes an entry with the imported versions as its base and no rules: from it on, the schema is exactly upstream's, and later releases write nothing for it, even when a newer version is imported.

A merge changes no data that upstream knows. It hides what the fork added, and it is valid only when the fork still has every table, column and foreign key the imported versions have, unchanged. Every `build` reports where a fork stands:

```
fork $dev:blog/comments on $mb:hhs/comments 1.1.0
  mergeable: no
    comments.kind      dropped. Upstream requires it: RESTORE COLUMN comments.kind BACKFILL <value>
  a merge would hide
    comments.flagged   the fork's own column
```

A fork that dropped or reset something of upstream's gets it back with `RESTORE`, in a release of the fork:

```sql
ALTER SCHEMA $mb:hhs/comments FORK TO $dev:blog/comments AS (
  RESTORE COLUMN comments.kind BACKFILL 'text',
  ADD COLUMN comments.flagged boolean DEFAULT false
);
```

- `RESTORE TABLE` and `RESTORE COLUMN` bring back upstream's own table or column, with the rows and values it held. An `ADD COLUMN` after a drop is a new, empty column, and does not count.
- A column that is not nullable and has no default takes a `BACKFILL`, the value the rows written while it was gone read. It is not a default: an insert still has to give the column. It outlives the fork.
- Nothing comes back unasked. A source that merely stops dropping something is refused, and so is a merge of a fork that is not mergeable. Both name the `RESTORE` that is missing.
- The release that brings the thing back writes the restore, and says what the rows written meanwhile will read. The line may stay in the source, where it then changes nothing.
- The merge is the next release, with the `ALTER SCHEMA` gone.

### Several upstream versions

While upstream has not merged two branches, the import names both heads:

```sql
IMPORT SCHEMA $mb:hhs/comments VERSION '1.0.1', '1.1.0';
```

The files have to be releases of one schema, and neither version may already contain the other. If one does, name only the later one. The catalog then pins both heads, and the usual schema resolution merges them. When upstream publishes the merge, importing that single version replaces the pair.

A catalog's pin never moves back. A release that imports a version beside the one its parents are on, and no longer the parents', writes an entry with the import as its base, and the draft says which of the other branch's tables and columns that drops.

`rpack new` on several parents rewrites each `IMPORT SCHEMA` to the maximal upstream versions across those parents, and keeps or rebuilds the fork's `ALTER` so the new file still describes the merged schema.

### A fork as a package

A fork can be released on its own, for several catalogs to share. A schema repository whose source imports a schema and alters it releases a fork of it:

```sql
-- target-schema.sql of the repository `hhs/comments`, whose key is sb
IMPORT SCHEMA $mb:hhs/comments VERSION '1.1.0';

ALTER SCHEMA $mb:hhs/comments FORK TO $sb:hhs/comments AS (
  ADD COLUMN comments.flagged boolean DEFAULT false
);
```

- **Starting one.** `rpack init --schema hhs/comments --key sb`, `rpack new 1.1.1`, then `rpack import mb:hhs/comments` in the version's folder, which writes the source above with an example rule.
- **A release** is the fork's entry on the imported version, at the folder's version, which has to be above the import's. Its file holds the schema's create and entries as their author signed them, with the fork's entry after them.
- **In a registry** it is one more package, under the repository's key, with the id of the schema it forks.
- **Following upstream.** `rpack new` starts the next folder from the source the last one was released with, and `rpack import` of a newer version puts the same rules on it.
- **Using one.** A catalog imports it by its name, `rpack import sb:hhs/comments`. A group moves from `$mb:hhs/comments` to it and keeps its rows, since it is the same schema object. A catalog may import both and have a group on each, and may fork the fork under a name of its own.
- **A changed key** is the same thing. A schema whose repository moves to another key releases, from then on, a fork that keeps the path, and whoever used the old name names the new key.

## When a rule mentions another group's table

A reference that fails only when a device tries to use it would put a broken catalog in front of every replica. So a release that adds a group, or moves a group's schema version, is checked against the bound groups as those groups stand in the same release. Foreign keys and `EXISTS` atoms have to land on tables that exist. Columns searched by `EXISTS` have to be `PUB` and of a compatible type. `USING IDENTITIES`, `ALLOW DEPLOY IF` and `ALLOW UPDATE REF` are checked in the group's own scope, through its bindings and table maps.

At runtime an `EXISTS` whose column is missing, or is not `PUB`, is false. A concurrent deploy can drop the column after the rule was written. False keeps the check monotonic: the rule fails closed, and validation does not abort on a schema this replica has only partly combined.

## Who may advance another group's version

`ALLOW UPDATE REF binding IF predicate` gates who may move a group's view of a bound group. The gate is read in the observing group's own scope, like its table rules: `alias.table` reads a group it binds, through that alias's table map, and an unqualified table is its own. So a data group that binds nothing can be gated by a separate users group that the observer binds, and a group created by another application can be gated with this application's capabilities.

- The gated binding is read at the version being imported: an author may import a version in which they hold the capability.
- Other bindings and the observer's own tables are read the way a row's guard reads them, at the observe's position. At admission, other bindings count every import already in the observer's history, so a revoke the author has seen binds them even if the import that brought it was void.
- Gates may not read each other's bindings in a cycle: a gate on `a` that reads `b.caps` and a gate on `b` that reads `a.caps` are rejected.
- A gate that reads the observer's own tables can race a delete of the importer's row whose rule reads the group being imported. The two can void each other; an `UPDATE REF` from the merge, which has seen the delete, settles it. The runtime does not repeat an import on its own.

Catalogs written before this rule named the observed group's tables without a qualifier, `EXISTS (caps WHERE caps.grantee = $author)`. Such a gate now reads the observer's own `caps`, and is rejected when the observer has none: write it as `EXISTS (user.caps WHERE user.caps.grantee = $author)`.

## Comparing two models from another program

The diff that `rpack build` runs is also a function, for a program that holds a schema in memory, such as a visual editor, and wants to know after each edit what the next release would do. `diffSchema(name, base, desired, options)` compares a released schema (`base`, a map of tables and a map of params) with an edited one, and reads nothing but its arguments. `previewSchemaUpdate(diff, { object, at, version })` then asks the schema object what only it knows, such as its versions.

```ts
const diff = diffSchema('todo', base, desired, { mayReset });
for (const item of diff.items) show(subjectKey(item.subject), item.status, item.breaking, item.refusal);
if (diff.update !== undefined) {
    const step = await previewSchemaUpdate(diff, { object, at, version: '1.1.0' });
    // step.kind is 'refused', 'unchanged' (nothing to sign) or 'ready', with step.view the schema the update leaves
}
```

- **Every item gets an answer.** An item is a table, a column, a param, or one of a table's four settings: its foreign keys, its restrictions, its concurrent deletes and its identity provider. Each item has a status (`unchanged`, `added`, `changed`, `dropped`, or `reset`: dropped and added again in the update, empty), its definition on each side, the rules the update has for it, whether it is breaking, and at most one refusal. Columns and settings have items only in a table that both models have and that the update doesn't drop.
- **A refusal stops nothing, and an update is offered only when nothing is refused.** Every other item still gets its rules, which are then for showing: they can depend on the refused item. An update that is offered has had every one of its rules applied to the base's tables by Rdb's rule check, and each of its new params checked as the write checks it. A rule or a param that Rdb refuses is a refusal on its item: `:limit integer DEFAULT 'abc'` is `schema-param-refused` on `:limit`.
- **The two models are taken as valid.** The diff checks what the update carries and nothing more, so a program checks its own model, as the editor does by building a scratch schema from it. `previewSchemaUpdate` checks the rest: the update as a whole, its format and its size, and what only the schema object knows, its versions and its history.
- **Breaking** is a drop, or a `set-…` rule, on a table the base has, or a setting that changes. Two new tables that reference each other are not breaking.
- **A refusal says what it is about.** Its code says which rule refused (`column-redefined`, `group-removed` and so on) and its subject what it is about, such as `{ kind: 'column', schema, table, column }`. Its message speaks of the model and names no file: a hint that names one is the caller's to add, as the command line does. `subjectKey(subject)` is a string that is equal for equal subjects and for no others. A refusal can lack an item only through hand rules that bring a table back, which an editor doesn't pass.
- **Resets are allowed by item.** `mayReset` lists columns and tables, and rpack resets a listed item only where it would otherwise refuse it: allowing is not ordering. The smallest reset that is allowed runs, so a table is reset only when something in it is still refused. Before a column's drop, rpack clears its foreign key and the restrictions that read it; before a table's, the foreign keys and restrictions of the other tables that name it. Each column's add comes right after its drop. The table diff then puts back what the desired model still has. A column that is its table's only column, or that its identity provider names, can't be reset on its own, and a column can't be reset into a definition that is required and has no default. `resetRules` writes a reset's rules, and the command line's hint prints them.
- **What a reset loses.** A column's reset keeps every row and empties the column. A table's reset empties the table. The rows elsewhere that pointed at its rows stay, in its group and in others, as after any delete, and a new row can't name an old id. A reset table also loses the rows its catalog gave it with `WITH ROWS`, in every database, and nothing warns about it. If the table's own rule needs one of those rows to allow an insert, nobody can put it back.
- **The catalog diff**, `diffCatalog`, gives its refusals and warnings codes and subjects the same way, and answers for everything at once.

## The path of one release

The developer writes `target-catalog.sql`, runs `rpack release`, and `rpack publish` copies the file into the registry. An application build copies it into `catalogs/`, or `rhost update --pull` fetches a descendant of the release it already has. On the admin's device, `rhost` deploys it into the databases that key may change, supplying any new parameter. Every other device receives the new entries by sync and admits them when they fall below the major its build understands. Updating the application raises that major. Until then the newer release is held, the data stays on the shape the software knows, and `upgradeRequired` is how the application asks the person to update.

[IMPLEMENTATION.md](./IMPLEMENTATION.md) is the rest: the repository fields, the diff, the release-file format, how an import and its fork are placed, the parameter fold, and the module layout.

**HIPs:** [2](../../hips/0002-rpack-rhost.md), [3](../../hips/0003-schema-composability.md), [14](../../hips/0014-observer-frame-ref.md), [34](../../hips/0034-schema-authority-and-forks.md), [36](../../hips/0036-merging-back-forks.md), [37](../../hips/0037-catalogs-signed-by-their-author.md), [38](../../hips/0038-names-rooted-at-keys.md), [39](../../hips/0039-item-level-diffs.md). HIP-34 supersedes [4](../../hips/0004-import-patches.md).
