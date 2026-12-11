# rhost

The `rhost` tool handles all the configuration needed to use the replicated database [Rdb](../rdb) in a p2p application:

- **Keystore, identity**: create a local keystore, define identities.
- **Mesh network configuration** (usually an Internet overlay or a local network): peer discovery, transport protocols.
- **Replica set up**: Import new [rdb](../rdb) schema versions (created using [rpack](../rpack)), that are used to create `rdb` instances, fetch `rdb` instances over the network, define schema upgrade acceptance policy.
- **Local database**: set up a bidirectional projection between the replica and a local SQLite database, to get full SQL support (the replica is optimized for causal analysis and state reconciliation).
- **Local files**: mount embedded folders in the replica in the local filesystem.

`rhost` is meant to be used by the application as a library. It is also available as a command line tool, providing roughly the same functionality. If used in a node-based environment, it creates a folder to manage the application data (replicated database and files) with this structure:

```
my-app/
  app.json            the app's settings, the same for every host
  catalogs/           the release files this build ships
  hosts/
    default/
      host.json           written by create or join: the database, the key, the network settings
      rdb/replica.rdb     this host's replica
      db/data.sqlite      its projection, which the app uses
      files/<mount>/      its file mounts, if the app has any
      run/                the running process: rhost.lock, rhost.sock, rhost.log
    gaming/
      ...
```

One application may have several instances. For example, a forum app may support having several forums, each with its own admin, sections, messages, etc. The application config is in the top level folder, while each instance gets its own folder under `hosts`. Some apps use a single isntance, if none is provided `default` is used. 

The application can just point the `rhost` [node library](../rhost_node/) to that folder:

```ts
import { openApp } from '@hhs3/rhost_node';
const app = await openApp('./my-app');

const editor = await app.create('default', { key: 'me', mesh: { scope: 'internet' } }); // from the shipped release
const gaming = await app.join(databaseId, 'gaming', { key: 'me', mesh: { scope: 'localhost' } }); // fetched from its peers
await editor.start();                                 // or app.start() for every host

const [status] = await app.status('default');
editor.onStatus((s) => { /* deployed, held, members, peers, bootstrapping, projection, notDeployed, lastError */ });

await app.update();                                   // install the shipped releases, deploy when due
await editor.deploy({ params: { moderator: '$me' } }); // deploy now, whatever autoDeploy says
await app.remove('gaming');                           // this device's copy only
await app.close();
```

In a browser, [rhost_browser](../rhost_browser) is the platform: pass `app.json` as an object and the release files' bytes, and `serve(app, host)` runs the host in that tab. Other tabs use [rhost_client_browser](../rhost_client_browser).

`rhost` plays no part in distributing the application itself: its scope is just the data replicated through `rdb`. 

Hosts one app on one device. The app developer ships database release files (catalog, schemas, see [rpack](../rpack) for details). The app can have one or serveral hosts, each one with an [Rdb](../rdb) database with its own replica, signing key, mesh peer and projection. Hosts share nothing but the app's releases and settings. rhost installs the shipped releases, creates or joins databases, deploys releases where a host's key has the authority, and syncs and projects each host. [HIP-2](../../hips/0002-rpack-rhost.md#design) describes the tool, and its [*Architecture*](../../hips/0002-rpack-rhost.md#architecture) section maps it onto the modules.

rhost is browser-safe: everything specific to the device comes from a `HostPlatform`.

- The Node platform, with `openApp(dir)`, is [rhost_node](../rhost_node), and the `rhost` bin is in [rdb_tools](../rdb_tools).
- The browser platform is [rhost_browser](../rhost_browser).
- The client interface an app programs against is [rhost_client](../rhost_client); rhost implements it in process.
- [rhost_client_node](../rhost_client_node) reaches a host that runs in another process. [rhost_client_browser](../rhost_client_browser) reaches one from another tab.

## Apps and hosts

```ts
import { Rhost } from '@hhs3/rhost';

const app = await Rhost.open(config, platform);

const editor = await app.create('default', { key: 'me', mesh: { scope: 'internet' } }); // from the shipped release
const gaming = await app.join(databaseId, 'gaming', { key: 'me', mesh: { scope: 'localhost' } }); // fetched from its peers
await editor.start();                                 // or app.start() for every host

const [status] = await app.status('default');
editor.onStatus((s) => { /* deployed, held, members, peers, bootstrapping, projection, notDeployed, lastError */ });

await app.update();                                   // install the shipped releases, deploy when due
await editor.deploy({ params: { moderator: '$me' } }); // deploy now, whatever autoDeploy says
await app.remove('gaming');                           // this device's copy only
await app.close();
```

- **`create(name?, { key, sync, passphrase?, catalog?, name?, params? })`** creates a database from the shipped release, with the host's key as creator and the app's params, and deploys it. `params` gives the database's params in the same forms as `app.json`, and wins over `app.json` for a name both give, so a value that differs per database (a server's name, say) doesn't need its own `app.json`.
  - `key` is a label or `#<key id>` in the platform's keystore. `host.json` records its label, key id and public key, and `passphrase`, the source of its passphrase: `prompt`, `env:<VAR>`, or absent for a key stored without one.
  - `mesh` is the host's network settings, written to `host.json` as given (see [Config](#config)). Two hosts of an app can't listen on the same WebSocket port.
  - The host name defaults to `default`, and the database name to the host name.
- **`join(id, name?, { key, sync, passphrase? })`** fetches the database's genesis over a temporary mesh with the host's own `sync` settings, checks that the app ships its catalog, and installs that release. Sync brings the rest once the host starts.
- **`update(name?)`** installs the shipped release (a no-op when its entries are present), sets the adoption range to everything below the next major (`<(M+1).0.0`), and deploys the release when all of these hold:
  - its version is above every deployed one, and `autoDeploy` allows the bump;
  - the host's key may deploy (the database has no creators, or the key is one);
  - `params` sets every param the release newly declares.

  Otherwise the report's `notDeployed` says why, such as `1.1.0 needs a value for :moderator (identity), which params don't set`, and `missingParams` lists the params by name and type. A hold isn't an error: `start()` runs `update()`, and the host still starts and syncs on the release it has.
- **`status(name?)`** is the database's catalog status plus the shipped release and two flags: `upgradeRequired` (a held release has a higher major than the shipped one) and `hostBehind` (the shipped release is above every deployed one). A host that's behind also gets `notDeployed`, and `missingParams` when params are why. A running host adds its peers and last error, and `bootstrapping` while it is waiting to find its own key on the app's `allow` list (see [Allow lists](#allow-lists)). `projection` says what its projection target is doing (see [Projection format](#projection-format)).
- **`deploy({ release?, params? })`** deploys the shipped release, or the one `release` names (`M.m.p`, `M.m.p-<tag>`, `#<hash>`), whatever `autoDeploy` says. It keeps the authority check, and refuses a release that is deployed already or below a deployed one.
  - `params` gives values for the params the release newly declares, in the same forms as `app.json`. A name the release doesn't declare, or one the database already has, is refused. Nothing is written: the database keeps the values.
  - `paramNeeds({ release?, params? })` lists the params such a deploy would still need.
- **`project()`** brings the host's projection up to date and stops it again, so the target is current without the host running. A running host already projects, so it does nothing.
- **`start(name?, { forceRebuild? })` and `stop(name?)`** start and stop hosts one by one; without a name they act on every host.
  - A started host holds the platform's lock for it, checks its projection target (see [Projection format](#projection-format)), updates, checks the app's `allow` entries, starts sync with its `sync` settings and the authorizer from `allow`, and opens its projection with the host's key as writer.
  - Last, it listens for clients when the platform can (`run/rhost.sock` on Node).
  - Neither `create` nor `join` starts a host.
- **`remove(name)`** stops the host, closes its replica and deletes it.

A host's key is unlocked once per app, by key id: relabeling it in the keystore changes nothing, and the public key `host.json` records must match. When the keystore has no such key, the error names the host, the label, the short key id and the keystore (`platform.keystoreLocation`).

## Projection format

A host's projection target records the format of its storage ([rdb_adapter's Target format](../rdb_adapter#target-format)). `start()` and `project()` check it once they hold the host's lock, before anything else touches the target: before `update()`, sync and the projection.

- A target in an older format with an empty outbox is deleted and projected anew from the replica, since nothing is lost.
- A target in an older format that holds local changes not yet ingested, or one made by newer code, is left as it is, and the start throws `OutdatedProjectionError`. The error carries `format`, `current` and `pending`, and the host's `lastError` is its message. rhost exports it, with `TARGET_FORMAT` and `TargetFormatInfo`.
- `start(name?, { forceRebuild: true })` rebuilds such a target anyway and drops its pending changes. The option is for that start only; without a name, it applies to every host. A start that joins one already in flight keeps that one's options. `project()` never forces.

The host's status shows this in `projection`, and `onStatus` listeners hear each change:

| `projection` | When |
|---|---|
| `{ state: 'rebuilding', from }` | From the deletion of a target in format `from` until the new one is projected: the start, or `project()`, is under way. |
| `{ state: 'active' }` | The host runs. |
| `{ state: 'outdated', format, current, pending }` | The last start, or `project()`, refused the target: the error's fields. It stays until the next start. |
| absent | The host is stopped, and nothing was refused. |

A UI can show a rebuild while it lasts, and offer a start with `forceRebuild` once it sees `outdated`, saying that `pending` local changes would be lost, or that the data comes from newer code when `format` is above `current`.

The platform reads and deletes targets through `inspectProjection` and `deleteProjection` (see [Platform](#platform)). A platform without them, like the tests' memory platform, skips the check.

## Clients

`host.client` is the [rhost_client](../rhost_client) interface in process:

- `status()` and `watchStatus(listener)` come from the host. `watchStatus` is `host.onStatus`: it calls the listener when the status changes, and only then. That's after a change to the database or what it resolves to (its catalog, schemas, groups and deploy gates, through rdb's `onReconciled`), to the peers (`Mesh.onPeersChange`), to the file mounts (the projection's `onFilesStatus`), or to whether the host runs. A lone change is sent at once, and a stream of them at most once a second. The host keeps the status in parts, so a peer joining doesn't read the database again. In process, the first call comes with the next change: read `status()` for the current one.
- `me()` is the key `host.json` records; its `id`, `registerKey(publicKey)`, `lookupKey(publicKey)` and `events` go through the running projection, and fail while it is stopped. `registerKey` and `lookupKey` hash a key with the replica's hash suite and refuse a malformed one, as [rhost_client](../rhost_client) describes.
- `events.watch` wakes on each of the projection's commits that logs events, and reads the log after its own cursor. So it gives every event the log has, whatever the projection's `eventAuthors`, as the out-of-process clients do.

`host.onCommit(listener)` subscribes in-process to the running projection's `TargetCommitEvent`s (`local`, `apply`, `settle`).

`host.projection` is the running projection, and `host.projection.openWriter()` its writer: the `RowWriter` of [rdb_adapter's Writing](../rdb_adapter#writing), under the host's `projection.author` setting.

`serveClient(host, connection)` answers the same protocol over any line-based `Connection`. The platform's `listen` hands it each connection. The protocol is read-only: `status`, `watchStatus`, `watchCommits`, and `unwatch`, and nothing that signs. If `connection.send` returns `false` or throws, `serveClient` drops the connection's watches so a slow or disconnected client cannot accumulate buffered events.

## Config

`app.json` holds what the app ships and how every host runs it:

```json
{
  "releases": "catalogs/",
  "params": { "admin": "$me" },
  "autoDeploy": "minor",
  "allow": ["user.identities.keyId"],
  "mesh": {
    "transports": { "webrtc": { "signal": "wss://signal.example.org" } }
  },
  "projection": {
    "path": "db/data.sqlite",
    "indexPub": true,
    "indexes": [
      { "name": "by_label", "group": "editor", "table": "notes", "columns": ["label"] }
    ],
    "files": [
      { "name": "media", "path": "files/media" },
      { "name": "attachments", "path": "files/attachments" }
    ]
  }
}
```

- `params`: identity params take `$me` (the host's key) or `$<label>` (a key in the keystore); value params take a JSON literal of the declared type. Every name must be a param of the shipped release.
- `autoDeploy` is `minor` (the default: patch and minor bumps), `major`, or `none`.
- `allow` is which peers every host syncs with (see [Allow lists](#allow-lists)). Each entry is `everyone` or `group.table.column [where <condition>]`. Without `allow`, every peer is accepted.
- `projection.path` is a relative path in the host folder, without `..`; `rhost init` writes `db/data.sqlite`. On Node, missing parent folders are created when the projection opens. `projection.indexes` and `projection.indexPub` are the projection index spec, in rdb names, shared by every host. Omitting both leaves an already installed spec alone. An explicit `"indexes": []` installs that empty spec.
- `projection.author` decides how an insert's author is chosen in a group with an identity provider: `'auto'`, the default, signs a native insert that leaves its author column empty with the host's key, and `'manual'` leaves it anonymous. It is the [projection's option](../rdb_projection#cycles) of the same name, one setting for every member.
- `projection.files` mounts FILES members as folders (see [File mounts](#file-mounts)). Names are identifiers, unique in the list; paths follow the same rules as `projection.path`, and are unique, not inside one another, and not the projection's own path. `files/<name>` keeps them together.
- No path may be or lie inside `host.json`, `rdb` or `run`, which rhost keeps for the host record, the replica, and the running process's lock, socket and log.
- `keystore` is where the platform keeps keys, when not in its default place. On Node it's a path relative to the app folder; without it, the user's keystore.

Each host's `host.json` is written by `create` or `join`:

```json
{
  "database": "z7xH...",
  "catalog": "editor",
  "created": true,
  "listedAt": { "group": "user", "frontier": ["Qm9i..."] },
  "key": { "label": "me", "keyId": "...", "publicKey": "...", "passphrase": "prompt" },
  "mesh": {
    "scope": "internet",
    "transports": { "ws": { "listen": "ws://203.0.113.10:7400" } }
  },
  "autoDeploy": "none"
}
```

- `mesh` is a [MeshConfig](../mesh). `scope` is `internet` or `localhost`. `transports.ws.listen` is a dialable `ws://` URL (not `0.0.0.0`). `transports.webrtc` listens through a `wss://` signaling server. `discovery` is a list of `tracker`, `folder`, and `broadcast-channel` sources. A host value replaces the same key from `app.json`: `scope`, each transport, and the whole `discovery` array. On `internet`, an omitted WebRTC section listens at `wss://signal.mypeer.net:4612`, and an omitted tracker is `wss://tracker.mypeer.net:4610`. On `localhost`, an omitted WebSocket section listens at `ws://127.0.0.1` on a free port. `false` turns that transport off.
- A host may override `params`, `autoDeploy`, `projection`, and `mesh`. It can't set `releases`, `keystore`, or `allow`.
- `listedAt` is written by a joined host, once, when it first finds its own key on the `allow` list: the group that listed it and that group's frontier then. It is absent on a host that created its database, and under an app with no `allow` list. Don't write it by hand; removing it makes the host bootstrap again at its next start.

Both files are strict: every object in them, nested ones included, refuses a field it doesn't know and names it, and a missing required field is reported as missing. `parseAppConfig`, `parseHostRecord` and `effectiveConfig` do the checking and merging.

For each catalog, the newest release file ships. Two files with the same version for one catalog are an error.

## Allow lists

The app's `allow` list says which peers its hosts sync with. Each entry is `everyone`, or a column of the database that holds keys: `group.table.column [where <condition>]`. A key is *listed* when it appears in one of those columns.

Every host reads the list from its own replica. The list is data like any other, so it arrives by sync, and two hosts can hold different copies of it for a while. That is why a host answers two questions about a peer separately.

### Serve: whom a host gives entries to

A host gives entries only to a listed peer.

- **It checks each time it is about to send:** when a request arrives, before each batch of a longer answer, and before it announces its frontier. A member that is removed while its host is connected stops receiving at the next batch.
- **A peer that is not served is told nothing.** Its requests go unanswered and it hears no announcements. That includes the entry that removed it, so a removed member cannot tell removal from a quiet network.
- **The host still listens to that peer** and takes entries from it. Every entry is checked against the database's rules when it arrives, whoever delivers it.

### Admit: whom a host takes into its swarms

A host admits a peer when the peer is listed. There is one exception.

### Bootstrapping

A host that has just joined cannot use its list. The tables the list reads don't exist until sync creates them, and then they hold only the rows the catalog seeds, which name the database's admin. Going by that list, the host would refuse the members that can bring it up to date.

So a host that joined *bootstraps*: it admits any peer, and takes entries from it, until the first time it finds its own key on its list.

- **It still serves only listed peers.** A stranger it admits gets nothing from it. The stranger does take one of a swarm's places while it stays.
- **It ends once.** The host writes `listedAt` into its `host.json`: the group whose column listed it, and that group's frontier at that moment. From then on it goes by its list, also if it is later removed or its list comes to match nobody.
- **Peers admitted meanwhile stay** until they disconnect.
- **A host that created its database never bootstraps.**

At each start, a joined host is bootstrapping unless `host.json` has `listedAt` and the replica holds those entries.

| What happens | Result |
| :--- | :--- |
| A start finds no peer | Nothing is written. The host is bootstrapping at its next start. |
| `listedAt` cannot be written | It becomes the host's last error. The host goes by its list for that run, and the next start writes it. |
| The replica is put back from a copy older than `listedAt` | The host bootstraps again. |
| The host was never added, or an entry misspells a column | The host keeps bootstrapping: it admits any peer and serves none. |

`status().bootstrapping` is `true` while a running host bootstraps, and `onStatus` listeners are told when it ends. An app can show a host that is waiting to be let in.

### Adding and removing members

- **Adding.** A member that the database's rules allow writes the newcomer's key into the list, and the newcomer gets the database id. Any member that has received that write serves the newcomer; the one who wrote it need not be online. Until some online member has it, nobody does.
- **Removing.** Each host stops serving the removed key as soon as it holds the removal.
- **Adding again.** Nothing is reset. The host's list still names the members it knew, and they accept it again. It needs a restart, since a swarm looks for peers only when it starts or when a peer leaves.

### The check at start

`start` checks every `allow` entry before sync starts:

1. The group must be a group of the database as this replica has it, or of the release the app ships. A misspelled group fails the start. The shipped release is there for a group added after the database was created: a new host has only the groups the database was created with until sync brings the upgrade.
2. If the group is on the replica, the query runs once, so a misspelled table or column fails the start. If it is not there yet, as on a joined host's first start, the entry is skipped and checked at the next start.

### Limits

- **A member whose list is out of date** refuses members added while it was away. It catches up when a peer both know is online.
- **A second device with a key the catalog seeds**, such as the admin's, finds that key on its list as soon as its groups exist. It stops bootstrapping before it has received anything, then admits only the keys its seed rows name, and so receives nothing from the other members.
- **A host that is removed and later added again** needs a restart, as above.

## File mounts

A running host mounts each `projection.files` entry with [rdb_projection's file mounts](../rdb_projection#file-mounts), with the host's key as writer:

```
hosts/default/
  db/data.sqlite
  files/media/
    common/logo.png           any writer adds or removes here
    keys/1/notes.pdf          owned by rdb_keys.id 1 (read-only on this host)
    keys/4/draft.txt          this host's key: files dropped here are uploaded
    .hhs/state.json           mount state (reserved)
```

A new mount has `common/`, `keys/` and this host's `keys/<id>/`, even while the key can't write yet, so files can be dropped there right away. This host's folder stays when it empties; other key folders go away with their last file.

A FILES that a later release adds needs its entry here to be mounted. Until the deployed catalog has a FILES with the entry's name, the mount is `pending`, and it attaches by itself once a deploy brings it. `project()` mounts too, for one pass. `status` lists every mount of a running host under `files`:

```json
"files": [
  { "name": "media", "path": "files/media", "state": "mounted", "files": 42, "missing": 3, "localOnly": 1, "waiting": 0, "writable": true },
  { "name": "attachments", "path": "files/attachments", "state": "pending" }
]
```

`missing` counts files whose bytes haven't all arrived yet; `localOnly` counts files on disk that are never synced (outside `common/` and this key's folder, in another key's folder, or with a name the path rules reject). `waiting` counts the changes in `common/` and this key's folder not uploaded yet: while the key can't write, edits, deletes and new files stay as they are, and they're uploaded once it can. `rhost status` prints one `files` line per mount.

## Platform

```ts
interface HostPlatform {
    keyVault(): Promise<KeyVault>;
    readonly keystoreLocation?: string;          // named in errors about missing keys
    passphrase(key: HostKeyConfig): Promise<string>;
    readReleases(folder: string): Promise<ReleaseFile[]>;
    hosts: HostStore;   // list, read, create(name, build), update(name, record), openReplica(name), remove
    meshFactory: SyncMeshFactory;
    projectionTarget(host: string, config: ProjectionConfig): Promise<BidirectionalTarget>;
    inspectProjection?(host: string, config: ProjectionConfig): Promise<TargetFormatInfo | undefined>; // read-only
    deleteProjection?(host: string, config: ProjectionConfig): Promise<void>;
    filesDirectory(host: string, mount: FilesMountConfig): Promise<FileDirectory>;
    acquireLock?(host: string): Promise<() => Promise<void>>;
    listen?(host: string, onConnection: (connection: Connection) => void): Promise<() => Promise<void>>;
}
```

`hosts.create(name, build)` hands `build` a fresh replica backend and publishes the host only once `build` returns its record, so a failed create or join leaves nothing behind. `hosts.update(name, record)` replaces the record of a published host. It throws when the host is not there, and never makes one.

## Services

The REPL's `\sync` and `\project` use the same services as rhost:

- `SyncMeshFactory(config, runtime)` and `BuiltSyncMesh`; `config` is a `MeshConfig` with `scope` set, and `runtime` carries the identity and the issue reporter;
- `createAllowAuthorizer(sources, lookup)`, `columnLookup(session)` and `parseAllowSource(text)`;
- `startDatabaseSync(...)`, which attaches a built mesh, starts the database's sync, and returns a handle with `peers()` and `stop()`;
- `fetchDatabase(...)`, which fetches a genesis over a temporary mesh;
- `openProjection(...)`, which opens an `RdbProjection`, optionally registering the writer's key, reconciling an index spec and mounting file folders.

## Test

```
npm test
```

The tests run on the catalog in [`examples/editor.sql`](../rdb/examples/editor.sql), released at 1.0.0, 1.1.0 and 2.0.0, over a memory platform and a shared in-memory mesh. A 1.1.0 that declares `:moderator` drives the param hold, one that adds `FILES media` drives the two-host mount test, on `MemoryDirectory` folders, and one that adds a group drives the allow-list test for a group added after the database was created.

**HIPs:** [2](../../hips/0002-rpack-rhost.md), [5](../../hips/0005-reactive-queries.md), [20](../../hips/0020-unified-write-api.md), [23](../../hips/0023-join-bootstrap.md), [29](../../hips/0029-checkpoint-consistency.md), [38](../../hips/0038-names-rooted-at-keys.md)
