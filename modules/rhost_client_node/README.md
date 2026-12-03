# rhost_client_node

Reaches an [rhost](../rhost) host from a Node app, given the host's folder. It implements the [rhost_client](../rhost_client) interface without the replication stack. It depends on better-sqlite3, [rdb_adapter](../rdb_adapter) and [rdb_adapter_sqlite](../rdb_adapter_sqlite). Installing it needs Node 22.14.0 or later, and an `allowScripts` entry when installing from a lockfile: see [Building](../../README.md#building).

`openProjection(dir)` opens the host's projection for an app in one call: the projection's SQLite file, a `SqliteTarget` over it, the client on the same handle, the host's commits forwarded to the target, and a `QueryEngine` over it, which is the app's query source.

```ts
import { openProjection } from '@hyper-hyper-space/hhs3_rhost_client_node';

const { source, client, close } = openProjection('my-app/hosts/default');

const me = await client.me();                        // { label, keyId, publicKey, id }
const user = await source.whenTableGroupReady('user');   // { identities: 'user_identities', … } once the group has tables
const writer = source.openWriter!();                 // source.canWrite() says whether there is one
if (await source.lookupKey(bobsPublicKey) === undefined) {    // no row names Bob's key yet
    await writer.insert(user.identities, { key_id: { pk: bobsPublicKey }, name: 'Bob' });
}
const stop = source.monitor(source.selectFrom(user.identities)).subscribe(() => { /* ... */ });
source.onOpEvents((events) => { /* rejected and voided writes, also of rows no query shows */ });
await close();                                       // the watch, the engine, the client and the file
```

- Before the host's first start there is no projection: `openProjection` throws, and creates no file.
- The target is opened with capture, as rhost opens its own: the host set it up in the file, and a handle captures with the flag or without it.
- The engine hears the host's applies and settles through `watchCommits`, which `openProjection` wires, and reads the op-event log after its mark at each reconnect, so `onOpEvents` and `watchRowHash` deliver what the host did while the connection was down, and `whenTableGroupReady` sees the tables it created. `client` is typed `RhostClient`: its `watchCommits` is in use.
- `close()` stops the watch and closes the engine, the client and the database handle; calling it again does nothing. Closing checkpoints the file, which can wait up to 5 s while the host writes. A query on `source` after it is refused with `QueryEngine is closed`.
- An app that needs other target options assembles the pieces itself:

```ts
import Database from 'better-sqlite3';
import { SqliteTarget } from '@hyper-hyper-space/hhs3_rdb_adapter_sqlite';
import { openClient, projectionPath } from '@hyper-hyper-space/hhs3_rhost_client_node';

const dir = 'my-app/hosts/default';
const db = new Database(projectionPath(dir));        // my-app/hosts/default/db/data.sqlite by default
const client = openClient(dir, { db });
const writer = new SqliteTarget(db, { dbPath: projectionPath(dir) }).openWriter();
client.events.watch((events) => { /* rejected and voided writes */ });
const status = await client.status();                // live while the host runs
await client.close();
```

## Where each function runs

| Function | Source | While stopped |
| --- | --- | --- |
| `me()` | `host.json`'s key, `rdb_keys` | works |
| `registerKey(publicKey)` | `rdb_keys` in the projection | works |
| `lookupKey(publicKey)` | `rdb_keys` in the projection | works |
| `events.since` / `events.watch` | `rdb_op_events` in the projection; `watch` polls | works |
| `status()` / `watchStatus()` | `run/rhost.sock` | a `StoppedStatus` from `host.json` |
| `watchCommits()` | `run/rhost.sock` | reconnects when the host starts |

- `projectionPath(dir)` is the projection file: `projection.path` from `host.json` when it overrides that section, otherwise from the app's `app.json` two folders up, resolved in the host folder. It reads both synchronously. Without `{ db }`, the client opens that file.
- A write goes through the projection's writer, over a `SqliteTarget` opened on the same file ([Writing](../rdb_adapter#writing)). The host's projection ingests it.
- `registerKey` checks the key and computes its key id through rdb_adapter's `publicKeyHash`, the writer's own check: mvt's `validateKey`, then the hash suite the projection recorded in its writer record (`rdb_writer_record`), the replica's. It interns the key the way the projection's target does, in an immediate transaction. The same key gets the same id whichever side interns it first. A malformed key throws, and nothing is stored. Without a writer record it throws, naming the record: the suite is unknown then, and a guess could intern the key under a hash rdb doesn't use.
- `lookupKey` checks and hashes the key the same way, and reads its id without writing, or gives `undefined` when the key table doesn't have it.
- Before the host's first start there is no projection file. Then `events` are empty, and `me`, `registerKey` and `lookupKey` fail, because the key table doesn't exist yet.
- `watchStatus` reports a `StoppedStatus` when the socket goes away, and reconnects when the host starts again.
- `watchCommits(listener)` (on `NodeRhostClient`, over `run/rhost.sock`) delivers each `local`, `apply`, and `settle` commit to `listener`, and calls `listener({ source: 'reconnect' })` when the host acknowledges the watch. Passing those events into a local target is the caller's job: `client.watchCommits((commit) => target.notifyExternalCommit(commit))`. A `SqliteTarget` opened on the same file keeps its own WAL watcher, so a local write is still announced when the socket is down. The watcher announces only the target's own outbox growing, though, so a query engine over the target hears the host's applies and settles only through this forwarding: its queries, and the row hashes its `watchRowHash` waits for ([rdb_adapter](../rdb_adapter#row-identity-and-table-names)).
- `hostKey(dir)` is the host's key as `host.json` records it: label, key id and public key. It needs neither the keystore nor a passphrase. `rhost whoami` uses it.

## Test

```
npm test
```

The tests run a host with [rhost_node](../rhost_node) and need to bind its Unix socket.

**HIPs:** [20](../../hips/0020-unified-write-api.md), [29](../../hips/0029-checkpoint-consistency.md)
