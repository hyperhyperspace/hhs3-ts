# rhost_client_browser

Reaches an [rhost](../rhost) host from another browser tab. It implements the [rhost_client](../rhost_client) interface and does not run the host. It depends on [rdb_adapter](../rdb_adapter) and [rdb_adapter_idb](../rdb_adapter_idb).

`openProjection(app, host)` opens the host's projection for a tab in one call: an `IdbTarget` over the projection's database, whose BroadcastChannel carries the host's commits, the client, and a `QueryEngine` over the target, which is the tab's query source.

```ts
import { openProjection } from '@hyper-hyper-space/hhs3_rhost_client_browser';

const { source, client, close } = await openProjection('editor', 'default');
const me = await client.me();                        // { label, keyId, publicKey, id }
const chat = await source.whenTableGroupReady('chat');   // { messages: 'chat_messages', … } once the group has tables
const writer = source.openWriter!();                 // source.canWrite() says whether there is one
const bob = await source.lookupKey(bobsPublicKey);   // an rdb_keys id, or undefined: no row names the key
source.onOpEvents((events) => { /* rejected and voided writes, also of rows no query shows */ });
const status = await client.status();                // live while a tab is serving
await close();                                       // the engine, the client and the target
```

- Before the host's first `project` or `start` there is no projection database: `openProjection` throws, and leaves none behind. It checks before it opens the target, because opening one creates the database; a database deleted between the check and the open would be created again.
- The target is opened with capture, as rhost opens its own: the host set it up in the database, and a target captures with the flag or without it.
- `close()` closes the engine, the client and the target; calling it again does nothing. A query on `source` after it is refused with `QueryEngine is closed`.
- It takes no options: it uses the page's `indexedDB` and `BroadcastChannel`. An app that needs others assembles the pieces itself, with `openClient(app, host, options)` and an `IdbTarget`:

```ts
import { openClient } from '@hyper-hyper-space/hhs3_rhost_client_browser';

const client = openClient('editor', 'default');
const bob = await client.lookupKey(bobsPublicKey);
client.events.watch((events) => { /* rejected and voided writes */ });
await client.close();
```

## Where each function runs

| Function | Source | While stopped |
| --- | --- | --- |
| `me()` | the host record's key, `keys` in the projection | works |
| `registerKey(publicKey)` | the projection's `keys` store | works |
| `lookupKey(publicKey)` | the projection's `keys` store | works |
| `events.since` / `events.watch` | the projection's `op_events` store; `watch` polls | works |
| `status()` / `watchStatus()` | the client BroadcastChannel | a `StoppedStatus` from the host record |

- The names are `browserLockName`, `browserClientChannel`, `browserHostsDatabase` and `browserProjectionDatabase` in [rhost_client](../rhost_client). The channel is `rhost-<app>-<host>`. No answer within a second means the host is stopped. A watch reports that, then keeps listening until a tab is serving again.
- `me` reads label, key id and public key from the host record. It needs neither the keystore nor a passphrase, and interns the key the way `IdbTarget` does.
- `registerKey` checks the key and computes its key id through rdb_adapter's `publicKeyHash`, the writer's own check: mvt's `validateKey`, then the hash suite the projection recorded in its writer record, the replica's. It interns the key in one readwrite transaction, with the same counter as the projection. The same key gets the same id whichever side interns it first. A malformed key throws, and nothing is stored. Without a writer record it throws, naming the record: the suite is unknown then, and a guess could intern the key under a hash rdb doesn't use.
- `lookupKey` checks and hashes the key the same way, and reads its id without writing, or gives `undefined` when the keys store doesn't have it.
- Before the host's first `project` or `start` there is no projection database. Then `events` are empty, and `me`, `registerKey` and `lookupKey` fail.
- A tab writes through `source.openWriter()`, or the writer of an `IdbTarget` it opens on the projection database ([Writing](../rdb_adapter#writing)); the tab that serves the host has `host.projection.openWriter()`.
- A tab that never called `serve` is only a client: live status while a tab answers, stopped status when none does.

## Test

```
npm test
```

**HIPs:** [20](../../hips/0020-unified-write-api.md), [29](../../hips/0029-checkpoint-consistency.md)
