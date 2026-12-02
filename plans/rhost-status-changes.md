# rhost: a status listener hears every change, and only changes

- **Status:** done, 2026-12-02. See *As implemented*.
- **Written:** 2026-12-01, against `65c11ed`. Revised 2026-12-02: the status in parts, file mounts reporting only changes, and one status a second with a lone change sent at once. Then, from reading the code before implementing: the projection compares file statuses in one place, the test tags, and `Mesh` catching listener errors.
- **Modules:** mesh, rdb, rdb_projection, rhost, with their tests and READMEs. Outside hhs3-ts: rhost-ui, and `Hyper/FINDINGS.md` (27).
- **Replaces:** `notes/rhost-status-on-peer-changes.md` (2026-11-13), which covered peers only. Deleted on landing.

## Summary

`RhostClient.watchStatus(listener)` promises "a fresh status on every change". rhost actually calls the listener after a fixed list of events, with a whole new snapshot each time. So:

- **A change can go unreported.** The peer count, the file mounts, and whatever reaches the database through its catalog, schemas, groups and deploy gates change without any of those events (FINDINGS 27).
- **A call can carry no change.** Every event sends a snapshot, even one equal to the last.
- **Two snapshots can arrive out of order.** Each event starts its own `status()`, and nothing makes them finish in order.

After this plan:

- Every input of `status()` makes the host compute a status: peers through a new mesh hook, the database's references through rdb's sync, and file mounts through the projection.
- The host keeps the status in parts, and an input recomputes only its own part. A peer joining doesn't re-read the database.
- The host computes at most one status a second, one at a time. A lone change after a quiet second goes out at once. A listener gets a status only when it differs from the last one that listener got.
- rhost-ui's `HostStatusBar` drops its 3 s poll.

## Background

- **`status()`** (`modules/rhost/src/host.ts:714`) builds a `HostStatus` from scratch: the host record, `catalogStatus(db)`, the sync's peer count, the projection's file mounts, and the last error.
- **`catalogStatus`** (`modules/rdb/src/rdb/conformance.ts:81`) reads several objects, each with its own DAG:
  - the database (`resolve()`: deployed, adopted, held, unresolved);
  - its catalog (`resolve()` is keyed by the catalog's frontier, and a release's version comes from the catalog's index; until the catalog has it, the version shows as `?`);
  - for each member: its deploy gate (`adopted`), its group (`present`, and `current` and params, read at the group's frontier) and its schema (`state`).

  It is the only part of `status()` that reads storage. The peer count and the file mounts are read from memory.
- **`onStatus` / `notify()`** (`host.ts:775-792`): the first listener subscribes the host to the database's own DAG (`db.subscribe`, a `ScopedDagSubscription` over `RDb.getScopedDag()`, `modules/rdb/src/rdb/rdb.ts:523`). `notify()` computes `status()` and calls every listener with it. It runs on:
  - a change to the database's own DAG (`:463`);
  - a deploy (`:569`, `:710`);
  - a failure (`:796`);
  - a joined host finding its key on its allow list (`:883`);
  - the end of a start (`:927`) and of a stop (`:1013`).
- **The transports:** in process, `watchStatus` is `host.onStatus` (`modules/rhost/src/client.ts:108`), with no first status. Over the socket and BroadcastChannel, `serveClient` answers a `watchStatus` request with `status()`, then forwards each `onStatus` call (`modules/rhost/src/serve.ts:71`). This plan changes neither.
- **Peers:** `peerCount()` counts distinct keys over `built.mesh.swarms()` (`modules/rhost/src/sync.ts:279`). Each swarm has `onPeerJoin` and `onPeerLeave` (`modules/mesh/src/swarm.ts:496-497`), with no way to unsubscribe. rdb makes a swarm per object it syncs (`rdb.ts:934`), so one peer connecting joins several swarms: the database's, the catalog's, each schema's and each group's. The replica makes short-lived swarms for a join's fetch (`modules/replica/src/replica.ts:214`). Destroying a swarm removes each peer and fires its leave callbacks (`swarm.ts:474-485`). A swarm calls its join and leave callbacks with no try/catch (`swarm.ts:181-215`), so one that throws breaks the swarm's own bookkeeping.
- **rdb's reconcile pass** (`rdb.ts:717`): while sync runs, a pass walks the database, its catalog, the catalog's schemas, the member groups and their file objects, materializes what's missing, ensures deploy gates, and ends with adoption. A pass is requested when the database's DAG grows (`onMembershipChange`), when a watched object's DAG grows (`onDepChange`, `:611`: catalog, schemas, groups, file objects, local writes included, so every row written to a group), and when an object arrives (`onNewObject`, `:604`). Requests during a pass make one more pass (`requestReconcile`, `:653`). A pass that throws retries with backoff from 100 ms to 2 s. A pass that completes with no new request stops.
- **File mounts:** `filesStatus()` (`modules/rdb_projection/src/projection.ts:298`) gives each mount's last summary, and a `pending` entry for each spec that isn't mounted. A mount's status changes only in `runPass` (`modules/rdb_projection/src/files/mount.ts:221-250`: `lastErrorMessage`, and `summarize` at `:574`), and has no timestamps. Passes run on DAG growth, the folder's watch hint, and a periodic scan every 5 s (`scanIntervalMs`, `:173`), so most passes on an idle host change nothing. The list changes when a mount attaches, fails to attach, or is removed (`projection.ts:289`, `:346`, `:352`), when `reconcileFiles` replaces the specs (`:282`), and on `stop()`, after which every spec reads `pending` (`:572-573`).

## What happens today

1. **Peers.** A peer joining or leaving calls nothing. The count is right only when something else makes a status. rhost-ui works around it by re-reading `status()` every 3 s (`rhost-ui/src/host_status.tsx:9`).
2. **The database's references.** A release arriving in the catalog, a group arriving or upgrading, or an adoption writing a gate grows a DAG other than the database's. None of them calls `notify()`. For example, when a peer deploys a release, the deploy op (database DAG) can arrive before the release itself (catalog DAG). The listener then hears version `?`, and isn't told when it becomes `1.1.0`.
3. **File mounts.** Counts change with mount passes, and nothing calls `notify()`. The 2026-11-13 note flagged this.
4. **Snapshots with no change.** Every call sends one. rhost-ui compares each status as JSON to avoid re-rendering.
5. **Order.** Two `notify()`s close together run two `status()` calls at once. Usually they finish in order, but nothing guarantees it, and the older snapshot can be delivered last. A monitor in rdb_adapter had this bug until 2026-11-30.

## Design

### Parts of the status

`status()` splits into three parts and a few host fields. The host keeps each part's last value, and each input marks only its own part stale:

| Part | What it holds | Computed by | Cost | Marked stale by |
|---|---|---|---|---|
| Database | Everything else: releases, members, unresolved, name, `hostBehind`, why the shipped release isn't deployed | `catalogStatus` and `holdForStatus` | Reads several DAGs from storage | The database's own DAG, `onReconciled`, a deploy |
| Peers | `peers` | `peerCount()` | A loop over swarms in memory | `onPeersChange` |
| Files | `files` | `filesStatus()` | Mount summaries in memory | `onFilesStatus` |
| (host fields) | `running`, `bootstrapping`, `lastError` | read as they are | Free | Read on every run |

- **Start, stop, failure and bootstrap mark every part stale.** Start and stop add and remove the sync and the mounts, and they're rare.
- **A run** recomputes the stale parts, reads the host fields, and assembles a `HostStatus` with the same code `status()` uses, so both give the same fields in the same order. A part is marked fresh before it's computed, so a change during the computation marks it stale again and makes another run.
- **`status()`,** the public method, computes every part, and leaves the kept values alone.
- **The kept values are dropped when the last listener leaves,** and every part starts stale when the first one subscribes, since `changed()` ignores inputs while nobody listens.
- **The parts are private methods on `Host`** (`databasePart`, `peersPart`, `filesPart`). A test can count calls to them.
- **The database part isn't split further.** A member's current schema version and params are read from its group's DAG, so a group write may change them, and telling a row write from an upgrade would mean reading the op.

### Inputs: what makes the host compute a status

Each input calls one private method, `Host.changed(...parts)`, naming the parts it may have changed (all of them when it names none). The seven existing `notify()` calls become `changed()` calls: `'database'` for the database's DAG and the two deploys, and every part for start, stop, failure and bootstrap.

- **Peers: `Mesh.onPeersChange(listener: () => void): () => void`** (mesh).
  - `createSwarm` registers one join and one leave callback on each swarm it makes, which call every listener. So swarms made after the call count, rdb's and the replica's alike.
  - The mesh calls each listener in try/catch, since the swarm calls its callbacks bare.
  - The listener gets no arguments: callers count again, as `peerCount()` does.
  - A listener that throws doesn't stop the others.
  - The host subscribes right after `meshFactory` builds the mesh (`host.ts:894`), calling `changed('peers')`, and unsubscribes in `stopServices`.
- **The database's references: `RDbRuntimeConfig.onReconciled?: () => void`** (rdb).
  - Called at the end of each reconcile pass that completes, after adoption, whether adoption succeeded or was deferred. A pass that throws calls nothing.
  - `startDatabaseSync` takes it in its options and sets it with `meshLabel`, `authorizer` and `report` (`sync.ts:300`). Its `stop()` clears it.
  - So a pass, and with it a database part, follows any growth of the catalog, a schema, a group or a file object, any object's arrival, and any adoption. That covers every input of `catalogStatus`.
  - The host passes `() => this.changed('database')`.
- **File mounts: `RdbProjectionOptions.onFilesStatus?: () => void`** (rdb_projection).
  - Called when `filesStatus()` changed. The projection keeps the last `filesStatus()` text, and compares after each mount pass (also one that fails), each attach run, each `reconcileFiles`, and `stop()`.
  - A pass that changes nothing calls nothing, so the periodic scan of an idle mount stays quiet.
  - `FileMount` takes `onPass?: () => void`, called after every pass, and doesn't compare. One comparison in the projection covers every way the list changes as well as the passes.
  - rhost's `openProjection` passes it through, as it passes `onError`. The host passes `() => this.changed('files')`.
- **The database's own DAG** keeps its `db.subscribe` as today. While sync runs, a reconcile pass follows the same growth, so the two overlap. Keeping both is cheap once statuses are compared.

### Delivery: `changed()`

- **Nothing to do without listeners.** `changed()` returns at once when no listener is subscribed, as `notify()` does.
- **At most one run a second, and a lone change at once.** A call with no run scheduled schedules one for a second after the last run started, or for now if that has passed. "Now" is the next macrotask (`setTimeout(0)`), so changes made in one tick share a run. Calls while a run is scheduled join it and never push it back. So:
  - a single change after a quiet second, such as a peer joining, a start, a stop or a failure, reaches listeners at once;
  - a steady stream of changes, such as a sync catching up, gives one status a second, and the last change in it is in the status that follows.
- **One at a time.** A call that arrives while a run computes schedules one more run after it, still a second after this one started. An older snapshot can no longer arrive last.
- **Only changes reach a listener.** Each listener keeps the JSON text of the last status it got, and is skipped when the new one has the same text.
  - The text is stable: `status()` builds its fields in a fixed order, and its lists are sorted or follow the membership order.
  - The comparison is per listener, not per host. A listener that subscribed between two runs has nothing to compare with, so the next status always reaches it. `serveClient`'s first reply isn't recorded as that listener's last, so a socket client may get the same status twice. That's harmless.
  - A failed run is skipped, as a failed `status()` is today. Its stale parts stay stale.
- **The comment** at `host.ts:773` describes `onStatus` but sits above `onCommit`. It moves to `onStatus` and says what it does now.

### What an app sees

- `watchStatus` and `host.onStatus` keep their signatures and transports. A listener is called after any change to a status field, and not otherwise: at once for a lone change, at most once a second while changes keep coming.
- A start, stop or failure reaches listeners as fast as today, unless a status went out less than a second before. Then it waits for the rest of that second.
- rhost-ui's `HostStatusBar` drops its poll and its comparison.

## Changes, in landing order

Each step builds and passes its module's tests on its own.

1. **mesh:** `Mesh.onPeersChange`. Test `[MESH_05]`.
2. **rdb:** `RDbRuntimeConfig.onReconciled`, called at the end of `runReconcilePass` (`rdb.ts:788-803`). Test `[RDB-FULL17]`.
3. **rdb_projection:** `onFilesStatus` in `RdbProjectionOptions`, and `onPass` in `FileMount`'s options. Test `[FMOUNT12]`.
4. **rhost:**
   - `startDatabaseSync` takes `onReconciled`, sets it, and clears it on `stop()`.
   - `Host.status()` splits into `databasePart`, `peersPart`, `filesPart` and the assembly, with no change to what it returns.
   - `Host`: `changed(...parts)` replaces `notify()`, with the kept parts, the timer, the one-at-a-time run and each listener's last text. The host subscribes to `onPeersChange`, passes `onReconciled` and `onFilesStatus`, and `Services` keeps the unsubscribe for `stopServices`.
   - The comment over `onStatus`.
   - Tests `[RHOST31]` to `[RHOST34]`, in a new `test/status_tests.ts`. `writePage` moves from `bootstrap_tests.ts` to `fixtures.ts` to be shared.
   - README, *Clients*: what calls a status listener, the one-second limit with a lone change sent at once, and that only changes are sent.
5. **Outside hhs3-ts**, after the root build:
   - rhost-ui: `HostStatusBar` drops `pollMs`, `DEFAULT_POLL_MS`, the interval and the JSON comparison.
   - `FINDINGS.md` 27: fixed, with the commit.
   - mb-chat `FEATURES.md`: the host panel's line no longer says the status is polled.
   - `notes/rhost-status-on-peer-changes.md` is deleted, since this plan replaces it.

## Tests

Each new test should fail before its step, except where it says otherwise. Each new rhost test ends by checking, once the hosts have settled, that the last status the listener heard equals a fresh `status()`. That's what catches a part left stale by an input not wired to it.

- **`[MESH_05]` `Mesh.onPeersChange`:** one mesh, with a fake peer added to its pool, as `[MESH_01]`'s `testMeshCreateSwarm` does.
  - The listener is added before the swarm is made, and hears the join.
  - Destroying the swarm makes it hear the leave.
  - After unsubscribing, it hears nothing.
  - A listener that throws doesn't stop a second one, nor the swarm adopting the peer.
- **`[RDB-FULL17]` `onReconciled`:** two synced replicas of one database. A row written on one makes the other's `onReconciled` fire. Nothing fires once the replica is idle.
- **`[FMOUNT12]` `onFilesStatus`:** a projection with one mount and `scanIntervalMs: 50`.
  - Adding a file to the mount's folder calls it, and `filesStatus()` then differs.
  - Then 500 ms of idle scans call nothing.
  - `reconcileFiles` adding a pending spec calls it once, and removing it once more.
  - `stop()` calls it once.
- **`[RHOST31]` peers** (the 2026-11-13 note's test): two hosts of one database on the shared memory mesh, A with a status listener.
  - Start B: A hears `peers` ≥ 1, with no write made.
  - Stop B: A hears `peers` 0, and A's `databasePart` isn't called for it.
- **`[RHOST32]` the database's references:** `withGroup`, with A shipping 1.0.0 and B deploying 1.1.0, which adds a group.
  - Once A's `status()` shows the new member present and `ok`, and 1.5 s have passed, A's last heard status equals `status()`.
  - Before the change, this fails only when the last input to change wasn't on the database's DAG. If it passes before the change, say so, and keep the test.
- **`[RHOST33]` file mounts:** `withFiles`, with a listener.
  - A file written into the mount makes the listener hear `files` with the file counted.
  - Over 6 s idle (past one 5 s scan), the listener hears nothing and `filesPart` isn't called.
- **`[RHOST34]` delivery:** a running host that has settled, with a listener.
  - 20 row writes into a group call no listener, since no status field changes.
  - A lone change after a quiet second reaches the listener within 100 ms: stopping the host, which it hears as `running: false`.
  - Row writes every 50 ms for 2.5 s run `databasePart` at most 4 times, and the status after the last write is heard.
  - A listener added later gets the next status even when it equals what the others last got.
  - With `databasePart` slowed by a stub to 300 ms, a burst of changes never has two runs at once, and the last status heard is the newest.
- **Unchanged and still passing:** `[RHOST22]`'s status watch (`modules/rhost/test/bootstrap_tests.ts:472`), `[RHOST_CLIENT_NODE01]` and `[RHOST_CLIENT_NODE02]`'s watches, and rhost_node's and rhost's protocol tests. All of them wait with `waitFor`. If one times out on the one-second limit, report it rather than raise its timeout.

## Verification

1. After each step, that module's suite.
2. After step 4, the suites of every module that depends on rhost: rhost_node, rhost_browser, rhost_client, rhost_client_node, rhost_client_browser, rdb_repl. Then the root build in hhs3-ts.
3. **Cost.** Time `databasePart` and the whole `status()` on an mb-chat server database with both groups synced, on Node with rhost_node. Note both in *As implemented*.
4. **In the browser,** with `npm run dev` in mb-chat and two profiles:
   - A's status line goes from 0 to 1 peer as B opens the server, with no visible wait, and back to 0 when B closes, with rhost-ui's poll gone.
   - Sending 20 messages quickly doesn't make the status line re-render. Check with React's profiler, or a `console.count` in `HostStatusBar` while testing.
5. After step 5, the root build in `Hyper/`, and mb-chat and mb-chat-exploration typecheck.

## Stop and report

Stop, without patching around it, if any of these turns up:

- `databasePart` takes more than 20 ms on mb-chat's database. It runs up to once a second during a sync, and after most reconcile passes otherwise.
- An idle host with a listener keeps computing statuses: reconcile passes that never settle, for example while a create waits on a schema, or mount passes that report with nothing changed. Measure over 10 s idle, with a file mount.
- rdb's reconcile pass turns out to miss an input of `catalogStatus`, so `[RHOST32]` still fails after the change.
- A part changes through an input not wired to it: a settled host's last heard status differs from a fresh `status()`.
- A test that isn't listed here relied on getting a status with no change in it.

## Decisions

From the conversation of 2026-12-01:

- **More inputs, and comparing before sending,** so that a listener is called when the status changes and only then, as `watchStatus` promises.
- **Peers through a mesh hook,** as the note proposed, rather than rhost hooking each swarm as rdb makes it.

From the conversation of 2026-12-02:

- **The status in parts,** each recomputed only after its own inputs, so the one part that reads storage runs only when the database side may have changed.
- **File mounts report only changes,** so the 5 s scan of an idle mount computes no status.
- **At most one status a second, with a lone change sent at once,** one run at a time. This replaces the first draft's 250 ms.

## Considered and not taken

- **The host subscribing to each object's DAG itself:** the catalog, each member's group, schema and gate, and the file objects. It would have to follow membership as it changes and catch objects as they arrive, which rdb's reconcile pass already does. One callback at the end of the pass gets the same coverage.
- **`DatabaseSync.onPeersChange`, forwarding the mesh event** (the 2026-11-13 note's step 2): the host builds the mesh itself (`meshFactory`, `host.ts:894`), so it subscribes to it directly.
- **Tagging events with what they changed:** each input is its own callback, so the host knows the part from which callback fired.
- **Splitting the database part further,** so that a row write doesn't recompute it: see *Parts of the status*.
- **250 ms, trailing only** (the first draft): every lone change, a start, stop or failure among them, waited 250 ms, and a sync cost 4 statuses a second.
- **Comparing per host instead of per listener:** a listener that subscribed between two runs could be left on a status the host never sent it again (*Delivery*).
- **A trailing debounce,** where each change pushes the run back: a steady sync would give no status until it stopped.

## Not in this plan

- **mb-chat's peer list by topic** (`peersOf`, re-read every 2 s, `mb-chat/src/app/App.tsx:159`). It reads swarms directly, not the status. A host-level peer event built on `onPeersChange` could end that poll later.
- **A first status for in-process listeners,** as the socket and BroadcastChannel clients get. rhost-ui reads `status()` itself.
- **Sending only what changed** instead of the whole status.
- **FINDINGS 16, 17, 18, 19, 21:** the network findings. This plan reports peers as they are; it doesn't change who connects.

## As implemented

2026-12-02, on `114bff4`.

- **Steps 1–5 as planned.** New tests: `[MESH_05]`, `[RDB-FULL17]`, `[FMOUNT12]`, and `[RHOST31]`–`[RHOST34]` in `modules/rhost/test/status_tests.ts`. All pass, with the full suites of mesh, rdb, rdb_projection and rhost, and those of rhost_client, rhost_node, rhost_client_node, rhost_browser, rhost_client_browser and rdb_repl. The hhs3-ts build and `npm run build:mb` pass.
- **`[RHOST32]` against the old host code** failed 3 runs of 3: the last status heard had the new `notes` group `missing`, while `status()` had it present and `ok`. So the gap in *What happens today*, item 2, was real, and it's closed.
- **Cost.** `status()` on a server database of mb-chat's shipped release (`chat-1.0.0`), on Node with the rhost test platform (in-memory DAG backend): median 0.2 ms empty, 0.8 ms after 300 messages (worst of 20 runs: 3.7 ms). Not measured in a browser on IndexedDB.
- **Idle.** `[RHOST33]` checks 6 s idle with a file mount: nothing heard, and neither the database part nor the files part computed.
- **Departures from the steps:**
  - `[RHOST32]` makes B ship 1.0.0 while A joins, then restarts B shipping 1.1.0. A host's start deploys the release it ships, so an `update()` on a running B had nothing left to deploy.
  - `[RHOST34]` writes capability rows in the user group (`writeRow`, as the admin) instead of `writePage`, which needs the doc group's caps. `writePage` stays in `bootstrap_tests.ts`.
  - `attachPendingFiles` ends every run with the comparison, which also covers what `reconcileFiles` changed before it, so `reconcileFiles` has no call of its own.
  - rhost-ui's `HostStatusBar` subscribes before its first read, and drops the read's result once the watch has spoken, so an older read can't land last now that no poll would correct it.
- **Browser check** (*Verification*, 4): done by hand in mb-chat, and fine.

