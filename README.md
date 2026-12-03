# Hyper Hyper Space Sync Engine 3.0 (TypeScript)

This is the monorepo for version 3.0 (TypeScript) of [Hyper Hyper Space](https://www.hyperhyperspace.org).

Hyper Hyper Space is a data sync engine focused on **Authority Decentralization**. It enables applications to run locally with full autonomy, and to sync their state securely over the open Internet even in the presence of malfunctioning or adversarial peers. Furthermore, it provides support for sophisticated behavioral rules, intended to enable applications that foster cooperative and productive interactions.

This version is built around three main goals:

- **Greater modularization**. Previous versions of Hyper Hyper Space were bundled as a monolithic JavaScript framework for web browsers. Version 3 is architected as a composable collection of TypeScript modules targeting both **Node.js** and **web browsers** as first-class platforms, from low-level storage and transports up to turnkey application hosts.
- **A new data model**. We developed a formalism for coordination-free replication, **Monotone View Types**, in which observations are monotonic but explicitly version-scoped, allowing historical views to be refined as additional information becomes available. MVTs act as a *monotonic transformation* mechanism that helps application developers create coordination-free approximations for applications in any domain. Learn more in the **[mvt](modules/mvt)** module.
- **Database integration**. HHSv3 provides a secure, self-verifying, bi-directional database replication stack centered on the **[Rdb](modules/rdb)** causal/relational engine and **[C-SQL](modules/rdb_lang)**, paired with **[projections](modules/rdb_projection)** and **[adapters](modules/rdb_adapter)** for [SQLite](modules/rdb_adapter_sqlite) and [IndexedDB](modules/rdb_adapter_idb), portable reactive queries and [React bindings](modules/rdb_react), and release/host tooling ([rpack](modules/rpack), [rhost](modules/rhost)).

### Current status

- **Core replication & protocol spec** — The `dag` storage layer (SQLite, IndexedDB, and in-memory), `mvt` (Monotone View Types), `std_types` (**RSet**, **RCap**, and permissioned RSet composition), `replica`, and `sync` layers are complete and covered by a formal [protocol specification](modules/replica/SPECS.md) spanning authenticated channels, DAG exchange, and type-level validation.
- **Peer-to-peer networking** — `mesh` provides peer discovery, authenticated connection pooling, topic multiplexing, swarm management, and per-swarm authorization across WebSocket (`ws` / `wss`), WebRTC (`rtc://` in browsers and Node, paired with `mesh_signal`), cross-tab `BroadcastChannel`, local folder presence, and `mesh_tracker` discovery servers.
- **Causal/Relational database & C-SQL** — `rdb` and `rdb_lang` implement schemas, catalogs, table groups, co-transactional conflict resolution, replicated `FILES` stores, and **C-SQL**, alongside a browser-safe runtime (`rdb_runtime`), CLI tooling (`rdb_tools`), and an ephemeral [browser REPL demo](https://www.hyperhyperspace.org/db-demo/) (`rdb_repl_web`).
- **Bi-directional projections & reactive UI** — `rdb_adapter` and `rdb_projection` materialize an `RDb` into SQLite, IndexedDB, or memory, ingest local edits back into Rdb, mount catalog `FILES` stores as local folders (`rdb_files_node`, `rdb_files_web`), and expose a target-agnostic reactive query and write engine with React 18+ hooks (`rdb_react`).
- **Packaging & application hosting** — `rpack` compiles reusable schema and application catalog repositories into signed, offline-verifiable release files; `rhost` (with `rhost_node`, `rhost_browser`, and `rhost_client*` SDKs) runs an app's databases on a device — managing keys, mesh sync, upgrade gating, projections, and file mounts; and `rdb_tools` provides the `rdb`, `rpack`, `rhost`, and `rkeys` CLIs.

### Organization

This monorepo is organized into focused modules across four layers, plus design proposals:

**Data & Replication**

- [modules/mvt](modules/mvt) Monotone View Types: DAG-based replicable object type system with nesting and version-scoped views
- [modules/replica](modules/replica) Replica orchestrating Monotone View Type instances for validation and synchronization
- [modules/sync](modules/sync) Session-based DAG synchronizer for replicas over the mesh layer
- [modules/dag](modules/dag) Append-only hash-linked DAG log with fast fork/merge and minimal cover operations
- [modules/dag_sql](modules/dag_sql) SQL-backed storage for DAG entries and indices over an abstract SQL connection interface
- [modules/dag_sqlite](modules/dag_sqlite) SQLite bindings (`better-sqlite3`) for the SQL DAG storage layer
- [modules/dag_idb](modules/dag_idb) Browser-native IndexedDB storage backend for DAG entries and indices
- [modules/dag_test](modules/dag_test) Shared backend parity and conformance suites reusable across DAG storage backends
- [modules/std_types](modules/std_types) Standard replicable types (**RSet**, **RCap**, and permissioned RSet) built on MVTs

**Causal/Relational Database**

*Engine, C-SQL & CLI*

- [modules/rdb](modules/rdb) Causal/Relational database engine MVTs: `RSchema`, `RCatalog`, `RTableGroup`, `RTable`, `RDb`, `RDeployGate`, and `RBlobStore` / `RFileMap` behind catalog `FILES`
- [modules/rdb_lang](modules/rdb_lang) C-SQL: parser, binder, compiler, executor, and reverse renderer for Rdb operations
- [modules/rdb_runtime](modules/rdb_runtime) Browser-safe runtime: workspace, session, keystore integration, and C-SQL execution
- [modules/rdb_repl](modules/rdb_repl) Portable interactive presentation, formatting, and meta-command tooling for Rdb
- [modules/rdb_repl_web](modules/rdb_repl_web) Ephemeral browser REPL ([live demo](https://www.hyperhyperspace.org/db-demo/))
- [modules/rdb_tools](modules/rdb_tools) Node REPL, script runner, and CLIs (`rdb`, `rpack`, `rhost`, `rkeys`)

*Projections, File Mounts & UI*

- [modules/rdb_adapter](modules/rdb_adapter) Engine-agnostic bi-directional projection/ingestion core, plus the portable reactive `QueryEngine` and diff-aware `RowWriter`
- [modules/rdb_adapter_sqlite](modules/rdb_adapter_sqlite) SQLite `MaterializationTarget` and outbox capture backend for `rdb_adapter`
- [modules/rdb_adapter_idb](modules/rdb_adapter_idb) IndexedDB `MaterializationTarget` and outbox capture backend for `rdb_adapter`
- [modules/rdb_projection](modules/rdb_projection) Reactive supervisor for replica-wide bi-directional projection of an `RDb` and folder mounts of its `FILES` members
- [modules/rdb_react](modules/rdb_react) React 18+ bindings (`ProjectionProvider`, `useProjection`, `useQuery`, `useWriter`) for reactive projection queries and portable writes
- [modules/rdb_files_node](modules/rdb_files_node) Local filesystem folder adapter (`NodeDirectory`) for `FILES` mounts
- [modules/rdb_files_web](modules/rdb_files_web) Browser folder adapter (`HandleDirectory`, over OPFS or a picked directory) for `FILES` mounts
- [modules/rdb_adapter_test](modules/rdb_adapter_test) Backend-agnostic conformance suites and fixtures for `rdb_adapter` targets
- [modules/rdb_adapter_test_gen](modules/rdb_adapter_test_gen) Shared pseudo-random Rdb history generator for adapter parity fuzzers

*Packaging & Hosting*

- [modules/rpack](modules/rpack) Declarative versioning and release packaging for reusable schemas and application catalogs into offline-verifiable `.rpack` files
- [modules/rhost](modules/rhost) Browser-safe host manager: runs an app's databases on a device (one host each), handling releases, deploys, upgrade gating, sync, projections, and file mounts
- [modules/rhost_node](modules/rhost_node) Node platform for `rhost`: app and host folders, SQLite stores, keystore, Node mesh, and `run/rhost.sock`
- [modules/rhost_browser](modules/rhost_browser) Browser platform for `rhost`: IndexedDB stores, browser mesh, OPFS file mounts, Web Locks, and `BroadcastChannel`
- [modules/rhost_client](modules/rhost_client) Dependency-free client interface and wire protocol for communicating with an `rhost` host
- [modules/rhost_client_node](modules/rhost_client_node) Connects a Node app to a running `rhost` host over `run/rhost.sock` and its projected SQLite database
- [modules/rhost_client_browser](modules/rhost_client_browser) Connects another browser tab to an `rhost` host and its projected IndexedDB database

**Networking**

- [modules/mesh](modules/mesh) Peer discovery, Noise authentication, connection pooling, topic multiplexing, swarm management, and per-swarm authorization
- [modules/mesh_node](modules/mesh_node) Node mesh factory (WebSocket, WebRTC via `werift`, folder discovery, and trackers)
- [modules/mesh_browser](modules/mesh_browser) Browser mesh factory (dial-only WebSocket, WebRTC, `BroadcastChannel`, and trackers)
- [modules/mesh_ws](modules/mesh_ws) Node WebSocket (`ws` / `wss`) transport implementation for `mesh`
- [modules/mesh_ws_browser](modules/mesh_ws_browser) Outbound-only browser WebSocket transport for `mesh`
- [modules/mesh_rtc](modules/mesh_rtc) Shared WebRTC (`rtc://`) protocol pieces: addresses, listener delegations, signaling codec, and data-channel transport
- [modules/mesh_rtc_node](modules/mesh_rtc_node) Node `rtc://` WebRTC `TransportProvider` (`werift`)
- [modules/mesh_rtc_browser](modules/mesh_rtc_browser) Browser `rtc://` WebRTC `TransportProvider` (`RTCPeerConnection`)
- [modules/mesh_signal](modules/mesh_signal) Reference signaling server for the `rtc://` WebRTC mesh transport
- [modules/mesh_bc](modules/mesh_bc) `BroadcastChannel` transport and peer discovery for cross-tab mesh sync
- [modules/mesh_folder_discovery](modules/mesh_folder_discovery) Node-only peer discovery via lease-based presence files in a shared directory
- [modules/mesh_tracker_client](modules/mesh_tracker_client) Authenticated tracker-based `PeerDiscovery` client
- [modules/mesh_tracker](modules/mesh_tracker) Tracker server for topic-based peer discovery with TTL expiry

**Libraries**

- [modules/crypto](modules/crypto) Cryptographic primitives: hashing, signing, KEM, AEAD, and KDF with classical, hybrid, and post-quantum suites
- [modules/json](modules/json) Deterministic JSON canonicalization and hashing for content-addressed data structures
- [modules/file_watch](modules/file_watch) Dependency-free, kernel-driven file change watcher (`fs.watch` with recreate rearm)
- [modules/util](modules/util) Shared helper utilities used across HHS v3.0

**Proposals**

- [hips](hips) Hyper Improvement Proposals: numbered design, implementation, and process changes, each argued for and recorded. [HIP-1](hips/0001-hips.md) is the process, [hips/README.md](hips/README.md) the index

### Installing

The `rdb`, `rpack`, `rhost` and `rkeys` CLI tools are on npm, and need Node.js 22.14.0 or later (see [rdb_tools](modules/rdb_tools#install) for the other ways to install them):

```bash
npm install -g @hhs3/rdb_tools
```

Every module is published as a package named after its folder under the `@hhs3` scope, such as `@hhs3/rdb` or `@hhs3/rdb_react`, except the test helpers (`dag_test`, `rdb_adapter_test`, `rdb_adapter_test_gen`) and the browser REPL demo (`rdb_repl_web`).

### Building

To install dependencies and build every workspace module:

```bash
npm install
npm run build
```

To expose the `rdb`, `rpack`, `rhost`, and `rkeys` CLI tools globally from your local checkout:

```bash
npm link --workspace=@hhs3/rdb_tools
```

`npm run clean` removes the build output. `npm run clean:all` also removes `node_modules`.

The latest LTS versions of Node (v24.20.0) and NPM (11.13.0) are supported. Node must be 22.14.0 or later (23.6.0 or later on Node 23): the SQLite modules use better-sqlite3 13, which does not load on an older Node.

better-sqlite3 13 has its binaries inside the package and needs no build step. npm adds one anyway when it installs from a lockfile (`npm ci`, or `npm install` with a lockfile in place): `node-gyp rebuild` ([npm/cli#9837](https://github.com/npm/cli/issues/9837)). The step compiles nothing, but it fails on a machine without Python and `make`. From npm 11.16 on, an entry in the root `package.json` turns it off, and this repository has it:

```json
"allowScripts": { "better-sqlite3": false }
```

An app that depends on these modules needs the same entry in its own `package.json`. An older npm ignores the entry and runs the step: there a lockfile install needs Python and `make`, or `--ignore-scripts`. A global install (`npm install -g`) and `npx` use no lockfile and add no step.

### Tests

To run all standard test suites across the monorepo:

```bash
npm run test
```

This excludes the largest synthetic DAG cases that require significant time and memory (running the same assertions on smaller instances instead). Two opt-in suites cover heavier and networked scenarios:

```bash
npm run test:gen   # large DAG suites + generative parity fuzzers for std_types, rdb, and rdb_adapter
npm run test:live  # live tracker, WebRTC signaling, and STUN integration tests
```

### Releasing

The published modules are released together: they share one version, and a release publishes all of them. Releases are made by hand, from a clone of this repository kept only for releasing, so that a working checkout's untracked files and uncommitted changes can't reach a package. Keep that clone outside any folder with a `node_modules` of its own, which Node and TypeScript would search for packages the clone lacks, and install its dependencies with `npm ci` on npm 11.16 or later, so that the `allowScripts` entry takes effect.

A version is first published as prereleases (`0.1.0-pre1`, `0.1.0-pre2`, …) to a registry on your own machine, and tried from there; the release script refuses to send a prerelease to npmjs. Start the local registry, Verdaccio, with `npm run registry` and leave it running; the first time, create a user on it with `npm adduser --registry http://localhost:4873`. Then, in the release clone:

```bash
git pull --ff-only
npm ci
npm run release -- 0.1.0-pre1 --registry http://localhost:4873
```

The release goes to npmjs, and only from a commit on GitHub's `main` that was prereleased, which the script tells by the prerelease's tag. Logged in to npmjs (`npm login`) with an account that can publish to `@hhs3`, on that commit:

```bash
npm ci
npm run release -- 0.1.0 --dry-run   # every check, and lists the packages it would publish
npm run release -- 0.1.0             # publishes, tags v0.1.0 and pushes the tag
```

Each run builds and tests the repository, checks that every published package declares the packages it imports, and checks that each tarball holds only `dist/`, `package.json`, the README and LICENSE. Then it tags the commit (a prerelease's tag stays in the clone) and publishes the packages in dependency order, skipping any the registry already has at that version, so a run that failed midway can be run again. `--otp <code>` passes a one-time password to `npm publish`.

A new version is committed before its prereleases: `npm run release -- set-version 0.2.0` gives every module version 0.2.0 and every dependency between modules the range `^0.2.0`, and regenerates `package-lock.json`, for you to commit and push. A project that links these modules from its own npm workspace moves its ranges at the same time, or npm fetches the modules from the registry instead of linking them. The script is [release/release.mjs](release/release.mjs).
