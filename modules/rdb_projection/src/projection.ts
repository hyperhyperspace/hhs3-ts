// RdbProjection: the reactive supervisor. You point it at an RDb + a shared
// target, and it keeps a replica-wide bidirectional projection in sync without
// polling:
//
//   const projection = await RdbProjection.open(rdb, ctx, target, { writer });
//   // ... app reads/writes the target; rdb changes stream in ...
//   await projection.stop();  // waits for in-flight sync, then target.close()
//
// It resolves the RDb's member groups (scope.ts), does an initial
// materialization, then drives syncDatabase (ingest local edits, then project
// rdb back) on three reactive triggers, all debounced/coalesced into one cycle:
//
//   - outbound: each member RTableGroup.subscribe fires when rdb advances;
//   - inbound: if the target is a ChangeSignalSource, its outbox monitor fires
//     when local edits are waiting (else callers use nudge() / an external poll);
//   - membership: RDb.subscribe fires when a group is added; the scope rebuilds.
//
// A single-flight guard (plus the per-database lock inside syncDatabase) ensures
// cycles never overlap; a trigger during a run schedules exactly one more.

import { keyIdFromPublicKey, type B64Hash, type KeyId, type OwnIdentity } from "@hyper-hyper-space/hhs3_crypto";
import type { Version, RContext } from "@hyper-hyper-space/hhs3_mvt";
import type { RBlobStore, RDb, RFileMap, RTableGroup } from "@hyper-hyper-space/hhs3_rdb";
import { PreparedHashMismatchError } from "@hyper-hyper-space/hhs3_rdb";
import {
    BidirectionalTarget, ChainSchemaChangeError, ChangeSignalListener, ChangeSignalSource, CheckpointMovedError,
    isQueryableTarget, isReactiveChangeTarget, QueryEngine, TableQuery, TargetCommitListener,
    DEFAULT_KEY_DOMAIN, GroupProjection, IndexReconcileReport, IndexSpec, IngestResult, KeyIndex, OpEvent,
    OpEventQuery, reconcileIndexes, ReconcileIndexesOptions, StoredOpEvent, syncDatabase, SyncOutcome,
    isWriterRecordStore, type AuthorSetting,
    isTableNameIndex, isWritableTarget, type RowIdentityIndex, type RowWriter, WriteRefusedError,
    publicKeyHash, targetCanWrite, type QuerySource, type WatchRowHashOptions, type WhenTableGroupReadyOptions,
} from "@hyper-hyper-space/hhs3_rdb_adapter";
import { deserializePublicKeyFromBase64, serializePublicKeyToBase64, validateKey } from "@hyper-hyper-space/hhs3_mvt";

import { buildScope, resolveMemberGroups, GroupConfigOverride } from "./scope.js";
import type { FileDirectory } from "./files/directory.js";
import { FileMount, type FilesMountSpec, type FilesMountStatus } from "./files/mount.js";

export type OpEventListener = (events: OpEvent[]) => void;

// Opens the folder of a mount; called once, when the mount attaches.
export type FilesMountOpener = (spec: FilesMountSpec) => FileDirectory | Promise<FileDirectory>;

export type FilesReconcileOptions = {
    debounceMs?: number;
    // Periodic scan of each mounted folder (ms); 0 disables. Default 5000.
    scanIntervalMs?: number;
    // How often a pending mount retries attaching (ms): a joining replica
    // creates FILES objects on its own schedule. 0 disables. Default 1000.
    retryMs?: number;
};

export type FilesReconcileReport = {
    mounted: string[];
    // Mounts whose FILES is not (yet) a member with both objects present.
    pending: string[];
};

export type RdbProjectionOptions = {
    // Default writer for every member (enables local->rdb ingestion). Absent:
    // a group with an identity provider can't ingest, and an anonymous one
    // ingests without a key (HIP-29).
    writer?: OwnIdentity;
    // How an insert's author is chosen in a group with an identity provider
    // (HIP-20's Authorship): under `auto`, the default, an insert that names no
    // author is signed with the writer key; under `manual` it is anonymous. One
    // setting for every member: a configOverride doesn't change it. Ignored in
    // an anonymous group.
    author?: AuthorSetting;
    configOverride?: GroupConfigOverride;
    // Coalescing window for reactive triggers (ms). Default 50.
    debounceMs?: number;
    // uuid minter for newly-ingested rows (defaults to crypto.randomUUID).
    createUuid?: () => string;
    // Called after each successful sync cycle / on error.
    onResult?: (results: Map<B64Hash, IngestResult>) => void;
    onError?: (err: unknown) => void;
    // Warnings that aren't errors: a group with an identity provider and no
    // writer key has a local change pending, which no pass can ingest, so
    // remote changes wait until a projection opens with a key for it (HIP-29).
    // Once per group. Without it, warnings go to console.warn.
    onWarning?: (message: string) => void;
    // The op events (ingestion failures, and p2p concurrency void/reinstate
    // flips) of each commit from now on, through onOpEvents. It starts before
    // the initial sync, so this session sees the events that sync produces.
    // Historical rows are not replayed: delivery starts at the log's end, read
    // when it starts. Catch-up is the app's job, through
    // opEvents({ afterId, beforeId, limit, order }).
    onOpEvents?: OpEventListener;
    // Which authors' CONCURRENCY events to push: 'all' (default) or an allow-list
    // of KeyIds. INGESTION failures always pass (they are always the local
    // writer's own botched edits and are never filtered).
    eventAuthors?: 'all' | KeyId[];
    // Called when filesStatus() changed: after a mount pass, an attach, a
    // change of mounts, or stop(). A pass that changes nothing, such as the
    // periodic scan of an idle folder, calls nothing.
    onFilesStatus?: () => void;
};

function isChangeSignalSource(t: object): t is ChangeSignalSource {
    return typeof (t as ChangeSignalSource).addChangeListener === 'function';
}

function isCloseable(t: object): t is { close(): void | Promise<void> } {
    return typeof (t as { close?: unknown }).close === 'function';
}

// Whether an op-event should be pushed under an author policy. INGESTION
// failures ALWAYS pass (the local writer's own botched edits are always
// relevant). CONCURRENCY flips pass iff `eventAuthors` is 'all' (default) or
// names the op's author; a concurrency event with no known author is dropped
// under a non-'all' allow-list.
export function opEventPushable(event: OpEvent, eventAuthors: 'all' | KeyId[] = 'all'): boolean {
    if (event.origin === 'ingestion') return true;
    if (eventAuthors === 'all') return true;
    return event.author !== undefined && eventAuthors.includes(event.author);
}

function asKeyIndex(t: object): KeyIndex | undefined {
    const candidate = t as Partial<KeyIndex>;
    return typeof candidate.registerKey === 'function' ? candidate as KeyIndex : undefined;
}

export class RdbProjection implements QuerySource {
    private members: GroupProjection[] = [];
    private groupCallbacks = new Map<B64Hash, { group: RTableGroup; cb: (v: Version) => void }>();
    private rdbCallback: ((v: Version) => void) | undefined;
    private changeListener: ChangeSignalListener | undefined;
    private commitListener: TargetCommitListener | undefined;
    private queryEngine: QueryEngine | undefined;

    private timer: ReturnType<typeof setTimeout> | undefined;
    // After a cycle that ends in an error, the next one is retried with a
    // backoff: 1 s, doubling up to 60 s, reset after a cycle that succeeds.
    private retryTimer: ReturnType<typeof setTimeout> | undefined;
    private retryDelayMs = 0;
    // The groups already warned about (onWarning).
    private warnedGroups = new Set<B64Hash>();
    // The error that halted the projection, if one did (HIP-29): no cycle runs
    // again, sync() throws it, and reads keep working.
    private haltedBy: unknown;
    private stopped = false;
    private running = false;
    private rerun = false;
    private lastResults = new Map<B64Hash, IngestResult>();
    private lastErrorMessage: string | undefined;
    // The listeners subscribeOpEvents added, each with the function that
    // stops it.
    private readonly opEventStops = new Map<OpEventListener, () => void>();
    // In-flight explicit sync() + reactive runSyncOnce. stop() awaits idle
    // before closing the target so a mid-cycle apply cannot hit a closed db.
    private inFlight = 0;
    private idle: Promise<void> = Promise.resolve();
    private idleResolve: (() => void) | undefined;
    private stopPromise: Promise<void> | undefined;
    // File mounts: the specs from the last reconcileFiles, and those attached.
    private fileSpecs: FilesMountSpec[] = [];
    private fileMounts = new Map<string, FileMount>();
    private fileOpener: FilesMountOpener | undefined;
    private fileOptions: FilesReconcileOptions = {};
    private fileErrors = new Map<string, string>();
    private attaching: Promise<void> = Promise.resolve();
    private attachRetry: ReturnType<typeof setTimeout> | undefined;
    // filesStatus() as onFilesStatus last heard it, as JSON.
    private lastFilesText: string | undefined;

    private constructor(
        private readonly rdb: RDb,
        private readonly ctx: RContext,
        private readonly target: BidirectionalTarget,
        private readonly options: RdbProjectionOptions,
    ) {}

    // Open a supervised projection: resolve members, materialize once, then arm
    // the reactive triggers. Returns once the initial sync has completed.
    static async open(
        rdb: RDb, ctx: RContext, target: BidirectionalTarget, options: RdbProjectionOptions = {},
    ): Promise<RdbProjection> {
        const p = new RdbProjection(rdb, ctx, target, options);
        try {
            await p.reconfigure();
            // The writer record, once: none of it changes while the projection
            // is open (HIP-20).
            await p.recordWriter();
            // Arm live subscribe BEFORE the initial sync so this session sees
            // events that start produces, without replaying the durable backlog.
            if (options.onOpEvents !== undefined) await p.subscribeOpEvents(options.onOpEvents);
            await p.sync();   // initial materialization (awaited; rethrows on failure)
            await p.arm();
            return p;
        } catch (e) {
            await p.stop();
            throw e;
        }
    }

    // The set of member group ids currently in scope.
    memberGroupIds(): B64Hash[] {
        return this.members.map((m) => m.group.getId());
    }

    // The results of the most recent sync cycle (per group).
    lastResult(): Map<B64Hash, IngestResult> {
        return this.lastResults;
    }

    // The message of the most recent thrown sync failure, cleared on the next
    // successful cycle. Ingest rejections are NOT errors and do not set this
    // (they surface through lastResult()).
    lastError(): string | undefined {
        return this.lastErrorMessage;
    }

    // Explicit, awaitable sync cycle (bypasses the debounce; still single-
    // flighted by syncDatabase's per-database lock).
    async sync(): Promise<Map<B64Hash, IngestResult>> {
        if (this.stopped) throw new Error('projection is stopped');
        if (this.haltedBy !== undefined) throw this.haltedBy;
        this.beginWork();
        try {
            if (this.stopped) throw new Error('projection is stopped');
            let outcome: SyncOutcome;
            try {
                outcome = await syncDatabase(this.members, this.target, this.options.createUuid);
            } catch (e) {
                if (this.halt(e)) throw e;
                this.scheduleRetry();
                throw e;
            }
            this.afterCycle(outcome);
            return outcome.results;
        } finally {
            this.endWork();
        }
    }

    // Halts the projection when `e` says the target or rdb is not what a cycle
    // assumed (HIP-29): a checkpoint that moved under it, at the apply or at the
    // settle, which only another projector on the same store does, an entry
    // that the DAG appended under another hash than the one recorded for it, or
    // an ingestion chain whose delta changes the schema.
    // No cycle runs again, sync() throws, and onError fires once. It doesn't
    // call stop(), which would wait for the running cycle. Returns whether it
    // halted.
    private halt(e: unknown): boolean {
        if (!(e instanceof CheckpointMovedError) && !(e instanceof PreparedHashMismatchError) && !(e instanceof ChainSchemaChangeError)) return false;
        if (this.haltedBy !== undefined) return true;
        this.haltedBy = e;
        this.lastErrorMessage = e instanceof Error ? e.message : String(e);
        if (this.timer !== undefined) { clearTimeout(this.timer); this.timer = undefined; }
        if (this.retryTimer !== undefined) { clearTimeout(this.retryTimer); this.retryTimer = undefined; }
        this.options.onError?.(e);
        return true;
    }

    // The error that halted the projection, or undefined while it runs.
    haltError(): unknown {
        return this.haltedBy;
    }

    // Install a projection index spec (never triggered by sync, and open()
    // takes no spec). The same fingerprint as the installed spec is a no-op;
    // anything else is diffed against what the target materialized, at each
    // member's current checkpoint, and from then on every sync keeps it
    // maintained across schema changes. See IndexReconcileReport for the
    // outcome and the declarations still pending. Throws when the target does
    // not support indexes or the spec is invalid.
    async reconcileIndexes(spec: IndexSpec, opts: ReconcileIndexesOptions = {}): Promise<IndexReconcileReport> {
        if (this.stopped) throw new Error('projection is stopped');
        this.beginWork();
        try {
            return await reconcileIndexes(this.members, this.target, spec, opts);
        } finally {
            this.endWork();
        }
    }

    // Mount FILES members as folders (files/mount.ts). A spec whose FILES is
    // not a member yet, or whose objects are not present yet, is pending, and
    // attaches when membership gains it. Specs missing from a later call are
    // detached; their folders are left as they are.
    async reconcileFiles(
        specs: FilesMountSpec[], open: FilesMountOpener, opts: FilesReconcileOptions = {},
    ): Promise<FilesReconcileReport> {
        if (this.stopped) throw new Error('projection is stopped');
        this.requireKeys();
        this.fileSpecs = [...specs];
        this.fileOpener = open;
        this.fileOptions = opts;
        for (const [name, mount] of [...this.fileMounts]) {
            const spec = specs.find((s) => s.name === name);
            if (spec === undefined || spec.path !== mount.spec.path) {
                await mount.stop();
                this.fileMounts.delete(name);
            }
        }
        await this.attachPendingFiles();
        const mounted = specs.filter((s) => this.fileMounts.has(s.name)).map((s) => s.name);
        const pending = specs.filter((s) => !this.fileMounts.has(s.name)).map((s) => s.name);
        return { mounted, pending };
    }

    filesStatus(): FilesMountStatus[] {
        return this.fileSpecs.map((spec) => {
            const mounted = this.fileMounts.get(spec.name);
            if (mounted !== undefined) return mounted.status();
            const error = this.fileErrors.get(spec.name);
            return { name: spec.name, path: spec.path, state: 'pending', ...(error !== undefined ? { lastError: error } : {}) };
        });
    }

    fileMount(name: string): FileMount | undefined {
        return this.fileMounts.get(name);
    }

    // Serialized: reconcileFiles, membership changes and sync cycles all call it.
    // Each run ends by comparing filesStatus(), which also covers what
    // reconcileFiles changed before it (specs replaced, mounts detached).
    private attachPendingFiles(): Promise<void> {
        const run = this.attaching.then(() => this.doAttachPendingFiles()).finally(() => this.filesChanged());
        this.attaching = run.catch(() => undefined);
        return run;
    }

    // Calls onFilesStatus when filesStatus() differs from what it last heard.
    private filesChanged(): void {
        const listener = this.options.onFilesStatus;
        if (listener === undefined) return;
        const text = JSON.stringify(this.filesStatus());
        if (text === this.lastFilesText) return;
        this.lastFilesText = text;
        try { listener(); } catch { /* the listener's own */ }
    }

    private async doAttachPendingFiles(): Promise<void> {
        const pending = this.fileSpecs.filter((s) => !this.fileMounts.has(s.name));
        if (pending.length === 0 || this.fileOpener === undefined || this.stopped) return;
        const members = await this.rdb.getMemberFiles();
        for (const spec of pending) {
            const member = members.find((m) => m.name === spec.name);
            if (member === undefined) continue;
            const store = await this.ctx.getObject(member.storeId);
            const map = await this.ctx.getObject(member.mapId);
            if (store === undefined || map === undefined) continue;
            // With a writer, the bound group decides access: wait for it too.
            const writer = this.options.writer;
            const group = writer === undefined ? undefined : await this.ctx.getObject((map as unknown as RFileMap).getGroupId());
            if (writer !== undefined && group === undefined) continue;
            let mount: FileMount;
            try {
                mount = await FileMount.open({
                    spec,
                    dir: await this.fileOpener(spec),
                    store: store as unknown as RBlobStore,
                    map: map as unknown as RFileMap,
                    keys: this.requireKeys(),
                    ...(writer !== undefined ? { writer, group } : {}),
                    ...(this.fileOptions.debounceMs !== undefined ? { debounceMs: this.fileOptions.debounceMs } : {}),
                    ...(this.fileOptions.scanIntervalMs !== undefined ? { scanIntervalMs: this.fileOptions.scanIntervalMs } : {}),
                    onError: (err) => this.options.onError?.(err),
                    onPass: () => this.filesChanged(),
                });
            } catch (err) {
                this.fileErrors.set(spec.name, err instanceof Error ? err.message : String(err));
                this.options.onError?.(err);
                continue;
            }
            this.fileErrors.delete(spec.name);
            if (this.stopped) { await mount.stop(); return; }
            this.fileMounts.set(spec.name, mount);
        }
        this.scheduleAttachRetry();
    }

    private scheduleAttachRetry(): void {
        const every = this.fileOptions.retryMs ?? 1000;
        const pending = this.fileSpecs.some((s) => !this.fileMounts.has(s.name));
        if (this.stopped || !pending || every <= 0 || this.attachRetry !== undefined) return;
        this.attachRetry = setTimeout(() => {
            this.attachRetry = undefined;
            void this.attachPendingFiles().catch((err) => this.options.onError?.(err));
        }, every);
        (this.attachRetry as unknown as { unref?: () => void }).unref?.();
    }

    // Inbound trigger fallback for callers that cannot wire a ChangeSignalSource
    // (schedules a debounced cycle, like the reactive triggers do). Mounted
    // folders get a pass too.
    nudge(): void {
        this.schedule();
        for (const mount of this.fileMounts.values()) mount.nudge();
    }

    // Inspect the durable op-event log. Non-destructive; independent of what
    // onOpEvents delivers. Empty when the target has no op-event log.
    // A numeric argument is `{ afterId }` (order defaults to 'asc').
    async opEvents(opts?: OpEventQuery | number): Promise<StoredOpEvent[]> {
        if (typeof this.target.drainOpEvents !== 'function') return [];
        return this.target.drainOpEvents(opts);
    }

    // The query engine's onOpEvents, through the eventAuthors filter: an
    // ingestion failure always passes, and a batch the filter empties calls
    // nothing. Once stopped, it delivers nothing.
    onOpEvents(listener: OpEventListener): () => void {
        if (this.stopped) return () => {};
        const authors = this.options.eventAuthors ?? 'all';
        return this.queries().onOpEvents((events) => {
            const passed = events.filter((event) => opEventPushable(event, authors));
            if (passed.length > 0) listener(passed);
        });
    }

    // onOpEvents, for a listener that unsubscribeOpEvents stops. It resolves
    // once the engine has read the mark, so an event logged after it resolves
    // is delivered: open() awaits it before the initial sync. Subscribe first,
    // then opEvents() for what came before. A listener subscribed twice is
    // called once.
    async subscribeOpEvents(listener: OpEventListener): Promise<void> {
        if (this.stopped) throw new Error('projection is stopped');
        if (!this.opEventStops.has(listener)) this.opEventStops.set(listener, this.onOpEvents(listener));
        await this.queries().whenOpEventsReady();
    }

    unsubscribeOpEvents(listener: OpEventListener): void {
        this.opEventStops.get(listener)?.();
        this.opEventStops.delete(listener);
    }

    // -----------------------------------------------------------------------
    // KeyIndex facade (shared rdb_keys side table owned by the target).
    // Throws when the target does not implement KeyIndex.
    // -----------------------------------------------------------------------

    private requireKeys(): KeyIndex {
        const keys = asKeyIndex(this.target);
        if (keys === undefined) {
            throw new Error("projection target does not implement KeyIndex (rdb_keys)");
        }
        return keys;
    }

    // Get-or-allocate a key id for (keyHash, publicKey). Public key is
    // mandatory — required for ingest self-certification of identity rows.
    // The key must be well formed (validateKey), and keyHash its hash under
    // the replica's hash suite; otherwise this throws and stores nothing
    // (HIP-20's Row identity).
    async registerKey(keyHash: string, publicKey: string, domain: string = DEFAULT_KEY_DOMAIN): Promise<number> {
        const valid = validateKey(publicKey);
        if (!valid.valid) throw new Error(`registerKey: not a public key: ${valid.why.reason}`);
        const suite = this.ctx.getHashSuite();
        if (keyIdFromPublicKey(deserializePublicKeyFromBase64(publicKey), suite) !== keyHash) {
            throw new Error(`registerKey: ${keyHash} isn't the key's hash under the replica's hash suite, ${suite.name}`);
        }
        return this.requireKeys().registerKey(domain, keyHash, publicKey);
    }

    async keyHashForId(id: number, domain: string = DEFAULT_KEY_DOMAIN): Promise<string | undefined> {
        return this.requireKeys().keyHashForId(domain, id);
    }

    async publicKeyForId(id: number, domain: string = DEFAULT_KEY_DOMAIN): Promise<string | undefined> {
        return this.requireKeys().publicKeyForId(domain, id);
    }

    async idForKeyHash(keyHash: string, domain: string = DEFAULT_KEY_DOMAIN): Promise<number | undefined> {
        return this.requireKeys().idForKeyHash(domain, keyHash);
    }

    onCommit(listener: TargetCommitListener): () => void {
        if (!isReactiveChangeTarget(this.target)) return () => {};
        this.target.addCommitListener(listener);
        return () => {
            if (isReactiveChangeTarget(this.target)) this.target.removeCommitListener(listener);
        };
    }

    selectFrom(table: string): TableQuery {
        return this.queries().selectFrom(table);
    }

    monitor(query: TableQuery | { [name: string]: TableQuery }) {
        const engine = this.queries();
        return query instanceof TableQuery ? engine.monitor(query) : engine.monitor(query);
    }

    // HIP-20's Row identity and Table names, answered by the target, as the
    // query engine's are, so that the projection is a whole QuerySource.
    async rowHash(table: string, id: number): Promise<string | undefined> {
        return this.identities().rowHashForLocalId(table, id);
    }

    async localId(table: string, rowHash: string): Promise<number | undefined> {
        return this.identities().localIdForRowHash(table, rowHash);
    }

    // The query engine's watchRowHash: onHash is called once with the row's
    // hash, when it has one or when a settle gives it one, and onFailure once
    // when ingestion refuses the insert.
    watchRowHash(table: string, id: number, onHash: (rowHash: string) => void, options?: WatchRowHashOptions): () => void {
        return this.queries().watchRowHash(table, id, onHash, options);
    }

    // A public key's id in the key table, hashed with the replica's hash
    // suite, the one the projection records; undefined when the table doesn't
    // have it. Stores nothing, and throws on a malformed key.
    async lookupKey(publicKey: string): Promise<number | undefined> {
        return this.requireKeys().idForKeyHash(DEFAULT_KEY_DOMAIN, publicKeyHash(publicKey, this.ctx.getHashSuite().name));
    }

    // The writer key's id, from the target's writer record; undefined when it
    // names none, or the target keeps no record.
    async ownKeyId(): Promise<number | undefined> {
        if (!isWriterRecordStore(this.target)) return undefined;
        return (await this.target.readWriterRecord())?.writerKeyId;
    }

    // Whether openWriter gives a writer: the target is set up for capture.
    canWrite(): boolean {
        return targetCanWrite(this.target);
    }

    async tableNames(member: string): Promise<{ [schemaName: string]: string }> {
        if (!isTableNameIndex(this.target)) throw new Error('this projection target keeps no table names');
        return this.target.tableNames(member);
    }

    // The query engine's whenTableGroupReady: the member group's table names,
    // once it has tables. Once stopped, it rejects with the closed error.
    async whenTableGroupReady(member: string, options?: WhenTableGroupReadyOptions): Promise<{ [schemaName: string]: string }> {
        return this.queries().whenTableGroupReady(member, options);
    }

    // HIP-20's writer, over the projection's target. It opens with or without
    // a writer key: without one, each write to a group with an identity
    // provider refuses with `no-writer-key`, and a write to an anonymous group
    // is captured, and ingested without a key (HIP-29). Over a target that has
    // no writer, it refuses with `no-capture`, as a target does when capture
    // is off.
    openWriter(): RowWriter {
        if (!isWritableTarget(this.target)) {
            throw new WriteRefusedError('no-capture', "this projection's target has no writer: a write through it would never reach rdb");
        }
        return this.target.openWriter();
    }

    private identities(): RowIdentityIndex {
        const t = this.target as Partial<RowIdentityIndex>;
        if (typeof t.rowHashForLocalId !== 'function' || typeof t.localIdForRowHash !== 'function') {
            throw new Error('this projection target keeps no row identities');
        }
        return t as RowIdentityIndex;
    }

    private queries(): QueryEngine {
        if (this.queryEngine !== undefined) return this.queryEngine;
        if (!isQueryableTarget(this.target) || !isReactiveChangeTarget(this.target)) {
            throw new Error('this projection target cannot host queries or op events: it needs executeQuery and commit listeners');
        }
        this.queryEngine = new QueryEngine(this.target);
        // A projection stopped before its first query gives a closed engine.
        if (this.stopped) this.queryEngine.close();
        return this.queryEngine;
    }

    // Stop the supervisor: no new cycles, wait for any in-flight sync, then
    // close the target if it implements close() (SQLite drops WAL/SHM).
    async stop(): Promise<void> {
        this.stopPromise ??= this.doStop();
        return this.stopPromise;
    }

    private async doStop(): Promise<void> {
        this.stopped = true;
        if (this.timer !== undefined) { clearTimeout(this.timer); this.timer = undefined; }
        if (this.retryTimer !== undefined) { clearTimeout(this.retryTimer); this.retryTimer = undefined; }
        if (this.attachRetry !== undefined) { clearTimeout(this.attachRetry); this.attachRetry = undefined; }
        for (const { group, cb } of this.groupCallbacks.values()) group.unsubscribe(cb);
        this.groupCallbacks.clear();
        if (this.rdbCallback !== undefined) { this.rdb.unsubscribe(this.rdbCallback); this.rdbCallback = undefined; }
        if (this.commitListener !== undefined && isReactiveChangeTarget(this.target)) {
            this.target.removeCommitListener(this.commitListener);
            this.commitListener = undefined;
        } else if (this.changeListener !== undefined && isChangeSignalSource(this.target)) {
            this.target.removeChangeListener(this.changeListener);
            this.changeListener = undefined;
        }
        await this.idle;
        await this.attaching;
        for (const mount of this.fileMounts.values()) await mount.stop();
        this.fileMounts.clear();
        this.filesChanged();
        for (const stop of this.opEventStops.values()) stop();
        this.opEventStops.clear();
        // The queries stop hearing the target, which can outlive the
        // projection. The closed engine is kept, so that a query made after
        // stop() attaches nothing to the target.
        this.queryEngine?.close();
        if (isCloseable(this.target)) await this.target.close();
    }

    private beginWork(): void {
        this.inFlight++;
        if (this.inFlight === 1) {
            this.idle = new Promise<void>((resolve) => { this.idleResolve = resolve; });
        }
    }

    private endWork(): void {
        this.inFlight--;
        if (this.inFlight === 0) {
            this.idleResolve?.();
            this.idleResolve = undefined;
            this.idle = Promise.resolve();
        }
    }

    // -----------------------------------------------------------------------
    // internals
    // -----------------------------------------------------------------------

    // (Re)resolve members + rebuild the scope, subscribing any newly-present
    // group. Members already subscribed keep their callbacks (RDb membership is
    // monotonic in v1, so groups are only ever added).
    private async reconfigure(): Promise<void> {
        const groups = await resolveMemberGroups(this.rdb, this.ctx);
        const names = new Map([...(await this.rdb.getMemberGroupNames()).entries()].map(([name, id]) => [id, name]));
        const members = await buildScope(groups, {
            names,
            writer: this.options.writer,
            ...(this.options.author !== undefined ? { author: this.options.author } : {}),
            configOverride: this.options.configOverride,
        });
        // `manual` reads each insert's author from its author column, so a
        // signed group can't do without the column under it. Refused before
        // anything is written to the target.
        for (const m of members) {
            if (m.group.getIdProvider() !== undefined && m.config.author === 'manual' && m.config.authorColumn === false) {
                throw new Error(`group '${names.get(m.group.getId()) ?? m.group.getName()}' has no author column: `
                    + "under author 'manual', an insert's author is read from its author column");
            }
        }
        this.members = members;
        for (const group of groups) {
            const id = group.getId();
            if (this.groupCallbacks.has(id)) continue;
            const cb = (): void => this.schedule();
            await group.subscribe(cb);
            this.groupCallbacks.set(id, { group, cb });
        }
        await this.attachPendingFiles();
    }

    // Records the writer record in the target (HIP-20): the writer key, interned
    // in the key table, when there is one, the replica's hash suite, and the
    // author setting. Capture reads it to fill in the author column. None of it
    // changes while the projection is open, so it is recorded once, at open.
    private async recordWriter(): Promise<void> {
        if (!isWriterRecordStore(this.target)) return;
        let writerKeyId: number | undefined;
        const writer = this.options.writer;
        const keys = asKeyIndex(this.target);
        if (writer !== undefined && keys !== undefined) {
            writerKeyId = await keys.registerKey(DEFAULT_KEY_DOMAIN, writer.keyId, serializePublicKeyToBase64(writer.publicKey));
        }
        await this.target.recordWriter({
            ...(writerKeyId !== undefined ? { writerKeyId } : {}),
            hashSuite: this.ctx.getHashSuite().name,
            author: this.options.author ?? 'auto',
        });
    }

    private async arm(): Promise<void> {
        this.rdbCallback = (): void => { void this.onMembershipChange(); };
        await this.rdb.subscribe(this.rdbCallback);
        if (isReactiveChangeTarget(this.target)) {
            this.commitListener = (commit): void => { if (commit.source === 'local') this.schedule(); };
            this.target.addCommitListener(this.commitListener);
        } else if (isChangeSignalSource(this.target)) {
            this.changeListener = (): void => this.schedule();
            this.target.addChangeListener(this.changeListener);
        }
        // A change written between open()'s first cycle and the listeners above
        // may have signalled before anyone listened: look for it once.
        if (await this.target.hasPendingChanges()) this.schedule();
    }

    // What every cycle that ran to its end does: keep its results, warn once
    // for each group whose pending change no pass can ingest, and, when a
    // change captured after ingestion refused the projection, schedule the
    // next cycle, which ingests it first. A cycle stopped at a group without a
    // writer key schedules none: it would stop there again.
    private afterCycle(outcome: SyncOutcome): void {
        this.lastResults = outcome.results;
        this.lastErrorMessage = undefined;
        this.retryDelayMs = 0;
        for (const groupId of outcome.stoppedAt) {
            if (this.warnedGroups.has(groupId)) continue;
            this.warnedGroups.add(groupId);
            const message = `group '${groupId}' has a local change pending and no writer key to ingest it; `
                + 'remote changes wait until a projection opens with a key for it';
            if (this.options.onWarning !== undefined) this.options.onWarning(message);
            else console.warn(message);
        }
        if (outcome.refused && outcome.stoppedAt.length === 0) this.schedule();
    }

    // After a cycle that ended in an error: try again later, so a passing
    // error doesn't leave a change waiting for the next write.
    private scheduleRetry(): void {
        if (this.stopped || this.haltedBy !== undefined || this.retryTimer !== undefined) return;
        this.retryDelayMs = this.retryDelayMs === 0 ? 1000 : Math.min(this.retryDelayMs * 2, 60000);
        this.retryTimer = setTimeout(() => { this.retryTimer = undefined; void this.runSyncOnce(); }, this.retryDelayMs);
        (this.retryTimer as unknown as { unref?: () => void }).unref?.();
    }

    private async onMembershipChange(): Promise<void> {
        if (this.stopped) return;
        try {
            await this.reconfigure();
        } catch (e) {
            this.lastErrorMessage = e instanceof Error ? e.message : String(e);
            this.options.onError?.(e);
            return;
        }
        this.schedule();
    }

    // Debounced, coalesced trigger: at most one pending timer; the run itself
    // coalesces bursts via the single-flight guard.
    private schedule(): void {
        if (this.stopped || this.haltedBy !== undefined || this.timer !== undefined) return;
        const delay = this.options.debounceMs ?? 50;
        this.timer = setTimeout(() => { this.timer = undefined; void this.runSyncOnce(); }, delay);
        (this.timer as unknown as { unref?: () => void }).unref?.();
    }

    // Run one (or, if a trigger arrived mid-run, exactly one more) sync cycle.
    private async runSyncOnce(): Promise<void> {
        if (this.stopped || this.haltedBy !== undefined) return;
        if (this.running) { this.rerun = true; return; }
        this.running = true;
        this.beginWork();
        try {
            do {
                this.rerun = false;
                const outcome = await syncDatabase(this.members, this.target, this.options.createUuid);
                this.afterCycle(outcome);
                this.options.onResult?.(outcome.results);
                await this.attachPendingFiles();
            } while (this.rerun && !this.stopped);
        } catch (e) {
            if (this.halt(e)) return;
            this.lastErrorMessage = e instanceof Error ? e.message : String(e);
            this.options.onError?.(e);
            this.scheduleRetry();
        } finally {
            this.running = false;
            this.endWork();
        }
    }
}
