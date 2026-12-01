// Single-table monitors over a queryable, reactive target. Local commits
// re-run every monitor of the named tables. Remote apply commits use the
// predicate, the cached ids, and the keyset window. An op-event reaches a
// monitor when a row it names, by table and local id, is in the result just
// before its commit or just after.

import type { json } from "@hyper-hyper-space/hhs3_json";
import type { ColumnType } from "@hyper-hyper-space/hhs3_rdb";

import {
    ColumnSetRef, TableQuery, type QuerySnapshot, type QuerySource, type QuerySubscription, type WatchRowHashOptions,
    type WhenTableGroupReadyOptions,
} from "./query_builder.js";
import { canonicalText, compareSortTuples, evalWhere, normalizeOrder, tupleOf, type ColumnTypeOf } from "./query_eval.js";
import { queryColumnType, type QueryShape } from "./query_check.js";
import { publicKeyHash } from "./writer.js";
import {
    DEFAULT_KEY_DOMAIN, ID_COLUMN, isTableNameIndex, isWritableTarget, opEventRows, QueryRefusedError, targetCanWrite,
    type QueryShapeIndex, type KeyIndex, type WriterRecordStore,
    type BoundWhereExpr, type CursorBound, type OpEvent, type OpEventQuery, type OrderBySpec, type ProjectedRow,
    type QueryableTarget, type ReactiveChangeTarget, type RowIdentityIndex, type RowWriter, type SingleTableQueryPlan,
    type StoredOpEvent, type SyncStatus, type TableNameIndex, type TargetCommitEvent, type TargetRowChange, type WritableTarget,
} from "./types.js";

export type OpEventLog = {
    drainOpEvents(opts?: OpEventQuery | number): Promise<StoredOpEvent[]>;
};

type Store = QueryableTarget & ReactiveChangeTarget & Partial<OpEventLog> & Partial<RowIdentityIndex>
    & Partial<TableNameIndex> & Partial<WritableTarget> & Partial<QueryShapeIndex>
    & Partial<WriterRecordStore> & Partial<Pick<KeyIndex, 'idForKeyHash'>>;

type RowView = { [column: string]: json.Literal | null | undefined };

// What a query shows before its first result. One object, for a query with no
// monitor and for a monitor that has not run yet: a reader that compares
// snapshots by identity, as React does, sees no change when a monitor is made.
const LOADING: QuerySnapshot<ProjectedRow[]> = Object.freeze({
    data: Object.freeze([]) as unknown as ProjectedRow[],
    events: Object.freeze([]) as unknown as OpEvent[],
    loading: true,
});

type Listener = { listener: () => void };

// A wait for one row's row hash (watchRowHash). Its listeners are kept per
// watch call, as a monitor keeps its listeners. `looking` is set while a lookup
// runs, and `again` when a settle or a reconnect arrives meanwhile.
type RowHashWaiter = {
    table: string;
    id: number;
    listeners: Set<{ onHash: (rowHash: string) => void; onFailure: (() => void) | undefined }>;
    looking: boolean;
    again: boolean;
};

const waiterKey = (table: string, id: number): string => table + '\u0000' + id;

// A wait for a member group's tables (whenTableGroupReady). `looking` is set
// while a read of its names runs, and `again` when an apply that changes a
// schema, or a reconnect, arrives meanwhile.
type GroupWait = {
    member: string;
    looking: boolean;
    again: boolean;
    timer: ReturnType<typeof setTimeout> | undefined;
    resolve: (names: { [schemaName: string]: string }) => void;
    reject: (error: unknown) => void;
};

// How long whenTableGroupReady waits when the caller doesn't say.
const TABLE_GROUP_TIMEOUT_MS = 30_000;

// An exception from a lookup or from a listener is reported, not swallowed,
// and doesn't keep the other listeners from being called.
function report(error: unknown): void {
    const reportError = (globalThis as { reportError?: (e: unknown) => void }).reportError;
    if (reportError !== undefined) reportError(error);
    else console.error(error);
}

// The query source over a target. It has openWriter only when the target can
// write, so that isWritableTarget(engine) answers (HIP-20's Where apps get a
// writer).
export class QueryEngine implements QuerySource {
    readonly openWriter?: () => RowWriter;
    private readonly monitors = new Map<string, Monitor>();
    private readonly sets = new Set<QuerySet>();
    // The row hashes waited for, by table and local id (watchRowHash).
    private readonly waiters = new Map<string, RowHashWaiter>();
    // The member groups whose tables are waited for (whenTableGroupReady).
    private readonly groupWaits = new Set<GroupWait>();
    // The monitors whose count reached zero in the current synchronous code.
    private readonly idle = new Set<Monitor>();
    private sweepQueued = false;
    private flushQueued = false;
    private flushing = 0;
    private readonly onCommit = (commit: TargetCommitEvent): void => { this.receive(commit); };
    // The shapes of the tables monitors run on, read from the target
    // (QueryShapeIndex): the columns a query can name, with their types, for
    // the check of which commits concern a query and for the columns `.col()`
    // reads. A schema change that names a table drops its shape, and a
    // reconnect drops them all: the next run of a monitor of the table reads
    // it again. A read that such a drop overtakes is not kept: its stamp no
    // longer matches.
    private readonly shapes = new Map<string, QueryShape>();
    private readonly typeStamps = new Map<string, number>();
    private typeEpoch = 0;
    // The op-event listeners (onOpEvents), and the mark: the id of the last
    // event delivered, or the log's end when the first listener came. It is
    // undefined while nobody listens and while the end is read, and null when
    // that read failed: then the engine delivers what its commits carry.
    private readonly opListeners = new Set<{ listener: (events: OpEvent[]) => void }>();
    private opMark: number | null | undefined;
    // Bumped when listening starts, ends and the engine closes: a read of the
    // log made before that delivers nothing.
    private opGen = 0;
    // While the log is read, for the mark or after a reconnect, the events of
    // commits that arrive are held, and delivered after what the read gives.
    // A reconnect that arrives meanwhile reads again once it ends.
    private opReading = false;
    private opHeld: StoredOpEvent[] = [];
    private opCatchUp = false;
    // Resolved once the mark is read (whenOpEventsReady).
    private opArmed: { promise: Promise<void>; resolve: () => void } | undefined;
    private closed = false;
    // What a query no monitor runs shows once the engine is closed: one
    // object, as LOADING is.
    private closedSnapshot: QuerySnapshot<ProjectedRow[]> | undefined;

    constructor(private readonly target: Store) {
        if (isWritableTarget(target)) this.openWriter = () => (target as WritableTarget).openWriter();
        target.addCommitListener(this.onCommit);
    }

    // HIP-20's Row identity and Table names, answered by the target.
    rowHash(table: string, id: number): Promise<string | undefined> {
        return this.identities().rowHashForLocalId(table, id);
    }

    localId(table: string, rowHash: string): Promise<number | undefined> {
        return this.identities().localIdForRowHash(table, rowHash);
    }

    // A public key's id in the key table, hashed with the suite the writer
    // record names; undefined when the table doesn't have it. Stores nothing.
    async lookupKey(publicKey: string): Promise<number | undefined> {
        const t = this.target;
        if (typeof t.readWriterRecord !== 'function' || typeof t.idForKeyHash !== 'function') {
            throw new Error("this query engine's target keeps no keys");
        }
        const record = await t.readWriterRecord();
        return t.idForKeyHash(DEFAULT_KEY_DOMAIN, publicKeyHash(publicKey, record?.hashSuite));
    }

    // The writer key's id, from the writer record; undefined without one.
    async ownKeyId(): Promise<number | undefined> {
        if (typeof this.target.readWriterRecord !== 'function') return undefined;
        return (await this.target.readWriterRecord())?.writerKeyId;
    }

    canWrite(): boolean {
        return targetCanWrite(this.target);
    }

    // Calls onHash once with the row's row hash, as soon as the target maps the
    // row to one: at once for a row it maps already, and for a row written on
    // this device at the settle of its ingestion. Every settle and reconnect
    // makes a waiting row look again, whatever tables it names: the mapping
    // decides. A mapping marked `active` or `deleted` gives its hash (a flip
    // can bring a deleted row back, with the same hash). One marked
    // `ingestion_failure` ends the wait with no hash: each watch's onFailure,
    // when given, is called once. Returns a function that stops the wait. A
    // closed engine waits for nothing, as onOpEvents: it calls neither.
    watchRowHash(table: string, id: number, onHash: (rowHash: string) => void, options: WatchRowHashOptions = {}): () => void {
        if (typeof this.target.rowIdentityForLocalId !== 'function') {
            throw new Error("this query engine's target keeps no row identities");
        }
        if (this.closed) return () => {};
        const key = waiterKey(table, id);
        let waiter = this.waiters.get(key);
        const fresh = waiter === undefined;
        if (waiter === undefined) {
            waiter = { table, id, listeners: new Set(), looking: false, again: false };
            this.waiters.set(key, waiter);
        }
        // Waiting starts before the first lookup: a settle from now on makes
        // this waiter look again.
        const entry = { onHash, onFailure: options.onFailure };
        waiter.listeners.add(entry);
        if (fresh) void this.lookUp(waiter);
        const held = waiter;
        return () => {
            held.listeners.delete(entry);
            if (held.listeners.size === 0 && this.waiters.get(key) === held) this.waiters.delete(key);
        };
    }

    // Looks a waiter's row up, and again while settles arrive during the
    // lookup: a lookup that read before a settle committed can return after
    // the settle's event.
    private async lookUp(waiter: RowHashWaiter): Promise<void> {
        if (waiter.looking) {
            waiter.again = true;
            return;
        }
        waiter.looking = true;
        const key = waiterKey(waiter.table, waiter.id);
        try {
            do {
                waiter.again = false;
                let found: { rowHash: string; status: SyncStatus } | undefined;
                try {
                    found = await (this.target as RowIdentityIndex).rowIdentityForLocalId(waiter.table, waiter.id);
                } catch (error) {
                    report(error);
                    found = undefined;
                }
                // Stopped, or the engine closed, while it looked.
                if (this.waiters.get(key) !== waiter) return;
                if (found?.status === 'ingestion_failure') {
                    // As for a hash: the live set skips a watch stopped during
                    // this delivery, and a watch from now on makes a new waiter.
                    this.waiters.delete(key);
                    for (const listener of waiter.listeners) {
                        if (listener.onFailure === undefined) continue;
                        try {
                            listener.onFailure();
                        } catch (error) {
                            report(error);
                        }
                    }
                    return;
                }
                if (found !== undefined) {
                    // A watch from now on makes a new waiter. The live set
                    // skips a watch stopped during this delivery.
                    this.waiters.delete(key);
                    for (const listener of waiter.listeners) {
                        try {
                            listener.onHash(found.rowHash);
                        } catch (error) {
                            report(error);
                        }
                    }
                    return;
                }
            } while (waiter.again);
        } finally {
            waiter.looking = false;
        }
    }

    private wakeRowHashes(): void {
        for (const waiter of [...this.waiters.values()]) void this.lookUp(waiter);
    }

    async tableNames(member: string): Promise<{ [schemaName: string]: string }> {
        if (!isTableNameIndex(this.target)) throw new Error("this query engine's target keeps no table names");
        return this.target.tableNames(member);
    }

    // Resolves with tableNames(member) once the member group has tables: at
    // once when it has. Waiting starts before the first read, and each apply
    // that changes a schema, and each reconnect, makes the wait read again: a
    // group's first projection creates all of its tables in one apply.
    // Rejects after timeoutMs (30 s when left out), with the read's error
    // when a read fails, and with the closed error on a closed engine, also
    // when the engine closes while it waits.
    whenTableGroupReady(member: string, options: WhenTableGroupReadyOptions = {}): Promise<{ [schemaName: string]: string }> {
        if (!isTableNameIndex(this.target)) return Promise.reject(new Error("this query engine's target keeps no table names"));
        if (this.closed) return Promise.reject(this.unrunSnapshot().error);
        const timeoutMs = options.timeoutMs ?? TABLE_GROUP_TIMEOUT_MS;
        return new Promise((resolve, reject) => {
            const wait: GroupWait = { member, looking: false, again: false, timer: undefined, resolve, reject };
            wait.timer = setTimeout(() => {
                if (!this.endGroupWait(wait)) return;
                reject(new Error(`table group '${member}' has no tables after ${timeoutMs} ms: not projected yet, or no such member`));
            }, timeoutMs);
            this.groupWaits.add(wait);
            void this.readGroup(wait);
        });
    }

    // Reads a wait's names, and again while schema changes or reconnects
    // arrive during the read: a read that began before an apply committed
    // can return after the apply's commit.
    private async readGroup(wait: GroupWait): Promise<void> {
        if (wait.looking) {
            wait.again = true;
            return;
        }
        wait.looking = true;
        try {
            do {
                wait.again = false;
                let names: { [schemaName: string]: string };
                try {
                    names = await (this.target as TableNameIndex).tableNames(wait.member);
                } catch (error) {
                    if (this.endGroupWait(wait)) wait.reject(error);
                    return;
                }
                // Timed out, or the engine closed, while it read.
                if (!this.groupWaits.has(wait)) return;
                if (Object.keys(names).length > 0) {
                    this.endGroupWait(wait);
                    wait.resolve(names);
                    return;
                }
            } while (wait.again);
        } finally {
            wait.looking = false;
        }
    }

    // Stops a wait's timer and drops it; false when it had ended already.
    private endGroupWait(wait: GroupWait): boolean {
        clearTimeout(wait.timer);
        return this.groupWaits.delete(wait);
    }

    private wakeGroupWaits(): void {
        for (const wait of [...this.groupWaits]) void this.readGroup(wait);
    }

    private identities(): RowIdentityIndex {
        const t = this.target;
        if (typeof t.rowHashForLocalId !== 'function' || typeof t.localIdForRowHash !== 'function') {
            throw new Error("this query engine's target keeps no row identities");
        }
        return t as RowIdentityIndex;
    }

    selectFrom(table: string): TableQuery {
        return new TableQuery(this, table);
    }

    monitor(query: TableQuery): QuerySubscription<ProjectedRow[]>;
    monitor(query: { [name: string]: TableQuery }): QuerySubscription<{ [name: string]: ProjectedRow[] }>;
    monitor(query: TableQuery | { [name: string]: TableQuery }): QuerySubscription<ProjectedRow[] | { [name: string]: ProjectedRow[] }>;
    // Returns a handle and touches nothing. A monitor exists only while
    // something holds it: a subscribed listener, a monitor that reads it
    // through `.col()`, or a one-shot read while it waits.
    monitor(query: TableQuery | { [name: string]: TableQuery }): QuerySubscription<ProjectedRow[] | { [name: string]: ProjectedRow[] }> {
        if (!(query instanceof TableQuery)) return new QuerySet(this, query).subscription();
        const engine = this;
        const key = query.fingerprint();
        return {
            getSnapshot: () => engine.find(key)?.current() ?? engine.unrunSnapshot(),
            subscribe(listener: () => void) {
                // A closed engine makes no monitor, and calls no listener.
                if (engine.closed) return () => {};
                const monitor = engine.hold(query);
                const unlisten = monitor.listen(listener);
                let held = true;
                return () => {
                    if (!held) return;
                    held = false;
                    unlisten();
                    engine.release(monitor);
                };
            },
            whenReady: async () => {
                // Refused once closed, also for a query a monitor still runs:
                // the engine no longer hears what would change its result.
                if (engine.closed) return engine.unrunSnapshot();
                const monitor = engine.hold(query);
                try {
                    await monitor.firstResult();
                    return monitor.current();
                } finally {
                    engine.release(monitor);
                }
            },
        };
    }

    // Stops hearing the target. A closed engine starts nothing: a one-shot
    // read gives its closed error, a subscription made from then on is never
    // called, and a query no monitor runs shows that error. A monitor made
    // before keeps its last result. Closing again does nothing.
    close(): void {
        if (this.closed) return;
        this.closed = true;
        this.closedSnapshot = Object.freeze({
            data: LOADING.data, events: LOADING.events, loading: false, error: new Error('QueryEngine is closed'),
        });
        this.target.removeCommitListener(this.onCommit);
        this.waiters.clear();
        for (const wait of [...this.groupWaits]) {
            this.endGroupWait(wait);
            wait.reject(this.closedSnapshot.error);
        }
        this.opListeners.clear();
        this.dropOpEvents();
    }

    isClosed(): boolean {
        return this.closed;
    }

    // What a query no monitor runs shows: loading, or once the engine is
    // closed, its closed error.
    unrunSnapshot(): QuerySnapshot<ProjectedRow[]> {
        return this.closedSnapshot ?? LOADING;
    }

    // The op-event log, as RdbProjection.opEvents reads it: [] on a target
    // without one.
    async opEvents(opts?: OpEventQuery | number): Promise<StoredOpEvent[]> {
        if (typeof this.target.drainOpEvents !== 'function') return [];
        return this.target.drainOpEvents(opts);
    }

    // Calls the listener with the events logged from the mark on, each once,
    // in log order: one call per commit that logs any, and one per read of
    // the log. The first listener makes the engine read the mark, the log's
    // end; whenOpEventsReady() resolves once it has. A reconnect reads the log
    // after the mark, for the commits a process that doesn't run the
    // projection may have missed. Returns a function that stops the listener;
    // the last one to stop drops the mark, and events logged while nobody
    // listens are never delivered.
    onOpEvents(listener: (events: OpEvent[]) => void): () => void {
        if (this.closed) return () => {};
        const entry = { listener };
        this.opListeners.add(entry);
        if (this.opListeners.size === 1) this.armOpEvents();
        return () => {
            if (!this.opListeners.delete(entry)) return;
            if (this.opListeners.size === 0) this.dropOpEvents();
        };
    }

    // Resolves once the mark is read, at once when it is read already or no
    // listener is attached. It never rejects: a failed read is reported.
    whenOpEventsReady(): Promise<void> {
        return this.opArmed?.promise ?? Promise.resolve();
    }

    private armOpEvents(): void {
        const gen = ++this.opGen;
        this.opMark = undefined;
        this.opHeld = [];
        this.opCatchUp = false;
        let resolve!: () => void;
        const promise = new Promise<void>((done) => { resolve = done; });
        this.opArmed = { promise, resolve };
        if (typeof this.target.drainOpEvents !== 'function') {
            this.opMark = null;
            this.markRead();
            return;
        }
        this.opReading = true;
        void this.readMark(gen);
    }

    // Reads the mark, the log's end. A read that fails leaves it null.
    private async readMark(gen: number): Promise<void> {
        let mark: number | null;
        try {
            const [top] = await this.target.drainOpEvents!({ order: 'desc', limit: 1 });
            mark = top?.id ?? 0;
        } catch (error) {
            report(error);
            mark = null;
        }
        if (gen !== this.opGen) return;
        this.opReading = false;
        this.opMark = mark;
        this.markRead();
        this.releaseOpEvents(gen);
    }

    private markRead(): void {
        this.opArmed?.resolve();
        this.opArmed = undefined;
    }

    // After a reconnect: the events logged after the mark, which this process
    // may not have heard. Without a mark it reads the mark again, and what it
    // missed is lost.
    private catchUpOpEvents(): void {
        if (typeof this.target.drainOpEvents !== 'function') return;
        const gen = this.opGen;
        this.opReading = true;
        if (this.opMark === null || this.opMark === undefined) {
            void this.readMark(gen);
            return;
        }
        const after = this.opMark;
        void (async () => {
            let missed: StoredOpEvent[];
            try {
                missed = await this.target.drainOpEvents!({ afterId: after, order: 'asc' });
            } catch (error) {
                report(error);
                missed = [];
            }
            if (gen !== this.opGen) return;
            this.opReading = false;
            this.opHeld = [...missed, ...this.opHeld];
            this.releaseOpEvents(gen);
        })();
    }

    // Delivers what was held during a read, then reads again for a reconnect
    // that arrived meanwhile.
    private releaseOpEvents(gen: number): void {
        const held = this.opHeld;
        this.opHeld = [];
        this.deliverOpEvents(held);
        if (this.opCatchUp && gen === this.opGen) {
            this.opCatchUp = false;
            this.catchUpOpEvents();
        }
    }

    private hearOpEvents(commit: TargetCommitEvent): void {
        if (commit.source === 'reconnect') {
            if (this.opReading) this.opCatchUp = true;
            else this.catchUpOpEvents();
            return;
        }
        if ((commit.source !== 'apply' && commit.source !== 'settle') || commit.events.length === 0) return;
        if (this.opReading) this.opHeld.push(...commit.events);
        else this.deliverOpEvents(commit.events);
    }

    // Each event past the mark, once, in log order. The mark moves past each:
    // an event both read and held, or heard again late, is delivered once.
    private deliverOpEvents(stored: StoredOpEvent[]): void {
        const fresh: OpEvent[] = [];
        for (const each of [...stored].sort((a, b) => a.id - b.id)) {
            if (typeof this.opMark === 'number' && each.id <= this.opMark) continue;
            this.opMark = each.id;
            fresh.push(each.event);
        }
        if (fresh.length === 0) return;
        for (const entry of [...this.opListeners]) {
            if (!this.opListeners.has(entry)) continue;
            try {
                entry.listener([...fresh]);
            } catch (error) {
                report(error);
            }
        }
    }

    private dropOpEvents(): void {
        this.opGen++;
        this.opMark = undefined;
        this.opHeld = [];
        this.opReading = false;
        this.opCatchUp = false;
        this.markRead();
    }

    // The monitor running for a query, by fingerprint. It never makes one.
    find(key: string): Monitor | undefined {
        return this.monitors.get(key);
    }

    // Counts one more user of the query's monitor. The first one makes it: a
    // new monitor holds the monitors of the queries its `.col()` parameters
    // read, for as long as it exists, and starts its first run.
    hold(query: TableQuery): Monitor {
        const key = query.fingerprint();
        let monitor = this.monitors.get(key);
        if (monitor === undefined) {
            const upstreams = query.dependencies().map((ref) => this.hold(ref.query));
            monitor = new Monitor(this, query, this.target, upstreams);
            this.monitors.set(key, monitor);
            void monitor.start();
        }
        monitor.refs++;
        return monitor;
    }

    // Counts one user less. A monitor nobody holds leaves the engine when the
    // current synchronous code ends, not at once: a subscription dropped and
    // taken again in one go, as React does within a screen update, keeps it.
    release(monitor: Monitor): void {
        monitor.refs--;
        if (monitor.refs > 0) return;
        this.idle.add(monitor);
        if (this.sweepQueued) return;
        this.sweepQueued = true;
        queueMicrotask(() => { this.sweep(); });
    }

    // Removes the idle monitors nobody took again. Removing one releases its
    // upstreams, and those left with no holder join the same pass.
    private sweep(): void {
        for (const monitor of this.idle) {
            this.idle.delete(monitor);
            if (monitor.refs > 0) continue;
            this.monitors.delete(monitor.key);
            for (const upstream of monitor.remove()) this.release(upstream);
        }
        this.sweepQueued = false;
    }

    keepSet(set: QuerySet): void {
        this.sets.add(set);
    }

    dropSet(set: QuerySet): void {
        this.sets.delete(set);
    }

    schedule(monitor: Monitor): void {
        monitor.dirty = true;
        if (this.flushQueued) return;
        this.flushQueued = true;
        queueMicrotask(() => { void this.flush(); });
    }

    private async flush(): Promise<void> {
        this.flushQueued = false;
        this.flushing++;
        try {
            const order = topo([...this.monitors.values()]);
            for (const monitor of order) {
                // One removed during the pass has stopped running.
                if (!monitor.dirty || monitor.removed) continue;
                await this.settle(monitor);
            }
        } finally {
            this.flushing--;
        }
        for (const set of this.sets) set.publish();
    }

    async settle(monitor: Monitor): Promise<void> {
        const before = this.exportedKeySnapshot(monitor);
        await monitor.run();
        if (monitor.removed || this.exportedKeySnapshot(monitor) === before) return;
        for (const other of this.monitors.values()) {
            if (other.query.dependencies().some((ref) => ref.query.fingerprint() === monitor.key)) this.schedule(other);
        }
    }

    // A monitor that delivers outside a flush, as on its first run, tells the
    // sets at once. In a flush, each set delivers once, at the end, with its
    // members' deliveries of the whole pass: a dependent member has re-run by
    // then, and an event two members carry is delivered once.
    notifySets(): void {
        if (this.flushing > 0) return;
        for (const set of this.sets) set.publish();
    }

    private receive(commit: TargetCommitEvent): void {
        if (commit.source === 'apply') for (const table of commit.schemaTables) this.dropShape(table);
        if (commit.source === 'reconnect') {
            this.shapes.clear();
            this.typeEpoch++;
        }
        for (const monitor of this.monitors.values()) {
            let dirty: boolean;
            try {
                dirty = monitor.consider(commit);
            } catch (error) {
                // A query that can't be bound shows the refusal from its run,
                // and no commit binds it. Anything else re-runs the monitor,
                // which shows what went wrong. Either way the commit reaches
                // every other monitor.
                dirty = !(error instanceof QueryRefusedError);
            }
            if (dirty) this.schedule(monitor);
        }
        // Any settle may have given a waiting row its hash, and a reconnect
        // follows settles this process may have missed.
        if (commit.source === 'settle' || commit.source === 'reconnect') this.wakeRowHashes();
        // An apply that changes a schema may have made a waited group's
        // tables, and a reconnect follows applies this process may have missed.
        if ((commit.source === 'apply' && commit.schemaTables.length > 0) || commit.source === 'reconnect') this.wakeGroupWaits();
        if (this.opListeners.size > 0) this.hearOpEvents(commit);
    }

    private exportedKeySnapshot(monitor: Monitor): string {
        return JSON.stringify(this.exportedColumns(monitor.query).map((column) => monitor.keys(column).map(keyText)));
    }

    // Reads a table's shape, unless the engine has it or its target can't
    // give it. A failed read leaves the table without one: the run then reads
    // the table itself, and shows any error.
    async loadShape(table: string): Promise<void> {
        if (this.shapes.has(table) || typeof this.target.queryShape !== 'function') return;
        const stamp = this.typeStamp(table);
        let shape: QueryShape | undefined;
        try {
            shape = await this.target.queryShape(table);
        } catch {
            return;
        }
        if (shape !== undefined && this.typeStamp(table) === stamp) this.shapes.set(table, shape);
    }

    hasShape(table: string): boolean {
        return this.shapes.has(table) || typeof this.target.queryShape !== 'function';
    }

    // The types of a table's columns, the id and author columns' included, as
    // the target types them, or undefined while the engine has no shape.
    typeOf(table: string): ColumnTypeOf | undefined {
        const shape = this.shapes.get(table);
        if (shape === undefined) return undefined;
        return (column) => queryColumnType(shape, column);
    }

    // Whether a query can name the column in the table, or undefined while the
    // engine has no shape for it.
    hasColumn(table: string, column: string): boolean | undefined {
        const shape = this.shapes.get(table);
        return shape === undefined ? undefined : queryColumnType(shape, column) !== undefined;
    }

    private dropShape(table: string): void {
        this.shapes.delete(table);
        this.typeStamps.set(table, (this.typeStamps.get(table) ?? 0) + 1);
    }

    private typeStamp(table: string): string {
        return `${this.typeEpoch}:${this.typeStamps.get(table) ?? 0}`;
    }

    exportedColumns(query: TableQuery): string[] {
        const columns = new Set<string>();
        for (const monitor of this.monitors.values()) {
            for (const ref of monitor.query.dependencies()) {
                if (ref.query.fingerprint() === query.fingerprint()) columns.add(ref.column);
            }
        }
        return [...columns];
    }
}

class Monitor {
    readonly key: string;
    // How many use it: subscribed listeners, monitors that read it through
    // `.col()`, and one-shot reads in progress (QueryEngine.hold).
    refs = 0;
    // start() runs the first query; a pass runs a monitor only once a commit
    // or an upstream marks it.
    dirty = false;
    // Set when it leaves the engine. It never comes back: a later hold of the
    // same query makes a new monitor.
    removed = false;
    private highWater = 0;
    private armed = false;
    private rows: ProjectedRow[] = [];
    private fullRows: ProjectedRow[] = [];
    // The columns `fullRows` holds: the last run's select, or all of them.
    // A `.col()` reader binds keys only from a result that fetched its
    // column, and waits in `coverWaiters` for the next run when it didn't.
    private fetchedColumns: Set<string> | 'all' = new Set();
    private coverWaiters: Array<() => void> = [];
    // The columns the run under way asks for, once it has planned: until
    // then undefined, and it will ask for every column readers want by then.
    private plannedColumns: Set<string> | 'all' | undefined;
    // The loop of runs under way, and whether one more run is due when the
    // current one ends (run).
    private running: Promise<void> | undefined;
    private runAgain = false;
    private rowById = new Map<number, ProjectedRow>();
    // The events for the next delivery, and those of the last one.
    private events: StoredOpEvent[] = [];
    private delivered: StoredOpEvent[] = [];
    // Events naming a row of this table that was not in the result before
    // their commit: the next run attaches each one whose row it reads.
    private pending: StoredOpEvent[] = [];
    private loading = true;
    private error: unknown;
    private snapshot: QuerySnapshot<ProjectedRow[]>;
    private readonly listeners = new Set<Listener>();
    private ready: (() => void) | undefined;
    private readonly readyPromise: Promise<void>;
    cachedRowIds = new Set<number>();
    private cursorTuple: { [column: string]: json.Literal | null } | undefined;
    private lastRowTuple: { [column: string]: json.Literal | null } | undefined;
    private keySets = new Map<ColumnSetRef, Array<json.Literal | null>>();
    // The run's predicate, order and limit, bound with the key sets it read.
    // The check of which commits concern the query reads them, and binds
    // nothing itself.
    private bound: Bound | undefined;

    constructor(
        private readonly engine: QueryEngine,
        readonly query: TableQuery,
        private readonly target: Store,
        // The monitors of the queries its `.col()` parameters read, in the
        // order of `query.dependencies()`. It holds them while it exists.
        readonly upstreams: Monitor[],
    ) {
        this.key = query.fingerprint();
        this.snapshot = LOADING;
        this.readyPromise = new Promise<void>((resolve) => { this.ready = resolve; });
    }

    current(): QuerySnapshot<ProjectedRow[]> { return this.snapshot; }

    // The events of the current snapshot, with their log ids.
    deliveredEvents(): StoredOpEvent[] { return this.delivered; }

    // Calls the listener on each delivery, until the returned function is called.
    listen(listener: () => void): () => void {
        const entry = { listener };
        this.listeners.add(entry);
        return () => { this.listeners.delete(entry); };
    }

    // Leaves the engine for good: its runs stop, and a run waiting for its
    // first result is let go. Returns the upstream monitors it held.
    remove(): Monitor[] {
        this.removed = true;
        this.ready?.();
        this.ready = undefined;
        this.wakeCoverWaiters();
        return this.upstreams;
    }

    async start(): Promise<void> {
        if (this.target.drainOpEvents !== undefined) {
            // The mark: an event at or below it is older than the first
            // result. A read that fails leaves it at 0, as a failed loadTypes
            // leaves a table untyped: the run reads the table itself, and
            // shows any error.
            try {
                const [top] = await this.target.drainOpEvents({ order: 'desc', limit: 1 });
                this.highWater = top?.id ?? 0;
            } catch {
                // The run shows what is wrong.
            }
            if (this.removed) return;
        }
        this.armed = true;
        await this.engine.settle(this);
    }

    firstResult(): Promise<void> { return this.readyPromise; }

    // Whether the current result fetched the column.
    covers(column: string): boolean {
        return this.fetchedColumns === 'all' || this.fetchedColumns.has(column);
    }

    // Resolves at once when the current result fetched the column. Otherwise
    // it resolves when the next run ends, however it ends: the caller checks
    // again. A run under way that will fetch the column is enough: one that
    // hasn't planned yet asks for it, since the reader exists. Otherwise the
    // query runs again.
    whenCovers(column: string): Promise<void> {
        if (this.covers(column) || this.removed) return Promise.resolve();
        const covered = new Promise<void>((resolve) => { this.coverWaiters.push(resolve); });
        const planned = this.plannedColumns;
        const underWay = this.running !== undefined && (planned === undefined || planned === 'all' || planned.has(column));
        if (!underWay) this.engine.schedule(this);
        return covered;
    }

    private wakeCoverWaiters(): void {
        const waiters = this.coverWaiters;
        this.coverWaiters = [];
        for (const resolve of waiters) resolve();
    }

    consider(commit: TargetCommitEvent): boolean {
        if (!this.armed) return false;
        if (commit.source === 'reconnect') return true;
        if (commit.source === 'local') return commit.tables.includes(this.query.table);
        if (commit.source !== 'settle' && commit.source !== 'apply') return false;
        const attached = this.takeEvents(commit.events);
        if (this.commitDirties(commit)) return true;
        // A pending event needs its row to enter the result, and this commit
        // changes nothing the query reads; a run already due checks them all.
        if (!this.dirty) this.pending = [];
        // An attached event is delivered now, even with the rows unchanged.
        return attached;
    }

    private commitDirties(commit: Extract<TargetCommitEvent, { source: 'settle' | 'apply' }>): boolean {
        if (commit.source === 'settle') return commit.revertedTables.includes(this.query.table);
        if (commit.schemaTables.includes(this.query.table)) return true;
        const where = this.boundWhere();
        const orderBy = this.order();
        return commit.changes.some((change) => change.table === this.query.table && this.changeDirties(change, where, orderBy));
    }

    // Runs the query, one run at a time. Asked while a run is under way, it
    // runs once more when that run ends, and resolves when no run is under
    // way or due. So a run that started first never ends last, putting back
    // rows older than the ones a newer run delivered.
    run(): Promise<void> {
        if (this.running !== undefined) {
            this.runAgain = true;
            return this.running;
        }
        this.running = this.runInTurn();
        return this.running;
    }

    // The loop under run(). Its first await comes before its finally, so
    // run() has set `running` before the loop clears it.
    private async runInTurn(): Promise<void> {
        try {
            do {
                this.runAgain = false;
                await this.runOnce();
            } while (this.runAgain && !this.removed);
        } finally {
            this.running = undefined;
        }
    }

    private async runOnce(): Promise<void> {
        this.dirty = false;
        this.plannedColumns = undefined;
        const pending = this.pending;
        this.pending = [];
        try {
            // A run binds the keys of the queries its `.col()` parameters
            // name, so it waits for the first result of each. It holds their
            // monitors, so it looks nothing up. A monitor removed while one
            // of its runs waits stops there, and delivers nothing.
            if (this.upstreams.length > 0) {
                await Promise.all(this.upstreams.map((upstream) => upstream.firstResult()));
                if (this.removed) return;
                await this.awaitColumns();
            }
            if (this.removed) return;
            // The table's shape comes before the query. A commit the engine
            // checks while it is read is checked without its types, and it
            // committed before the query reads the table, so its rows are in
            // the result anyway.
            if (!this.engine.hasShape(this.query.table)) {
                await this.engine.loadShape(this.query.table);
                if (this.removed) return;
            }
            const plan = this.plan();
            const fetched = await this.target.executeQuery(plan);
            if (this.removed) return;
            const cursor = this.query.cursorBound(this.cursorTuple);
            if (cursor !== undefined) {
                await this.refreshCursor(cursor, this.order());
                if (this.removed) return;
            }
            const delivered = strip(fetched, this.query).map((row) => {
                const prev = this.rowById.get(row.id);
                return prev !== undefined && sameRow(prev, row) ? prev : row;
            });
            // Rows equal to the delivered ones keep their array, also in a
            // delivery made for an event alone.
            const unchanged = !this.loading && this.error === undefined && sameRows(this.snapshot.data, delivered);
            this.fullRows = fetched;
            this.fetchedColumns = plan.select === undefined ? 'all' : new Set(plan.select);
            this.wakeCoverWaiters();
            this.rows = unchanged ? this.snapshot.data : delivered;
            this.rowById = new Map(this.rows.map((row) => [row.id, row]));
            this.cachedRowIds = new Set(this.rows.map((row) => row.id));
            for (const stored of pending) {
                if (this.namesShownRow(stored.event)) this.events.push(stored);
            }
            this.lastRowTuple = delivered.length > 0 && this.queryLimit() !== undefined && delivered.length === this.queryLimit()
                ? tupleOf(fetched[fetched.length - 1]!, this.order())
                : undefined;
            if (unchanged && this.events.length === 0) return;
            this.loading = false;
            this.error = undefined;
            this.publish();
        } catch (error) {
            this.wakeCoverWaiters();
            if (this.removed) return;
            // Refused again, for the same reason: nothing it shows changes.
            if (!this.loading && sameRefusal(this.error, error) && this.events.length === 0) return;
            this.loading = false;
            this.error = error;
            this.rows = [];
            this.publish();
        }
    }

    // Waits until each upstream result fetched the column this monitor reads
    // from it. An upstream query that another subscription already runs may
    // have run without it, and a run under way when this monitor came was
    // planned without it: such an upstream runs again, and every run that
    // starts from now on fetches the column. It doesn't wait for a column
    // the upstream table doesn't have (incomingKeys refuses it), nor on an
    // upstream whose last run failed: the run then binds what that one has.
    private async awaitColumns(): Promise<void> {
        for (;;) {
            const waits: Promise<void>[] = [];
            this.query.dependencies().forEach((ref, index) => {
                const upstream = this.upstreams[index]!;
                if (this.engine.hasColumn(ref.query.table, ref.column) === false) return;
                if (upstream.covers(ref.column) || upstream.current().error !== undefined) return;
                waits.push(upstream.whenCovers(ref.column));
            });
            if (waits.length === 0) return;
            await Promise.all(waits);
            if (this.removed) return;
        }
    }

    // The distinct values of a column, as `.col()` exports them: two equal
    // json values are one key, in any key order, sorted by their text.
    keys(column: string): Array<json.Literal | null> {
        const byText = new Map<string, json.Literal | null>();
        for (const row of this.fullRows) {
            const value = row[column] ?? null;
            const text = keyText(value);
            if (!byText.has(text)) byText.set(text, value);
        }
        return [...byText.entries()].sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0)).map(([, value]) => value);
    }

    private plan(): SingleTableQueryPlan {
        // A column `.col()` reads that the table doesn't have is refused on
        // the query that reads it, not added here: this query, which other
        // subscriptions may run, stays as it is.
        const extra = this.engine.exportedColumns(this.query)
            .filter((column) => this.engine.hasColumn(this.query.table, column) !== false);
        const keySets = this.incomingKeys();
        this.bound = undefined;
        const base = this.query.plan(keySets);
        this.bound = frameOf(base);
        if (base.select !== undefined) base.select = [...new Set([...base.select, ...extra, ...this.bound.orderBy.map((item) => item.column)])];
        this.plannedColumns = base.select === undefined ? 'all' : new Set(base.select);
        const cursor = this.query.cursorBound(this.cursorTuple);
        if (cursor !== undefined) base.cursor = cursor;
        return base;
    }

    private incomingKeys(): Map<ColumnSetRef, Array<json.Literal | null>> {
        const sets = new Map<ColumnSetRef, Array<json.Literal | null>>();
        // The upstream monitors are the ones it holds, in the same order. Each
        // has run, so the engine has its table's shape, unless the target
        // gives none: then a column the table doesn't have reads as NULL.
        this.query.dependencies().forEach((ref, index) => {
            if (this.engine.hasColumn(ref.query.table, ref.column) === false) {
                throw new QueryRefusedError('unknown-column', `'${ref.query.table}' has no column '${ref.column}', which .col() reads`);
            }
            sets.set(ref, this.upstreams[index]!.keys(ref.column));
        });
        this.keySets = sets;
        return sets;
    }

    // The run's bound plan, or the query bound with the last key sets when no
    // run has bound it: that throws for a query that can't be bound.
    private frame(): Bound {
        return this.bound ??= frameOf(this.query.plan(this.keySets));
    }

    private boundWhere(): BoundWhereExpr | undefined {
        return this.frame().where;
    }

    private order(): OrderBySpec[] {
        return this.frame().orderBy;
    }

    private queryLimit(): number | undefined {
        return this.frame().limit;
    }

    private changeDirties(change: TargetRowChange, where: BoundWhereExpr | undefined, orderBy: OrderBySpec[]): boolean {
        if (change.kind !== 'delete' && change.localId === this.query.cursorBound()?.id) return true;
        if (change.kind === 'delete' && change.localId === this.query.cursorBound()?.id) return this.cursorTuple === undefined;
        if (change.kind === 'delete') return this.cachedRowIds.has(change.localId);
        const row: RowView = { ...change.values, id: change.localId };
        if (this.cachedRowIds.has(change.localId)) return true;
        const typeOf = this.engine.typeOf(this.query.table);
        if (!evalWhere(where, row, change.localId, typeOf)) return false;
        const cursor = this.query.cursorBound(this.cursorTuple);
        if (cursor !== undefined && this.cursorTuple !== undefined && !rowOnCursor(row, this.cursorTuple, orderBy, cursor.side, typeOf)) {
            return false;
        }
        if (this.lastRowTuple !== undefined && this.queryLimit() !== undefined && this.rows.length === this.queryLimit()
            && pastEnd(row, this.lastRowTuple, orderBy, typeOf)) {
            return false;
        }
        return true;
    }

    // Takes a commit's events past the high-water mark, the same way for a
    // refusal and a flip. One that names a row of the result is attached to
    // the next delivery, and one that names another row of this table waits
    // for the run (a reinstated row, or a refused delete, enters the result).
    // An event that names no row of this table is dropped, and the mark moves
    // past it either way, so an event never attaches later. Returns whether
    // one was attached.
    private takeEvents(events: StoredOpEvent[]): boolean {
        let attached = false;
        for (const stored of events) {
            if (stored.id <= this.highWater) continue;
            this.highWater = stored.id;
            if (this.namesShownRow(stored.event)) {
                this.events.push(stored);
                attached = true;
            } else if (opEventRows(stored.event).some((row) => row.table === this.query.table && row.localId !== undefined)) {
                this.pending.push(stored);
            }
        }
        return attached;
    }

    // Whether the event names a row of the result: its table is this query's
    // and its local id is among the result's ids. Local ids are per table.
    private namesShownRow(event: OpEvent): boolean {
        return opEventRows(event).some((row) =>
            row.table === this.query.table && row.localId !== undefined && this.cachedRowIds.has(row.localId));
    }

    private async refreshCursor(cursor: CursorBound, orderBy: OrderBySpec[]): Promise<void> {
        const found = await this.target.executeQuery({
            table: this.query.table,
            where: { kind: 'cmp', op: '=', left: { kind: 'col', name: ID_COLUMN }, right: { kind: 'lit', value: cursor.id } },
            select: orderBy.map((item) => item.column),
        });
        const row = found[0];
        if (row !== undefined) this.cursorTuple = tupleOf(row, orderBy);
    }

    private publish(): void {
        this.delivered = this.events.sort((a, b) => a.id - b.id);
        this.events = [];
        this.snapshot = {
            data: this.rows, events: this.delivered.map((stored) => stored.event), loading: false,
            ...(this.error !== undefined ? { error: this.error } : {}),
        };
        this.ready?.();
        this.ready = undefined;
        // A listener that throws is reported, and the others are still
        // called: it changes nothing the query shows.
        for (const { listener } of this.listeners) {
            try {
                listener();
            } catch (error) {
                report(error);
            }
        }
        this.engine.notifySets();
    }
}

// Several queries delivered as one snapshot. While it has a listener it holds
// its members' monitors, and the engine publishes it as they deliver. With no
// listener it holds nothing: it shows what its members' monitors show when
// others keep them running, and loading for a member nobody runs.
class QuerySet {
    // Each member's fingerprint, by name.
    private readonly keys: { [name: string]: string } = {};
    // The members' monitors, while the set has a listener.
    private held: { [name: string]: Monitor } | undefined;
    private snapshot: QuerySnapshot<{ [name: string]: ProjectedRow[] }> | undefined;
    private readonly listeners = new Set<Listener>();
    // Each member's snapshot as this set last read it. With a listener, a
    // member whose snapshot has changed since has events the set has not
    // delivered. Deliveries a member made before the set had a listener stay
    // with that member.
    private readonly seen = new Map<string, QuerySnapshot<ProjectedRow[]>>();

    constructor(private readonly engine: QueryEngine, private readonly queries: { [name: string]: TableQuery }) {
        for (const [name, query] of Object.entries(queries)) this.keys[name] = query.fingerprint();
    }

    subscription(): QuerySubscription<{ [name: string]: ProjectedRow[] }> {
        const set = this;
        return {
            getSnapshot: () => set.read(),
            subscribe(listener: () => void) {
                // As for a single query: a closed engine holds nothing for it.
                if (set.engine.isClosed()) return () => {};
                const entry = { listener };
                if (set.listeners.size === 0) set.attach();
                set.listeners.add(entry);
                let held = true;
                return () => {
                    if (!held) return;
                    held = false;
                    set.listeners.delete(entry);
                    if (set.listeners.size === 0) set.detach();
                };
            },
            whenReady: async () => {
                // Refused once the engine is closed, as a single query's is.
                if (set.engine.isClosed()) {
                    const closed = set.engine.unrunSnapshot();
                    const data: { [name: string]: ProjectedRow[] } = {};
                    for (const name of Object.keys(set.queries)) data[name] = closed.data;
                    return { data, events: closed.events, loading: false, error: closed.error };
                }
                const members = Object.values(set.queries).map((query) => set.engine.hold(query));
                try {
                    await Promise.all(members.map((monitor) => monitor.firstResult()));
                    set.publish();
                    return set.read();
                } finally {
                    for (const monitor of members) set.engine.release(monitor);
                }
            },
        };
    }

    publish(): void {
        if (!this.refresh()) return;
        for (const { listener } of this.listeners) {
            try {
                listener();
            } catch (error) {
                report(error);
            }
        }
    }

    // The first listener: hold the members, and join the engine's sets.
    private attach(): void {
        const held: { [name: string]: Monitor } = {};
        for (const [name, query] of Object.entries(this.queries)) held[name] = this.engine.hold(query);
        // Read the members as they are now, before it counts as listening:
        // what they delivered so far is not this set's, and carries no event.
        this.refresh();
        this.held = held;
        this.engine.keepSet(this);
    }

    // The last listener left: leave the engine's sets, and let the members go.
    private detach(): void {
        const held = this.held!;
        this.held = undefined;
        this.engine.dropSet(this);
        for (const monitor of Object.values(held)) this.engine.release(monitor);
    }

    private read(): QuerySnapshot<{ [name: string]: ProjectedRow[] }> {
        // With a listener, the snapshot changes only when the engine
        // publishes the set. Without one, nothing publishes it.
        if (this.held === undefined) this.refresh();
        return this.snapshot!;
    }

    // Rebuilds the snapshot from the members' snapshots and says whether it
    // changed. The object is kept while no member's rows, loading or error
    // changed and there is no new event. With a listener, the events are those
    // of the member deliveries the set has not read, in log order, each once:
    // two members can show the same row.
    private refresh(): boolean {
        const data: { [name: string]: ProjectedRow[] } = {};
        let loading = false;
        let error: unknown;
        const fresh = new Map<number, StoredOpEvent>();
        for (const [name, key] of Object.entries(this.keys)) {
            const monitor = this.held?.[name] ?? this.engine.find(key);
            const snap = monitor?.current() ?? this.engine.unrunSnapshot();
            data[name] = snap.data;
            loading = loading || snap.loading;
            if (snap.error !== undefined) error = snap.error;
            if (this.seen.get(name) === snap) continue;
            this.seen.set(name, snap);
            if (this.held === undefined || monitor === undefined) continue;
            for (const stored of monitor.deliveredEvents()) fresh.set(stored.id, stored);
        }
        const events = [...fresh.values()].sort((a, b) => a.id - b.id).map((stored) => stored.event);
        const prev = this.snapshot;
        if (prev !== undefined && events.length === 0 && prev.loading === loading && prev.error === error
            && Object.keys(data).every((name) => data[name] === prev.data[name])) return false;
        this.snapshot = { data, events, loading, ...(error !== undefined ? { error } : {}) };
        return true;
    }
}

function strip(rows: ProjectedRow[], query: TableQuery): ProjectedRow[] {
    const plan = query.plan(new Map());
    if (plan.select === undefined) return rows;
    const requested = new Set(queryFingerprintSelect(query));
    requested.add(ID_COLUMN);
    return rows.map((row) => {
        const out: ProjectedRow = { id: row.id };
        for (const column of requested) if (column in row) out[column] = row[column] ?? null;
        return out;
    });
}

function queryFingerprintSelect(query: TableQuery): string[] {
    const parsed = JSON.parse(query.fingerprint()) as { select: string[] | null };
    return parsed.select ?? [];
}

function sameRows(prev: ProjectedRow[], next: ProjectedRow[]): boolean {
    if (prev.length !== next.length) return false;
    for (let i = 0; i < prev.length; i++) {
        if (prev[i]!.id !== next[i]!.id) return false;
        if (!sameRow(prev[i]!, next[i]!)) return false;
    }
    return true;
}

// Two rows are the same when they have the same columns, each with the same
// value. Json values compare by their canonical text, so a settle that
// rewrites json text in canonical form (SQLite) changes no row.
function sameRow(a: ProjectedRow, b: ProjectedRow): boolean {
    const columns = Object.keys(a);
    if (columns.length !== Object.keys(b).length) return false;
    return columns.every((column) => Object.prototype.hasOwnProperty.call(b, column) && sameValue(a[column], b[column]));
}

function sameValue(a: json.Literal | null | undefined, b: json.Literal | null | undefined): boolean {
    if (a === b) return true;
    if (a === null || a === undefined || b === null || b === undefined || typeof a !== 'object' || typeof b !== 'object') return false;
    return canonicalText(a) === canonicalText(b);
}

// A value as one `.col()` key: equal json values have one text.
function keyText(value: json.Literal | null): string {
    return value === null ? 'null' : canonicalText(value);
}

// A refusal that repeats the one a monitor shows: the same reason and text.
function sameRefusal(shown: unknown, error: unknown): boolean {
    return shown instanceof QueryRefusedError && error instanceof QueryRefusedError
        && shown.reason === error.reason && shown.message === error.message;
}

type Bound = { where: BoundWhereExpr | undefined; orderBy: OrderBySpec[]; limit: number | undefined };

function frameOf(plan: SingleTableQueryPlan): Bound {
    return {
        where: plan.where,
        orderBy: normalizeOrder(plan.orderBy, ID_COLUMN, plan.limit !== undefined || plan.cursor !== undefined),
        limit: plan.limit,
    };
}

function rowOnCursor(row: RowView, tuple: RowView, orderBy: OrderBySpec[], side: 'before' | 'after', typeOf: ColumnTypeOf | undefined): boolean {
    for (const { column } of orderBy) {
        const order = compareSortTuples({ [column]: row[column] }, { [column]: tuple[column] }, [{ column, direction: 'asc' }], typeOf);
        if (order === 0) continue;
        return side === 'before' ? order < 0 : order > 0;
    }
    return false;
}

function pastEnd(row: RowView, last: RowView, orderBy: OrderBySpec[], typeOf: ColumnTypeOf | undefined): boolean {
    return compareSortTuples(row, last, orderBy, typeOf) > 0;
}

function topo(monitors: Monitor[]): Monitor[] {
    const byKey = new Map(monitors.map((monitor) => [monitor.key, monitor]));
    const seen = new Set<string>();
    const out: Monitor[] = [];
    const visit = (monitor: Monitor): void => {
        if (seen.has(monitor.key)) return;
        seen.add(monitor.key);
        for (const ref of monitor.query.dependencies()) {
            const upstream = byKey.get(ref.query.fingerprint());
            if (upstream !== undefined) visit(upstream);
        }
        out.push(monitor);
    };
    for (const monitor of monitors) visit(monitor);
    return out;
}

export function __rowTypes(type: ColumnType | undefined): ColumnType | undefined {
    return type;
}
