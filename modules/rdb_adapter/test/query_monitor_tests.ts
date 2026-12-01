import { assertEquals, assertTrue } from "@hyper-hyper-space/hhs3_util/dist/test.js";
import type { json } from "@hyper-hyper-space/hhs3_json";

import { QueryEngine } from "../src/query_monitor.js";
import { MemoryTarget } from "../src/memory_target.js";
import type { QuerySnapshot, QuerySubscription } from "../src/query_builder.js";
import type { OpEvent, RowAction, SingleTableQueryPlan, SyncStatus, TargetCommitListener } from "../src/types.js";

async function table(target: MemoryTarget): Promise<void> {
    await target.apply('g', [{
        kind: 'create-table', table: 'notes', schemaName: 'notes', anonymous: false, syncTable: 'notes_sync', primaryKey: 'id',
        columns: [
            { name: 'title', def: { type: 'string', nullable: true, pub: true, readonly: false } },
            { name: 'folder_id', def: { type: 'integer', nullable: true, pub: true, readonly: false } },
        ],
    }, {
        kind: 'create-table', table: 'folders', schemaName: 'folders', anonymous: false, syncTable: 'folders_sync', primaryKey: 'id',
        columns: [{ name: 'name', def: { type: 'string', nullable: false, pub: true, readonly: false } }],
    }], [], new Set(['c']));
}

// Rows as a projection writes them, by row hash, so a flip finds their local
// ids through the sync map. Each call is a new checkpoint.
let checkpoint = 0;
async function project(target: MemoryTarget, rows: RowAction[], events?: OpEvent[]): Promise<void> {
    await target.apply('g', [], rows, new Set([`v${++checkpoint}`]), events);
}

function note(rowId: string, title: string): RowAction {
    return { kind: 'upsert-row', table: 'notes', rowId, values: { title, folder_id: null } };
}

// A table with a json column.
async function docsTable(target: MemoryTarget): Promise<void> {
    await target.apply('g', [{
        kind: 'create-table', table: 'docs', schemaName: 'docs', anonymous: false, syncTable: 'docs_sync', primaryKey: 'id',
        columns: [
            { name: 'name', def: { type: 'string', nullable: true, pub: true, readonly: false } },
            { name: 'data', def: { type: 'json', nullable: true, pub: true, readonly: false } },
        ],
    }], [], new Set([`v${++checkpoint}`]));
}

function doc(rowId: string, name: string, data: json.Literal | null): RowAction {
    return { kind: 'upsert-row', table: 'docs', rowId, values: { name, data } };
}

// A schema change that adds a column to `notes`, as an apply carries it.
async function addColumn(target: MemoryTarget, column: string): Promise<void> {
    await target.apply('g', [{
        kind: 'add-column', table: 'notes', column, def: { type: 'string', nullable: true, pub: true, readonly: false },
    }], [], new Set([`v${++checkpoint}`]));
}

function folder(rowId: string, name: string): RowAction {
    return { kind: 'upsert-row', table: 'folders', rowId, values: { name } };
}

function gone(table: string, rowId: string): RowAction {
    return { kind: 'delete-row', table, rowId };
}

// A flip as projection derives it from rdb: rows named by hash only.
function flip(direction: 'void' | 'reinstate', opHash: string, rows: Partial<OpEvent>): OpEvent {
    return { origin: 'concurrency', direction, groupId: 'g', opHash, kind: 'update', ...rows };
}

// Subscribes, waits for the first result, and returns every snapshot the
// subscription delivers after it. A handle is live only while subscribed, so
// a test that reads `getSnapshot()` or expects deliveries goes through here.
async function live<T>(sub: QuerySubscription<T>): Promise<QuerySnapshot<T>[]> {
    const seen: QuerySnapshot<T>[] = [];
    let recording = false;
    sub.subscribe(() => { if (recording) seen.push(sub.getSnapshot()); });
    await sub.whenReady();
    recording = true;
    return seen;
}

// The table of each query the target runs from now on. With a latency, each
// query takes that long, as on an asynchronous store.
function countQueries(target: MemoryTarget, latencyMs = 0): string[] {
    const tables: string[] = [];
    const original = target.executeQuery.bind(target);
    target.executeQuery = async (plan) => {
        tables.push(plan.table);
        if (latencyMs > 0) await sleep(latencyMs);
        return original(plan);
    };
    return tables;
}

// Settles a local insert of `notes` as ingestion would: its outbox rows leave,
// and its mapping is written. A refused insert whose local id had no identity
// is marked `ingestion_failure`, and its row is removed (HIP-29's settle).
async function mapInsert(target: MemoryTarget, localId: number, rowId: string, status: SyncStatus = 'active'): Promise<void> {
    const consumed = (await target.drainChanges()).changes
        .filter((change) => change.table === 'notes' && change.localId === localId).map((change) => change.id);
    await target.commitIngest({
        consumed,
        inserts: [{ table: 'notes', localId, rowId, uuid: `u-${rowId}`, status }],
        ...(status === 'ingestion_failure' ? { orphans: [{ table: 'notes', localId }] } : {}),
    });
}

// The row of each row hash lookup the target answers from now on. With
// `hold`, the first lookup reads the target, then waits for `hold` before it
// returns what it read.
function countLookups(target: MemoryTarget, hold?: Promise<void>): string[] {
    const asked: string[] = [];
    const original = target.rowIdentityForLocalId.bind(target);
    let first = true;
    target.rowIdentityForLocalId = async (table, id) => {
        asked.push(`${table}#${id}`);
        const held = first && hold !== undefined;
        first = false;
        const found = await original(table, id);
        if (held) await hold;
        return found;
    };
    return asked;
}

// How many rows the engine waits for the hash of.
function waiting(engine: QueryEngine): number {
    return (engine as unknown as { waiters: Map<string, unknown> }).waiters.size;
}

// What the engine holds: its monitors and its query sets.
function held(engine: QueryEngine): string {
    const inside = engine as unknown as { monitors: Map<string, unknown>; sets: Set<unknown> };
    return `${inside.monitors.size} monitors, ${inside.sets.size} sets`;
}

const ids = (rows: { id: number }[]): string => rows.map((row) => row.id).join(',');
const eventIds = (events: OpEvent[]): string => events.map((e) => `${e.direction} ${e.opHash}`).join('; ');
const sleep = (ms: number): Promise<void> => new Promise((resolve) => setTimeout(resolve, ms));
const pause = (): Promise<void> => sleep(20);
const names = (rows: { [column: string]: unknown }[]): string => rows.map((row) => row.name).join(',');

export const queryMonitorTests = {
    title: 'Query monitors',
    tests: [
        {
            name: '[ADPTQ10] a local write on another table does not re-query',
            invoke: async () => {
                const target = new MemoryTarget({ captureChanges: true });
                await table(target);
                let queries = 0;
                const original = target.executeQuery.bind(target);
                target.executeQuery = async (plan) => { queries++; return original(plan); };
                const engine = new QueryEngine(target);
                const notes = engine.selectFrom('notes').where('folder_id = :id', { id: 1 });
                const sub = engine.monitor(notes);
                const ready = sub.whenReady();
                sub.subscribe(() => {});
                await ready;
                const before = queries;
                target.localInsert('folders', { name: 'box' });
                await new Promise((resolve) => setTimeout(resolve, 20));
                assertEquals(queries, before, 'other table');
                target.localInsert('notes', { title: 'n', folder_id: 2 });
                await new Promise((resolve) => setTimeout(resolve, 20));
                assertEquals(queries > before, true, 'same table re-queries');
                const rows = sub.getSnapshot().data;
                assertEquals(rows.length, 0, 'folder 2 is outside the predicate');
            },
        },
        {
            name: '[ADPTQ11] select strips order columns but the page still seeks',
            invoke: async () => {
                const target = new MemoryTarget({ captureChanges: true });
                await table(target);
                const first = target.localInsert('notes', { title: 'a', folder_id: 1 });
                target.localInsert('notes', { title: 'b', folder_id: 1 });
                const engine = new QueryEngine(target);
                const page = engine.selectFrom('notes').select('title').where('folder_id = :id', { id: 1 })
                    .orderBy('id', 'desc').before(first + 1).limit(10);
                const sub = engine.monitor(page);
                sub.subscribe(() => {});
                const snapshot = await sub.whenReady();
                assertEquals(snapshot.data.map((row) => row.title).join(','), 'a', 'older page');
                assertEquals('folder_id' in snapshot.data[0]!, false, 'filter column stripped');
            },
        },
        {
            name: '[ADPTQ12] an op-event reaches the queries showing its row, by table and local id, even when no row changes',
            invoke: async () => {
                const target = new MemoryTarget();
                await table(target);
                await project(target, [note('N1', 'a'), folder('F1', 'box')]);
                const engine = new QueryEngine(target);
                const notes = engine.monitor(engine.selectFrom('notes'));
                const folders = engine.monitor(engine.selectFrom('folders'));
                const [toNotes, toFolders] = await Promise.all([live(notes), live(folders)]);
                assertEquals(`${ids(notes.getSnapshot().data)} ${ids(folders.getSnapshot().data)}`, '1 1', 'each table shows its row 1');
                const shown = folders.getSnapshot().data;

                // A void of an update a later one had overwritten: the row is unchanged.
                await project(target, [], [flip('void', 'OP1', { table: 'folders', rowId: 'F1' })]);
                await pause();
                const [logged] = await target.drainOpEvents();
                assertEquals(logged?.event.localId, 1, 'the target filled in the local id of the row the flip names');
                assertEquals(toFolders.length, 1, 'the folders query delivers at once');
                assertEquals(eventIds(toFolders[0]!.events), 'void OP1', 'with the event');
                assertEquals(toFolders[0]!.data[0], shown[0], 'and the row unchanged');
                assertEquals(toNotes.length, 0, 'the notes query, which shows row 1 of another table, gets nothing');
                engine.close();
            },
        },
        {
            name: "[ADPTQ13] a bundle's event reaches each query showing a row it writes, and a reinstate arrives with the rows that come back",
            invoke: async () => {
                const target = new MemoryTarget();
                await table(target);
                await project(target, [note('N1', 'a'), note('N2', 'b'), folder('F1', 'box')]);
                const engine = new QueryEngine(target);
                const notes = engine.monitor(engine.selectFrom('notes'));
                const folders = engine.monitor(engine.selectFrom('folders'));
                const [toNotes, toFolders] = await Promise.all([live(notes), live(folders)]);

                const writes: OpEvent['writes'] = [
                    { table: 'notes', action: 'insert', rowId: 'N2' },
                    { table: 'folders', action: 'insert', rowId: 'F1' },
                ];
                await project(target, [gone('notes', 'N2'), gone('folders', 'F1')], [flip('void', 'B1', { kind: 'bundle', writes })]);
                await pause();
                assertEquals(`${ids(toNotes[0]!.data)} | ${eventIds(toNotes[0]!.events)}`, '1 | void B1', 'notes loses row 2 and gets the void');
                assertEquals(`${ids(toFolders[0]!.data)} | ${eventIds(toFolders[0]!.events)}`, ' | void B1', 'folders loses row 1 and gets it too');
                assertEquals(JSON.stringify(toNotes[0]!.events[0]!.writes?.map((w) => `${w.table} ${w.localId}`)), '["notes 2","folders 1"]',
                    'each row the bundle writes, with its local id in its own table');

                await project(target, [note('N2', 'b'), folder('F1', 'box')], [flip('reinstate', 'B1', { kind: 'bundle', writes })]);
                await pause();
                assertEquals(`${ids(toNotes[1]!.data)} | ${eventIds(toNotes[1]!.events)}`, '1,2 | reinstate B1', 'row 2 comes back with the reinstate');
                assertEquals(`${ids(toFolders[1]!.data)} | ${eventIds(toFolders[1]!.events)}`, '1 | reinstate B1', 'and so does folders row 1');

                // A bundle that writes folders row 1 only is not about notes row 1.
                await project(target, [gone('folders', 'F1')], [flip('void', 'B2', { kind: 'bundle', writes: [writes[1]!] })]);
                await pause();
                assertEquals(eventIds(toFolders[2]!.events), 'void B2', 'folders gets it');
                assertEquals(toNotes.length, 2, 'notes, which shows its own row 1, does not');
                engine.close();
            },
        },
        {
            name: "[ADPTQ14] a query set delivers its members' events once per pass, each once, in log order",
            invoke: async () => {
                const target = new MemoryTarget();
                await table(target);
                await project(target, [note('N1', 'a'), note('N2', 'b'), folder('F1', 'box')]);
                const engine = new QueryEngine(target);
                const set = engine.monitor({
                    all: engine.selectFrom('notes'),
                    first: engine.selectFrom('notes').where('title = :t', { t: 'a' }),
                    folders: engine.selectFrom('folders'),
                });
                const toSet = await live(set);
                const ready = set.getSnapshot();
                assertEquals(`${ids(ready.data.all!)} ${ids(ready.data.first!)} ${ids(ready.data.folders!)}`, '1,2 1 1', 'each member shows its rows');

                // Note 1 is in two members; the folder's event is logged first.
                await project(target, [], [
                    flip('void', 'OP1', { table: 'folders', rowId: 'F1' }),
                    flip('void', 'OP2', { table: 'notes', rowId: 'N1' }),
                ]);
                await pause();
                assertEquals(toSet.length, 1, 'one delivery for the pass');
                assertEquals(eventIds(toSet[0]!.events), 'void OP1; void OP2', 'both events, once each, in log order');
                assertEquals(toSet[0]!.data.all, ready.data.all, "a member's rows keep their array when they did not change");

                // A later pass with no event for the set delivers none again.
                await project(target, [note('N2', 'b2')]);
                await pause();
                assertEquals(`${toSet.length} ${eventIds(toSet[1]!.events)}`, '2 ', 'the next delivery carries no event');
                engine.close();
            },
        },
        {
            name: '[ADPTQ15] an event for a row off the page is not delivered when the row enters the page later',
            invoke: async () => {
                const target = new MemoryTarget();
                await table(target);
                await project(target, [note('N1', 'a'), note('N2', 'b')]);
                const engine = new QueryEngine(target);
                const page = engine.monitor(engine.selectFrom('notes').orderBy('id').limit(1));
                const toPage = await live(page);
                assertEquals(ids(page.getSnapshot().data), '1', 'the page shows row 1');

                await project(target, [note('N2', 'b2')], [flip('void', 'OP1', { table: 'notes', rowId: 'N2' })]);
                await pause();
                assertEquals(toPage.length, 0, 'row 2 is off the page: nothing is delivered');
                await project(target, [gone('notes', 'N1')]);
                await pause();
                assertEquals(`${ids(toPage[0]!.data)} | ${eventIds(toPage[0]!.events)}`, '2 | ', 'row 2 enters the page without the old event');
                engine.close();
            },
        },
        {
            name: '[ADPTQ16] a one-shot read leaves no monitor behind, nor the upstream ones it read through',
            invoke: async () => {
                const target = new MemoryTarget({ captureChanges: true });
                await table(target);
                const box = target.localInsert('folders', { name: 'box' });
                target.localInsert('notes', { title: 'a', folder_id: box });
                let queries = 0;
                const original = target.executeQuery.bind(target);
                target.executeQuery = async (plan) => { queries++; return original(plan); };
                const engine = new QueryEngine(target);
                const notes = engine.selectFrom('notes');
                const folders = engine.selectFrom('folders').where('id IN :ids', { ids: notes.col('folder_id') });

                for (let i = 0; i < 5; i++) {
                    assertEquals((await notes.where('title = :t', { t: `t${i}` }).results()).length, 0, 'no note has that title');
                }
                assertEquals((await folders.results()).map((row) => row.name).join(','), 'box', "the folder of a note, read through notes' folder ids");
                const before = queries;
                target.localInsert('notes', { title: 'b', folder_id: box });
                target.localInsert('folders', { name: 'bag' });
                await pause();
                assertEquals(queries, before, 'later writes to both tables run no query: nothing the reads opened is left');
                engine.close();
            },
        },
        {
            name: '[ADPTQ17] a one-shot read keeps a monitor a subscription holds, directly or as the upstream of the one it holds',
            invoke: async () => {
                const target = new MemoryTarget({ captureChanges: true });
                await table(target);
                const box = target.localInsert('folders', { name: 'box' });
                target.localInsert('notes', { title: 'a', folder_id: box });
                const engine = new QueryEngine(target);
                const notes = engine.selectFrom('notes');
                const folders = engine.selectFrom('folders').where('id IN :ids', { ids: notes.col('folder_id') });
                const sub = engine.monitor(folders);
                const delivered = await live(sub);
                assertEquals(names(sub.getSnapshot().data), 'box', 'its first result already reads the folder ids of the notes');

                await notes.results();
                await folders.results();
                const bag = target.localInsert('folders', { name: 'bag' });
                await pause();
                target.localInsert('notes', { title: 'c', folder_id: bag });
                await pause();
                assertEquals(JSON.stringify(delivered.map((snapshot) => names(snapshot.data))), JSON.stringify(['box,bag']),
                    'the subscription delivers once, when a note points at the new folder, with no step through empty keys');
                engine.close();
            },
        },
        {
            name: "[ADPTQ18] a subscription dropped and taken again at once, as React's Strict Mode does, keeps its monitors: no query runs twice",
            invoke: async () => {
                const mount = async (strict: boolean) => {
                    const target = new MemoryTarget({ captureChanges: true });
                    await table(target);
                    const box = target.localInsert('folders', { name: 'box' });
                    target.localInsert('notes', { title: 'a', folder_id: box });
                    const queries = countQueries(target);
                    const engine = new QueryEngine(target);
                    const notes = engine.selectFrom('notes');
                    const sub = engine.monitor(engine.selectFrom('folders').where('id IN :ids', { ids: notes.col('folder_id') }));
                    const delivered: string[] = [];
                    const listener = () => { delivered.push(names(sub.getSnapshot().data)); };
                    if (strict) sub.subscribe(listener)();   // mounted and unmounted
                    sub.subscribe(listener);                 // mounted, or mounted again
                    await sub.whenReady();
                    await pause();
                    engine.close();
                    return { queries: [...queries].sort().join(','), delivered: JSON.stringify(delivered) };
                };
                const once = await mount(false);
                const again = await mount(true);
                assertEquals(again.queries, once.queries, 'the same queries as a single subscribe');
                assertEquals(`${once.delivered} ${again.delivered}`, '["box"] ["box"]', 'one delivery each, the first result, with no step through no folder');
            },
        },
        {
            name: '[ADPTQ19] a handle nobody subscribes to starts nothing: it shows loading, and no query ever runs for it',
            invoke: async () => {
                const target = new MemoryTarget({ captureChanges: true });
                await table(target);
                target.localInsert('notes', { title: 'a', folder_id: 1 });
                const queries = countQueries(target);
                const engine = new QueryEngine(target);
                const one = engine.monitor(engine.selectFrom('notes'));
                const set = engine.monitor({ notes: engine.selectFrom('notes').where('title = :t', { t: 'a' }), folders: engine.selectFrom('folders') });
                assertEquals(`${one.getSnapshot().loading} ${set.getSnapshot().loading}`, 'true true', 'a single query and a set both show loading');
                await pause();
                target.localInsert('notes', { title: 'b', folder_id: 1 });
                target.localInsert('folders', { name: 'box' });
                await pause();
                assertEquals(queries.length, 0, 'no query ran, before the writes or after them');
                assertEquals(held(engine), '0 monitors, 0 sets', 'and the engine holds nothing');
                assertEquals(`${one.getSnapshot().loading} ${set.getSnapshot().loading}`, 'true true', 'they still show loading');
                engine.close();
            },
        },
        {
            name: '[ADPTQ20] a .col() query dropped before its first result leaves nothing behind, and the engine keeps working',
            invoke: async () => {
                // Dropped at once; dropped while the upstream's query runs; and the
                // same after a write that made the dependent due to run again.
                for (const { wait, write } of [{ wait: 0, write: false }, { wait: 3, write: false }, { wait: 3, write: true }]) {
                    const which = `dropped after ${wait} ms${write ? ' and a write' : ''}`;
                    const target = new MemoryTarget({ captureChanges: true });
                    await table(target);
                    const box = target.localInsert('folders', { name: 'box' });
                    target.localInsert('notes', { title: 'a', folder_id: box });
                    const queries = countQueries(target, 10);
                    const engine = new QueryEngine(target);
                    const notes = engine.selectFrom('notes');
                    const folders = engine.selectFrom('folders').where('id IN :ids', { ids: notes.col('folder_id') });
                    const drop = engine.monitor(folders).subscribe(() => {});
                    if (wait > 0) await sleep(wait);
                    if (write) {
                        target.localInsert('folders', { name: 'bag' });
                        await sleep(1);
                    }
                    drop();
                    await sleep(60);
                    assertEquals(held(engine), '0 monitors, 0 sets', `${which}: the engine holds nothing`);
                    const before = queries.length;
                    target.localInsert('notes', { title: 'b', folder_id: box });
                    target.localInsert('folders', { name: 'bin' });
                    await sleep(60);
                    assertEquals(queries.length, before, `${which}: later writes to either table run no query`);

                    // A set hears of a member's first result as it arrives.
                    const later = engine.monitor({ all: engine.selectFrom('folders') });
                    const dropLater = later.subscribe(() => {});
                    await sleep(60);
                    assertEquals(later.getSnapshot().loading, false, `${which}: a set subscribed afterwards still loads`);
                    dropLater();
                    engine.close();
                }
            },
        },
        {
            name: '[ADPTQ21] a subscription dropped as another is taken keeps what both use: the monitor of the same query, and the upstream of a query that changes',
            invoke: async () => {
                const target = new MemoryTarget({ captureChanges: true });
                await table(target);
                const box = target.localInsert('folders', { name: 'box' });
                target.localInsert('folders', { name: 'bag' });
                target.localInsert('notes', { title: 'a', folder_id: box });
                const queries = countQueries(target);
                const engine = new QueryEngine(target);

                // The same query: one component leaves as another arrives.
                const first = engine.monitor(engine.selectFrom('notes'));
                const dropFirst = first.subscribe(() => {});
                await first.whenReady();
                const shown = first.getSnapshot();
                const second = engine.monitor(engine.selectFrom('notes'));
                assertEquals(second.getSnapshot() === shown, true, 'a new handle shows the running monitor before it subscribes');
                let before = queries.length;
                dropFirst();
                const dropSecond = second.subscribe(() => {});
                await pause();
                assertEquals(second.getSnapshot() === shown, true, 'and the same snapshot object after it takes over');
                assertEquals(queries.length, before, 'no query ran');
                dropSecond();
                await pause();

                // A query that changes a literal and keeps its upstream.
                const notes = engine.selectFrom('notes').where('title = :t', { t: 'a' });
                const named = (name: string) => engine.monitor(
                    engine.selectFrom('folders').where('name = :n AND id IN :ids', { n: name, ids: notes.col('folder_id') }));
                const one = named('box');
                const dropOne = one.subscribe(() => {});
                await one.whenReady();
                await pause();
                assertEquals(names(one.getSnapshot().data), 'box', 'the first query shows the folder of the note');
                before = queries.filter((queried) => queried === 'notes').length;
                const other = named('bag');
                dropOne();
                other.subscribe(() => {});
                await other.whenReady();
                await pause();
                assertEquals(queries.filter((queried) => queried === 'notes').length, before, 'the upstream both queries read is not queried again');
                assertEquals(other.getSnapshot().data.length, 0, "the changed query has its own result: no note points at 'bag'");
                engine.close();
            },
        },
        {
            name: '[ADPTQ22] before subscribing, a query set shows the rows of members already running, and a member not running counts as loading',
            invoke: async () => {
                const target = new MemoryTarget({ captureChanges: true });
                await table(target);
                const box = target.localInsert('folders', { name: 'box' });
                target.localInsert('notes', { title: 'a', folder_id: box });
                const engine = new QueryEngine(target);
                await Promise.all([live(engine.monitor(engine.selectFrom('notes'))), live(engine.monitor(engine.selectFrom('folders')))]);

                const set = engine.monitor({ notes: engine.selectFrom('notes'), folders: engine.selectFrom('folders') });
                const early = set.getSnapshot();
                assertEquals(`${early.loading} ${ids(early.data.notes!)} ${names(early.data.folders!)}`, 'false 1 box', 'the rows at once, not loading');
                assertEquals(set.getSnapshot() === early, true, 'the same object while nothing changes');
                set.subscribe(() => {});
                assertEquals(set.getSnapshot() === early, true, 'and after subscribing');
                await pause();
                assertEquals(set.getSnapshot() === early, true, 'and it stays: nothing was delivered');

                const half = engine.monitor({ notes: engine.selectFrom('notes'), none: engine.selectFrom('folders').where('name = :n', { n: 'none' }) });
                const snap = half.getSnapshot();
                assertEquals(`${snap.loading} ${ids(snap.data.notes!)} ${snap.data.none!.length}`, 'true 1 0', 'a member that is not running yet counts as loading');
                engine.close();
            },
        },
        {
            name: '[ADPTQ23] with nothing running, getSnapshot returns the same object before subscribing and right after',
            invoke: async () => {
                const target = new MemoryTarget({ captureChanges: true });
                await table(target);
                const engine = new QueryEngine(target);
                const one = engine.monitor(engine.selectFrom('notes'));
                const before = one.getSnapshot();
                one.subscribe(() => {});
                assertEquals(one.getSnapshot() === before, true, 'a single query');
                const set = engine.monitor({ folders: engine.selectFrom('folders'), some: engine.selectFrom('notes').where('title = :t', { t: 'a' }) });
                const early = set.getSnapshot();
                set.subscribe(() => {});
                assertEquals(set.getSnapshot() === early, true, 'a query set');
                assertEquals(`${before.loading} ${early.loading}`, 'true true', 'both loading');
                engine.close();
            },
        },
        {
            name: '[ADPTQ24] a handle subscribed again after its monitor left runs its query again',
            invoke: async () => {
                const target = new MemoryTarget({ captureChanges: true });
                await table(target);
                target.localInsert('folders', { name: 'box' });
                const engine = new QueryEngine(target);
                const sub = engine.monitor(engine.selectFrom('folders'));
                const drop = sub.subscribe(() => {});
                await sub.whenReady();
                drop();
                await pause();
                target.localInsert('folders', { name: 'bag' });
                await pause();
                assertEquals(sub.getSnapshot().loading, true, 'with nobody subscribed, the handle shows loading again');
                sub.subscribe(() => {});
                assertEquals(names((await sub.whenReady()).data), 'box,bag', 'the write made meanwhile is in its first result');
                engine.close();
            },
        },
        {
            name: '[ADPTQ25] whenReady on a query set nobody subscribed to returns its rows and leaves nothing',
            invoke: async () => {
                const target = new MemoryTarget({ captureChanges: true });
                await table(target);
                const box = target.localInsert('folders', { name: 'box' });
                target.localInsert('notes', { title: 'a', folder_id: box });
                const queries = countQueries(target);
                const engine = new QueryEngine(target);
                const notes = engine.selectFrom('notes');
                const folders = engine.selectFrom('folders').where('id IN :ids', { ids: notes.col('folder_id') });
                const snap = await engine.monitor({ notes, folders }).whenReady();
                assertEquals(`${snap.loading} ${ids(snap.data.notes!)} ${names(snap.data.folders!)}`, 'false 1 box', "the members' rows, the dependent one read through the other");
                await pause();
                assertEquals(held(engine), '0 monitors, 0 sets', 'the engine holds nothing afterwards');
                const before = queries.length;
                target.localInsert('notes', { title: 'b', folder_id: box });
                target.localInsert('folders', { name: 'bag' });
                await pause();
                assertEquals(queries.length, before, 'and later writes run no query');
                engine.close();
            },
        },
        {
            name: '[ADPTQ26] a settle that reverts nothing re-runs no query and leaves the snapshot as it was',
            invoke: async () => {
                const target = new MemoryTarget({ captureChanges: true });
                await table(target);
                const engine = new QueryEngine(target);
                const sub = engine.monitor(engine.selectFrom('notes'));
                const seen = await live(sub);
                const queries = countQueries(target);
                const id = target.localInsert('notes', { title: 'a', folder_id: null });
                await pause();
                assertEquals(`${queries.length} ${seen.length} ${ids(sub.getSnapshot().data)}`, `1 1 ${id}`, 'the insert re-ran the query once and shows');
                const shown = sub.getSnapshot();
                await mapInsert(target, id, 'R1');
                await pause();
                assertEquals(`${queries.length} ${seen.length}`, '1 1', 'its settle runs no query and delivers nothing');
                assertTrue(sub.getSnapshot() === shown, 'and the snapshot is the same object');
                engine.close();
            },
        },
        {
            name: '[ADPTQ27] watchRowHash gives a projected row its hash once, after one lookup',
            invoke: async () => {
                const target = new MemoryTarget();
                await table(target);
                await project(target, [note('N1', 'a')]);
                const id = (await target.localIdForRowHash('notes', 'N1'))!;
                const engine = new QueryEngine(target);
                const asked = countLookups(target);
                const got: string[] = [];
                engine.watchRowHash('notes', id, (hash) => { got.push(hash); });
                await pause();
                assertEquals(`${got.join(',')} ${asked.length} ${waiting(engine)}`, 'N1 1 0', 'its hash, after one lookup, with nothing left waiting');
                engine.close();
            },
        },
        {
            name: '[ADPTQ28] a row written here gets its hash at the settle that maps it, and later settles look nothing up for it',
            invoke: async () => {
                const target = new MemoryTarget({ captureChanges: true });
                await table(target);
                const engine = new QueryEngine(target);
                const a = target.localInsert('notes', { title: 'a', folder_id: null });
                const asked = countLookups(target);
                const got: string[] = [];
                engine.watchRowHash('notes', a, (hash) => { got.push(hash); });
                await pause();
                assertEquals(`${got.length} ${asked.length} ${waiting(engine)}`, '0 1 1', 'no hash yet, after one lookup, and the row waits');
                await mapInsert(target, a, 'RA');
                await pause();
                assertEquals(`${got.join(',')} ${asked.length} ${waiting(engine)}`, 'RA 2 0', 'its settle delivers the hash');
                const b = target.localInsert('notes', { title: 'b', folder_id: null });
                await mapInsert(target, b, 'RB');
                await pause();
                assertEquals(`${got.join(',')} ${asked.length}`, 'RA 2', 'a later settle looks nothing up for it and delivers nothing again');
                engine.close();
            },
        },
        {
            name: '[ADPTQ29] a settle that maps another row makes a waiting row look again and keep waiting',
            invoke: async () => {
                const target = new MemoryTarget({ captureChanges: true });
                await table(target);
                const engine = new QueryEngine(target);
                const a = target.localInsert('notes', { title: 'a', folder_id: null });
                const b = target.localInsert('notes', { title: 'b', folder_id: null });
                const asked = countLookups(target);
                const got: string[] = [];
                engine.watchRowHash('notes', a, (hash) => { got.push(hash); });
                await pause();
                await mapInsert(target, b, 'RB');
                await pause();
                assertEquals(`${got.length} ${asked.length} ${waiting(engine)}`, '0 2 1', "B's settle makes A look again, find nothing, and wait");
                await mapInsert(target, a, 'RA');
                await pause();
                assertEquals(got.join(','), 'RA', "A's own settle delivers its hash");
                engine.close();
            },
        },
        {
            name: '[ADPTQ30] a settle whose event arrives while a lookup that read before it is running makes the row look again',
            invoke: async () => {
                const target = new MemoryTarget({ captureChanges: true });
                await table(target);
                const engine = new QueryEngine(target);
                const a = target.localInsert('notes', { title: 'a', folder_id: null });
                let release!: () => void;
                const hold = new Promise<void>((resolve) => { release = resolve; });
                const asked = countLookups(target, hold);
                const got: string[] = [];
                engine.watchRowHash('notes', a, (hash) => { got.push(hash); });
                // The first lookup has read the target, which has no mapping
                // yet, and is held; the settle commits and sends its event.
                await mapInsert(target, a, 'RA');
                release();
                await pause();
                assertEquals(`${got.join(',')} ${asked.length}`, 'RA 2', 'the hash comes with no further settle, from a second lookup');
                engine.close();
            },
        },
        {
            name: '[ADPTQ31] a refused insert ends its wait with nothing delivered, and has no row hash',
            invoke: async () => {
                const target = new MemoryTarget({ captureChanges: true });
                await table(target);
                const engine = new QueryEngine(target);
                const a = target.localInsert('notes', { title: 'a', folder_id: null });
                const asked = countLookups(target);
                const got: string[] = [];
                engine.watchRowHash('notes', a, (hash) => { got.push(hash); });
                await pause();
                await mapInsert(target, a, 'RA', 'ingestion_failure');
                await pause();
                assertEquals(`${got.length} ${waiting(engine)} ${asked.length}`, '0 0 2', 'nothing is delivered, and the row no longer waits');
                const b = target.localInsert('notes', { title: 'b', folder_id: null });
                await mapInsert(target, b, 'RB');
                await pause();
                assertEquals(asked.length, 2, 'later settles look nothing up for it');
                assertEquals(await engine.rowHash('notes', a), undefined, 'rowHash gives nothing for it');
                assertEquals(JSON.stringify(await target.rowIdentityForLocalId('notes', a)), JSON.stringify({ rowHash: 'RA', status: 'ingestion_failure' }),
                    'while its mapping keeps the refused hash, marked');
                engine.close();
            },
        },
        {
            name: "[ADPTQ32] a voided row's mapping, marked deleted, still gives its hash, and a reinstate keeps its local id and hash",
            invoke: async () => {
                const target = new MemoryTarget();
                await table(target);
                await project(target, [note('N1', 'a')]);
                const id = (await target.localIdForRowHash('notes', 'N1'))!;
                await project(target, [gone('notes', 'N1')], [flip('void', 'OP1', { table: 'notes', rowId: 'N1' })]);
                assertEquals((await target.rowIdentityForLocalId('notes', id))?.status, 'deleted', 'the void marks its mapping deleted');
                const engine = new QueryEngine(target);
                const got: string[] = [];
                engine.watchRowHash('notes', id, (hash) => { got.push(hash); });
                await pause();
                assertEquals(got.join(','), 'N1', 'a watch started then gives its hash');
                await project(target, [note('N1', 'a')], [flip('reinstate', 'OP1', { table: 'notes', rowId: 'N1' })]);
                assertEquals(await target.localIdForRowHash('notes', 'N1'), id, 'the reinstate brings the row back under the same local id');
                assertEquals(JSON.stringify(await target.rowIdentityForLocalId('notes', id)), JSON.stringify({ rowHash: 'N1', status: 'active' }),
                    'with the same hash, marked active');
                engine.close();
            },
        },
        {
            name: '[ADPTQ33] a stopped watch gets nothing and is looked up no more, a watch stopped during a delivery is skipped, and close ends every wait',
            invoke: async () => {
                const target = new MemoryTarget({ captureChanges: true });
                await table(target);
                const engine = new QueryEngine(target);
                const a = target.localInsert('notes', { title: 'a', folder_id: null });
                const asked = countLookups(target);
                const got: string[] = [];
                const stop = engine.watchRowHash('notes', a, (hash) => { got.push(`stopped ${hash}`); });
                await pause();
                stop();
                stop();
                assertEquals(waiting(engine), 0, 'a stopped watch, stopped twice, leaves no wait');
                await mapInsert(target, a, 'RA');
                await pause();
                assertEquals(`${got.length} ${asked.length}`, '0 1', 'its settle delivers nothing and looks nothing up');

                // Two watches of one row: the first, when called, stops the second.
                const b = target.localInsert('notes', { title: 'b', folder_id: null });
                let stopSecond = (): void => {};
                engine.watchRowHash('notes', b, (hash) => { got.push(`first ${hash}`); stopSecond(); });
                stopSecond = engine.watchRowHash('notes', b, (hash) => { got.push(`second ${hash}`); });
                await mapInsert(target, b, 'RB');
                await pause();
                assertEquals(got.join(','), 'first RB', 'a watch stopped during the delivery is not called');

                const c = target.localInsert('notes', { title: 'c', folder_id: null });
                engine.watchRowHash('notes', c, (hash) => { got.push(`closed ${hash}`); });
                engine.close();
                assertEquals(waiting(engine), 0, 'close ends every wait');
                await mapInsert(target, c, 'RC');
                await pause();
                assertEquals(got.join(','), 'first RB', 'and nothing is delivered after it');
            },
        },
        {
            name: "[ADPTQ34] a reconnect makes a waiting row look again: it finds the hash of a settle the engine didn't hear",
            invoke: async () => {
                const target = new MemoryTarget({ captureChanges: true });
                await table(target);
                const engine = new QueryEngine(target);
                const a = target.localInsert('notes', { title: 'a', folder_id: null });
                const got: string[] = [];
                engine.watchRowHash('notes', a, (hash) => { got.push(hash); });
                await pause();
                const onCommit = (engine as unknown as { onCommit: TargetCommitListener }).onCommit;
                target.removeCommitListener(onCommit);
                await mapInsert(target, a, 'RA');
                target.addCommitListener(onCommit);
                await pause();
                assertEquals(got.length, 0, 'the settle went unheard');
                target.notifyExternalCommit({ source: 'reconnect' });
                await pause();
                assertEquals(got.join(','), 'RA', 'a reconnect delivers its hash');
                engine.close();
            },
        },
        {
            name: '[ADPTQ35] two watches of one row share its lookups, and each is called once',
            invoke: async () => {
                const target = new MemoryTarget({ captureChanges: true });
                await table(target);
                const engine = new QueryEngine(target);
                const a = target.localInsert('notes', { title: 'a', folder_id: null });
                const asked = countLookups(target);
                const got: string[] = [];
                engine.watchRowHash('notes', a, (hash) => { got.push(`one ${hash}`); });
                engine.watchRowHash('notes', a, (hash) => { got.push(`two ${hash}`); });
                await pause();
                assertEquals(`${asked.length} ${waiting(engine)}`, '1 1', 'one lookup, and one wait');
                await mapInsert(target, a, 'RA');
                await pause();
                assertEquals(`${got.join(',')} ${asked.length}`, 'one RA,two RA 2', 'one more lookup at the settle, and each watch is called once');
                engine.close();
            },
        },
        {
            name: '[ADPTQ37] a monitor whose query cannot be bound makes no apply fail, and the monitors after it still re-run',
            invoke: async () => {
                const target = new MemoryTarget({ captureChanges: true });
                await table(target);
                const engine = new QueryEngine(target);
                const unbound = engine.monitor(engine.selectFrom('notes').where('title = :missing'));
                await live(unbound);
                assertTrue(unbound.getSnapshot().error !== undefined, 'a query without its parameter shows an error');
                const all = engine.monitor(engine.selectFrom('notes'));
                await live(all);
                let failure: unknown;
                try {
                    await project(target, [note('R1', 'a')]);
                } catch (error) {
                    failure = error;
                }
                assertEquals(String(failure), 'undefined', 'the apply resolves');
                await pause();
                assertEquals(all.getSnapshot().data.map((row) => row.title).join(','), 'a', 'and the monitor after the unbound one re-runs');
                engine.close();
            },
        },
        {
            name: "[ADPTQ38] the engine reads a table's column types before its first query, again after a schema change that names the table and after a reconnect, and keeps no read such a change overtakes",
            invoke: async () => {
                const target = new MemoryTarget({ captureChanges: true });
                await table(target);
                const reads: string[] = [];
                let hold: Promise<void> | undefined;
                const original = target.queryShape.bind(target);
                (target as unknown as { queryShape: (table: string) => unknown }).queryShape = async (name: string) => {
                    reads.push(name);
                    const shape = original(name);
                    if (hold !== undefined) await hold;
                    return shape;
                };
                const engine = new QueryEngine(target);
                await live(engine.monitor(engine.selectFrom('notes').where("title != 'x'")));
                assertEquals(reads.join(','), 'notes', 'one read, before the first query');
                await project(target, [note('R1', 'a')]);
                await pause();
                assertEquals(reads.length, 1, 'a commit without a schema change reads nothing');
                await addColumn(target, 'extra');
                await pause();
                assertEquals(reads.length, 2, 'a schema change that names the table makes the next run read them again');
                target.notifyExternalCommit({ source: 'reconnect' });
                await pause();
                assertEquals(reads.length, 3, 'and so does a reconnect');

                let release!: () => void;
                hold = new Promise((resolve) => { release = resolve; });
                await addColumn(target, 'more');
                await pause();
                assertEquals(reads.length, 4, 'the next schema change starts a read, held');
                await addColumn(target, 'most');
                hold = undefined;
                release();
                await pause();
                assertEquals(reads.length, 5, 'one more schema change during it: the run after it reads again');
                await project(target, [note('R2', 'b')]);
                await pause();
                assertEquals(reads.length, 5, 'and what that read gave is kept');
                engine.close();
            },
        },
        {
            name: '[ADPTQ39] a json value read again in another key order keeps its row and its snapshot, and .col() exports two equal objects as one key',
            invoke: async () => {
                const target = new MemoryTarget({ captureChanges: true });
                await docsTable(target);
                await project(target, [doc('D1', 'one', { b: 1, a: 2 })]);
                const engine = new QueryEngine(target);
                const sub = engine.monitor(engine.selectFrom('docs'));
                const seen = await live(sub);
                const before = sub.getSnapshot();
                await project(target, [doc('D1', 'one', { a: 2, b: 1 })]);
                await pause();
                assertEquals(seen.length, 0, 'no listener is called');
                assertTrue(sub.getSnapshot() === before, 'the snapshot is the same object');
                assertTrue(sub.getSnapshot().data[0] === before.data[0], 'and so is its row');

                await project(target, [doc('D2', 'two', { b: 1, a: 2 })]);
                const plans: SingleTableQueryPlan[] = [];
                const execute = target.executeQuery.bind(target);
                target.executeQuery = async (plan) => {
                    plans.push(plan);
                    return execute(plan);
                };
                const keys = engine.selectFrom('docs').col('data');
                await live(engine.monitor(engine.selectFrom('docs').where('data IN :keys', { keys })));
                const bound = plans.find((plan) => plan.where?.kind === 'in')?.where;
                assertEquals(bound?.kind === 'in' ? JSON.stringify(bound.values) : 'none', '[{"a":2,"b":1}]',
                    'the two rows hold equal objects, which are one key');
                engine.close();
            },
        },
        {
            name: '[ADPTQ40] a query refused again on a re-run keeps its snapshot, and calls no listener',
            invoke: async () => {
                const target = new MemoryTarget({ captureChanges: true });
                await table(target);
                const engine = new QueryEngine(target);
                const sub = engine.monitor(engine.selectFrom('notes').where('title = :missing'));
                const seen = await live(sub);
                const before = sub.getSnapshot();
                assertTrue(before.error !== undefined, 'the query is refused');
                target.localInsert('notes', { title: 'a', folder_id: null });
                await pause();
                assertEquals(seen.length, 0, 'the re-run calls no listener');
                assertTrue(sub.getSnapshot() === before, 'and keeps the snapshot');
                engine.close();
            },
        },
        {
            name: '[ADPTQ41] a refused insert calls onFailure once and onHash never; a stopped watch gets neither, and a row that gets its hash calls no onFailure',
            invoke: async () => {
                const target = new MemoryTarget({ captureChanges: true });
                await table(target);
                const engine = new QueryEngine(target);
                const refused = target.localInsert('notes', { title: 'r', folder_id: null });
                const stopped = target.localInsert('notes', { title: 's', folder_id: null });
                const landed = target.localInsert('notes', { title: 'l', folder_id: null });
                const got: string[] = [];
                engine.watchRowHash('notes', refused, (hash) => { got.push(`hash ${hash}`); }, { onFailure: () => { got.push('failure r'); } });
                const stop = engine.watchRowHash('notes', stopped, () => { got.push('hash s'); }, { onFailure: () => { got.push('failure s'); } });
                engine.watchRowHash('notes', landed, (hash) => { got.push(`hash ${hash}`); }, { onFailure: () => { got.push('failure l'); } });
                await pause();
                stop();
                await mapInsert(target, refused, 'RR', 'ingestion_failure');
                await mapInsert(target, stopped, 'RS', 'ingestion_failure');
                await mapInsert(target, landed, 'RL');
                await pause();
                assertEquals([...got].sort().join(','), 'failure r,hash RL',
                    'the refused insert calls onFailure, the stopped watch nothing, and the landed row gives its hash');
                target.notifyExternalCommit({ source: 'reconnect' });
                await pause();
                assertEquals(got.length, 2, 'and a later reconnect calls nothing again');
                engine.close();
            },
        },
        {
            name: '[ADPTQ42] a listener that throws is reported, the other listeners of the query and of a query set are still called, the query shows its rows and no error, and no rejection is left unhandled',
            invoke: async () => {
                const target = new MemoryTarget({ captureChanges: true });
                await table(target);
                const engine = new QueryEngine(target);
                const scope = globalThis as { reportError?: (error: unknown) => void };
                const reportError = scope.reportError;
                const reported: unknown[] = [];
                scope.reportError = (error) => { reported.push(error); };
                const unhandled: unknown[] = [];
                const onUnhandled = (reason: unknown): void => { unhandled.push(reason); };
                process.on('unhandledRejection', onUnhandled);
                const stops: Array<() => void> = [];
                try {
                    const sub = engine.monitor(engine.selectFrom('notes'));
                    stops.push(sub.subscribe(() => { throw new Error('a query listener fails'); }));
                    let calls = 0;
                    stops.push(sub.subscribe(() => { calls++; }));
                    const set = engine.monitor({ titled: engine.selectFrom('notes').where("title = 'a'") });
                    stops.push(set.subscribe(() => { throw new Error('a set listener fails'); }));
                    let setCalls = 0;
                    stops.push(set.subscribe(() => { setCalls++; }));
                    await pause();
                    assertEquals(`${calls} ${setCalls}`, '1 1', 'the first results reach the other listeners');
                    target.localInsert('notes', { title: 'a', folder_id: null });
                    await pause();
                    assertEquals(`${calls} ${setCalls}`, '2 2', 'and so does an insert');
                    const shown = sub.getSnapshot();
                    assertEquals(`${shown.data.length} ${String(shown.error)}`, '1 undefined', 'the query shows its row and no error');
                    const setShown = set.getSnapshot();
                    assertEquals(`${setShown.data['titled']?.length} ${String(setShown.error)}`, '1 undefined', 'and so does the set');
                    const messages = [...new Set(reported.map((error) => (error instanceof Error ? error.message : String(error))))].sort();
                    assertEquals(messages.join(','), 'a query listener fails,a set listener fails', 'each failure is reported');
                    await pause();
                    assertEquals(unhandled.length, 0, `no rejection is left unhandled: ${unhandled.map(String).join('; ')}`);
                } finally {
                    for (const stop of stops) stop();
                    engine.close();
                    process.off('unhandledRejection', onUnhandled);
                    if (reportError === undefined) delete scope.reportError;
                    else scope.reportError = reportError;
                }
            },
        },
        {
            name: '[ADPTQ44] a closed engine waits for no row hash: watchRowHash calls nothing, also for a row that has its hash already, and leaves no wait',
            invoke: async () => {
                const target = new MemoryTarget({ captureChanges: true });
                await table(target);
                const engine = new QueryEngine(target);
                const mapped = target.localInsert('notes', { title: 'm', folder_id: null });
                await mapInsert(target, mapped, 'RM');
                const unmapped = target.localInsert('notes', { title: 'u', folder_id: null });
                engine.close();
                const got: string[] = [];
                const stopMapped = engine.watchRowHash('notes', mapped, (hash) => { got.push(`hash ${hash}`); }, { onFailure: () => { got.push('failure'); } });
                const stopUnmapped = engine.watchRowHash('notes', unmapped, (hash) => { got.push(`hash ${hash}`); });
                await pause();
                assertEquals(`${got.join(',')}|${waiting(engine)}`, '|0', 'nothing is called, and nothing waits');
                stopMapped();
                stopUnmapped();
            },
        },
    ],
};
