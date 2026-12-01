// End-to-end tests for the reactive replica-wide projection supervisor. A real
// two-group RDb (a `catalog` group and an `orders` group with a cross-group FK
// into it) is projected into ONE shared in-memory target, exercising:
//   - group-qualified table names (no collisions in the shared store);
//   - cross-group FK id resolution (an order's item resolves to the product's
//     serial id, NOT an opaque row_hash, because both groups are co-projected);
//   - reactive re-sync when rdb advances after open.

import { assertEquals, assertTrue } from "@hyper-hyper-space/hhs3_util/dist/test.js";
import { createBasicCrypto, HASH_SHA256, createIdentity, SIGNING_ED25519 } from "@hyper-hyper-space/hhs3_crypto";
import type { B64Hash, KeyId, OwnIdentity } from "@hyper-hyper-space/hhs3_crypto";
import type { Version, RContext } from "@hyper-hyper-space/hhs3_mvt";
import { json } from "@hyper-hyper-space/hhs3_json";
import type { CatalogGroupDef, TableDef, TableMaps } from "@hyper-hyper-space/hhs3_rdb";
import {
    RSchemaImpl, rSchemaFactory, RTableGroupImpl, rTableGroupFactory, RDbImpl, rDbFactory, deriveRowId,
    RCatalogImpl, rCatalogFactory, RDeployGateImpl, rDeployGateFactory, catalogGroupHash, deployCatalogRelease,
} from "@hyper-hyper-space/hhs3_rdb";
import { MemoryTarget, type OpEvent, type ProjectedRow, type QuerySubscription, type BidirectionalTarget, type CapturedBatch, type CapturedChangeId, type ChangeRecord, type IngestSettle, type SyncMapping, type StoredOpEvent, type SchemaAction, type RowAction, type OpEventQuery } from "@hyper-hyper-space/hhs3_rdb_adapter";

import { createMockRContext } from "../../rdb/test/mock_rcontext.js";
import { RdbProjection, opEventPushable } from "../src/index.js";

const crypto = createBasicCrypto();
const hashSuite = crypto.hash(HASH_SHA256);

export async function makeIdentity(): Promise<OwnIdentity> {
    return createIdentity(SIGNING_ED25519, hashSuite);
}

export function newCtx(): RContext {
    const ctx = createMockRContext({ selfValidate: true });
    ctx.getRegistry().register(RSchemaImpl.typeId, rSchemaFactory);
    ctx.getRegistry().register(RTableGroupImpl.typeId, rTableGroupFactory);
    ctx.getRegistry().register(RDbImpl.typeId, rDbFactory);
    ctx.getRegistry().register(RCatalogImpl.typeId, rCatalogFactory);
    ctx.getRegistry().register(RDeployGateImpl.typeId, rDeployGateFactory);
    return ctx;
}

export function open(name: string, columns: TableDef['columns'], extra?: Partial<TableDef>): TableDef {
    return { name, columns, restrictions: [{ on: 'all', rule: { p: 'true' } }], ...extra };
}

export type GroupSpec = { name: string; tables: TableDef[]; bindings?: { [alias: string]: string }; tableMaps?: TableMaps; idProvider?: string };
type Member = { schema: RSchemaImpl; group: RTableGroupImpl; admin: OwnIdentity };

// A schema per group and a catalog group definition pinned at its genesis;
// bindings name earlier groups of the same list.
async function defineGroups(ctx: RContext, dev: OwnIdentity, specs: GroupSpec[], known = new Map<string, B64Hash>()) {
    const creators = [{ keyId: dev.keyId, publicKey: dev.publicKey }];
    const defs: CatalogGroupDef[] = [];
    const schemas = new Map<string, RSchemaImpl>();
    for (const spec of specs) {
        const schema = (await ctx.createObject(await RSchemaImpl.create({ name: `${spec.name}:schema`, creators, tables: spec.tables }))) as RSchemaImpl;
        const def: CatalogGroupDef = {
            name: spec.name,
            seedSource: 'rdb',
            schemaRef: schema.getId(),
            schemaVersion: json.toSet([...await (await schema.getScopedDag()).getFrontier()]),
        };
        if (spec.bindings !== undefined) {
            def.bindings = Object.fromEntries(Object.entries(spec.bindings).map(([alias, target]) => [alias, known.get(target)!]));
        }
        if (spec.tableMaps !== undefined) def.tableMaps = spec.tableMaps;
        if (spec.idProvider !== undefined) def.idProvider = spec.idProvider;
        known.set(spec.name, catalogGroupHash(def));
        defs.push(def);
        schemas.set(spec.name, schema);
    }
    return { defs, schemas, known };
}

// A catalog releasing `specs` and a database deployed from it (the planner
// creates the member groups).
export async function makeDatabase(ctx: RContext, seed: string, specs: GroupSpec[]) {
    const dev = await makeIdentity();
    const { defs, schemas, known } = await defineGroups(ctx, dev, specs);
    const catalog = (await ctx.createObject(await RCatalogImpl.create({
        name: `${seed.replace(/[^A-Za-z0-9_]/g, '_')}_catalog`, creators: [{ keyId: dev.keyId, publicKey: dev.publicKey }], author: dev, version: '1.0.0', add: defs,
    }))) as RCatalogImpl;
    const rdb = (await ctx.createObject(await RDbImpl.create({ seed, catalog: catalog.getId(), release: catalog.getId() }))) as RDbImpl;
    await deployCatalogRelease(rdb, { release: catalog.getId() });
    const names = await rdb.getMemberGroupNames();
    const members: { [name: string]: Member } = {};
    for (const spec of specs) {
        members[spec.name] = { schema: schemas.get(spec.name)!, group: (await ctx.getObject(names.get(spec.name)!)) as RTableGroupImpl, admin: dev };
    }
    return { rdb, catalog, dev, known, members };
}

// Releases more groups in the catalog and deploys the release into the RDb.
export async function addGroups(ctx: RContext, db: Awaited<ReturnType<typeof makeDatabase>>, version: string, specs: GroupSpec[]) {
    const { defs } = await defineGroups(ctx, db.dev, specs, db.known);
    const published = await db.catalog.publishRelease({ version, add: defs }, db.dev);
    await deployCatalogRelease(db.rdb, { release: published.release });
    const names = await db.rdb.getMemberGroupNames();
    return Object.fromEntries(await Promise.all(specs.map(async (spec) =>
        [spec.name, (await ctx.getObject(names.get(spec.name)!)) as RTableGroupImpl] as const)));
}

async function frontier(group: RTableGroupImpl): Promise<Version> {
    return (await group.getScopedDag()).getFrontier();
}

// Build a catalog group (products) and an orders group whose `item` column is a
// cross-group FK into catalog.products, both registered on one RDb.
async function makeCatalogAndOrders(ctx: RContext) {
    const db = await makeDatabase(ctx, 'shop', [
        { name: 'catalog', tables: [open('products', { title: { type: 'string' } })] },
        {
            name: 'orders',
            tables: [open('orders', { item: { type: 'string', nullable: true } }, { fks: { item: 'catalog.products' } })],
            bindings: { catalog: 'catalog' },
        },
    ]);
    return { catalog: db.members['catalog']!, orders: db.members['orders']!, rdb: db.rdb };
}

export async function poll(fn: () => boolean, timeoutMs = 2000): Promise<void> {
    const start = Date.now();
    while (!fn()) {
        if (Date.now() - start > timeoutMs) throw new Error('poll timed out');
        await new Promise((r) => setTimeout(r, 10));
    }
}

// BidirectionalTarget that can stall apply() so stop() can be shown to wait
// for an in-flight cycle before close().
class DelayCloseTarget implements BidirectionalTarget {
    holdApplies = false;
    applyStarted = false;
    applyFinished = false;
    closeCalls = 0;
    private releaseApply: () => void = () => undefined;
    private readonly applyGate = new Promise<void>((resolve) => { this.releaseApply = resolve; });

    constructor(private readonly inner: MemoryTarget) {}

    release(): void { this.releaseApply(); }

    async apply(
        groupId: B64Hash, schemaActions: SchemaAction[], rowActions: RowAction[],
        checkpoint: Version, events?: OpEvent[], expectFrom?: Version | null,
    ): Promise<void> {
        if (this.holdApplies) {
            this.applyStarted = true;
            await this.applyGate;
        }
        await this.inner.apply(groupId, schemaActions, rowActions, checkpoint, events, expectFrom);
        if (this.holdApplies) this.applyFinished = true;
    }

    getCheckpoint(groupId: B64Hash): Promise<Version | undefined> {
        return this.inner.getCheckpoint(groupId);
    }
    hasPendingChanges(): Promise<boolean> { return this.inner.hasPendingChanges(); }
    writeRecord(id: CapturedChangeId, record: ChangeRecord): Promise<void> { return this.inner.writeRecord(id, record); }
    recordEndObserve(groupId: B64Hash, hash: B64Hash): Promise<void> { return this.inner.recordEndObserve(groupId, hash); }
    getEndObserves(groupId: B64Hash): Promise<B64Hash[]> { return this.inner.getEndObserves(groupId); }
    drainChanges(): Promise<CapturedBatch> { return this.inner.drainChanges(); }
    resolveRow(table: string, localId: number): Promise<SyncMapping | undefined> {
        return this.inner.resolveRow(table, localId);
    }
    commitIngest(settle: IngestSettle): Promise<void> { return this.inner.commitIngest(settle); }
    drainOpEvents(opts?: OpEventQuery | number): Promise<StoredOpEvent[]> {
        return this.inner.drainOpEvents(opts);
    }
    close(): void { this.closeCalls += 1; }
}

// A single-group RDb whose `comments` table carries a local FK into `posts`, so
// a dangling-FK local insert produces a deterministic ingestion failure.
async function makeForum(ctx: RContext) {
    const db = await makeDatabase(ctx, 'forum-db', [{
        name: 'forum',
        tables: [
            open('posts', { title: { type: 'string' } }),
            open('comments', { body: { type: 'string' }, post: { type: 'string', nullable: true } }, { fks: { post: 'posts' } }),
        ],
    }]);
    return { forum: db.members['forum']!, rdb: db.rdb, db };
}

// A single-group RDb reproducing a p2p concurrency void: an `items` insert is
// gated on a `grant` cap; a CONCURRENT cap delete (sibling of the insert's
// parent) leaves the insert accepted at write time but voided at the merged
// head. Mirrors the rdb-level OPDELTA01 barrier, but driven through projection.
async function makeConcurrency(ctx: RContext) {
    const db = await makeDatabase(ctx, 'perm-db', [{
        name: 'perm',
        tables: [
            open('caps', { label: { type: 'string', pub: true } }, { concurrentDeletes: true }),
            open('items', { name: { type: 'string' } },
                { restrictions: [{ on: 'insert', rule: { p: 'exists', table: 'caps', where: { label: 'grant' } } }] }),
        ],
    }]);
    return { g: db.members['perm']!, rdb: db.rdb };
}

export const projectionTests = {
    title: '[RDBPROJ] rdb_projection replica-wide supervisor',
    tests: [
        {
            name: '[RDBPROJ01] group-qualified tables + cross-group FK id resolution across a shared target',
            invoke: async () => {
                const ctx = newCtx();
                const { catalog, orders, rdb } = await makeCatalogAndOrders(ctx);

                // A product in catalog; observe it from orders so the cross-group
                // FK target is live; then an order referencing it.
                const products = await catalog.group.getTable('products');
                await products.insert('p1', { title: 'Widget' });
                const p1 = deriveRowId('p1');
                await orders.group.observe('catalog', await frontier(catalog.group));

                const ordersTable = await orders.group.getTable('orders');
                await ordersTable.insert('o1', { item: p1 });
                const o1 = deriveRowId('o1');

                const target = new MemoryTarget();
                const projection = await RdbProjection.open(rdb, ctx, target);
                try {
                    // Group-qualified names, no collisions.
                    assertTrue(target.hasTable('catalog_products'), 'catalog.products -> catalog_products');
                    assertTrue(target.hasTable('orders_orders'), 'orders.orders -> orders_orders');

                    // The order's cross-group FK projects as an integer id companion...
                    const types = target.columnTypes('orders_orders');
                    assertEquals(types?.item_id, 'integer', 'cross-group FK is an integer <col>_id (co-projected)');
                    assertEquals(types?.item_row_hash, undefined, 'no row_hash passthrough for a co-projected ref');

                    // ...whose VALUE is the product's serial id in the shared store.
                    const productSerial = target.syncId('catalog_products', p1);
                    assertTrue(productSerial !== undefined, 'the product has a serial id');
                    const orderRow = target.getRowByRowId('orders_orders', o1);
                    assertTrue(orderRow !== undefined, 'the order row is materialized');
                    assertEquals(orderRow!.values.item_id, productSerial, 'order.item_id resolves to the product serial id');
                } finally {
                    await projection.stop();
                }
            },
        },
        {
            name: '[RDBPROJ02] reactive: a product added after open re-materializes without an explicit sync',
            invoke: async () => {
                const ctx = newCtx();
                const { catalog, rdb } = await makeCatalogAndOrders(ctx);

                const target = new MemoryTarget();
                const projection = await RdbProjection.open(rdb, ctx, target, { debounceMs: 10 });
                try {
                    assertEquals(target.getRowIds('catalog_products').length, 0, 'no products before any insert');

                    const products = await catalog.group.getTable('products');
                    await products.insert('p1', { title: 'Widget' });
                    const p1 = deriveRowId('p1');

                    // The group.subscribe trigger fires a debounced sync; wait for it.
                    await poll(() => target.getRowByRowId('catalog_products', p1) !== undefined);
                    assertEquals(target.getRowByRowId('catalog_products', p1)!.values.title, 'Widget',
                        'the new product materialized reactively');
                } finally {
                    await projection.stop();
                }
            },
        },
        {
            name: '[RDBPROJ03] explicit sync() is idempotent and reports member group ids',
            invoke: async () => {
                const ctx = newCtx();
                const { catalog, orders, rdb } = await makeCatalogAndOrders(ctx);
                const products = await catalog.group.getTable('products');
                await products.insert('p1', { title: 'Widget' });

                const target = new MemoryTarget();
                let applyCount = 0;
                const origApply = target.apply.bind(target);
                target.apply = async (g, s, r, c, e, from) => {
                    applyCount++;
                    return origApply(g, s, r, c, e, from);
                };
                const projection = await RdbProjection.open(rdb, ctx, target);
                try {
                    const ids = projection.memberGroupIds().sort();
                    assertEquals(ids.length, 2, 'both member groups in scope');
                    assertEquals(ids.includes(catalog.group.getId()) && ids.includes(orders.group.getId()), true,
                        'scope contains catalog + orders');

                    const before = target.getRowIds('catalog_products').length;
                    const appliesAfterOpen = applyCount;
                    await projection.sync();   // no intervening rdb change
                    assertEquals(target.getRowIds('catalog_products').length, before, 're-sync is idempotent');
                    assertEquals(applyCount, appliesAfterOpen, 'idle re-sync does not apply');
                } finally {
                    await projection.stop();
                }
            },
        },
        {
            name: '[RDBPROJ04] push channel: an ingestion failure is delivered via onOpEvents (ingestion always passes the author filter)',
            invoke: async () => {
                const ctx = newCtx();
                const { forum, rdb } = await makeForum(ctx);

                const target = new MemoryTarget({ captureChanges: true });
                const received: OpEvent[] = [];
                // eventAuthors: [] would suppress EVERY concurrency event, yet
                // ingestion failures must still be delivered.
                const projection = await RdbProjection.open(rdb, ctx, target, {
                    writer: forum.admin,
                    eventAuthors: [],
                    onOpEvents: (events) => { received.push(...events); },
                });
                try {
                    // A local comment pointing at a non-existent post: ingestion
                    // rejects it, records an op-event, and reverts the orphan.
                    target.localInsert('forum_comments', { body: 'orphan', post_id: 9999 });
                    await projection.sync();

                    assertEquals(received.length, 1, 'exactly one op-event pushed');
                    assertEquals(received[0].origin, 'ingestion', 'it is an ingestion failure');
                    assertEquals(received[0].direction, 'failure', 'direction failure');
                    assertEquals(received[0].table, 'forum_comments', 'names the group-qualified target table');
                } finally {
                    await projection.stop();
                }
            },
        },
        {
            name: '[RDBPROJ05] apply() logs concurrency void+reinstate to the op-event log; the author filter gates the push',
            invoke: async () => {
                const target = new MemoryTarget();
                const g = 'GROUP' as unknown as B64Hash;
                const v = new Set(['V1']) as unknown as Version;
                const voided: OpEvent = { origin: 'concurrency', direction: 'void', groupId: g, opHash: 'OP1', kind: 'update', author: 'AUTHOR_A' };
                const reinstated: OpEvent = { origin: 'concurrency', direction: 'reinstate', groupId: g, opHash: 'OP1', kind: 'update', author: 'AUTHOR_A' };

                // A projection apply carries the flips in the SAME call as the delta;
                // both directions land in the durable log (idempotent by op+dir).
                await target.apply(g, [], [], v, [voided, reinstated]);
                const stored = await target.drainOpEvents();
                assertEquals(stored.length, 2, 'both a void and a later reinstate of the same op are logged');
                assertEquals(stored[0].event.direction, 'void', 'void first');
                assertEquals(stored[1].event.direction, 'reinstate', 'reinstate second');

                // The author filter: 'all' (default) and a matching allow-list pass;
                // a non-matching allow-list suppresses a concurrency event.
                assertEquals(opEventPushable(voided, 'all'), true, "'all' passes a concurrency event");
                assertEquals(opEventPushable(voided, ['AUTHOR_A']), true, 'a matching author passes');
                assertEquals(opEventPushable(voided, ['AUTHOR_B']), false, 'a non-matching author is suppressed');
                assertEquals(opEventPushable({ ...voided, origin: 'ingestion' }, ['AUTHOR_B']), true,
                    'an ingestion event ALWAYS passes, regardless of the allow-list');
            },
        },
        {
            name: '[RDBPROJ06] a real concurrency void flows projectGroup -> op-event log -> onOpEvents (op hash only, resolvable via loadEntry)',
            invoke: async () => {
                const ctx = newCtx();
                const { g, rdb } = await makeConcurrency(ctx);
                const caps = await g.group.getTable('caps');
                const items = await g.group.getTable('items');

                // Grant the cap, then project up to that horizon: the initial
                // checkpoint becomes `base` (cap live, no items).
                await caps.insert('c-1', { label: 'grant' });

                const target = new MemoryTarget();
                const received: OpEvent[] = [];
                const projection = await RdbProjection.open(rdb, ctx, target, {
                    eventAuthors: 'all',
                    onOpEvents: (events) => { received.push(...events); },
                });
                try {
                    const base = await frontier(g.group);

                    // Concurrent siblings off `base`: revoke the cap AND insert the
                    // gated item. The insert is valid at its parent (cap still
                    // live) but the merged head sees the revoke and voids it.
                    await caps.delete(deriveRowId('c-1'), undefined, base);
                    const insertHash = await items.insert('i-1', { name: 'thing' }, undefined, base);

                    await projection.sync();

                    const voids = received.filter((e) => e.origin === 'concurrency' && e.direction === 'void');
                    assertEquals(voids.length, 1, 'exactly one concurrency void pushed');
                    assertEquals(voids[0].opHash, insertHash, 'the event carries the real op id (bundle/entry hash)');
                    assertEquals(voids[0].op, undefined, 'a concurrency event stores only the hash (op is fetchable)');
                    assertEquals(voids[0].kind, 'insert', 'the voided op kind');
                    assertEquals(voids[0].reason?.source, 'void', 'a concurrency reason is a structured void detail');
                    if (voids[0].reason?.source === 'void') {
                        assertEquals(voids[0].reason.detail.kind, 'restriction', 'the void was a restriction failure');
                    }

                    // The hash resolves to the real appended op in the DAG.
                    const entry = await (await g.group.getScopedDag()).loadEntry(insertHash);
                    assertTrue(entry !== undefined, 'opHash resolves via loadEntry');

                    // The voided insert never materializes in the target.
                    assertEquals(target.getRowIds('perm_items').length, 0, 'voided row is not projected');
                } finally {
                    await projection.stop();
                }
            },
        },
        {
            name: '[RDBPROJ07] stop() waits for an in-flight reactive apply before target.close()',
            invoke: async () => {
                const ctx = newCtx();
                const { catalog, rdb } = await makeCatalogAndOrders(ctx);
                const target = new DelayCloseTarget(new MemoryTarget());
                const projection = await RdbProjection.open(rdb, ctx, target, { debounceMs: 10 });
                try {
                    target.holdApplies = true;
                    const products = await catalog.group.getTable('products');
                    await products.insert('p1', { title: 'Widget' });
                    await poll(() => target.applyStarted);

                    const stopping = projection.stop();
                    const raced = await Promise.race([
                        stopping.then(() => 'stop' as const),
                        new Promise<'timeout'>((resolve) => setTimeout(() => resolve('timeout'), 50)),
                    ]);
                    assertEquals(raced, 'timeout', 'stop does not resolve while apply is in flight');
                    assertEquals(target.closeCalls, 0, 'close waits for apply');
                    assertEquals(target.applyFinished, false, 'apply is still held');

                    target.release();
                    await stopping;
                    assertEquals(target.applyFinished, true, 'apply finished before close');
                    assertEquals(target.closeCalls, 1, 'close ran once after apply');

                    let threw = false;
                    try {
                        await projection.sync();
                    } catch (e) {
                        threw = e instanceof Error && e.message === 'projection is stopped';
                    }
                    assertTrue(threw, 'sync() after stop throws');
                } finally {
                    target.release();
                    await projection.stop();
                }
            },
        },
        {
            name: '[RDBPROJ08] a failed open() still closes the target',
            invoke: async () => {
                const ctx = newCtx();
                const { rdb } = await makeCatalogAndOrders(ctx);
                const inner = new MemoryTarget();
                let closeCalls = 0;
                inner.apply = async () => { throw new Error('nope'); };
                const target = Object.assign(inner, { close: () => { closeCalls += 1; } });

                let threw = false;
                try {
                    await RdbProjection.open(rdb, ctx, target);
                } catch (e) {
                    threw = e instanceof Error && e.message === 'nope';
                }
                assertTrue(threw, 'open rethrows the initial sync failure');
                assertEquals(closeCalls, 1, 'failed open closes the target');
            },
        },
        {
            name: '[RDBPROJ09] opEvents pages with explicit order; omitted order is always asc',
            invoke: async () => {
                const target = new MemoryTarget();
                const g = 'GROUP' as unknown as B64Hash;
                const v = new Set(['V1']) as unknown as Version;
                const events: OpEvent[] = [1, 2, 3, 4, 5].map((i) => ({
                    origin: 'concurrency', direction: 'void', groupId: g, opHash: `OP${i}`, kind: 'update',
                }));
                await target.apply(g, [], [], v, events);

                const ascPage = await target.drainOpEvents({ limit: 2 });
                assertEquals(ascPage.length, 2, 'asc page size');
                assertEquals(ascPage[0].event.opHash, 'OP1', 'omitted order is asc (first)');
                assertEquals(ascPage[1].event.opHash, 'OP2', 'omitted order is asc (second)');
                const descPage = await target.drainOpEvents({ limit: 2, order: 'desc' });
                assertEquals(descPage.length, 2, 'desc page size');
                assertEquals(descPage[0].event.opHash, 'OP5', 'desc returns newest first');
                assertEquals(descPage[1].event.opHash, 'OP4', 'desc second is next-newest');

                const low = await target.drainOpEvents({ order: 'asc', limit: 1 });
                const high = await target.drainOpEvents({ order: 'desc', limit: 1 });
                assertEquals(low[0]?.id, 1, 'asc limit 1 is the low id');
                assertEquals(high[0]?.id, 5, 'desc limit 1 is the high id');

                const mid = await target.drainOpEvents({ afterId: 2, limit: 2, order: 'asc' });
                assertEquals(mid.length, 2, 'mid page size');
                assertEquals(mid[0].id, 3, 'afterId is exclusive; first is 3');
                assertEquals(mid[1].id, 4, 'asc pages forward to 4');

                const older = await target.drainOpEvents({ beforeId: 5, limit: 2, order: 'desc' });
                assertEquals(older.length, 2, 'older page size');
                assertEquals(older[0].id, 4, 'beforeId is exclusive; desc starts at 4');
                assertEquals(older[1].id, 3, 'desc continues to 3');

                const window = await target.drainOpEvents({ afterId: 1, beforeId: 5, order: 'asc' });
                assertEquals(window.length, 3, 'window size');
                assertEquals(window[0].id, 2, 'window after 1');
                assertEquals(window[2].id, 4, 'window before 5');
            },
        },
        {
            name: '[RDBPROJ10] a pre-seeded op-event log is not replayed on open({ onOpEvents })',
            invoke: async () => {
                const ctx = newCtx();
                const { rdb } = await makeCatalogAndOrders(ctx);
                const target = new MemoryTarget();
                const g = 'SEEDED' as unknown as B64Hash;
                const seeded: OpEvent = {
                    origin: 'concurrency', direction: 'void', groupId: g, opHash: 'OLD', kind: 'update',
                };
                await target.apply(g, [], [], new Set(['V1']) as unknown as Version, [seeded]);

                const received: OpEvent[] = [];
                const projection = await RdbProjection.open(rdb, ctx, target, {
                    eventAuthors: 'all',
                    onOpEvents: (ev) => { received.push(...ev); },
                });
                try {
                    assertEquals(received.length, 0, 'historical events are not pushed on open');
                    const leftover = await projection.opEvents({ order: 'asc' });
                    assertTrue(leftover.some((s) => s.event.opHash === 'OLD'),
                        'inspect still returns the seeded event');
                } finally {
                    await projection.stop();
                }
            },
        },
        {
            name: '[RDBPROJ11] subscribe first, then inspect leftover below the live cursor',
            invoke: async () => {
                const ctx = newCtx();
                const { forum, rdb } = await makeForum(ctx);
                const target = new MemoryTarget({ captureChanges: true });
                const g = 'SEEDED' as unknown as B64Hash;
                const seeded: OpEvent = {
                    origin: 'concurrency', direction: 'void', groupId: g, opHash: 'OLD', kind: 'update',
                };
                await target.apply(g, [], [], new Set(['V1']) as unknown as Version, [seeded]);

                const live: OpEvent[] = [];
                const projection = await RdbProjection.open(rdb, ctx, target, { writer: forum.admin });
                try {
                    await projection.subscribeOpEvents((ev) => { live.push(...ev); });
                    const leftover = await projection.opEvents({ afterId: 0, order: 'asc' });
                    assertTrue(leftover.some((s) => s.event.opHash === 'OLD'),
                        'inspect returns leftover below the live cursor');
                    assertEquals(live.length, 0, 'subscribe after open does not dump history');

                    target.localInsert('forum_comments', { body: 'orphan', post_id: 9999 });
                    await projection.sync();
                    assertEquals(live.length, 1, 'a later ingestion failure is streamed');
                    assertEquals(live[0].origin, 'ingestion', 'the live event is the new failure');
                    assertTrue(!live.some((e) => e.opHash === 'OLD'), 'the seeded event is not streamed');
                } finally {
                    await projection.stop();
                }
            },
        },
        {
            name: '[RDBPROJ12] reconcileIndexes across groups: group-qualified tables, the same name in two groups, FK companions',
            invoke: async () => {
                const ctx = newCtx();
                const { catalog, orders, rdb } = await makeCatalogAndOrders(ctx);
                const target = new MemoryTarget();
                const projection = await RdbProjection.open(rdb, ctx, target);
                try {
                    const report = await projection.reconcileIndexes({
                        indexes: [
                            { name: 'by_x', group: 'catalog', table: 'products', columns: ['title'] },
                            { name: 'by_x', group: 'orders', table: 'orders', columns: ['item', '@author'] },
                        ],
                    });
                    assertEquals(report.status, 'installed', 'installed over both members');
                    assertEquals(report.pending.length, 0, 'nothing pending');

                    const state = await target.getIndexState();
                    const byTable = new Map(state.materialized.map((m) => [m.table, m]));
                    assertEquals([...byTable.keys()].sort().join(','), 'catalog_products,orders_orders',
                        'each group\'s index lands on its group-qualified table');
                    assertEquals(byTable.get('catalog_products')!.groupId, catalog.group.getId(), 'catalog record group');
                    assertEquals(byTable.get('orders_orders')!.groupId, orders.group.getId(), 'orders record group');
                    assertEquals(byTable.get('orders_orders')!.columns.map((c) => c.target).join(','), 'item_id,author_key_id',
                        'cross-group FK resolves to its co-projected id companion');

                    // A later sync keeps the installed spec; nothing is rebuilt.
                    await catalog.group.getTable('products').then((t) => t.insert('p1', { title: 'W' }));
                    await projection.sync();
                    assertEquals((await target.getIndexState()).materialized.length, 2, 'sync leaves the indexes in place');
                    assertEquals((await projection.reconcileIndexes({
                        indexes: [
                            { name: 'by_x', group: 'catalog', table: 'products', columns: ['title'] },
                            { name: 'by_x', group: 'orders', table: 'orders', columns: ['item', '@author'] },
                        ],
                    })).status, 'unchanged', 're-running the same spec is a no-op');
                } finally {
                    await projection.stop();
                }
            },
        },
        {
            name: '[RDBPROJ13] a declaration for a group not in the database is pending, then built when the group joins',
            invoke: async () => {
                const ctx = newCtx();
                const { rdb, db } = await makeForum(ctx);
                const target = new MemoryTarget();
                const projection = await RdbProjection.open(rdb, ctx, target, { debounceMs: 10 });
                try {
                    const report = await projection.reconcileIndexes({
                        indexes: [
                            { name: 'by_title', group: 'forum', table: 'posts', columns: ['title'] },
                            { name: 'by_body', group: 'late', table: 'notes', columns: ['body'] },
                        ],
                    });
                    assertEquals(report.status, 'installed', 'installed despite the absent group');
                    assertEquals(report.pending.map((p) => `${p.group}:${p.missing.join(',')}`).join(';'), "late:group 'late'",
                        'the absent group is reported pending');
                    assertEquals((await target.getIndexState()).materialized.map((m) => m.table).join(','), 'forum_posts',
                        'only the present group is indexed');

                    await addGroups(ctx, db, '1.1.0', [{ name: 'late', tables: [open('notes', { body: { type: 'string' } })] }]);
                    let tables: string[] = [];
                    await poll(() => {
                        void target.getIndexState().then((s) => { tables = s.materialized.map((m) => m.table).sort(); });
                        return tables.includes('late_notes');
                    });
                    assertEquals(tables.join(','), 'forum_posts,late_notes',
                        'the joining group is built with the installed spec by its initial projection');
                } finally {
                    await projection.stop();
                }
                await expectRejects(() => projection.reconcileIndexes({ indexes: [] }), 'stopped',
                    'reconcile after stop is refused');
            },
        },
        {
            name: '[RDBPROJ14] tableMaps remaps cross-group FK projection and bidirectional ingestion',
            invoke: async () => {
                const ctx = newCtx();
                const { rdb, members } = await makeDatabase(ctx, 'proj-tablemaps', [
                    {
                        name: 'blog',
                        tables: [
                            open('posts', { title: { type: 'string' } }),
                            open('photos', { url: { type: 'string' } }),
                        ],
                    },
                    {
                        name: 'post_comments',
                        tables: [open('comments', { item: { type: 'string' }, body: { type: 'string' } }, { fks: { item: 'target.subject' } })],
                        bindings: { target: 'blog' },
                        tableMaps: { target: { subject: 'posts' } },
                    },
                    {
                        name: 'photo_comments',
                        tables: [open('comments', { item: { type: 'string' }, body: { type: 'string' } }, { fks: { item: 'target.subject' } })],
                        bindings: { target: 'blog' },
                        tableMaps: { target: { subject: 'photos' } },
                    },
                ]);

                const posts = await members['blog'].group.getTable('posts');
                const photos = await members['blog'].group.getTable('photos');
                await posts.insert('p1', { title: 'First Post' });
                await photos.insert('ph1', { url: 'first.jpg' });
                const blogFrontier = await (await members['blog'].group.getScopedDag()).getFrontier();
                await members['post_comments'].group.observe('target', blogFrontier);
                await members['photo_comments'].group.observe('target', blogFrontier);

                const pc = await members['post_comments'].group.getTable('comments');
                await pc.insert('c1', { item: deriveRowId('p1'), body: 'On post' });

                const target = new MemoryTarget({ captureChanges: true });
                const projection = await RdbProjection.open(rdb, ctx, target, { writer: members['blog'].admin });
                try {
                    const postSerial = target.syncId('blog_posts', deriveRowId('p1'));
                    const photoSerial = target.syncId('blog_photos', deriveRowId('ph1'));
                    assertTrue(postSerial !== undefined && photoSerial !== undefined, 'serial ids assigned');
                    const pcRow = target.getRowByRowId('post_comments_comments', deriveRowId('c1'));
                    assertTrue(pcRow !== undefined, 'post comment projected');
                    assertEquals(pcRow!.values['item_id'], postSerial, 'remapped FK target.subject -> blog_posts resolved to serial id');

                    // Local insert into photo_comments_comments using blog_photos serial id ingests back into Rdb
                    target.localInsert('photo_comments_comments', { item_id: photoSerial!, body: 'On photo' });
                    await projection.sync();

                    const phcView = await (await members['photo_comments'].group.getTable('comments')).getView();
                    const liveIds = await phcView.liveRowIds();
                    assertEquals(liveIds.length, 1, 'ingested photo comment is live in Rdb');
                    const row = await phcView.getRow(liveIds[0]);
                    assertEquals(row?.values['item'], deriveRowId('ph1'), 'ingested FK reverse-resolved to photo rowId');
                } finally {
                    await projection.stop();
                }
            },
        },
        {
            name: '[RDBPROJ15] a table a schema change adds after the projection opened gets its group prefix: in its name, as the target of a cross-group FK, and in ingestion',
            invoke: async () => {
                const ctx = newCtx();
                const { catalog, orders, rdb } = await makeCatalogAndOrders(ctx);
                const target = new MemoryTarget({ captureChanges: true });
                const projection = await RdbProjection.open(rdb, ctx, target, { debounceMs: 0, writer: catalog.admin });
                try {
                    await catalog.schema.updateSchema([{ rule: 'add-table', def: open('extra', { note: { type: 'string' } }) }], catalog.admin, 'add extra');
                    await catalog.group.deploy(await (await catalog.schema.getScopedDag()).getFrontier());
                    await orders.schema.updateSchema([{ rule: 'add-table',
                        def: open('notes', { ref: { type: 'string', nullable: true } }, { fks: { ref: 'catalog.extra' } }) }], orders.admin, 'add notes');
                    await orders.group.deploy(await (await orders.schema.getScopedDag()).getFrontier());
                    await (await catalog.group.getTable('extra')).insert('e1', { note: 'n' });
                    await orders.group.observe('catalog', await frontier(catalog.group));
                    await (await orders.group.getTable('notes')).insert('n1', { ref: deriveRowId('e1') });
                    await projection.sync();

                    const tables = target.listTables();
                    assertTrue(tables.includes('catalog_extra') && tables.includes('orders_notes'),
                        `the new tables are projected with their group prefix, got: ${tables.join(', ')}`);
                    assertTrue(!tables.includes('extra') && !tables.includes('notes'), 'and not under their bare names');
                    const fkColumns = Object.keys(target.columnTypes('orders_notes') ?? {});
                    assertTrue(fkColumns.includes('ref_id') && !fkColumns.includes('ref_row_hash'),
                        `an FK into a foreign table added later is co-projected as an id, got: ${fkColumns.join(', ')}`);
                    const extraId = target.syncId('catalog_extra', deriveRowId('e1'));
                    assertTrue(extraId !== undefined, 'the foreign row is projected');
                    assertEquals(target.getRowByRowId('orders_notes', deriveRowId('n1'))?.values['ref_id'], extraId,
                        'and the FK resolves to its local id');

                    target.localInsert('catalog_extra', { note: 'local' });
                    const results = await projection.sync();
                    assertEquals(results.get(catalog.group.getId())?.accepted, 1, 'a local insert into the new table is ingested');
                    const view = await (await catalog.group.getTable('extra')).getView();
                    assertEquals((await view.liveRowIds()).length, 2, 'into its rdb table');
                } finally {
                    await projection.stop();
                }
            },
        },
        {
            name: '[RDBPROJ28] a voided bundle reaches the snapshots of the queries showing its rows, and not a query showing a row with the same local id in another table',
            invoke: async () => {
                const ctx = newCtx();
                const db = await makeDatabase(ctx, 'perm-db', [{
                    name: 'perm',
                    tables: [
                        open('caps', { label: { type: 'string', pub: true } }, { concurrentDeletes: true }),
                        open('items', { name: { type: 'string' } },
                            { restrictions: [{ on: 'insert', rule: { p: 'exists', table: 'caps', where: { label: 'grant' } } }] }),
                        open('notes', { body: { type: 'string' } }),
                    ],
                }]);
                const g = db.members['perm']!;
                const caps = await g.group.getTable('caps');
                await caps.insert('c-1', { label: 'grant' });
                const projection = await RdbProjection.open(db.rdb, ctx, new MemoryTarget());
                try {
                    const base = await frontier(g.group);
                    // One bundle writes an item, which the cap gates, and a note.
                    const insert = (uuid: string, values: { [column: string]: string }) =>
                        ({ action: 'insert' as const, rowId: deriveRowId(uuid), uuid, values });
                    const bundle = await g.group.bundle([
                        { table: 'items', op: insert('i-1', { name: 'one' }) },
                        { table: 'notes', op: insert('n-1', { body: 'note' }) },
                    ]);
                    await projection.sync();

                    const one = (table: string) => projection.monitor(projection.selectFrom(table)) as QuerySubscription<ProjectedRow[]>;
                    const subs = {
                        items: one('perm_items'),
                        notes: one('perm_notes'),
                        caps: one('perm_caps'),
                        set: projection.monitor({ items: projection.selectFrom('perm_items'), notes: projection.selectFrom('perm_notes') }),
                    };
                    // A handle is live while subscribed, so subscribe before reading it.
                    const seen: { [name: string]: OpEvent[] } = { items: [], notes: [], caps: [], set: [] };
                    for (const [name, sub] of Object.entries(subs)) {
                        sub.subscribe(() => { seen[name]!.push(...sub.getSnapshot().events); });
                    }
                    await Promise.all(Object.values(subs).map((sub) => sub.whenReady()));
                    const ids = (sub: QuerySubscription<ProjectedRow[]>) => sub.getSnapshot().data.map((row) => row.id).join(',');
                    assertEquals(`${ids(subs.items)} ${ids(subs.notes)} ${ids(subs.caps)}`, '1 1 1', 'each table shows its row 1');

                    // A revoke concurrent with the bundle deletes the cap and voids the bundle.
                    await caps.delete(deriveRowId('c-1'), undefined, base);
                    await projection.sync();
                    await poll(() => `${ids(subs.items)}|${ids(subs.notes)}|${ids(subs.caps)}` === '||');

                    const brief = (events: OpEvent[]) => events.map((e) => `${e.direction} ${e.kind} ${e.opHash === bundle}`).join('; ');
                    assertEquals(brief(seen.items!), 'void bundle true', 'the items query gets the void with its row gone');
                    assertEquals(brief(seen.notes!), 'void bundle true', 'and so does the notes query');
                    assertEquals(brief(seen.set!), 'void bundle true', 'the set showing both gets it once');
                    assertEquals(JSON.stringify(seen.items![0]!.writes?.map((w) => `${w.table} ${w.localId}`).sort()),
                        JSON.stringify(['perm_items 1', 'perm_notes 1']), 'the event names each row by its table and local id');
                    assertEquals(seen.caps!.length, 0, 'the caps query, whose row 1 the revoke deleted, gets nothing: the bundle wrote no cap');
                } finally {
                    await projection.stop();
                }
            },
        },
        {
            name: '[RDBPROJ29] a refused local write reaches the snapshots of the queries showing its row, a query set among them, and not a query showing a row with the same local id in another table',
            invoke: async () => {
                const ctx = newCtx();
                const { forum, rdb } = await makeForum(ctx);
                await (await forum.group.getTable('posts')).insert('p1', { title: 'first' });
                const target = new MemoryTarget({ captureChanges: true });
                const projection = await RdbProjection.open(rdb, ctx, target, { writer: forum.admin });
                try {
                    const one = (table: string) => projection.monitor(projection.selectFrom(table)) as QuerySubscription<ProjectedRow[]>;
                    const subs = {
                        posts: one('forum_posts'),
                        comments: one('forum_comments'),
                        set: projection.monitor({ posts: projection.selectFrom('forum_posts'), comments: projection.selectFrom('forum_comments') }),
                    };
                    const seen: { [name: string]: OpEvent[] } = { posts: [], comments: [], set: [] };
                    for (const [name, sub] of Object.entries(subs)) {
                        sub.subscribe(() => { seen[name]!.push(...sub.getSnapshot().events); });
                    }
                    await Promise.all(Object.values(subs).map((sub) => sub.whenReady()));

                    // A comment on a post that isn't there: it shows at once, as row 1 of comments.
                    const local = target.localInsert('forum_comments', { body: 'orphan', post_id: 9999 });
                    await poll(() => subs.comments.getSnapshot().data.length === 1);
                    assertEquals(`${local} ${subs.posts.getSnapshot().data[0]?.id}`, '1 1', 'the comment and the post are each row 1 of their table');

                    // Ingestion refuses it: the settle removes the row and logs the failure.
                    await projection.sync();
                    await poll(() => subs.comments.getSnapshot().data.length === 0);
                    const brief = (events: OpEvent[]) => events.map((e) => `${e.direction} ${e.table} ${e.localId}`).join('; ');
                    assertEquals(brief(seen.comments!), 'failure forum_comments 1', 'the comments query gets the failure as the row goes');
                    assertEquals(brief(seen.set!), 'failure forum_comments 1', 'and so does the set');
                    assertEquals(seen.posts!.length, 0, 'the posts query, which shows post 1, gets nothing');
                } finally {
                    await projection.stop();
                }
            },
        },
        {
            name: '[RDBPROJ30] a refused local delete brings its row back, and its failure arrives with the snapshot that shows the row again',
            invoke: async () => {
                const ctx = newCtx();
                const db = await makeDatabase(ctx, 'keep-db', [{
                    name: 'keep',
                    tables: [open('pins', { label: { type: 'string' } }, {
                        restrictions: [
                            { on: 'insert', rule: { p: 'true' } }, { on: 'update', rule: { p: 'true' } }, { on: 'delete', rule: { p: 'false' } },
                        ],
                    })],
                }]);
                const keep = db.members['keep']!;
                await (await keep.group.getTable('pins')).insert('p1', { label: 'kept' });
                const target = new MemoryTarget({ captureChanges: true });
                const projection = await RdbProjection.open(db.rdb, ctx, target, { writer: keep.admin });
                try {
                    const pins = projection.monitor(projection.selectFrom('keep_pins')) as QuerySubscription<ProjectedRow[]>;
                    // Subscribed from the start, and recording after the first result.
                    const delivered: { ids: string; events: string }[] = [];
                    let recording = false;
                    pins.subscribe(() => {
                        if (!recording) return;
                        const snap = pins.getSnapshot();
                        delivered.push({
                            ids: snap.data.map((row) => row.id).join(','),
                            events: snap.events.map((e) => `${e.direction} ${e.kind} ${e.table} ${e.localId}`).join('; '),
                        });
                    });
                    const id = (await pins.whenReady()).data[0]!.id;
                    recording = true;

                    // The delete shows at once.
                    target.localDelete('keep_pins', id);
                    await poll(() => pins.getSnapshot().data.length === 0);
                    // Ingestion refuses it: the settle puts the row back and logs the failure.
                    await projection.sync();
                    await poll(() => pins.getSnapshot().data.length === 1);
                    assertEquals(JSON.stringify(delivered), JSON.stringify([
                        { ids: '', events: '' },
                        { ids: `${id}`, events: `failure delete keep_pins ${id}` },
                    ]), 'the row goes with no event, then comes back under its id with the failure');
                } finally {
                    await projection.stop();
                }
            },
        },
        {
            name: '[RDBPROJ43] onOpEvents applies eventAuthors: a flip by an author not listed is dropped, an ingestion failure always passes, and a batch the filter empties calls nothing',
            invoke: async () => {
                const ctx = newCtx();
                const { rdb } = await makeCatalogAndOrders(ctx);
                const target = new MemoryTarget();
                const projection = await RdbProjection.open(rdb, ctx, target, { eventAuthors: ['AUTHOR_A' as KeyId] });
                const batches: string[][] = [];
                const stop = projection.onOpEvents((events) => { batches.push(events.map((event) => event.opHash)); });
                const g = 'G' as unknown as B64Hash;
                const flip = (opHash: string, author: string): OpEvent =>
                    ({ origin: 'concurrency', direction: 'void', groupId: g, opHash, kind: 'update', author: author as KeyId });
                const failure: OpEvent = { origin: 'ingestion', direction: 'failure', groupId: g, opHash: 'F1', kind: 'insert' };
                try {
                    await sleep(10);
                    await target.apply(g, [], [], new Set(['V1']) as unknown as Version, [flip('A1', 'AUTHOR_A'), flip('B1', 'AUTHOR_B')]);
                    await target.apply(g, [], [], new Set(['V2']) as unknown as Version, [flip('B2', 'AUTHOR_B')]);
                    await target.apply(g, [], [], new Set(['V3']) as unknown as Version, [failure]);
                    await poll(() => batches.length >= 2);
                    await sleep(30);
                    assertEquals(JSON.stringify(batches), JSON.stringify([['A1'], ['F1']]),
                        "A's flip passes and B's are dropped, so B's own batch calls nothing; the failure passes");
                } finally {
                    stop();
                    await projection.stop();
                }
            },
        },
        {
            name: "[RDBPROJ44] open({ onOpEvents }) delivers the refusal its first sync makes, and not the log's backlog, also when the target reads the log's end slowly",
            invoke: async () => {
                const ctx = newCtx();
                const { forum, rdb } = await makeForum(ctx);
                const memory = new MemoryTarget({ captureChanges: true });
                // A first projection makes the tables and leaves a refusal in
                // the log: the backlog.
                const first = await RdbProjection.open(rdb, ctx, memory, { writer: forum.admin });
                memory.localInsert('forum_comments', { body: 'old orphan', post_id: 9999 });
                await first.sync();
                await first.stop();
                assertEquals((await memory.drainOpEvents()).length, 1, 'the backlog holds one refusal');
                // A local insert the next projection's first sync refuses.
                memory.localInsert('forum_comments', { body: 'orphan', post_id: 9998 });
                // The log's end is read only after a while: without waiting for
                // it, the first sync's refusal would be read as the end.
                let slowReads = 0;
                const slow = new Proxy(memory, {
                    get(obj, prop) {
                        if (prop === 'drainOpEvents') {
                            return async (opts?: OpEventQuery | number) => {
                                if (typeof opts === 'object' && opts.order === 'desc') {
                                    slowReads++;
                                    await sleep(50);
                                }
                                return obj.drainOpEvents(opts);
                            };
                        }
                        const value = Reflect.get(obj, prop, obj) as unknown;
                        return typeof value === 'function' ? (value as (...args: unknown[]) => unknown).bind(obj) : value;
                    },
                });
                const received: OpEvent[] = [];
                const projection = await RdbProjection.open(rdb, ctx, slow, { writer: forum.admin, onOpEvents: (events) => { received.push(...events); } });
                try {
                    assertTrue(slowReads > 0, "the log's end was read slowly");
                    assertEquals(received.map((event) => `${event.origin} ${event.direction}`).join(','), 'ingestion failure',
                        "the first sync's refusal is delivered by the time open() returns, and the backlog's is not");
                } finally {
                    await projection.stop();
                }
            },
        },
        {
            name: '[RDBPROJ45] a listener subscribed twice gets each batch once, and one unsubscribed before subscribeOpEvents resolves gets nothing',
            invoke: async () => {
                const ctx = newCtx();
                const { rdb } = await makeCatalogAndOrders(ctx);
                const target = new MemoryTarget();
                const projection = await RdbProjection.open(rdb, ctx, target, {});
                const g = 'G' as unknown as B64Hash;
                try {
                    const early: string[] = [];
                    const leaving = (events: OpEvent[]): void => { early.push(...events.map((event) => event.opHash)); };
                    // The first subscription reads the mark; it is stopped
                    // before that read ends.
                    const subscribing = projection.subscribeOpEvents(leaving);
                    projection.unsubscribeOpEvents(leaving);
                    await subscribing;
                    const twice: string[] = [];
                    const listener = (events: OpEvent[]): void => { twice.push(...events.map((event) => event.opHash)); };
                    await projection.subscribeOpEvents(listener);
                    await projection.subscribeOpEvents(listener);
                    await target.apply(g, [], [], new Set(['V1']) as unknown as Version,
                        [{ origin: 'concurrency', direction: 'void', groupId: g, opHash: 'OP1', kind: 'update' }]);
                    await projection.sync();
                    await poll(() => twice.length > 0);
                    await sleep(30);
                    assertEquals(twice.join(','), 'OP1', 'the listener subscribed twice gets the batch once');
                    assertEquals(early.join(','), '', 'the one stopped before its subscription resolved gets nothing');
                    projection.unsubscribeOpEvents(listener);
                } finally {
                    await projection.stop();
                }
            },
        },
    ],
};

const sleep = (ms: number): Promise<void> => new Promise((resolve) => setTimeout(resolve, ms));

async function expectRejects(fn: () => Promise<unknown>, match: string, why: string): Promise<void> {
    let err: unknown;
    try { await fn(); } catch (e) { err = e; }
    assertTrue(err instanceof Error && err.message.includes(match), `${why}: got ${String(err)}`);
}
