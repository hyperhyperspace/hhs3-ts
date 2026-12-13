import { assertTrue, assertFalse, assertEquals } from "@hhs3/util/dist/test.js";
import { createBasicCrypto, HASH_SHA256, createIdentity, SIGNING_ED25519 } from "@hhs3/crypto";
import type { OwnIdentity } from "@hhs3/crypto";
import { json } from "@hhs3/json";
import { signPayload, version, type Version } from "@hhs3/mvt";

import { createMockRContext } from "./mock_rcontext.js";
import { RSchemaImpl, rSchemaFactory, signSchemaUpdate } from "../src/rschema/rschema.js";
import { applyMigrationRules } from "../src/rschema/validate_ops.js";
import { MAX_NOTE_LENGTH, type MigrationRule, type SchemaParamDecl, type TableDef } from "../src/rschema/payload.js";

const crypto = createBasicCrypto();
const hashSuite = crypto.hash(HASH_SHA256);

async function makeIdentity(): Promise<OwnIdentity> {
    return createIdentity(SIGNING_ED25519, hashSuite);
}

function ordersTable(): TableDef {
    return {
        name: 'orders',
        columns: {
            customer: { type: 'string', pub: true },
            total: { type: 'float' },
        },
        concurrentDeletes: false,
    };
}

function capsTable(): TableDef {
    return {
        name: 'caps',
        columns: { label: { type: 'string', pub: true } },
    };
}

async function createTestEnv(tables?: TableDef[]) {
    const ctx = createMockRContext({ selfValidate: true });
    ctx.getRegistry().register(RSchemaImpl.typeId, rSchemaFactory);

    const admin = await makeIdentity();

    const init = await RSchemaImpl.create({
        name: 'test_schema',
        author: admin,
        tables: tables ?? [ordersTable(), capsTable()],
    });

    const schema = (await ctx.createObject(init)) as RSchemaImpl;

    return { ctx, schema, admin };
}

export const rschemaTests = {
    title: '[RSCHEMA] RSchema object tests',
    tests: [
        {
            name: '[RSCHEMA01] Create and view initial tables',
            invoke: async () => {
                const { schema, admin } = await createTestEnv();

                const view = await schema.getView();
                assertEquals(view.getName(), 'test_schema', 'name should be set');
                assertEquals(view.getAuthor(), admin.keyId, 'the signer of the create should be the author');
                assertTrue(view.isOwnLine(), 'a schema with only its create is on its own line');

                assertEquals(view.getTableNames().sort().toString(), 'caps,orders', 'both tables should exist');
                assertTrue(view.hasTable('orders'), 'orders should exist');
                assertFalse(view.getConcurrentDeletes('orders'), 'orders should have causal-only deletes');
                assertTrue(view.getConcurrentDeletes('caps'), 'caps should default to concurrent deletes');
                assertEquals(view.getPubColumns('orders').toString(), 'customer', 'customer should be pub');
                assertEquals(json.toStringNormalized(view.getRestriction('orders', 'insert', true)),
                    json.toStringNormalized({ p: 'true' }), 'insert should default to true');
                assertEquals(json.toStringNormalized(view.getRestriction('orders', 'delete', true)),
                    json.toStringNormalized({ p: 'cmp', cmp: 'eq', left: { col: 'rowAuthor' }, right: { lit: '$author' } }), 'delete should default to author');
                assertEquals(json.toStringNormalized(view.getRestriction('orders', 'delete', false)),
                    json.toStringNormalized({ p: 'true' }), 'delete should default to true in a group without an identity provider');
            }
        },
        {
            name: '[RSCHEMA02] Creation rejected when the author does not match the key, or the signature is not the author\'s',
            invoke: async () => {
                const ctx = createMockRContext({ selfValidate: true });
                ctx.getRegistry().register(RSchemaImpl.typeId, rSchemaFactory);
                const admin = await makeIdentity();

                const init = await RSchemaImpl.create({
                    name: 'rschema/bad_creator',
                    author: admin,
                    tables: [ordersTable()],
                });
                const rejected = async (payload: json.Literal): Promise<boolean> => {
                    try {
                        await ctx.createObject(payload);
                        return false;
                    } catch {
                        return true;
                    }
                };

                assertTrue(await rejected({ ...init, author: 'bogus-key-id' }),
                    'creation with an author that is not the id of the key should fail');

                const other = await makeIdentity();
                const byOther = await RSchemaImpl.create({ name: 'rschema/bad_creator', author: other, tables: [ordersTable()] });
                assertTrue(await rejected({ ...init, signature: byOther.signature }),
                    'creation with another key\'s signature should fail');
                assertTrue(await rejected({ ...init, tables: [ordersTable(), capsTable()] }),
                    'creation whose content changed after signing should fail');

                assertFalse(await rejected(init), 'the create as its author signed it should be accepted');
            }
        },
        {
            name: '[RSCHEMA03] Signed update by the author is accepted, and stays on the schema\'s own line',
            invoke: async () => {
                const { schema, admin } = await createTestEnv();

                await schema.updateSchema(
                    [{ rule: 'add-column', table: 'orders', column: 'status', def: { type: 'string', default: 'new' } }],
                    admin, 'add order status');

                const view = await schema.getView();
                const def = view.getTable('orders')!;
                assertEquals(def.columns['status']?.default, 'new', 'status column should exist with default');
                assertTrue(view.isOwnLine(), 'the author\'s update is on the schema\'s own line');
            }
        },
        {
            name: '[RSCHEMA04] Update by another key is accepted, and is a fork',
            invoke: async () => {
                const { schema, admin } = await createTestEnv();
                const alice = await makeIdentity();

                await schema.updateSchema(
                    [{ rule: 'set-concurrent-deletes', table: 'orders', value: true }],
                    alice, { name: 'alice/test_schema' });

                const view = await schema.getView();
                assertTrue(view.getConcurrentDeletes('orders'), 'anyone may add an update');
                assertEquals(view.getAuthor(), admin.keyId, 'the schema\'s author does not change');
                assertFalse(view.isOwnLine(), 'an update by another key is not on the schema\'s own line');

                const lines = view.getContributions().map((c) => `${c.name} by ${c.author === admin.keyId ? 'admin' : 'alice'}`);
                assertEquals(lines.join(', '), 'test_schema by admin, alice/test_schema by alice',
                    'provenance lists each live entry with its line, lowest first');

                // a fork may keep the schema's name: its signer still sets it apart
                await schema.updateSchema(
                    [{ rule: 'set-concurrent-deletes', table: 'caps', value: false }],
                    alice, { name: 'test_schema' });
                const kept = (await schema.getView()).getContributions().at(-1)!;
                assertEquals(kept.name, 'test_schema', 'a fork can keep the name');
                assertFalse((await schema.getView()).isOwnLine(), 'a kept name does not make it the author\'s line');
            }
        },
        {
            name: '[RSCHEMA05] Tampered update payload is rejected',
            invoke: async () => {
                const { schema, admin } = await createTestEnv();
                const scopedDag = await schema.getScopedDag();
                const at = await scopedDag.getFrontier();

                const signed = await signSchemaUpdate({
                    action: 'schema-update',
                    version: '0.0.2',
                    migration: [{ rule: 'set-concurrent-deletes', table: 'orders', value: true }],
                }, admin, at);

                assertTrue((await schema.validatePayload(signed, at)).valid, 'intact signed update should validate');
                assertFalse((await schema.validatePayload({ ...signed, note: 'tampered' }, at)).valid,
                    'tampered signed update should not validate');

                // an entry carries the key it was signed with: another key's does not pass for it
                const other = await makeIdentity();
                const byOther = await signSchemaUpdate({
                    action: 'schema-update', version: '0.0.2',
                    migration: [{ rule: 'set-concurrent-deletes', table: 'orders', value: true }],
                }, other, at);
                assertFalse((await schema.validatePayload({ ...signed, authorKey: byOther.authorKey }, at)).valid,
                    'an update whose key is not the one its author names should not validate');
                assertFalse((await schema.validatePayload({ ...byOther, author: signed.author }, at)).valid,
                    'an update that names another author than its key should not validate');
                const unsigned = { ...signed } as json.LiteralMap;
                delete unsigned['authorKey'];
                assertFalse((await schema.validatePayload(await signPayload(unsigned, admin, at), at)).valid,
                    'an update without its author\'s key should not validate');
            }
        },
        {
            name: '[RSCHEMA06] Per-rule applicability at the parent frontier',
            invoke: async () => {
                const { schema, admin } = await createTestEnv();
                const scopedDag = await schema.getScopedDag();
                const at = await scopedDag.getFrontier();

                const signedUpdate = async (migration: json.Literal) =>
                    signSchemaUpdate({ action: 'schema-update', version: '0.0.2', migration } as never, admin, at);

                assertFalse((await schema.validatePayload(await signedUpdate(
                    [{ rule: 'add-table', def: ordersTable() }]), at)).valid,
                    'add-table for an existing table should not validate');
                assertFalse((await schema.validatePayload(await signedUpdate(
                    [{ rule: 'add-column', table: 'missing', column: 'c', def: { type: 'string', nullable: true } }]), at)).valid,
                    'add-column on a missing table should not validate');
                assertFalse((await schema.validatePayload(await signedUpdate(
                    [{ rule: 'drop-column', table: 'orders', column: 'missing' }]), at)).valid,
                    'drop-column of a missing column should not validate');
                assertFalse((await schema.validatePayload(await signedUpdate(
                    [{ rule: 'drop-column', table: 'caps', column: 'label' }]), at)).valid,
                    'dropping the last column should not validate');
                assertFalse((await schema.validatePayload(await signedUpdate(
                    [{ rule: 'set-fks', table: 'orders', fks: { missing_col: 'caps' } }]), at)).valid,
                    'set-fks on a missing column should not validate');

                // sequential rules within one update see the effect of earlier ones
                assertTrue((await schema.validatePayload(await signedUpdate([
                    { rule: 'drop-table', table: 'orders' },
                    { rule: 'add-table', def: ordersTable() },
                ]), at)).valid, 'drop + re-add of the same table within one update should validate');
            }
        },
        {
            name: '[RSCHEMA07] Concurrent slot writes resolve by entry-hash tiebreak',
            invoke: async () => {
                const { schema, admin } = await createTestEnv();
                const scopedDag = await schema.getScopedDag();
                const at0 = await scopedDag.getFrontier();

                await schema.updateSchema(
                    [{ rule: 'set-concurrent-deletes', table: 'orders', value: true }], admin, undefined, at0);
                await schema.updateSchema(
                    [{ rule: 'set-concurrent-deletes', table: 'caps', value: false }], admin, undefined, at0);

                // non-conflicting concurrent writes both land
                const merged = await schema.getView();
                assertTrue(merged.getConcurrentDeletes('orders'), 'orders write should land');
                assertFalse(merged.getConcurrentDeletes('caps'), 'caps write should land');

                // conflicting concurrent writes to the SAME slot: larger hash wins
                const at1 = await scopedDag.getFrontier();
                const ha = await schema.updateSchema(
                    [{ rule: 'set-concurrent-deletes', table: 'orders', value: false }], admin, undefined, at1);
                const hb = await schema.updateSchema(
                    [{ rule: 'set-concurrent-deletes', table: 'orders', value: true }], admin, undefined, at1);

                const expected = ha > hb ? false : true;
                const view = await schema.getView();
                assertEquals(view.getConcurrentDeletes('orders'), expected,
                    'concurrent same-slot writes with equal versions should resolve by entry-hash tiebreak');
            }
        },
        {
            name: '[RSCHEMA07b] Concurrent slot writes go to the higher schema version before the hash',
            invoke: async () => {
                const { schema, admin } = await createTestEnv();
                const scopedDag = await schema.getScopedDag();
                const at0 = await scopedDag.getFrontier();

                // the same slot from two lines: 0.5.0 says true, 2.0.0 says false
                await schema.updateSchema([{ rule: 'set-concurrent-deletes', table: 'orders', value: true }], admin,
                    { version: '0.5.0', at: at0 });
                await schema.updateSchema([{ rule: 'set-concurrent-deletes', table: 'orders', value: false }], admin,
                    { version: '2.0.0', at: at0 });

                const view = await schema.getView();
                assertEquals(view.getVersions().join(','), '2.0.0,0.5.0', 'a two-headed version lists both, highest first');
                assertFalse(view.getConcurrentDeletes('orders'), 'the write from the higher version wins the slot');

                // a later write on the lower line still wins: causality comes before the version
                const at1 = await scopedDag.getFrontier();
                await schema.updateSchema([{ rule: 'set-concurrent-deletes', table: 'orders', value: true }], admin,
                    { version: '2.1.0', at: at1 });
                assertTrue((await schema.getView()).getConcurrentDeletes('orders'), 'a causally later write wins regardless');
            }
        },
        {
            name: '[RSCHEMA07c] Schema versions: defaults, ordering and validation',
            invoke: async () => {
                const { schema, admin } = await createTestEnv();
                assertEquals(schema.createOp.version, '0.0.1', 'a create defaults to 0.0.1');
                assertEquals((await schema.getView()).getVersions().join(','), '0.0.1', 'the view reports the create version');

                await schema.updateSchema([{ rule: 'set-concurrent-deletes', table: 'orders', value: true }], admin);
                assertEquals((await schema.getView()).getVersions().join(','), '0.0.2', 'an update defaults to the next patch');

                await schema.updateSchema([{ rule: 'set-concurrent-deletes', table: 'caps', value: false }], admin, { version: '1.0.0' });
                assertEquals((await schema.getView()).getVersions().join(','), '1.0.0', 'an explicit version is kept');

                let rejected: unknown;
                try {
                    await schema.updateSchema([{ rule: 'set-concurrent-deletes', table: 'caps', value: true }], admin, { version: '1.0.0' });
                } catch (e) { rejected = e; }
                assertTrue(rejected !== undefined, 'a version equal to the current one is rejected');
                try {
                    rejected = undefined;
                    await schema.updateSchema([{ rule: 'set-concurrent-deletes', table: 'caps', value: true }], admin, { version: '0.9.9' });
                } catch (e) { rejected = e; }
                assertTrue(rejected !== undefined, 'a version below the current one is rejected');

                const scopedDag = await schema.getScopedDag();
                const at = await scopedDag.getFrontier();
                const badFormat = await signSchemaUpdate({
                    action: 'schema-update', version: '1.1',
                    migration: [{ rule: 'set-concurrent-deletes', table: 'caps', value: true }],
                }, admin, at);
                assertFalse((await schema.validatePayload(badFormat, at)).valid, 'a non-semver version does not validate');

                const created = await RSchemaImpl.create({
                    name: 'versioned', version: '3.2.1',
                    author: admin, tables: [ordersTable()],
                });
                assertEquals(created.version, '3.2.1', 'a create keeps an explicit version');
            }
        },
        {
            name: '[RSCHEMA08] Drop-table tombstone masks concurrent column writes',
            invoke: async () => {
                const { schema, admin } = await createTestEnv();
                const scopedDag = await schema.getScopedDag();
                const at0 = await scopedDag.getFrontier();

                await schema.updateSchema([{ rule: 'drop-table', table: 'orders' }], admin, undefined, at0);
                await schema.updateSchema(
                    [{ rule: 'add-column', table: 'orders', column: 'status', def: { type: 'string', default: 'new' } }],
                    admin, undefined, at0);

                const view = await schema.getView();
                assertFalse(view.hasTable('orders'),
                    'tombstone (causally after create) should win over the concurrent column write');
            }
        },
        {
            name: '[RSCHEMA09] Re-added table starts a fresh incarnation',
            invoke: async () => {
                const { schema, admin } = await createTestEnv();
                const scopedDag = await schema.getScopedDag();
                const at0 = await scopedDag.getFrontier();

                // concurrent: drop orders | add a column to orders
                await schema.updateSchema([{ rule: 'drop-table', table: 'orders' }], admin, undefined, at0);
                await schema.updateSchema(
                    [{ rule: 'add-column', table: 'orders', column: 'status', def: { type: 'string', default: 'new' } }],
                    admin, undefined, at0);

                // then re-add orders with a different shape, after the merge
                const fresh: TableDef = { name: 'orders', columns: { amount: { type: 'integer' } } };
                await schema.updateSchema([{ rule: 'add-table', def: fresh }], admin);

                const view = await schema.getView();
                const def = view.getTable('orders')!;
                assertEquals(Object.keys(def.columns).sort().toString(), 'amount',
                    'old incarnation columns (customer, total, status) must not bleed into the new one');
                assertTrue(view.getConcurrentDeletes('orders'),
                    'the old incarnation concurrentDeletes value must not bleed either');
            }
        },
        {
            name: '[RSCHEMA10] Resolved states are pure functions of the position',
            invoke: async () => {
                const { schema, admin } = await createTestEnv();
                const scopedDag = await schema.getScopedDag();
                const at0 = await scopedDag.getFrontier();

                await schema.updateSchema(
                    [{ rule: 'add-column', table: 'orders', column: 'status', def: { type: 'string', default: 'new' } }],
                    admin);

                // the view at the old position still shows the old schema
                const oldView = await schema.getView(at0, at0);
                assertFalse(oldView.getTable('orders')!.columns['status'] !== undefined,
                    'old position should not see the new column');

                const newView = await schema.getView();
                assertTrue(newView.getTable('orders')!.columns['status'] !== undefined,
                    'frontier should see the new column');
            }
        },
        {
            name: '[RSCHEMA11] Delta reports changed slots between versions',
            invoke: async () => {
                const { schema, admin } = await createTestEnv();
                const scopedDag = await schema.getScopedDag();
                const start = await scopedDag.getFrontier();

                await schema.updateSchema(
                    [{ rule: 'add-column', table: 'orders', column: 'status', def: { type: 'string', default: 'new' } }],
                    admin);
                await schema.updateSchema(
                    [{ rule: 'set-concurrent-deletes', table: 'caps', value: false }], admin);
                await schema.updateSchema(
                    [{ rule: 'add-table', def: { name: 'notes', columns: { body: { type: 'string' } } } }], admin);

                const end = await scopedDag.getFrontier();
                const delta = await schema.computeDelta(start, end);

                const byTable = new Map(delta.tableChanges.map((c) => [c.table, c]));
                assertEquals(delta.tableChanges.length, 3, 'three tables should have changed');

                const orders = byTable.get('orders')!;
                assertTrue(orders.existedBefore && orders.existsAfter, 'orders should persist');
                assertEquals(orders.columnChanges.length, 1, 'orders should have one column change');
                assertEquals(orders.columnChanges[0].column, 'status', 'the changed column should be status');

                const caps = byTable.get('caps')!;
                assertTrue(caps.concurrentDeletesChanged, 'caps concurrentDeletes should have changed');
                assertEquals(caps.columnChanges.length, 0, 'caps should have no column changes');

                const notes = byTable.get('notes')!;
                assertFalse(notes.existedBefore, 'notes should not exist at start');
                assertTrue(notes.existsAfter, 'notes should exist at end');

                // empty delta when start == end
                const empty = await schema.computeDelta(end, end);
                assertEquals(empty.tableChanges.length, 0, 'identical versions should produce an empty delta');
            }
        },
        {
            name: '[RSCHEMA12] Delta reports a same-shape column reincarnation',
            invoke: async () => {
                const { schema, admin } = await createTestEnv();
                const scopedDag = await schema.getScopedDag();

                // A nullable column, so it can be re-added via add-column (rdb
                // forbids re-adding a non-nullable, default-less column that way;
                // those reincarnate only through a whole-table re-add).
                const noteDef = { type: 'string' as const, nullable: true };
                await schema.updateSchema([{ rule: 'add-column', table: 'orders', column: 'note', def: noteDef }], admin);
                const start = await scopedDag.getFrontier();

                // Drop then re-add `note` with a BYTE-IDENTICAL def: the resolved
                // def is unchanged, but the live incarnation moves.
                await schema.updateSchema([{ rule: 'drop-column', table: 'orders', column: 'note' }], admin);
                await schema.updateSchema([{ rule: 'add-column', table: 'orders', column: 'note', def: noteDef }], admin);

                const end = await scopedDag.getFrontier();
                const delta = await schema.computeDelta(start, end);

                const orders = delta.tableChanges.find((c) => c.table === 'orders');
                assertTrue(orders !== undefined, 'orders must appear in the delta despite an unchanged resolved def');
                assertEquals(orders!.columnChanges.length, 1, 'exactly one column change');
                const cc = orders!.columnChanges[0];
                assertEquals(cc.column, 'note', 'the reincarnated column is note');
                assertTrue(cc.reincarnated, 'the change is flagged reincarnated');
                assertEquals(json.toStringNormalized(cc.before as json.Literal),
                    json.toStringNormalized(cc.after as json.Literal),
                    'before and after defs are byte-identical for a reincarnation');
                assertFalse(orders!.idProviderChanged, 'a plain column reincarnation does not touch idProvider');
            }
        },
        {
            name: '[RSCHEMA13] Delta reports idProviderChanged on a provider table reincarnation',
            invoke: async () => {
                // A provider table with two candidate publicKey columns so a
                // reincarnation can swap the designation.
                const identities: TableDef = {
                    name: 'identities',
                    columns: {
                        keyId: { type: 'string', pub: true, readonly: true },
                        publicKey: { type: 'string', pub: true, readonly: true },
                        altKey: { type: 'string', pub: true, readonly: true },
                    },
                    idProvider: { keyIdColumn: 'keyId', publicKeyColumn: 'publicKey' },
                };
                const { schema, admin } = await createTestEnv([identities]);
                const scopedDag = await schema.getScopedDag();
                const start = await scopedDag.getFrontier();

                // Reincarnate the table with the SAME columns but a different
                // idProvider designation (publicKeyColumn: publicKey -> altKey).
                await schema.updateSchema([{ rule: 'drop-table', table: 'identities' }], admin);
                await schema.updateSchema([{
                    rule: 'add-table',
                    def: {
                        name: 'identities',
                        columns: {
                            keyId: { type: 'string', pub: true, readonly: true },
                            publicKey: { type: 'string', pub: true, readonly: true },
                            altKey: { type: 'string', pub: true, readonly: true },
                        },
                        idProvider: { keyIdColumn: 'keyId', publicKeyColumn: 'altKey' },
                    },
                }], admin);

                const end = await scopedDag.getFrontier();
                const delta = await schema.computeDelta(start, end);

                const table = delta.tableChanges.find((c) => c.table === 'identities');
                assertTrue(table !== undefined, 'identities must appear in the delta');
                assertTrue(table!.idProviderChanged, 'the idProvider designation change is reported');
                assertTrue(table!.existedBefore && table!.existsAfter,
                    'a same-name reincarnation persists the table across the delta');
            }
        },
        {
            name: '[RSCHEMA14] Delta reports reincarnated on a same-shape table drop+re-add',
            invoke: async () => {
                const { schema, admin } = await createTestEnv([ordersTable()]);
                const scopedDag = await schema.getScopedDag();
                const start = await scopedDag.getFrontier();

                const startInc = (await schema.getView()).getTableIncarnation('orders');

                // Drop then re-add with a BYTE-IDENTICAL def: the resolved def is
                // unchanged, but the live TABLE incarnation moves (drop generation).
                await schema.updateSchema([{ rule: 'drop-table', table: 'orders' }], admin);
                await schema.updateSchema([{ rule: 'add-table', def: ordersTable() }], admin);

                const end = await scopedDag.getFrontier();
                const endInc = (await schema.getView()).getTableIncarnation('orders');

                assertTrue(startInc !== undefined && endInc !== undefined && startInc !== endInc,
                    'the table incarnation id changes across a same-shape drop+re-add');

                const delta = await schema.computeDelta(start, end);
                const table = delta.tableChanges.find((c) => c.table === 'orders');
                assertTrue(table !== undefined, 'orders must appear in the delta despite an unchanged resolved def');
                assertTrue(table!.reincarnated, 'the table change is flagged reincarnated');
                assertTrue(table!.existedBefore && table!.existsAfter,
                    'a same-name reincarnation persists the table across the delta');
            }
        },
        {
            name: '[RSCHEMA15] applyMigrationRules applies in order and names the first failing rule',
            invoke: async () => {
                const lines: TableDef = {
                    name: 'lines',
                    columns: { orderId: { type: 'string' }, qty: { type: 'integer' } },
                    fks: { orderId: 'orders' },
                };
                const tables = () => new Map<string, TableDef>([['orders', ordersTable()], ['caps', capsTable()], ['lines', lines]]);

                const ok = tables();
                const done = applyMigrationRules(ok, [
                    { rule: 'add-column', table: 'orders', column: 'note', def: { type: 'string', nullable: true } },
                    { rule: 'drop-column', table: 'orders', column: 'total' },
                    { rule: 'drop-table', table: 'caps' },
                ]);
                assertTrue(done.ok, 'a valid sequence applies');
                assertEquals([...ok.keys()].sort().join(','), 'lines,orders', 'the working set ends migrated');
                assertEquals(Object.keys(ok.get('orders')!.columns).sort().join(','), 'customer,note', 'later rules see earlier ones');

                const referenced = applyMigrationRules(tables(), [
                    { rule: 'add-column', table: 'caps', column: 'note', def: { type: 'string', nullable: true } },
                    { rule: 'drop-table', table: 'orders' },
                ]);
                assertFalse(referenced.ok, 'dropping a referenced table fails');
                if (!referenced.ok) {
                    assertEquals(referenced.index, 1, 'the failing rule is named by index');
                    assertEquals(referenced.reason, "table 'orders' is still referenced by the FK lines.orderId", 'the reason names the reference');
                }

                const notNull = applyMigrationRules(tables(), [
                    { rule: 'add-column', table: 'orders', column: 'code', def: { type: 'string' } },
                ]);
                assertFalse(notNull.ok, 'the format check runs too');
                if (!notNull.ok) assertTrue(notNull.reason.includes('without default'), 'NOT NULL without a default is refused');

                const fk = applyMigrationRules(tables(), [{ rule: 'drop-column', table: 'lines', column: 'orderId' }]);
                assertFalse(fk.ok, 'a column with an FK cannot be dropped');
                if (!fk.ok) assertTrue(fk.reason.includes('still has an FK'), 'the reason says why');

                // A column that only a group of an exists `where` names: as a field of
                // the target, and as a $row term of the gated table.
                const grants: TableDef = {
                    name: 'grants',
                    columns: { grantee: { type: 'string', pub: true }, resource: { type: 'string', pub: true }, scope: { type: 'string', pub: true } },
                };
                const docs: TableDef = {
                    name: 'docs',
                    columns: { body: { type: 'string' }, resource: { type: 'string', readonly: true }, kind: { type: 'string', readonly: true } },
                    restrictions: [{ on: 'update', rule: { p: 'exists', table: 'grants', where: { $and: [
                        { grantee: 'g' },
                        { $or: [{ resource: '$row.resource' }, { scope: '$row.kind' }] },
                    ] } } }],
                };
                const granted = () => new Map<string, TableDef>([['grants', grants], ['docs', docs]]);
                const field = applyMigrationRules(granted(), [{ rule: 'drop-column', table: 'grants', column: 'scope' }]);
                assertFalse(field.ok, 'a column a group names as a field cannot be dropped');
                if (!field.ok) assertEquals(field.reason, "column 'grants.scope' is still used by an EXISTS in docs's update restriction", 'the reason names the rule');
                const term = applyMigrationRules(granted(), [{ rule: 'drop-column', table: 'docs', column: 'kind' }]);
                assertFalse(term.ok, 'a column a group names as a $row term cannot be dropped');
                if (!term.ok) assertEquals(term.reason, "column 'docs.kind' is still used by the table's update restriction", 'the reason names the rule');
                assertTrue(applyMigrationRules(granted(), [{ rule: 'drop-column', table: 'docs', column: 'body' }]).ok,
                    'a column no rule names can be dropped');

                // set-restrictions checks the fields of a group, and takes rowAuthor as a create does
                const restrict = (where: json.Literal) => applyMigrationRules(granted(), [{
                    rule: 'set-restrictions', table: 'docs',
                    restrictions: [{ on: 'delete', rule: { p: 'exists', table: 'docs', where } as never }],
                }]);
                const nonPub = restrict({ $or: [{ rowAuthor: 'k' }, { body: 'x' }] });
                assertFalse(nonPub.ok, 'a field that is not pub, inside an $or, is refused');
                if (!nonPub.ok) assertEquals(nonPub.reason, "table 'docs': EXISTS field 'docs.body' is not a pub column", 'the reason names the field');
                assertTrue(restrict({ rowAuthor: 'k' }).ok, 'rowAuthor is searchable without being a column');
                assertTrue(restrict({ $or: [{ rowAuthor: 'k' }, { rowAuthor: 'j' }] }).ok, 'also inside a group');
            }
        },
        {
            name: '[RSCHEMA16] schema params: declarations, defaults, rule operand & exists where validation, and concurrent resolution',
            invoke: async () => {
                const ctx = createMockRContext({ selfValidate: true });
                ctx.getRegistry().register(RSchemaImpl.typeId, rSchemaFactory);
                const admin = await createIdentity(SIGNING_ED25519, hashSuite);
                const creators = [{ keyId: admin.keyId, publicKey: admin.publicKey }];

                const init = await RSchemaImpl.create({
                    name: 's/params',
                    version: '1.0.0',
                    author: admin,
                    params: [
                        { name: 'write_cap', type: 'string' },
                        { name: 'min_qty', type: 'integer', default: 1 },
                    ],
                    tables: [
                        capsTable(),
                        {
                            name: 'orders',
                            columns: { qty: { type: 'integer', readonly: true }, customer: { type: 'string' } },
                            restrictions: [{
                                on: 'insert',
                                rule: {
                                    p: 'and',
                                    args: [
                                        { p: 'cmp', cmp: 'ge', left: { col: 'qty' }, right: { param: 'min_qty' } },
                                        { p: 'exists', table: 'caps', where: { label: '$param.write_cap', rowAuthor: '$author' } },
                                    ],
                                },
                            }],
                        },
                    ],
                });
                const schema = (await ctx.createObject(init)) as RSchemaImpl;
                const view1 = await schema.getView();
                assertEquals(view1.getParams().map((p) => `${p.name}:${p.type}:${String(p.default)}`).join(','),
                    'write_cap:string:undefined,min_qty:integer:1', 'initial params resolve');

                // schema-update requires a default for newly added params and rejects redeclaring existing params
                let noDefaultFailed = false;
                try {
                    await schema.updateSchema([], admin, { version: '1.1.0', params: [{ name: 'max_qty', type: 'integer' }] });
                } catch { noDefaultFailed = true; }
                assertTrue(noDefaultFailed, 'schema-update param without default is rejected');

                let redeclareFailed = false;
                try {
                    await schema.updateSchema([], admin, { version: '1.1.0', params: [{ name: 'min_qty', type: 'integer', default: 5 }] });
                } catch { redeclareFailed = true; }
                assertTrue(redeclareFailed, 'redeclaring an existing param is rejected');

                // Concurrent schema updates declaring the same param name with different types: higher version wins
                const base = await (await schema.getScopedDag()).getFrontier();
                await schema.updateSchema([], admin, {
                    version: '1.1.0',
                    params: [{ name: 'tag', type: 'string', default: 'a' }],
                    at: base,
                });
                await schema.updateSchema([], admin, {
                    version: '2.0.0',
                    params: [{ name: 'tag', type: 'integer', default: 42 }],
                    at: base,
                });
                const merged = await schema.getView();
                assertEquals(merged.getParam('tag')?.type, 'integer', 'higher schema version wins concurrent param declaration');
                assertEquals(merged.getParam('tag')?.default, 42, 'winning default is kept');
            }
        },
        {
            name: '[RSCHEMA17] previewUpdate refuses what the write refuses, with its first refusal in its words, and does not throw',
            invoke: async () => {
                const { schema, admin } = await createTestEnv();
                const at = await (await schema.getScopedDag()).getFrontier();
                const note = { rule: 'add-column', table: 'orders', column: 'note', def: { type: 'string', nullable: true } } as MigrationRule;

                type Case = { what: string; migration: MigrationRule[]; version: string; params?: SchemaParamDecl[]; base?: Version; name?: string; note?: string; refused: string };
                const cases: Case[] = [
                    {
                        what: 'a new column every row must have, with no default',
                        migration: [{ rule: 'add-column', table: 'orders', column: 'm', def: { type: 'string' } }], version: '0.0.2',
                        refused: "schema-update migration rule 0 is invalid: adding non-nullable column 'm' without default is not allowed",
                    },
                    {
                        what: 'a new param whose default is not of its type',
                        migration: [], version: '0.0.2', params: [{ name: 'limit', type: 'integer', default: 'abc' }],
                        refused: "schema-update params are invalid: default value for parameter ':limit' does not match type 'integer'",
                    },
                    { what: 'a fork name that is not well formed', migration: [note], version: '0.0.2', name: 'bad:fork', refused: "schema-update fork name 'bad:fork' is invalid" },
                    { what: 'a version that is not a semver', migration: [note], version: '1.0', refused: "schema-update version '1.0' is not a semver" },
                    {
                        what: 'a base that is not in the history', migration: [note], version: '0.0.2', base: version('nonexistent_hash'),
                        refused: "schema-update base is invalid: entry 'nonexistent_hash' is not at or below the update's position",
                    },
                    { what: 'an update that changes nothing', migration: [], version: '0.0.2', refused: 'schema-update migration is empty' },
                    {
                        what: 'a column definition with a field the format does not list',
                        migration: [{ rule: 'add-column', table: 'orders', column: 'n', def: { type: 'string', nullable: true, backfill: 'x' } }], version: '0.0.2',
                        refused: 'schema-update payload format is invalid',
                    },
                    {
                        what: 'a maxLength outside the Int32 range',
                        migration: [{ rule: 'add-column', table: 'orders', column: 'n', def: { type: 'string', nullable: true, constraints: { maxLength: 2 ** 40 } } }], version: '0.0.2',
                        refused: 'schema-update payload format is invalid',
                    },
                    { what: 'a note over its cap', migration: [note], version: '0.0.2', note: 'x'.repeat(MAX_NOTE_LENGTH + 1), refused: 'schema-update payload format is invalid' },
                    {
                        what: 'a version that is not above the schema\'s, with a base that is not in the history', migration: [note], version: '0.0.1', base: version('nonexistent_hash'),
                        refused: "schema-update version '0.0.1' is not above '0.0.1'",
                    },
                ];

                for (const c of cases) {
                    let preview;
                    try {
                        preview = await schema.previewUpdate(c.migration, {
                            version: c.version, ...(c.params !== undefined ? { params: c.params } : {}), ...(c.base !== undefined ? { base: c.base } : {}),
                            ...(c.name !== undefined ? { name: c.name } : {}), ...(c.note !== undefined ? { note: c.note } : {}),
                        });
                    } catch (err) {
                        throw new Error(`${c.what}: the preview throws: ${err instanceof Error ? err.message : String(err)}`);
                    }
                    assertEquals(preview.refused, c.refused, `${c.what}: the preview's refusal`);
                    assertEquals(preview.view.getVersions().join(','), '0.0.1', `${c.what}: the view is the schema as it is`);
                    assertEquals(preview.returning.length, 0, `${c.what}: nothing comes back`);

                    // the write gives the same first refusal, in the same words
                    const signed = await signSchemaUpdate({
                        action: 'schema-update', version: c.version, migration: c.migration,
                        ...(c.params !== undefined ? { params: c.params } : {}), ...(c.base !== undefined ? { base: json.toSet(c.base) } : {}),
                        ...(c.name !== undefined ? { name: c.name } : {}), ...(c.note !== undefined ? { note: c.note } : {}),
                    }, admin, at);
                    const written = await schema.validatePayload(signed, at);
                    assertFalse(written.valid, `${c.what}: the write refuses it`);
                    if (!written.valid) assertEquals(written.why.reason, c.refused, `${c.what}: the write's refusal`);
                }

                const valid = await schema.previewUpdate([note], { version: '0.0.2' });
                assertEquals(valid.refused, undefined, 'a valid update is not refused');
                assertTrue(valid.view.getTable('orders')!.columns['note'] !== undefined, 'and its view has the new column');
            }
        },
        {
            name: '[RSCHEMA18] a column that a table\'s identity provider names cannot be dropped',
            invoke: async () => {
                const identities: TableDef = {
                    name: 'identities',
                    columns: {
                        keyId: { type: 'string', pub: true, readonly: true },
                        publicKey: { type: 'string', pub: true, readonly: true },
                        name: { type: 'string', nullable: true },
                    },
                    idProvider: { keyIdColumn: 'keyId', publicKeyColumn: 'publicKey' },
                };
                const tables = () => new Map<string, TableDef>([['identities', identities]]);
                const drop = (column: string): MigrationRule => ({ rule: 'drop-column', table: 'identities', column });

                for (const column of ['keyId', 'publicKey']) {
                    const dropped = applyMigrationRules(tables(), [drop(column)]);
                    assertFalse(dropped.ok, `the provider's ${column} cannot be dropped`);
                    if (!dropped.ok) assertEquals(dropped.reason, `column 'identities.${column}' is named by the table's identity provider`, 'the reason names the provider');
                }
                const retyped = applyMigrationRules(tables(), [drop('publicKey'), { rule: 'add-column', table: 'identities', column: 'publicKey', def: { type: 'integer', nullable: true } }]);
                assertFalse(retyped.ok, 'nor dropped and added again as a nullable integer');
                if (!retyped.ok) assertEquals(retyped.index, 0, 'the drop is the refused rule');
                assertTrue(applyMigrationRules(tables(), [drop('name')]).ok, 'a column the provider does not name can be dropped');

                const { schema } = await createTestEnv([identities]);
                const preview = await schema.previewUpdate([drop('publicKey')], { version: '0.0.2' });
                assertTrue(preview.refused !== undefined, 'the preview refuses the drop too');
            }
        },
    ],
};
