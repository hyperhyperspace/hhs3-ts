import { createBasicCrypto, HASH_SHA256, createIdentity, SIGNING_ED25519, type OwnIdentity, type SigningName } from "@hyper-hyper-space/hhs3_crypto";
import { IDENTITIES_TABLE, identityRow, RSchemaImpl, RTableGroupImpl, usersSchemaTables, type RTableGroup } from "@hyper-hyper-space/hhs3_rdb";
import { version } from "@hyper-hyper-space/hhs3_mvt";
import { testing } from "@hyper-hyper-space/hhs3_util";
import { assertEquals, assertTrue } from "@hyper-hyper-space/hhs3_util/dist/test.js";
import {
    evaluateObserveGateKey,
    evaluateRowRestrictionKey,
    executeText,
    LanguageError,
    keyPassphraseRequiredFromError,
    KeyPassphraseRequiredError,
    MemoryKeyVault,
    MemDagBackend,
    openMemWorkspace,
    RdbRuntime,
    RdbSession,
    resolveRowIdPrefix,
    decodePublicKey,
    encodePublicKey,
    type KeyVault,
    type KeyRecord,
} from "../src/index.js";

const tests = [
    {
        name: '[RDB_RT01] openMemWorkspace attaches backend and registers types',
        invoke: async () => {
            const workspace = await openMemWorkspace();
            try {
                assertTrue(workspace.replica.getRegistry() !== undefined, 'registry present');
                const roots = workspace.roots.list();
                assertEquals(roots.length, 0, 'empty roots');
            } finally {
                await workspace.close();
            }
        },
    },
    {
        name: '[RDB_RT02] executeText creates schema and group roots',
        invoke: async () => {
            const runtime = await RdbRuntime.openMemory({ keyVault: new FakeKeyVault() });
            try {
                const session = runtime.session;
                await session.createKey('alice', 'correct');
                session.selectAuthor('alice');
                const result = await runtime.execute(setupScript());
                assertEquals(result.results.length, 5, 'five statements');
                assertEquals(session.workspace.roots.list('schema').length, 1, 'schema indexed');
                assertEquals(session.workspace.roots.list('catalog').length, 1, 'catalog indexed');
                assertEquals(session.workspace.roots.list('database').length, 1, 'database indexed');
                assertEquals(session.workspace.roots.list('group').length, 1, 'group created by the database');
                assertEquals(session.workspace.roots.list('other').length, 0, 'the deploy gate is not a root');
                assertEquals(result.results[2]?.deploy?.created.length, 1, 'CREATE DATABASE reports the created group');
            } finally {
                await runtime.close();
            }
        },
    },
    {
        name: '[RDB_RT03b] createObject without createRoot is indexed via subscribeNewRoot',
        invoke: async () => {
            const workspace = await openMemWorkspace();
            try {
                const hashSuite = workspace.replica.getHashSuite();
                const creator = await createIdentity(SIGNING_ED25519, hashSuite);
                const init = await RSchemaImpl.create({
                    name: 'fetched_schema',
                    creators: [{ keyId: creator.keyId, publicKey: creator.publicKey }],
                    tables: [{ name: 't', columns: { x: { type: 'string' } } }],
                });
                const obj = await workspace.replica.createObject(init);
                const schemas = workspace.roots.list('schema');
                assertEquals(schemas.length, 1, 'schema indexed without createRoot');
                assertEquals(schemas[0]?.name, 'fetched_schema', 'schema name from create payload');
                assertEquals(schemas[0]?.id, obj.getId(), 'indexed id matches created object');
            } finally {
                await workspace.close();
            }
        },
    },
    {
        name: '[RDB_RT03] rehydrateRoots reloads objects from the same backend',
        invoke: async () => {
            const crypto = createBasicCrypto();
            const hashSuite = crypto.hash(HASH_SHA256);
            const backend = new MemDagBackend(hashSuite);
            const keyVault = new FakeKeyVault();

            const runtime1 = await RdbRuntime.open({ backend, hashSuite, crypto, keyVault });
            await runtime1.session.createKey('alice', 'correct');
            runtime1.session.selectAuthor('alice');
            await runtime1.execute(setupScript());
            await runtime1.close();

            const runtime2 = await RdbRuntime.open({ backend, hashSuite, crypto, keyVault });
            try {
                assertEquals(runtime2.session.workspace.roots.list('schema').length, 1, 'schema rehydrated');
                assertEquals(runtime2.session.workspace.roots.list('catalog').length, 1, 'catalog rehydrated');
                assertEquals(runtime2.session.workspace.roots.list('database').length, 1, 'database rehydrated');
                assertEquals(runtime2.session.workspace.roots.list('group').length, 1, 'group rehydrated');
                assertEquals(runtime2.session.workspace.roots.list('other').length, 0, 'the deploy gate stays hidden');
                const selected = await runtime2.execute("SELECT sku, name FROM shop_prod.products;");
                assertEquals(selected.results[0]?.result.kind, 'select', 'select result');
            } finally {
                await runtime2.close();
            }
        },
    },
    {
        name: '[RDB_RT04] aliases resolve version refs',
        invoke: async () => {
            const runtime = await RdbRuntime.openMemory({ keyVault: new FakeKeyVault() });
            try {
                await runtime.session.createKey('alice', 'correct');
                runtime.session.selectAuthor('alice');
                await runtime.execute(setupScript());
                const group = runtime.session.workspace.roots.list('group')[0]!;
                runtime.session.setCurrentGroup(group.id);
                const dag = await group.object!.getScopedDag();
                const hashes: string[] = [];
                for await (const entry of dag.loadAllEntries()) hashes.push(entry.hash);
                runtime.session.aliases.set('version', 'cut', hashes[hashes.length - 1]! as import("@hyper-hyper-space/hhs3_crypto").B64Hash);
                const view = await runtime.execute('SET VIEW AT {cut};');
                assertEquals(view.results[0]?.result.kind, 'set-view', 'view set');
            } finally {
                await runtime.close();
            }
        },
    },
    {
        name: '[RDB_RT05] locked key throws KeyPassphraseRequiredError',
        invoke: async () => {
            const runtime = await RdbRuntime.openMemory({ keyVault: new FakeKeyVault() });
            try {
                await runtime.session.createKey('alice', 'correct');
                runtime.session.selectAuthor('alice');
                await runtime.execute(setupScript());

                // shop_prod has no USING IDENTITIES, so its writes are never
                // signed; a schema change always is
                const fresh = new RdbSession({ workspace: runtime.workspace, keyVault: runtime.session.keyVault });
                let required: KeyPassphraseRequiredError | undefined;
                try {
                    await executeText(fresh, 'ALTER SCHEMA shop AS (ADD COLUMN products.note string NULL) BY $alice;');
                } catch (e) {
                    required = e instanceof KeyPassphraseRequiredError
                        ? e
                        : keyPassphraseRequiredFromError(e) ?? undefined;
                }
                assertTrue(required !== undefined, 'locked key fails');
            } finally {
                await runtime.close();
            }
        },
    },
    {
        name: '[RDB_RT06] rowId prefixes resolve against table view',
        invoke: async () => {
            const runtime = await RdbRuntime.openMemory({ keyVault: new FakeKeyVault() });
            try {
                await runtime.session.createKey('alice', 'correct');
                runtime.session.selectAuthor('alice');
                await runtime.execute(setupScript());
                const group = runtime.session.workspace.roots.list('group')[0]!;
                const groupObj = group.object as RTableGroup;
                const table = await (groupObj as any).getTable('products');
                const rowIds = await (await table.getView()).liveRowIds();
                assertEquals(rowIds.length, 1, 'one row');
                const at = await (await table.getScopedDag()).getFrontier();
                const resolved = await resolveRowIdPrefix(
                    rowIds[0]!.slice(0, 8),
                    {
                        groupId: group.id,
                        group: groupObj,
                        tableName: 'products',
                        table,
                    },
                    at,
                );
                assertEquals(resolved, rowIds[0], 'prefix resolves');
            } finally {
                await runtime.close();
            }
        },
    },
    {
        name: '[RDB_RT07] ref-auto-update emits structured events',
        invoke: async () => {
            const runtime = await RdbRuntime.openMemory({ keyVault: new FakeKeyVault(), refAutoUpdate: 'auto' });
            try {
                await runtime.session.createKey('alice', 'correct');
                runtime.session.selectAuthor('alice');
                await runtime.execute(crossGroupSetupScript());
                const inserted = await runtime.execute("INSERT INTO users.identities (name) VALUES ('ada');");
                const events = inserted.results[0]?.refUpdates ?? [];
                assertTrue(events.some((e) => e.kind === 'updated'), 'ref update event');
            } finally {
                await runtime.close();
            }
        },
    },
    {
        name: '[RDB_RT08] session aliases are isolated per session',
        invoke: async () => {
            const runtime = await RdbRuntime.openMemory({ keyVault: new FakeKeyVault() });
            try {
                const session2 = new RdbSession({ workspace: runtime.workspace, keyVault: runtime.session.keyVault });
                runtime.session.aliases.set('group', 'prod', 'abc123==' as import("@hyper-hyper-space/hhs3_crypto").B64Hash);
                assertEquals(session2.aliases.get('group', 'prod'), undefined, 'aliases isolated');
            } finally {
                await runtime.close();
            }
        },
    },
    {
        name: '[RDB_RT09] MemoryKeyVault creates and unlocks ephemeral identities',
        invoke: async () => {
            const vault = new MemoryKeyVault();
            const identity = await vault.create('alice', 'correct');

            assertEquals(identity.publicKey.suite, SIGNING_ED25519, 'defaults to Ed25519');
            assertEquals(vault.list().length, 1, 'key is listed');
            assertEquals(vault.resolveRecord('alice').keyId, identity.keyId, 'exact label resolves');
            assertEquals(vault.resolvePublic('alice').keyId, identity.keyId, 'public key resolves');

            const prefix = identity.keyId.slice(0, 8);
            const unlocked = await vault.unlock(`#${prefix}`, 'correct');
            assertEquals(unlocked.keyId, identity.keyId, 'key-id prefix unlocks');
            assertEquals(unlocked.secretKey.length, identity.secretKey.length, 'secret key is retained');

            await expectError(
                () => vault.unlock('alice', 'incorrect'),
                'Wrong passphrase',
                'wrong passphrase rejected',
            );
            await expectError(
                () => vault.create('alice', 'another'),
                'already exists',
                'duplicate label rejected',
            );
        },
    },
    {
        name: '[RDB_RT11] group names resolve within a database: db.group, the current database, or a unique match',
        invoke: async () => {
            const runtime = await RdbRuntime.openMemory({ keyVault: new FakeKeyVault() });
            try {
                await runtime.session.createKey('alice', 'correct');
                runtime.session.selectAuthor('alice');
                await runtime.execute(`
CREATE SCHEMA shop CREATORS ($me) AS (TABLE products (sku string) ALLOW all IF true);
CREATE SCHEMA misc CREATORS ($me) AS (TABLE notes (text string) ALLOW all IF true);
CREATE CATALOG shop_catalog VERSION '1.0.0' AS (TABLEGROUP shop_prod USING SCHEMA shop);
CREATE CATALOG misc_catalog VERSION '1.0.0' AS (TABLEGROUP notes USING SCHEMA misc);
CREATE DATABASE east USING CATALOG shop_catalog;
CREATE DATABASE west USING CATALOG shop_catalog;
CREATE DATABASE other USING CATALOG misc_catalog;
`);
                assertEquals(runtime.session.workspace.roots.list('group').length, 3, 'one group per database');

                // CREATE DATABASE made 'other' current: shop_prod is elsewhere.
                await expectRunError(runtime, "INSERT INTO shop_prod.products (sku) VALUES ('x');",
                    'use east.shop_prod or west.shop_prod', 'the error suggests the qualified names');

                await runtime.execute("INSERT INTO east.shop_prod.products (sku) VALUES ('e1');");
                await runtime.execute("USE DATABASE west; INSERT INTO shop_prod.products (sku) VALUES ('w1');");
                const east = await runtime.execute('SELECT sku FROM east.shop_prod.products;');
                const west = await runtime.execute('SELECT sku FROM shop_prod.products;');
                const skus = (r: typeof east) => r.results[0]!.result.kind === 'select'
                    ? r.results[0]!.result.rows.map((row) => row.values['sku']) : [];
                assertEquals(JSON.stringify(skus(east)), JSON.stringify(['e1']), 'east has its own row');
                assertEquals(JSON.stringify(skus(west)), JSON.stringify(['w1']), 'the current database is west');

                const fresh = new RdbSession({ workspace: runtime.workspace, keyVault: runtime.session.keyVault });
                await expectError(() => executeText(fresh, 'SELECT sku FROM shop_prod.products;'),
                    'Ambiguous group', 'without a current database, two matches are ambiguous');
                const unique = await executeText(fresh, 'SELECT text FROM notes.notes;');
                assertEquals(unique.results[0]?.result.kind, 'select', 'a unique name resolves across databases');
            } finally {
                await runtime.close();
            }
        },
    },
    {
        name: '[RDB_RT12] UPDATE CATALOG deploys a release; the group LOG labels the deploy',
        invoke: async () => {
            const runtime = await RdbRuntime.openMemory({ keyVault: new FakeKeyVault() });
            try {
                await runtime.session.createKey('alice', 'correct');
                runtime.session.selectAuthor('alice');
                await runtime.execute(setupScript());
                await runtime.execute(`
ALTER SCHEMA shop AS (ADD COLUMN products.price integer DEFAULT 0);
ALTER CATALOG shop_catalog VERSION '1.1.0' AS (UPDATE SCHEMA shop TO LATEST ON shop_prod);
`);
                const deployed = await runtime.execute("UPDATE CATALOG shop_catalog TO '1.1.0' ON shop_db;");
                const result = deployed.results[0]!.result;
                assertTrue(result.kind === 'update-catalog' && result.update.deployed.length === 1, 'one group deployed');
                assertTrue(result.kind === 'update-catalog' && result.update.commit !== undefined, 'the release is recorded');

                await runtime.execute("INSERT INTO shop_prod.products (sku, name, price) VALUES ('B', 'Gadget', 3);");
                const log = await runtime.execute('LOG shop_prod;');
                const logResult = log.results[0]!.result;
                assertTrue(logResult.kind === 'log', 'log result');
                if (logResult.kind !== 'log') return;
                assertEquals(logResult.renderContext.deployLabels !== undefined
                    && Object.values(logResult.renderContext.deployLabels).includes('shop_catalog 1.1.0'), true,
                'the deploy is labeled with the release that pins it');

                await expectRunError(runtime, "UPDATE CATALOG shop_catalog TO '9.9.9' ON shop_db;",
                    "no release '9.9.9'", 'an unknown release is rejected');
            } finally {
                await runtime.close();
            }
        },
    },
    {
        name: '[RDB_RT13] source mode: CREATE CATALOG without VERSION takes the given version',
        invoke: async () => {
            const runtime = await RdbRuntime.openMemory({ keyVault: new FakeKeyVault() });
            try {
                await runtime.session.createKey('alice', 'correct');
                runtime.session.selectAuthor('alice');
                const source = `
CREATE SCHEMA shop CREATORS ($alice) AS (TABLE products (sku string));
CREATE CATALOG shop_catalog CREATORS ($alice) AS (TABLEGROUP shop_prod USING SCHEMA shop);
`;
                await expectRunError(runtime, source, 'requires VERSION', 'outside source mode a catalog needs VERSION');

                const run = await runtime.execute(source, { source: { catalogVersion: '2.0.0', schemaVersion: '2.0.0' } });
                const schema = run.results[0]!.result;
                assertTrue(schema.kind === 'create-plan' && schema.plan.kind === 'create-schema', 'the schema is created');
                if (schema.kind !== 'create-plan' || schema.plan.kind !== 'create-schema') return;
                assertEquals(schema.plan.payload.version, '2.0.0', 'an omitted schema VERSION takes the catalog version');
                const created = run.results[1]!.result;
                assertTrue(created.kind === 'create-plan' && created.plan.kind === 'create-catalog', 'the catalog is created');
                if (created.kind !== 'create-plan' || created.plan.kind !== 'create-catalog') return;
                assertEquals(created.plan.payload.version, '2.0.0', 'with the source version');

                const explicit = await runtime.execute(`
CREATE SCHEMA other CREATORS ($alice) VERSION '0.9.0' AS (TABLE products (sku string));
CREATE CATALOG other_catalog CREATORS ($alice) AS (TABLEGROUP other_prod USING SCHEMA other);
`, { source: { catalogVersion: '2.0.0', schemaVersion: '2.0.0' } });
                const kept = explicit.results[0]!.result;
                assertTrue(kept.kind === 'create-plan' && kept.plan.kind === 'create-schema', 'the versioned schema is created');
                if (kept.kind !== 'create-plan' || kept.plan.kind !== 'create-schema') return;
                assertEquals(kept.plan.payload.version, '0.9.0', 'a written schema VERSION is kept');
            } finally {
                await runtime.close();
            }
        },
    },
    {
        name: '[RDB_RT14] a rejected create is a VALIDATION_REJECTED diagnostic at its statement',
        invoke: async () => {
            const runtime = await RdbRuntime.openMemory({ keyVault: new FakeKeyVault() });
            try {
                await runtime.session.createKey('alice', 'correct');
                runtime.session.selectAuthor('alice');
                await runtime.execute(`
CREATE SCHEMA stock CREATORS ($me) AS (TABLE items (label string, qty integer MIN 0 MAX 10));
CREATE CATALOG stock_catalog VERSION '1.0.0' PARAMS (:qty integer) AS (
  TABLEGROUP store USING SCHEMA stock WITH ROWS (items (label = 'start', qty = :qty))
);
`);
                let error: unknown;
                try {
                    await runtime.execute("CREATE SCHEMA other CREATORS ($me) AS (TABLE t (x string));\n\nCREATE DATABASE stock_db\n  USING CATALOG stock_catalog WITH PARAMS (:qty = 200);");
                } catch (e) {
                    error = e;
                }
                assertTrue(error instanceof LanguageError, `a LanguageError, got ${String(error)}`);
                if (!(error instanceof LanguageError)) return;
                const [diagnostic] = error.diagnostics;
                assertEquals(diagnostic?.code, 'VALIDATION_REJECTED', 'the rejection keeps its code');
                assertTrue(diagnostic?.message.includes('200 is out of range [0, 10]') ?? false, diagnostic?.message ?? 'no message');
                assertEquals(diagnostic?.span?.line, 3, 'reported at the CREATE DATABASE line');
            } finally {
                await runtime.close();
            }
        },
    },
    {
        name: '[RDB_RT10] MemoryKeyVault resolves exact labels before unambiguous prefixes',
        invoke: async () => {
            const vault = new MemoryKeyVault();
            const first = await vault.create('first', 'one');
            const prefixLabel = first.keyId.slice(0, 8);
            const second = await vault.create(prefixLabel, 'two');

            assertEquals(vault.resolveRecord(prefixLabel).keyId, second.keyId, 'exact label wins');
            assertEquals(vault.resolveRecord(`#${first.keyId}`).keyId, first.keyId, 'full key id resolves');
            await expectError(
                async () => vault.resolveRecord(''),
                'Ambiguous key prefix',
                'ambiguous prefix rejected',
            );
            await expectError(
                async () => vault.resolveRecord('not-a-key'),
                'Unknown key',
                'unknown key rejected',
            );
        },
    },
    {
        name: '[RDB_RT15] author suggestion evaluates restrictions with the group\'s schema params, and accepts no key in a group without identities',
        invoke: async () => {
            const runtime = await RdbRuntime.openMemory();
            try {
                const admin = await createIdentity(SIGNING_ED25519, createBasicCrypto().hash(HASH_SHA256));
                const schema = (await runtime.workspace.replica.createObject(await RSchemaImpl.create({
                    name: 'limited',
                    version: '1.0.0',
                    creators: [{ keyId: admin.keyId, publicKey: admin.publicKey }],
                    params: [{ name: 'max_qty', type: 'integer', default: 5 }],
                    tables: [
                        usersSchemaTables().find((t) => t.name === IDENTITIES_TABLE)!,
                        {
                            name: 'orders',
                            columns: { qty: { type: 'integer', readonly: true } },
                            restrictions: [{
                                on: 'insert',
                                rule: { p: 'cmp', cmp: 'le', left: { col: 'qty' }, right: { param: 'max_qty' } },
                            }],
                        },
                    ],
                }))) as RSchemaImpl;
                const pin = version(...await (await schema.getScopedDag()).getFrontier());
                const createGroup = async (name: string, provided: boolean) => (await runtime.workspace.replica.createObject(await RTableGroupImpl.create({
                    name,
                    seed: `rt15-${name}`,
                    schemaRef: schema.getId(),
                    schemaVersion: pin,
                    ...(provided ? { idProvider: IDENTITIES_TABLE, initialRows: { [IDENTITIES_TABLE]: [identityRow('id-admin', admin)] } } : {}),
                }))) as RTableGroupImpl;
                const check = async (group: RTableGroupImpl, qty: number) => evaluateRowRestrictionKey({
                    kind: 'insert',
                    ast: {} as never,
                    table: { group, tableName: 'orders' } as never,
                    values: { qty },
                    at: version(...await (await group.getScopedDag()).getFrontier()),
                    uuid: `row-${qty}`,
                }, admin.keyId);

                const group = await createGroup('orders', true);
                assertEquals(await check(group, 4), 'accepted', 'qty 4 passes against the schema default :max_qty = 5');
                assertEquals(await check(group, 9), 'not-permitted', 'qty 9 fails against :max_qty = 5');

                // validation refuses every authored write of a group without an identity provider
                const anonymous = await createGroup('anonymous_orders', false);
                assertEquals(await check(anonymous, 4), 'unverifiable', 'a key that passes the restriction still cannot sign');
            } finally {
                await runtime.close();
            }
        },
    },
    {
        name: '[RDB_RT16] a local statement catches up every stale binding of the workspace, not only observers of the group it wrote',
        invoke: async () => {
            const runtime = await autoRuntime();
            try {
                await runtime.execute(crossGroupSetupScript() + `
CREATE SCHEMA notes_schema CREATORS ($me) AS (TABLE notes (body string) ALLOW all IF true);
CREATE CATALOG notes_catalog VERSION '1.0.0' AS (TABLEGROUP notes_g USING SCHEMA notes_schema);
CREATE DATABASE notes_db USING CATALOG notes_catalog;
`);
                const users = groupNamed(runtime, 'users');
                const shop = groupNamed(runtime, 'shop_prod');
                // a write to users that no statement inspects, as if it arrived by sync
                await (await users.getTable('identities')).insert('remote-1', { name: 'remote' });
                assertTrue(!await observes(shop, users), "shop's view of users is behind");

                const result = await runtime.execute("INSERT INTO notes_g.notes (body) VALUES ('x');");
                assertTrue(await observes(shop, users), 'an unrelated statement catches it up');
                assertTrue((result.results[0]?.refUpdates ?? []).some((e) => e.kind === 'updated' && e.observerGroupId === shop.getId()),
                    'the catch-up is reported');
            } finally {
                await runtime.close();
            }
        },
    },
    {
        name: '[RDB_RT17] one check observes a group a gate reads before the binding the gate guards',
        invoke: async () => {
            const runtime = await autoRuntime();
            try {
                await runtime.execute(gateGraphSetupScript());
                const k = groupNamed(runtime, 'k');
                const h = groupNamed(runtime, 'h');
                const g = groupNamed(runtime, 'g');
                const me = (await runtime.session.currentAuthor())!;
                // alice's cap arrives in k, and an item in h, with no statement
                await (await k.getTable('caps')).insert('cap-me', { grantee: me.keyId });
                await (await h.getTable('items')).insert('item-1', { body: 'x' });

                const result = await runtime.execute("INSERT INTO notes_g.notes (body) VALUES ('y');");
                const updated = (result.results[0]?.refUpdates ?? []).filter((e) => e.kind === 'updated' && e.observerGroupId === g.getId());
                assertEquals(updated.length, 2, 'g observes k and h in one check');
                assertTrue(await observes(g, k) && await observes(g, h),
                    "h's gate reads k.caps, so k is observed first and the gate sees the new cap");
            } finally {
                await runtime.close();
            }
        },
    },
    {
        name: '[RDB_RT18] UPDATE REF starts a check: the binding whose gate reads the observed group is observed in the same statement',
        invoke: async () => {
            const runtime = await autoRuntime();
            try {
                await runtime.execute(gateGraphSetupScript());
                const k = groupNamed(runtime, 'k');
                const h = groupNamed(runtime, 'h');
                const g = groupNamed(runtime, 'g');
                const me = (await runtime.session.currentAuthor())!;
                await (await k.getTable('caps')).insert('cap-me', { grantee: me.keyId });
                await (await h.getTable('items')).insert('item-1', { body: 'x' });

                const result = await runtime.execute('UPDATE REF k TO LATEST ON g;');
                assertTrue(await observes(g, h), 'after observing k, the check observes h');
                assertTrue((result.results[0]?.refUpdates ?? []).some((e) => e.kind === 'updated' && e.observerGroupId === g.getId()),
                    "h's observe is reported in the UPDATE REF's result");
            } finally {
                await runtime.close();
            }
        },
    },
    {
        name: '[RDB_RT19] a binding no local author can advance is caught up quietly, and reported only when the statement wrote the bound group',
        invoke: async () => {
            const runtime = await autoRuntime();
            try {
                await runtime.execute(gateGraphSetupScript());
                const h = groupNamed(runtime, 'h');
                const g = groupNamed(runtime, 'g');
                // nobody here holds a cap in k, so g cannot observe h
                await (await h.getTable('items')).insert('item-1', { body: 'x' });

                const quiet = await runtime.execute("INSERT INTO notes_g.notes (body) VALUES ('y');");
                assertTrue(!(quiet.results[0]?.refUpdates ?? []).some((e) => e.observerGroupId === g.getId() && e.kind !== 'updated'),
                    'an unrelated statement reports no failure for g');
                const written = await runtime.execute("INSERT INTO h.items (body) VALUES ('z');");
                assertTrue((written.results[0]?.refUpdates ?? []).some((e) => e.observerGroupId === g.getId() && e.kind !== 'updated'),
                    'a write to h reports that g could not observe it');
                assertTrue(!await observes(g, h), 'g stays behind');
            } finally {
                await runtime.close();
            }
        },
    },
    {
        name: '[RDB_RT20] a locked author is offered for unlocking only for a binding of a group the statement wrote',
        invoke: async () => {
            const keyVault = new FakeKeyVault();
            const runtime = await RdbRuntime.openMemory({ keyVault, refAutoUpdate: 'auto' });
            try {
                await runtime.session.createKey('alice', 'correct');
                runtime.session.selectAuthor('alice');
                const bob = await keyVault.create('bob', 'correct');   // in the keystore, locked in the session
                await runtime.execute(gateGraphSetupScript().replace(
                    'WITH ROWS (identities (keyId = $me, publicKey = publicKey($me))),',
                    'WITH ROWS (identities (keyId = $me, publicKey = publicKey($me)), identities (keyId = $bob, publicKey = publicKey($bob))),',
                ));
                const k = groupNamed(runtime, 'k');
                const h = groupNamed(runtime, 'h');
                const g = groupNamed(runtime, 'g');
                // only bob holds a cap, and an item arrives in h with no statement
                await (await k.getTable('caps')).insert('cap-bob', { grantee: bob.keyId });
                await (await h.getTable('items')).insert('item-1', { body: 'x' });

                let prompts = 0;
                const options = {
                    canPrompt: () => true,
                    confirmRefUpdateUnlock: async () => {},
                    unlockIdentity: async () => { prompts++; return bob; },
                };
                await runtime.execute("INSERT INTO notes_g.notes (body) VALUES ('y');", options);
                assertEquals(prompts, 0, 'an unrelated statement does not prompt for the stale binding');
                assertTrue(await observes(g, k) && !await observes(g, h), 'g catches up k, and h waits for an author');

                const written = await runtime.execute("INSERT INTO h.items (body) VALUES ('z');", options);
                assertEquals(prompts, 1, 'a write to h offers bob for unlocking');
                assertTrue(await observes(g, h), "g observes h's frontier as bob");
                assertTrue((written.results[0]?.refUpdates ?? []).some((e) => e.kind === 'updated' && e.observerGroupId === g.getId()),
                    'the observe is reported');
            } finally {
                await runtime.close();
            }
        },
    },
    {
        name: '[RDB_RT21] UPDATE CATALOG observes the deployed groups in gate-graph order',
        invoke: async () => {
            // auto-update off: only the catalog update observes
            const runtime = await RdbRuntime.openMemory({ keyVault: new FakeKeyVault() });
            try {
                await runtime.session.createKey('alice', 'correct');
                runtime.session.selectAuthor('alice');
                await runtime.execute(gateGraphSetupScript());
                const g = groupNamed(runtime, 'g');
                const k = groupNamed(runtime, 'k');
                const h = groupNamed(runtime, 'h');
                // the cap reaches k, and g does not observe it
                await runtime.execute('INSERT INTO k.caps (grantee) VALUES ($me);');
                assertTrue(!await observes(g, k), "g's view of k lacks the cap");

                await runtime.execute(`
ALTER SCHEMA k_schema AS (ADD COLUMN caps.note string NULL);
ALTER SCHEMA h_schema AS (ADD COLUMN items.note string NULL);
ALTER CATALOG gate_catalog VERSION '1.1.0' AS (UPDATE SCHEMA k_schema TO LATEST ON k, UPDATE SCHEMA h_schema TO LATEST ON h);
`);
                const deployed = await runtime.execute("UPDATE CATALOG gate_catalog TO '1.1.0' ON gate_db;");
                const result = deployed.results[0]!.result;
                assertTrue(result.kind === 'update-catalog', 'update-catalog result');
                if (result.kind !== 'update-catalog') return;
                assertEquals(result.update.deployed.length, 2, 'k and h deployed');
                assertEquals(result.update.observeFailures.map((f) => f.message).join('; '), '',
                    "h's gate reads k.caps, so k is observed first and the gate sees the cap");
                assertEquals(result.update.observed.filter((o) => o.groupId === g.getId()).map((o) => o.binding).join(','), 'k,h',
                    'g observes k, then h');
                assertTrue(await observes(g, k) && await observes(g, h), 'g is at both frontiers');
            } finally {
                await runtime.close();
            }
        },
    },
    {
        name: '[RDB_RT22] an automatic ref update of the group that holds the identities is signed by a key registered only in the version it imports',
        invoke: async () => {
            for (const mode of ['auto', 'self'] as const) {
                const runtime = await newMemberRuntime(mode);
                try {
                    const { users, chat, bob } = await newMemberWritesUsers(runtime, { registered: true });
                    const outcomes = await refUpdatesOn(runtime, chat, "INSERT INTO users.caps (grantee) VALUES ('x');");
                    assertEquals(outcomes.map((e) => e.kind).join(','), 'updated',
                        `${mode}: chat observes users, and nothing fails: ${outcomes.map((e) => e.message).join('; ')}`);
                    assertTrue(await observes(chat, users), `${mode}: chat is at the frontier of users`);
                    const entry = await (await chat.getScopedDag()).loadEntry(outcomes[0]!.entryHash!);
                    assertEquals((entry?.payload as { author?: string } | undefined)?.author, bob.keyId,
                        `${mode}: the observe is signed by bob, the statement's author, whom it brings into chat's identities`);
                    await runtime.execute("INSERT INTO chat.messages (body) VALUES ('hi');");
                } finally {
                    await runtime.close();
                }
            }
        },
    },
    {
        name: '[RDB_RT23] an automatic ref update does not sign with a key the imported version does not register: auto observes with another key, self skips and says why',
        invoke: async () => {
            // bob holds a cap in users and is not in its identities, so the write to users is anonymous
            const auto = await newMemberRuntime('auto');
            try {
                const { users, chat, alice } = await newMemberWritesUsers(auto, { registered: false });
                const outcomes = await refUpdatesOn(auto, chat, "INSERT INTO users.caps (grantee) VALUES ('x') BY NOBODY;");
                assertEquals(outcomes.map((e) => e.kind).join(','), 'updated',
                    `chat observes users, and nothing fails: ${outcomes.map((e) => e.message).join('; ')}`);
                assertTrue(await observes(chat, users), 'chat is at the frontier of users');
                const entry = await (await chat.getScopedDag()).loadEntry(outcomes[0]!.entryHash!);
                assertEquals((entry?.payload as { author?: string } | undefined)?.author, alice.keyId,
                    'the observe is signed by alice, whom chat can verify, not by bob');
            } finally {
                await auto.close();
            }

            const self = await newMemberRuntime('self');
            try {
                const { users, chat, bob } = await newMemberWritesUsers(self, { registered: false });
                const outcomes = await refUpdatesOn(self, chat, "INSERT INTO users.caps (grantee) VALUES ('x') BY NOBODY;");
                assertEquals(outcomes.map((e) => e.kind).join(','), 'skipped', outcomes.map((e) => e.message).join('; '));
                assertEquals(outcomes[0]!.message, "ref update on chat skipped: $bob not in chat's identities", 'the skip names the reason');
                assertTrue(!await observes(chat, users), 'chat stays behind');

                const opPos = version(...await (await chat.getScopedDag()).getFrontier());
                const imported = version(...await (await users.getScopedDag()).getFrontier());
                const check = (keyId: string) => evaluateObserveGateKey(chat, users.getId(), { opPos, imported, fold: 'admission' }, keyId);
                assertEquals(await check(bob.keyId), 'unverifiable', 'bob passes the gate and is not registered in the imported version');
                const carol = await self.session.createKey('carol', 'correct');
                assertEquals(await check(carol.keyId), 'not-permitted', 'carol holds no cap');
            } finally {
                await self.close();
            }
        },
    },
    {
        name: '[RDB_RT24] a refused write\'s hint and sign-and-retry offer only keys the group can verify',
        invoke: async () => {
            const runtime = await RdbRuntime.openMemory({ keyVault: new FakeKeyVault() });
            try {
                // bob comes first in the keystore, so a scan that ignored the identities would meet him first
                const bob = await runtime.session.createKey('bob', 'correct');
                const alice = await runtime.session.createKey('alice', 'correct');
                const carol = await runtime.session.createKey('carol', 'correct');
                runtime.session.selectAuthor('alice');
                await runtime.execute(`
CREATE SCHEMA club_schema CREATORS ($me) AS (
  TABLE identities (keyId string PUB READONLY, publicKey string PUB READONLY) IDENTITY PROVIDER ALLOW insert IF true,
  TABLE members (keyId string PUB) ALLOW all IF true,
  TABLE posts (body string) ALLOW insert IF EXISTS (members WHERE keyId = $author)
);
CREATE CATALOG club_catalog VERSION '1.0.0' AS (
  TABLEGROUP club USING SCHEMA club_schema USING IDENTITIES identities
    WITH ROWS (
      identities (keyId = $alice, publicKey = publicKey($alice)),
      identities (keyId = $carol, publicKey = publicKey($carol)),
      members (keyId = $alice),
      members (keyId = $bob)
    )
);
CREATE DATABASE club_db USING CATALOG club_catalog;
`);
                // bob is a member but not in club's identities; carol is in its identities but not a member
                runtime.session.selectAuthor('carol');
                const offered: string[] = [];
                let error: unknown;
                try {
                    await runtime.execute("INSERT INTO club.posts (body) VALUES ('hi');", {
                        canPrompt: () => true,
                        confirmSignRetry: async (label) => { offered.push(label); return false; },
                    });
                } catch (e) {
                    error = e;
                }
                assertTrue(error instanceof LanguageError, `the insert is refused: ${String(error)}`);
                assertEquals(offered.join(','), '$alice', 'sign-and-retry offers alice, not bob');
                assertEquals((error as LanguageError).hints.join('\n'), 'hint: BY $alice', 'the hint names alice only');

                const club = groupNamed(runtime, 'club');
                const at = version(...await (await club.getScopedDag()).getFrontier());
                const check = (keyId: string) => evaluateRowRestrictionKey({
                    kind: 'insert',
                    ast: {} as never,
                    table: { group: club, tableName: 'posts' } as never,
                    values: { body: 'hi' },
                    at,
                    uuid: 'row-1',
                }, keyId);
                assertEquals(await check(alice.keyId), 'accepted', 'alice is a member club can verify');
                assertEquals(await check(bob.keyId), 'unverifiable', 'bob is a member club cannot verify');
                assertEquals(await check(carol.keyId), 'not-permitted', 'carol is not a member');
            } finally {
                await runtime.close();
            }
        },
    },
    {
        name: '[RDB_RT25] one check observes the group that holds the identities before a binding the new key signs for',
        invoke: async () => {
            const runtime = await RdbRuntime.openMemory({ keyVault: new FakeKeyVault(), refAutoUpdate: 'auto' });
            try {
                await runtime.session.createKey('alice', 'correct');
                const bob = await runtime.session.createKey('bob', 'correct');
                runtime.session.selectAuthor('alice');
                // room's gate on data reads its own members, so the gate graph does not order users and data
                await runtime.execute(`
CREATE SCHEMA users_schema CREATORS ($me) AS (
  TABLE identities (keyId string PUB READONLY, publicKey string PUB READONLY) IDENTITY PROVIDER ALLOW insert IF true
);
CREATE SCHEMA data_schema CREATORS ($me) AS (TABLE items (body string) ALLOW all IF true);
CREATE SCHEMA room_schema CREATORS ($me) AS (TABLE members (keyId string PUB) ALLOW all IF true);
CREATE CATALOG room_catalog VERSION '1.0.0' AS (
  TABLEGROUP users USING SCHEMA users_schema USING IDENTITIES identities
    WITH ROWS (identities (keyId = $alice, publicKey = publicKey($alice))),
  TABLEGROUP data USING SCHEMA data_schema,
  TABLEGROUP room USING SCHEMA room_schema BIND users => users, data => data USING IDENTITIES users.identities
    ALLOW UPDATE REF data IF EXISTS (members WHERE keyId = $author)
    WITH ROWS (members (keyId = $bob))
);
CREATE DATABASE room_db USING CATALOG room_catalog;
`);
                const users = groupNamed(runtime, 'users');
                const data = groupNamed(runtime, 'data');
                const room = groupNamed(runtime, 'room');
                // bob is registered in users, and an item reaches data, with no statement
                await (await users.getTable(IDENTITIES_TABLE)).insert('id-bob', identityRow('id-bob', bob).values);
                await (await data.getTable('items')).insert('item-1', { body: 'x' });
                runtime.session.selectAuthor('bob');

                const outcomes = await refUpdatesOn(runtime, room, "INSERT INTO data.items (body) VALUES ('y');");
                assertEquals(outcomes.map((e) => e.kind).join(','), 'updated,updated',
                    `room observes users and then data: ${outcomes.map((e) => e.message).join('; ')}`);
                assertTrue(await observes(room, users) && await observes(room, data),
                    'bob, the only member, signs the observe of data once room has observed his registration');
            } finally {
                await runtime.close();
            }
        },
    },
];

// users holds identities and caps; chat takes its identities from users, and
// its gate on users reads users.caps at the version being imported. alice is
// registered and capped at creation.
async function newMemberRuntime(mode: 'auto' | 'self'): Promise<RdbRuntime> {
    const runtime = await RdbRuntime.openMemory({ keyVault: new FakeKeyVault(), refAutoUpdate: mode });
    await runtime.session.createKey('alice', 'correct');
    await runtime.session.createKey('bob', 'correct');
    runtime.session.selectAuthor('alice');
    await runtime.execute(`
CREATE SCHEMA users_schema CREATORS ($me) AS (
  TABLE identities (keyId string PUB READONLY, publicKey string PUB READONLY) IDENTITY PROVIDER ALLOW insert IF true,
  TABLE caps (grantee string PUB) ALLOW all IF true
);
CREATE SCHEMA chat_schema CREATORS ($me) AS (TABLE messages (body string) ALLOW all IF true);
CREATE CATALOG chat_catalog VERSION '1.0.0' AS (
  TABLEGROUP users USING SCHEMA users_schema USING IDENTITIES identities
    WITH ROWS (identities (keyId = $alice, publicKey = publicKey($alice)), caps (grantee = $alice)),
  TABLEGROUP chat USING SCHEMA chat_schema BIND users => users USING IDENTITIES users.identities
    ALLOW UPDATE REF users IF EXISTS (users.caps WHERE grantee = $author)
);
CREATE DATABASE chat_db USING CATALOG chat_catalog;
`);
    return runtime;
}

// bob is capped in users, and registered there when `registered`, with no
// statement, so chat's view of users doesn't hold him, and bob becomes the
// current author.
async function newMemberWritesUsers(runtime: RdbRuntime, opts: { registered: boolean }): Promise<{ users: RTableGroupImpl; chat: RTableGroupImpl; alice: OwnIdentity; bob: OwnIdentity }> {
    const users = groupNamed(runtime, 'users');
    const chat = groupNamed(runtime, 'chat');
    const alice = runtime.session.resolveIdentity('alice')!;
    const bob = runtime.session.resolveIdentity('bob')!;
    assertTrue(await observes(chat, users), "chat's view of users holds alice");
    if (opts.registered) await (await users.getTable(IDENTITIES_TABLE)).insert('id-bob', identityRow('id-bob', bob).values);
    await (await users.getTable('caps')).insert('cap-bob', { grantee: bob.keyId });
    assertTrue(!await observes(chat, users), "chat's view of users lacks bob");
    runtime.session.selectAuthor('bob');
    return { users, chat, alice, bob };
}

async function refUpdatesOn(runtime: RdbRuntime, observer: RTableGroupImpl, sql: string) {
    const result = await runtime.execute(sql);
    return (result.results[0]?.refUpdates ?? []).filter((e) => e.observerGroupId === observer.getId());
}

class FakeKeyVault implements KeyVault {
    private keys: StoredKeyRecord[] = [];

    list(): KeyRecord[] {
        return this.keys.map(({ label, keyId, publicKey }) => ({ label, keyId, publicKey }));
    }

    async create(label: string, _passphrase: string, signingName?: SigningName): Promise<OwnIdentity> {
        const hashSuite = createBasicCrypto().hash(HASH_SHA256);
        const identity = await createIdentity(signingName ?? SIGNING_ED25519, hashSuite);
        this.keys.push({ label, keyId: identity.keyId, publicKey: encodePublicKey(identity.publicKey) });
        return identity;
    }

    async unlock(labelOrPrefix: string, _passphrase: string): Promise<OwnIdentity> {
        const record = this.resolveRecord(labelOrPrefix);
        const hashSuite = createBasicCrypto().hash(HASH_SHA256);
        const identity = await createIdentity(SIGNING_ED25519, hashSuite);
        return { ...identity, keyId: record.keyId };
    }

    resolvePublic(labelOrPrefix: string) {
        const record = this.resolveRecord(labelOrPrefix);
        return { keyId: record.keyId, publicKey: decodePublicKey(record.publicKey) };
    }

    resolveRecord(labelOrPrefix: string): KeyRecord {
        const normalized = labelOrPrefix.startsWith('#') ? labelOrPrefix.slice(1) : labelOrPrefix;
        const labelMatch = this.keys.find((key) => key.label === normalized);
        if (labelMatch !== undefined) return labelMatch;

        const keyMatches = this.keys.filter((key) => key.keyId.startsWith(normalized));
        if (keyMatches.length === 1) return keyMatches[0]!;
        if (keyMatches.length === 0) throw new Error(`Unknown key '${labelOrPrefix}'`);
        throw new Error(`Ambiguous key prefix '${labelOrPrefix}'`);
    }
}

type StoredKeyRecord = KeyRecord;

async function expectError(
    invoke: () => unknown | Promise<unknown>,
    message: string,
    description: string,
): Promise<void> {
    let thrown: unknown;
    try {
        await invoke();
    } catch (e) {
        thrown = e;
    }
    assertTrue(
        thrown instanceof Error && thrown.message.includes(message),
        description,
    );
}

async function autoRuntime(): Promise<RdbRuntime> {
    const runtime = await RdbRuntime.openMemory({ keyVault: new FakeKeyVault(), refAutoUpdate: 'auto' });
    await runtime.session.createKey('alice', 'correct');
    runtime.session.selectAuthor('alice');
    return runtime;
}

function groupNamed(runtime: RdbRuntime, name: string): RTableGroupImpl {
    const root = runtime.session.workspace.roots.list('group').find((r) => r.name === name);
    if (root?.object === undefined) throw new Error(`no group '${name}'`);
    return root.object as RTableGroupImpl;
}

// Whether `observer`'s view of `bound` is at the bound group's frontier.
async function observes(observer: RTableGroupImpl, bound: RTableGroupImpl): Promise<boolean> {
    const frontier = await (await bound.getScopedDag()).getFrontier();
    const at = await (await observer.getScopedDag()).getFrontier();
    const current = await observer.resolveObservedForeignVersion(bound.getId(), at, at);
    return frontier.size === current.size && [...frontier].every((h) => current.has(h));
}

// k holds caps and the identities g authenticates with; h holds items; g binds
// both, and its gate on h reads k.caps. notes_g is an unrelated group.
function gateGraphSetupScript(): string {
    return `
CREATE SCHEMA k_schema CREATORS ($me) AS (
  TABLE identities (keyId string PUB READONLY, publicKey string PUB READONLY) IDENTITY PROVIDER ALLOW insert IF true,
  TABLE caps (grantee string PUB) ALLOW all IF true
);
CREATE SCHEMA h_schema CREATORS ($me) AS (TABLE items (body string) ALLOW all IF true);
CREATE SCHEMA g_schema CREATORS ($me) AS (TABLE notes (body string) ALLOW all IF true);
CREATE SCHEMA notes_schema CREATORS ($me) AS (TABLE notes (body string) ALLOW all IF true);
CREATE CATALOG gate_catalog VERSION '1.0.0' AS (
  TABLEGROUP k USING SCHEMA k_schema USING IDENTITIES identities
    WITH ROWS (identities (keyId = $me, publicKey = publicKey($me))),
  TABLEGROUP h USING SCHEMA h_schema,
  TABLEGROUP g USING SCHEMA g_schema BIND k => k, h => h USING IDENTITIES k.identities
    ALLOW UPDATE REF h IF EXISTS (k.caps WHERE grantee = $author),
  TABLEGROUP notes_g USING SCHEMA notes_schema
);
CREATE DATABASE gate_db USING CATALOG gate_catalog;
`;
}

function setupScript(): string {
    return `
CREATE SCHEMA shop CREATORS ($me) AS (
  TABLE products (
    sku string PUB READONLY,
    name string
  )
);
CREATE CATALOG shop_catalog VERSION '1.0.0' AS (
  TABLEGROUP shop_prod USING SCHEMA shop
);
CREATE DATABASE shop_db USING CATALOG shop_catalog;
INSERT INTO shop_prod.products (sku, name) VALUES ('A', 'Widget');
SELECT sku, name FROM shop_prod.products;
`;
}

function crossGroupSetupScript(): string {
    return `
CREATE SCHEMA users_schema CREATORS ($me) AS (
  TABLE identities (name string) ALLOW all IF true
);
CREATE SCHEMA shop CREATORS ($me) AS (
  TABLE orders (
    customer string REFERENCES users.identities,
    label string
  ) ALLOW all IF true
);
CREATE CATALOG shop_catalog VERSION '1.0.0' AS (
  TABLEGROUP users USING SCHEMA users_schema,
  TABLEGROUP shop_prod USING SCHEMA shop BIND users => users
);
CREATE DATABASE shop_db USING CATALOG shop_catalog;
`;
}

async function expectRunError(runtime: RdbRuntime, sql: string, message: string, description: string): Promise<void> {
    await expectError(() => runtime.execute(sql), message, description);
}

async function main() {
    console.log('Running tests for Hyper Hyper Space v3 rdb_runtime module\n');
    for (const test of tests) {
        testing.exitIfFailed(await testing.run(test.name, test.invoke));
    }
}

main();
