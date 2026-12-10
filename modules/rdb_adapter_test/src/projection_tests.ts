// Backend-agnostic conformance suite for a MaterializationTarget. Parameterized
// by a TargetFactory (target + reader); the suite builds one rdb group fixture,
// drives it through projectGroup, and asserts the projection via the reader in
// LOGICAL terms only. Engine-specific facts live in the per-backend package.
//
// Distilled from the original SqliteTarget tests: initial materialization,
// incremental insert/update/delete with id stability, re-projection
// idempotence, and apply() atomicity.

import { assertEquals, assertTrue } from "@hhs3/util/dist/test.js";
import type { Version } from "@hhs3/mvt";
import { deriveRowId } from "@hhs3/rdb";
import {
    DEFAULT_KEY_DOMAIN, KeyIndex, projectGroup, SchemaAction, RowAction, type MaterializedChangeSource,
} from "@hhs3/rdb_adapter";

import { createFkGroup, createFlipGroup, createGroup, createNullsGroup, flipTables, frontier, sameVersion } from "./group_fixture.js";
import { TargetFactory } from "./projection_reader.js";

type NamedTest = { name: string; invoke: () => Promise<void> };

async function authorKeyHash(target: object, authorId: number | undefined): Promise<string | undefined> {
    if (authorId === undefined) return undefined;
    const keys = target as KeyIndex;
    return keys.keyHashForId(DEFAULT_KEY_DOMAIN, authorId);
}

export function createProjectionSuite(label: string, factory: TargetFactory): { title: string; tests: NamedTest[] } {
    return {
        title: `[${label}] rdb_adapter projection conformance`,
        tests: [
            {
                name: `[${label}01] initial materialization: tables, row values + author, sync mapping, checkpoint`,
                invoke: async () => {
                    const { group, admin } = await createGroup();
                    const ledger = await group.getTable('ledger');
                    await ledger.insert('l1', { ref: 'R-1', amount: '10.00', memo: 'paid' }, admin);
                    await ledger.insert('l2', { ref: 'R-2', amount: '20.00' }, admin);

                    const to = await frontier(group);
                    const { target, read, cleanup } = await factory();
                    try {
                        await projectGroup(group, target);

                        // Both tables materialized; the empty `tags` table too.
                        assertTrue(await read.hasTable('ledger'), 'ledger table materialized');
                        assertTrue(await read.hasTable('tags'), 'empty tags table still materialized');
                        assertEquals((await read.getRowIds('ledger')).length, 2, 'both ledger rows present');
                        assertEquals((await read.getRowIds('tags')).length, 0, 'tags has no rows');

                        // Row values + author, by content-addressed rowId.
                        const l1 = deriveRowId('l1', admin.keyId);
                        const row1 = await read.getRow('ledger', l1);
                        assertTrue(row1 !== undefined, 'l1 row present');
                        assertEquals(row1!.values.ref, 'R-1', 'ref value');
                        assertEquals(row1!.values.amount, '10.00', 'canonical decimal preserved verbatim');
                        assertEquals(row1!.values.memo, 'paid', 'memo value');
                        assertEquals(await authorKeyHash(target, row1!.author), admin.keyId, 'author materialized as key id');

                        // Omitted nullable column is simply absent.
                        const l2 = deriveRowId('l2', admin.keyId);
                        const row2 = await read.getRow('ledger', l2);
                        assertTrue(row2 !== undefined, 'l2 row present');
                        assertEquals(row2!.values.memo, undefined, 'omitted nullable column absent');

                        // Sync mapping allocated; checkpoint at the projected frontier.
                        assertTrue(await read.syncId('ledger', l1) !== undefined, 'sync id allocated for l1');
                        assertTrue(sameVersion(await target.getCheckpoint(group.getId()), to), 'checkpoint equals projected version');
                    } finally {
                        await cleanup?.();
                    }
                },
            },
            {
                name: `[${label}02] incremental insert/update/delete: id stability, in-place update, sync survives delete`,
                invoke: async () => {
                    const { group, admin } = await createGroup();
                    const ledger = await group.getTable('ledger');
                    await ledger.insert('l1', { ref: 'R-1', amount: '10.00' }, admin);

                    const { target, read, cleanup } = await factory();
                    try {
                        await projectGroup(group, target);   // initial

                        const l1 = deriveRowId('l1', admin.keyId);
                        const l1Id = await read.syncId('ledger', l1);
                        assertTrue(l1Id !== undefined, 'l1 id allocated');
                        const cp1 = await target.getCheckpoint(group.getId());

                        // Incremental: add a row and update the existing one.
                        await ledger.insert('l2', { ref: 'R-2', amount: '20.00' }, admin);
                        await ledger.update(l1, { memo: 'note' }, admin);
                        await projectGroup(group, target);

                        const l2 = deriveRowId('l2', admin.keyId);
                        const row1 = await read.getRow('ledger', l1);
                        assertEquals(await read.syncId('ledger', l1), l1Id, 'update keeps the same local id (stable)');
                        assertEquals(row1!.values.memo, 'note', 'update applied in place');
                        assertEquals(row1!.values.ref, 'R-1', 'unchanged column preserved');
                        assertEquals(row1!.values.amount, '10.00', 'unchanged column preserved');
                        assertTrue(await read.syncId('ledger', l2) !== l1Id, 'the new row gets its own id');
                        assertEquals((await read.getRowIds('ledger')).length, 2, 'both rows live');
                        assertTrue(!sameVersion(cp1, await frontier(group)), 'sanity: frontier advanced');
                        assertTrue(sameVersion(await target.getCheckpoint(group.getId()), await frontier(group)),
                            'checkpoint advanced to the new frontier');

                        // Delete: app row goes, sync mapping survives.
                        await ledger.delete(l1, admin);
                        await projectGroup(group, target);
                        assertEquals(await read.getRow('ledger', l1), undefined, 'deleted row no longer live');
                        assertTrue(!(await read.getRowIds('ledger')).includes(l1), 'deleted row absent from live ids');
                        assertEquals((await read.getRowIds('ledger')).length, 1, 'only the surviving row remains');
                        assertEquals(await read.syncId('ledger', l1), l1Id, 'sync id survives delete (same id)');
                    } finally {
                        await cleanup?.();
                    }
                },
            },
            {
                name: `[${label}03] re-projection is idempotent (no changes -> no effect)`,
                invoke: async () => {
                    const { group, admin } = await createGroup();
                    const ledger = await group.getTable('ledger');
                    await ledger.insert('l1', { ref: 'R-1', amount: '10.00', memo: 'paid' }, admin);

                    const { target, read, cleanup } = await factory();
                    try {
                        await projectGroup(group, target);

                        const l1 = deriveRowId('l1', admin.keyId);
                        const idBefore = await read.syncId('ledger', l1);
                        const rowsBefore = (await read.getRowIds('ledger')).length;
                        const cpBefore = await target.getCheckpoint(group.getId());

                        // Re-project with no intervening group changes.
                        await projectGroup(group, target);

                        assertEquals((await read.getRowIds('ledger')).length, rowsBefore, 'row count unchanged');
                        assertEquals(await read.syncId('ledger', l1), idBefore, 'local id unchanged');
                        assertEquals((await read.getRow('ledger', l1))!.values.memo, 'paid', 'row value unchanged');
                        assertTrue(sameVersion(await target.getCheckpoint(group.getId()),
                            cpBefore as Version), 'checkpoint unchanged');
                    } finally {
                        await cleanup?.();
                    }
                },
            },
            {
                name: `[${label}05] FK projection: local FKs become integer <col>_id (self + cross-table)`,
                invoke: async () => {
                    const { group, admin } = await createFkGroup();
                    const posts = await group.getTable('posts');
                    const comments = await group.getTable('comments');
                    await posts.insert('p1', { title: 'Hello' }, admin);
                    const p1 = deriveRowId('p1', admin.keyId);
                    await comments.insert('c1', { body: 'first', post: p1 }, admin);
                    const c1 = deriveRowId('c1', admin.keyId);
                    await comments.insert('c2', { body: 'reply', post: p1, parent: c1 }, admin);
                    const c2 = deriveRowId('c2', admin.keyId);

                    const { target, read, cleanup } = await factory();
                    try {
                        await projectGroup(group, target);

                        // FK companion SHAPE: local FKs -> integer <col>_id; the
                        // raw rdb FK column name is never projected.
                        assertTrue(await read.hasTable('comments'), 'comments materialized');
                        assertEquals(await read.columnType('comments', 'post_id'), 'integer', 'cross-table FK is an integer id');
                        assertEquals(await read.columnType('comments', 'parent_id'), 'integer', 'self FK is an integer id');
                        assertEquals(await read.columnType('comments', 'post'), undefined, 'raw FK column name not projected');
                        assertEquals(await read.columnType('comments', 'parent'), undefined, 'raw self-FK column name not projected');

                        // FK VALUES: a local FK stores the referenced row's local id.
                        const postLocal = await read.syncId('posts', p1);
                        assertTrue(postLocal !== undefined, 'posts row has a local id');
                        const row1 = await read.getRow('comments', c1);
                        assertEquals(row1!.values.post_id, postLocal, 'cross-table FK stored as the target local id');
                        assertEquals(row1!.values.parent_id, undefined, 'omitted self FK is absent');

                        const row2 = await read.getRow('comments', c2);
                        assertEquals(row2!.values.post_id, postLocal, 'c2 cross-table FK stored as the target local id');
                        assertEquals(row2!.values.parent_id, await read.syncId('comments', c1),
                            'self FK stored as the referenced comment local id');
                    } finally {
                        await cleanup?.();
                    }
                },
            },
            {
                name: `[${label}04] atomicity: a throwing apply rolls back schema, rows, and the checkpoint`,
                invoke: async () => {
                    const { target, read, cleanup } = await factory();
                    try {
                        const v1: Version = new Set(['v1']);
                        const create: SchemaAction = {
                            kind: 'create-table', table: 'acct', schemaName: 'acct', anonymous: false, syncTable: 'acct_sync', primaryKey: 'id',
                            columns: [{ name: 'ref', def: { type: 'string' } }],
                        };
                        // A row action targeting an un-materialized table throws,
                        // AFTER the valid create-table ran in the same batch.
                        const badRow: RowAction = {
                            kind: 'upsert-row', table: 'ghost', rowId: 'r1', values: { ref: 'x' },
                        };

                        const gid = 'g-atomicity-test';
                        let threw = false;
                        try {
                            await target.apply(gid, [create], [badRow], v1);
                        } catch {
                            threw = true;
                        }
                        assertTrue(threw, 'apply throws when a row action references an unknown table');
                        assertTrue(!await read.hasTable('acct'), 'create-table rolled back with the failed batch');
                        assertEquals(await target.getCheckpoint(gid), undefined, 'checkpoint not advanced on rollback');
                    } finally {
                        await cleanup?.();
                    }
                },
            },
            {
                name: `[${label}06] add-column with a default backfills existing rows`,
                invoke: async () => {
                    const { target, read, cleanup } = await factory();
                    try {
                        const gid = 'g-default-backfill';
                        const create: SchemaAction = {
                            kind: 'create-table', table: 'items', schemaName: 'items', anonymous: false, syncTable: 'items_sync', primaryKey: 'id',
                            columns: [{ name: 'label', def: { type: 'string' } }],
                        };
                        const insert: RowAction = {
                            kind: 'upsert-row', table: 'items', rowId: 'r1', values: { label: 'x' },
                        };
                        await target.apply(gid, [create], [insert], new Set(['v1']));

                        // The delta channel never enumerates a defaulted column for
                        // an existing row; the target backfills it from the schema.
                        const addCol: SchemaAction = {
                            kind: 'add-column', table: 'items', column: 'status',
                            def: { type: 'string', default: 'active' },
                        };
                        await target.apply(gid, [addCol], [], new Set(['v2']));

                        const row = await read.getRow('items', 'r1');
                        assertTrue(row !== undefined, 'r1 still live after the migration');
                        assertEquals(row!.values.status, 'active', 'existing row backfilled with the column default');
                        assertEquals(row!.values.label, 'x', 'pre-existing value untouched');
                    } finally {
                        await cleanup?.();
                    }
                },
            },
            {
                name: `[${label}07] a new-row insert omitting a defaulted column materializes the default`,
                invoke: async () => {
                    const { target, read, cleanup } = await factory();
                    try {
                        const gid = 'g-default-insert';
                        const create: SchemaAction = {
                            kind: 'create-table', table: 'items', schemaName: 'items', anonymous: false, syncTable: 'items_sync', primaryKey: 'id',
                            columns: [
                                { name: 'label', def: { type: 'string' } },
                                { name: 'status', def: { type: 'string', default: 'active' } },
                                { name: 'note', def: { type: 'string', nullable: true } },
                            ],
                        };
                        await target.apply(gid, [create], [], new Set(['v1']));

                        // Incremental insert carries only the written column; the
                        // delta omits the defaulted `status` and the absent `note`.
                        const insert: RowAction = {
                            kind: 'upsert-row', table: 'items', rowId: 'r1', values: { label: 'x' },
                        };
                        await target.apply(gid, [], [insert], new Set(['v1', 'v2']));

                        const row = await read.getRow('items', 'r1');
                        assertTrue(row !== undefined, 'r1 present');
                        assertEquals(row!.values.status, 'active', 'omitted defaulted column filled with its default');
                        assertEquals(row!.values.label, 'x', 'written column preserved');
                        assertEquals(row!.values.note, undefined, 'omitted nullable column with no default stays absent');
                    } finally {
                        await cleanup?.();
                    }
                },
            },
            {
                name: `[${label}08] set-fks FK->plain flip backfills the pre-existing row's reinterpreted column`,
                invoke: async () => {
                    const { schema, group, admin } = await createFkGroup();
                    const posts = await group.getTable('posts');
                    const comments = await group.getTable('comments');
                    await posts.insert('p1', { title: 'Hello' }, admin);
                    const p1 = deriveRowId('p1', admin.keyId);
                    await comments.insert('c1', { body: 'first', post: p1 }, admin);
                    const c1 = deriveRowId('c1', admin.keyId);

                    const { target, read, cleanup } = await factory();
                    try {
                        await projectGroup(group, target);   // initial: post_id = syncId(posts, p1)
                        const postLocal = await read.syncId('posts', p1);
                        assertTrue(postLocal !== undefined, 'posts row has a local id');
                        assertEquals((await read.getRow('comments', c1))!.values.post_id, postLocal,
                            'sanity: the FK companion holds the target local id before the flip');

                        // Deploy a set-fks that drops post's FK (keeps parent), so
                        // post reverts to a plain string carrying the verbatim rowId.
                        await schema.updateSchema([
                            { rule: 'set-fks', table: 'comments', fks: { parent: 'comments' } },
                        ], admin, 'drop post fk');
                        const v2 = await (await schema.getScopedDag()).getFrontier();
                        await group.deploy(v2);

                        await projectGroup(group, target);   // incremental: the flip triggers the backfill

                        assertEquals(await read.columnType('comments', 'post'), 'string', 'post reverts to a plain string column');
                        assertEquals(await read.columnType('comments', 'post_id'), undefined, 'the post_id companion is gone');
                        const row = await read.getRow('comments', c1);
                        assertTrue(row !== undefined, 'c1 still live after the flip');
                        assertEquals(row!.values.post, p1,
                            'the reinterpreted plain column is backfilled with the verbatim rowId (gold projection)');
                        assertEquals(row!.values.post_id, undefined, 'the old integer companion no longer holds a value');
                    } finally {
                        await cleanup?.();
                    }
                },
            },
            {
                name: `[${label}09] set-fks plain->FK flip backfills the pre-existing row's FK companion`,
                invoke: async () => {
                    const { schema, group, admin } = await createFlipGroup();
                    const posts = await group.getTable('posts');
                    const comments = await group.getTable('comments');
                    await posts.insert('p1', { title: 'Hello' }, admin);
                    const p1 = deriveRowId('p1', admin.keyId);
                    // The plain value honors the FUTURE FK (the target rowId), so the
                    // add-fk deploy keeps the row (a row it strands is deleted, see [label10]).
                    await comments.insert('c1', { body: 'first', post: p1 }, admin);
                    const c1 = deriveRowId('c1', admin.keyId);

                    const { target, read, cleanup } = await factory();
                    try {
                        await projectGroup(group, target);   // initial: post plain === p1
                        assertEquals(await read.columnType('comments', 'post'), 'string', 'sanity: post starts plain');
                        assertEquals((await read.getRow('comments', c1))!.values.post, p1, 'sanity: plain value is the rowId');

                        // Deploy a set-fks that makes post an FK -> posts, flipping it
                        // into an integer post_id companion resolved to the serial id.
                        await schema.updateSchema([
                            { rule: 'set-fks', table: 'comments', fks: { post: 'posts' } },
                        ], admin, 'add post fk');
                        const v2 = await (await schema.getScopedDag()).getFrontier();
                        await group.deploy(v2);

                        await projectGroup(group, target);   // incremental: the flip triggers the backfill

                        assertEquals(await read.columnType('comments', 'post_id'), 'integer', 'post projects as an integer companion');
                        assertEquals(await read.columnType('comments', 'post'), undefined, 'the raw plain post column is gone');
                        const postLocal = await read.syncId('posts', p1);
                        assertTrue(postLocal !== undefined, 'posts row has a local id');
                        const row = await read.getRow('comments', c1);
                        assertTrue(row !== undefined, 'c1 still live after the flip');
                        assertEquals(row!.values.post_id, postLocal,
                            'the FK companion is backfilled with the referenced local id (gold projection)');
                        assertEquals(row!.values.post, undefined, 'the old plain column no longer holds a value');
                    } finally {
                        await cleanup?.();
                    }
                },
            },
            {
                name: `[${label}10] an add-fk deploy deletes the projected row it strands`,
                invoke: async () => {
                    const { schema, group, admin } = await createFlipGroup();
                    const posts = await group.getTable('posts');
                    const comments = await group.getTable('comments');
                    await posts.insert('p1', { title: 'Hello' }, admin);
                    const p1 = deriveRowId('p1', admin.keyId);
                    await comments.insert('c1', { body: 'kept', post: p1 }, admin);
                    await comments.insert('c2', { body: 'stranded', post: deriveRowId('ghost', admin.keyId) }, admin);
                    const c1 = deriveRowId('c1', admin.keyId);
                    const c2 = deriveRowId('c2', admin.keyId);

                    const { target, read, cleanup } = await factory();
                    try {
                        await projectGroup(group, target);   // initial: both comments projected
                        assertEquals((await read.getRowIds('comments')).length, 2, 'sanity: both comments start projected');

                        await schema.updateSchema([
                            { rule: 'set-fks', table: 'comments', fks: { post: 'posts' } },
                        ], admin, 'add post fk');
                        await group.deploy(await (await schema.getScopedDag()).getFrontier());

                        await projectGroup(group, target);   // incremental: the deploy's deletion is a row change

                        assertEquals(await read.getRow('comments', c2), undefined, 'the stranded comment is no longer projected');
                        const live = await (await (await group.getView()).getTableView('comments')).liveRowIds();
                        assertEquals([...(await read.getRowIds('comments'))].sort().join(','), [...live].sort().join(','),
                            'the projected comments match the live view');
                        assertEquals(live.join(','), c1, 'only the comment that honors the FK is live');
                        assertEquals((await read.getRow('comments', c1))!.values.post_id, await read.syncId('posts', p1),
                            'the kept comment projects its FK companion');
                        assertTrue(sameVersion(await target.getCheckpoint(group.getId()), await frontier(group)),
                            'checkpoint advanced past the deploy');
                    } finally {
                        await cleanup?.();
                    }
                },
            },
            {
                name: `[${label}11] resetting an FK target table keeps its dependents' dangling FK values`,
                invoke: async () => {
                    const { schema, group, admin } = await createFlipGroup();
                    const posts = await group.getTable('posts');
                    const comments = await group.getTable('comments');
                    await schema.updateSchema([
                        { rule: 'set-fks', table: 'comments', fks: { post: 'posts' } },
                    ], admin, 'add post fk');
                    await group.deploy(await (await schema.getScopedDag()).getFrontier());
                    await posts.insert('p1', { title: 'Hello' }, admin);
                    const p1 = deriveRowId('p1', admin.keyId);
                    await comments.insert('c1', { body: 'first', post: p1 }, admin);
                    const c1 = deriveRowId('c1', admin.keyId);

                    const { target, read, cleanup } = await factory();
                    try {
                        await projectGroup(group, target);

                        // reset posts in one migration, lifting and restoring the FK
                        // the schema would otherwise refuse the drop over
                        await schema.updateSchema([
                            { rule: 'set-fks', table: 'comments', fks: {} },
                            { rule: 'drop-table', table: 'posts' },
                            { rule: 'add-table', def: flipTables().find((t) => t.name === 'posts')! },
                            { rule: 'set-fks', table: 'comments', fks: { post: 'posts' } },
                        ], admin, 'reset posts');
                        await group.deploy(await (await schema.getScopedDag()).getFrontier());

                        await projectGroup(group, target);   // incremental: posts is dropped and recreated

                        assertEquals((await read.getRowIds('posts')).length, 0, 'the reset posts table is empty');
                        const row = await read.getRow('comments', c1);
                        assertTrue(row !== undefined, 'the comment stays live, dangling');
                        const local = await read.syncId('posts', p1);
                        assertTrue(local !== undefined, 'the dangling target rowId is interned in the fresh posts table');
                        assertEquals(row!.values.post_id, local, 'the companion holds the dangling target id');
                    } finally {
                        await cleanup?.();
                    }
                },
            },
            {
                name: `[${label}12] a column that is NULL in rdb reads NULL in the target, on first sight of the row and after`,
                invoke: async () => {
                    const { group } = await createNullsGroup();
                    const topics = await group.getTable('topics');
                    const notes = await group.getTable('notes');
                    const t1 = deriveRowId('t1');
                    const row = (uuid: string) => read.getRow('notes', deriveRowId(uuid));
                    const shown = async (uuid: string) => JSON.stringify(Object.entries((await row(uuid))!.values).sort());
                    const expected = (values: { [column: string]: unknown }) => JSON.stringify(Object.entries(values).sort());

                    await topics.insert('t1', { name: 'topic' });
                    await notes.insert('nulled', { title: 'a', memo: null, tag: null, done: null, topic: null });
                    await notes.insert('full', { title: 'a', memo: 'm', tag: 'x', done: true, topic: t1 });

                    const { target, read, cleanup } = await factory();
                    try {
                        // the first projection sees whole rows
                        await projectGroup(group, target);
                        const topicId = await read.syncId('topics', t1);
                        assertEquals(await shown('nulled'), expected({ title: 'a' }),
                            'a row first seen with nulled columns reads NULL in each, not the default of `tag`');
                        assertEquals(await shown('full'), expected({ title: 'a', memo: 'm', tag: 'x', done: true, topic_id: topicId }),
                            'a row with values is projected as before');

                        // a later projection sees column changes and new rows
                        await notes.update(deriveRowId('full'), { memo: null, tag: null, done: null, topic: null });
                        await notes.insert('later-nulled', { title: 'b', tag: null });
                        await notes.insert('later-default', { title: 'b' });
                        await notes.update(deriveRowId('nulled'), { tag: 'y' });
                        await projectGroup(group, target);

                        assertEquals(await shown('full'), expected({ title: 'a' }),
                            'an update to NULL clears each column: plain, with a default, boolean and foreign key');
                        assertEquals(await shown('later-nulled'), expected({ title: 'b' }),
                            'a new row that nulled a column with a default reads NULL there');
                        assertEquals(await shown('later-default'), expected({ title: 'b', tag: 'none' }),
                            'a new row that left the column out reads the default');
                        assertEquals(await shown('nulled'), expected({ title: 'a', tag: 'y' }), 'a value written over a NULL shows');

                        // and a projection from scratch agrees
                        const fresh = await factory();
                        try {
                            await projectGroup(group, fresh.target);
                            for (const uuid of ['nulled', 'full', 'later-nulled', 'later-default']) {
                                assertEquals(
                                    JSON.stringify(Object.entries((await fresh.read.getRow('notes', deriveRowId(uuid)))!.values).sort()),
                                    await shown(uuid), `a fresh projection reads '${uuid}' the same`);
                            }
                        } finally {
                            await fresh.cleanup?.();
                        }
                    } finally {
                        await cleanup?.();
                    }
                },
            },
            {
                name: `[${label}13] a write that becomes void: the target shows the earlier value again, the default, or NULL`,
                invoke: async () => {
                    const { group } = await createNullsGroup();
                    const topics = await group.getTable('topics');
                    const notes = await group.getTable('notes');
                    const t1 = deriveRowId('t1');
                    const shown = async (uuid: string) =>
                        JSON.stringify(Object.entries((await read.getRow('notes', deriveRowId(uuid)))!.values).sort());
                    const expected = (values: { [column: string]: unknown }) => JSON.stringify(Object.entries(values).sort());

                    await topics.insert('t1', { name: 'topic' });
                    await notes.insert('wrote', { title: 'a', tag: 'x' });
                    await notes.insert('never', { title: 'a' });
                    const base = await frontier(group);

                    // each update sets columns and points `topic` at t1 ...
                    await notes.update(deriveRowId('wrote'), { memo: 'm', tag: 'y', topic: t1 }, undefined, base);
                    await notes.update(deriveRowId('never'), { memo: 'm', tag: 'y', topic: t1 }, undefined, base);

                    const { target, read, cleanup } = await factory();
                    try {
                        await projectGroup(group, target);
                        const topicId = await read.syncId('topics', t1);
                        assertEquals(await shown('wrote'), expected({ title: 'a', memo: 'm', tag: 'y', topic_id: topicId }), 'the update shows');

                        // ... and a concurrent delete of t1 voids both updates
                        await topics.delete(t1, undefined, base);
                        await projectGroup(group, target);
                        assertEquals(await shown('wrote'), expected({ title: 'a', tag: 'x' }),
                            'tag shows its earlier value again; memo and topic, never written before, read NULL');
                        assertEquals(await shown('never'), expected({ title: 'a', tag: 'none' }),
                            'tag, never written before, shows its default again; memo and topic read NULL');
                    } finally {
                        await cleanup?.();
                    }
                },
            },
            {
                name: `[${label}14] a flip is logged with the local id of each row it names, a bundle's rows included`,
                invoke: async () => {
                    const { group } = await createNullsGroup();
                    const topics = await group.getTable('topics');
                    const notes = await group.getTable('notes');
                    const t1 = deriveRowId('t1');
                    await topics.insert('t1', { name: 'topic' });
                    for (const uuid of ['a', 'b', 'c']) await notes.insert(uuid, { title: uuid });
                    const base = await frontier(group);

                    // an update, and a bundle of two, point notes at t1 ...
                    const update = await notes.update(deriveRowId('a'), { topic: t1 }, undefined, base);
                    const bundle = await group.bundle(['b', 'c'].map((uuid) => ({
                        table: 'notes', op: { action: 'update' as const, rowId: deriveRowId(uuid), values: { topic: t1 } },
                    })), undefined, base);

                    const { target, read, cleanup } = await factory();
                    try {
                        await projectGroup(group, target);
                        // ... and a concurrent delete of t1 voids both
                        await topics.delete(t1, undefined, base);
                        await projectGroup(group, target);
                        const log = target as typeof target & Pick<MaterializedChangeSource, 'drainOpEvents'>;
                        const byOp = new Map((await log.drainOpEvents()).map((stored) => [stored.event.opHash, stored.event]));
                        const idOf = async (uuid: string) => read.syncId('notes', deriveRowId(uuid));
                        const own = byOp.get(update);
                        assertEquals(`${own?.direction} ${own?.table} ${own?.localId}`, `void notes ${await idOf('a')}`,
                            "the update's void names its row by local id");
                        const writes = byOp.get(bundle)?.writes?.map((w) => `${w.table} ${w.localId}`).sort();
                        assertEquals(JSON.stringify(writes), JSON.stringify([`notes ${await idOf('b')}`, `notes ${await idOf('c')}`].sort()),
                            "the bundle's void names each row it writes by local id");
                    } finally {
                        await cleanup?.();
                    }
                },
            },
            {
                name: `[${label}15] a restored column is filled from the rows: the values it held, and its backfill where a row has none`,
                invoke: async () => {
                    const { schema, group, admin } = await createFlipGroup();
                    const comments = await group.getTable('comments');
                    await comments.insert('c1', { body: 'first' }, admin);
                    const c1 = deriveRowId('c1', admin.keyId);
                    const deploy = async () => group.deploy(await (await schema.getScopedDag()).getFrontier());

                    const { target, read, cleanup } = await factory();
                    const fresh = await factory();
                    try {
                        await projectGroup(group, target);
                        assertEquals((await read.getRow('comments', c1))!.values.body, 'first', 'sanity: the column is projected');

                        // the column every row must have is dropped, and a row is written without it
                        await schema.updateSchema([{ rule: 'drop-column', table: 'comments', column: 'body' }], admin, 'drop body');
                        await deploy();
                        await comments.insert('c2', { post: 'p' }, admin);
                        const c2 = deriveRowId('c2', admin.keyId);
                        await projectGroup(group, target);
                        assertEquals(await read.columnType('comments', 'body'), undefined, 'the dropped column leaves the target');

                        // it is restored, with a backfill for the row that has no value
                        await schema.updateSchema([{ rule: 'restore-column', table: 'comments', column: 'body', backfill: 'n/a' }], admin, 'restore body');
                        await deploy();
                        await projectGroup(group, target);   // incremental: the restore triggers a re-scan of the table

                        assertEquals((await read.getRow('comments', c1))!.values.body, 'first', 'the row from before the drop has the value it held');
                        assertEquals((await read.getRow('comments', c2))!.values.body, 'n/a', 'the row written meanwhile has the backfill');

                        // a target that projects the group for the first time reads the same
                        await projectGroup(group, fresh.target);
                        for (const rowId of [c1, c2]) {
                            assertEquals((await fresh.read.getRow('comments', rowId))!.values.body, (await read.getRow('comments', rowId))!.values.body,
                                'a first projection and an incremental one agree');
                        }
                    } finally {
                        await cleanup?.();
                        await fresh.cleanup?.();
                    }
                },
            },
        ],
    };
}
