// Forks of a schema: entries by another key, bases, and merging back.
//
// The cast: `mb` is the author of the schema `mb/chat`. `sb` forks it as
// `sb/chat`, and `tc` forks it as `tc/chat`.

import { assertTrue, assertFalse, assertEquals } from "@hhs3/util/dist/test.js";
import { createBasicCrypto, HASH_SHA256, createIdentity, SIGNING_ED25519 } from "@hhs3/crypto";
import type { OwnIdentity } from "@hhs3/crypto";
import { json } from "@hhs3/json";
import { Version } from "@hhs3/mvt";

import { createMockRContext } from "./mock_rcontext.js";
import { RSchemaImpl, rSchemaFactory } from "../src/rschema/rschema.js";
import type { RSchemaView, SchemaUpdateOptions } from "../src/rschema/interfaces.js";
import type { MigrationRule, TableDef } from "../src/rschema/payload.js";
import { columnSlot, slotsWrittenBetween } from "../src/rschema/resolve.js";

const crypto = createBasicCrypto();
const hashSuite = crypto.hash(HASH_SHA256);

async function makeIdentity(): Promise<OwnIdentity> {
    return createIdentity(SIGNING_ED25519, hashSuite);
}

function chatTables(): TableDef[] {
    return [
        { name: 'threads', columns: { title: { type: 'string' } } },
        {
            name: 'messages',
            columns: {
                body: { type: 'string' }, kind: { type: 'string' }, thread: { type: 'string' },
                subtitle: { type: 'string', nullable: true },
            },
            fks: { thread: 'threads' },
        },
    ];
}

const FLAGGED: MigrationRule = { rule: 'add-column', table: 'messages', column: 'flagged', def: { type: 'boolean', default: false } };
const STARRED: MigrationRule = { rule: 'add-column', table: 'messages', column: 'starred', def: { type: 'boolean', default: false } };
const PINNED: MigrationRule = { rule: 'add-column', table: 'threads', column: 'pinned', def: { type: 'boolean', default: false } };
const ARCHIVED: MigrationRule = { rule: 'add-column', table: 'threads', column: 'archived', def: { type: 'boolean', default: false } };
const DROP_KIND: MigrationRule = { rule: 'drop-column', table: 'messages', column: 'kind' };
const DROP_SUBTITLE: MigrationRule = { rule: 'drop-column', table: 'messages', column: 'subtitle' };
const RESTORE_SUBTITLE: MigrationRule = { rule: 'restore-column', table: 'messages', column: 'subtitle' };
const RESTORE_KIND: MigrationRule = { rule: 'restore-column', table: 'messages', column: 'kind', backfill: 'text' };
const DROP_THREADS: MigrationRule[] = [{ rule: 'set-fks', table: 'messages', fks: {} }, { rule: 'drop-table', table: 'threads' }];
const KIND_AS_NUMBER: MigrationRule = { rule: 'add-column', table: 'messages', column: 'kind', def: { type: 'integer', default: 0 } };

// A schema `mb/chat` at 1.0.0, and a writer for each of the cast. Each write
// returns the version it leaves the schema at, when written at `at`.
async function chat() {
    const ctx = createMockRContext({ selfValidate: true });
    ctx.getRegistry().register(RSchemaImpl.typeId, rSchemaFactory);

    const mb = await makeIdentity();
    const sb = await makeIdentity();
    const tc = await makeIdentity();

    const schema = (await ctx.createObject(await RSchemaImpl.create({
        name: 'mb/chat', version: '1.0.0', author: mb, tables: chatTables(),
    }))) as RSchemaImpl;
    const v100: Version = await (await schema.getScopedDag()).getFrontier();

    const write = async (author: OwnIdentity, rules: MigrationRule[], options: SchemaUpdateOptions): Promise<Version> =>
        new Set([await schema.updateSchema(rules, author, options)]);

    // upstream's own line
    const upstream = (rules: MigrationRule[], at: Version, version: string) => write(mb, rules, { at, version });
    // a fork entry, on a base when one is given
    const fork = (author: OwnIdentity, name: string, rules: MigrationRule[], at: Version, base?: Version) =>
        write(author, rules, { at, name, base });
    // an entry with a base and no rules
    const mergeBack = (author: OwnIdentity, at: Version, base: Version) => write(author, [], { at, base });

    const refused = async (attempt: () => Promise<unknown>): Promise<string | undefined> => {
        try {
            await attempt();
            return undefined;
        } catch (e) {
            return (e as Error).message;
        }
    };

    const who = (keyId: string): string => keyId === mb.keyId ? 'mb' : keyId === sb.keyId ? 'sb' : keyId === tc.keyId ? 'tc' : '?';
    const lines = (view: RSchemaView): string =>
        view.getContributions().map((c) => `${c.name} ${c.version} by ${who(c.author)}`).join(', ');

    return { schema, mb, sb, tc, v100, upstream, fork, mergeBack, refused, lines };
}

function union(...versions: Version[]): Version {
    return new Set(versions.flatMap((v) => [...v]));
}

function columnsOf(view: RSchemaView, table: string): string {
    return Object.keys(view.getTable(table)!.columns).sort().join(',');
}

// Everything a group reads from a schema version: the definitions and the
// incarnation ids, which decide which rows and values are visible.
function shape(view: RSchemaView): string {
    const tables: json.LiteralMap = {};
    for (const table of view.getTableNames().sort()) {
        const columns: json.LiteralMap = {};
        for (const column of Object.keys(view.getTable(table)!.columns)) {
            columns[column] = view.getColumnIncarnation(table, column)!;
        }
        tables[table] = { def: view.getTable(table)! as json.Literal, incarnation: view.getTableIncarnation(table)!, columns };
    }
    return json.toStringNormalized(tables);
}

export const rschemaForkTests = {
    title: '[RFORK] RSchema forks, bases and merging back',
    tests: [
        {
            name: '[RFORK01] A fork entry sits on top of upstream, and its line is its name and its signer',
            invoke: async () => {
                const { schema, sb, v100, fork, lines } = await chat();

                const f1 = await fork(sb, 'sb/chat', [FLAGGED], v100);
                const view = await schema.getView(f1, f1);

                assertEquals(columnsOf(view, 'messages'), 'body,flagged,kind,subtitle,thread', 'the fork adds its column to upstream\'s');
                assertEquals(lines(view), 'mb/chat 1.0.0 by mb, sb/chat 1.0.1 by sb', 'the fork continues upstream\'s numbers under its own name');
                assertFalse(view.isOwnLine(), 'a version with a fork entry is not on the schema\'s own line');
                assertEquals(view.getName(), 'mb/chat', 'the object keeps its name: a fork\'s name is a label');
            }
        },
        {
            name: '[RFORK02] A base is a version strictly below the entry',
            invoke: async () => {
                const { schema, sb, v100, upstream, fork, refused } = await chat();

                const f1 = await fork(sb, 'sb/chat', [FLAGGED], v100);
                const v110 = await upstream([PINNED], v100, '1.1.0');
                const both = union(f1, v110);

                assertTrue((await refused(() => fork(sb, 'sb/chat', [STARRED], both, both)))?.includes('own position') ?? false,
                    'a base that is the entry\'s own position is refused: such an entry names none');
                assertTrue((await refused(() => fork(sb, 'sb/chat', [STARRED], f1, v110)))?.includes('not at or below') ?? false,
                    'a base that is not below the entry is refused');
                assertTrue((await refused(() => fork(sb, 'sb/chat', [STARRED], both, union(v100, v110))))?.includes('below another') ?? false,
                    'a base with one entry below another is refused');

                const f2 = await fork(sb, 'sb/chat', [FLAGGED], both, v110);
                assertEquals(columnsOf(await schema.getView(f2, f2), 'threads'), 'pinned,title', 'a base below the entry is accepted');
            }
        },
        {
            name: '[RFORK03] A fork written again on a new base replaces its earlier entry and keeps its incarnations',
            invoke: async () => {
                const { schema, sb, v100, upstream, fork, lines } = await chat();

                const f1 = await fork(sb, 'sb/chat', [FLAGGED, DROP_KIND, KIND_AS_NUMBER], v100);
                const v110 = await upstream([PINNED], v100, '1.1.0');
                const f2 = await fork(sb, 'sb/chat', [FLAGGED, DROP_KIND, KIND_AS_NUMBER], union(f1, v110), v110);

                const before = await schema.getView(f1, f1);
                const after = await schema.getView(f2, f2);

                assertEquals(columnsOf(after, 'threads'), 'pinned,title', 'the fork now has upstream\'s new column');
                assertEquals(columnsOf(after, 'messages'), 'body,flagged,kind,subtitle,thread', 'and its own');
                assertEquals(lines(after), 'mb/chat 1.0.0 by mb, mb/chat 1.1.0 by mb, sb/chat 1.1.1 by sb',
                    'the fork\'s earlier entry is discarded');

                assertEquals(after.getColumnIncarnation('messages', 'flagged'), before.getColumnIncarnation('messages', 'flagged'),
                    'a column the fork added keeps its incarnation, so its values carry over');
                assertEquals(after.getColumnIncarnation('messages', 'kind'), before.getColumnIncarnation('messages', 'kind'),
                    'a column the fork reset keeps its incarnation too: the discarded drop does not count');
                assertFalse(after.getColumnIncarnation('messages', 'kind') === (await schema.getView(v110, v110)).getColumnIncarnation('messages', 'kind'),
                    'and it is still not upstream\'s column');
            }
        },
        {
            name: '[RFORK04] A merge back ends the fork: the schema is upstream\'s again, incarnations included',
            invoke: async () => {
                const { schema, sb, v100, upstream, fork, mergeBack, lines } = await chat();

                const f1 = await fork(sb, 'sb/chat', [FLAGGED], v100);
                const v110 = await upstream([PINNED], v100, '1.1.0');
                const f2 = await fork(sb, 'sb/chat', [FLAGGED], union(f1, v110), v110);
                const merged = await mergeBack(sb, f2, v110);

                const view = await schema.getView(merged, merged);
                assertEquals(shape(view), shape(await schema.getView(v110, v110)), 'the merged schema is exactly upstream\'s');
                assertEquals(lines(view), 'mb/chat 1.0.0 by mb, mb/chat 1.1.0 by mb', 'only upstream\'s entries are live');
                assertTrue(view.isOwnLine(), 'so the version is on the schema\'s own line again');

                // upstream moves on, and the catalog needs no entry of its own
                const v120 = await upstream([ARCHIVED], v110, '1.2.0');
                const next = union(merged, v120);
                assertEquals(shape(await schema.getView(next, next)), shape(await schema.getView(v120, v120)),
                    'the merge entry beside a later upstream version resolves to that version');
            }
        },
        {
            name: '[RFORK05] Nothing comes back unasked: a merge never returns what the fork dropped, and a fork entry only what it restores',
            invoke: async () => {
                const { schema, sb, v100, fork, mergeBack, refused } = await chat();

                // a dropped column
                const dropped = await fork(sb, 'sb/chat', [DROP_SUBTITLE], v100);
                assertTrue((await refused(() => mergeBack(sb, dropped, v100)))?.includes("brings back column 'messages.subtitle'") ?? false,
                    'a merge back that would return a dropped column is refused');
                const still = await fork(sb, 'sb/chat', [DROP_SUBTITLE, FLAGGED], dropped, v100);
                assertEquals(columnsOf(await schema.getView(still, still), 'messages'), 'body,flagged,kind,thread',
                    'the fork can be written again on its base while it keeps the drop');
                assertTrue((await refused(() => fork(sb, 'sb/chat', [FLAGGED], still, v100)))?.includes('restore them by name') ?? false,
                    'a fork entry that merely stops dropping is refused');

                // the fork restores it, and then it can merge
                const restored = await fork(sb, 'sb/chat', [RESTORE_SUBTITLE, FLAGGED], still, v100);
                const view = await schema.getView(restored, restored);
                assertEquals(view.getColumnIncarnation('messages', 'subtitle'), (await schema.getView(v100, v100)).getColumnIncarnation('messages', 'subtitle'),
                    'the restored column is upstream\'s own, so the values it held are visible again');
                assertTrue(view.hasReturned('messages', 'subtitle') && !view.hasReturned('messages', 'body'), 'and the view says it came back');
                const merged = await mergeBack(sb, restored, v100);
                assertEquals(shape(await schema.getView(merged, merged)), shape(await schema.getView(v100, v100)), 'the merge is then valid');

                // a reset column, and a dropped table
                const reset = await fork(sb, 'sb/chat', [DROP_KIND, KIND_AS_NUMBER], v100);
                assertTrue((await refused(() => mergeBack(sb, reset, v100)))?.includes("brings back column 'messages.kind'") ?? false,
                    'a merge back that would return upstream\'s column in place of the fork\'s is refused');
                const noThreads = await fork(sb, 'sb/chat', DROP_THREADS, v100);
                assertTrue((await refused(() => mergeBack(sb, noThreads, v100)))?.includes("brings back table 'threads'") ?? false,
                    'a merge back that would return a dropped table is refused');
                const withThreads = await fork(sb, 'sb/chat', [{ rule: 'restore-table', table: 'threads' }, FLAGGED], noThreads, v100);
                const threadsBack = await schema.getView(withThreads, withThreads);
                assertTrue(threadsBack.hasReturned('threads') && threadsBack.getTableIncarnation('threads') === (await schema.getView(v100, v100)).getTableIncarnation('threads'),
                    'a restored table is upstream\'s own');
            }
        },
        {
            name: '[RFORK10] A column that every row must have is restored with a backfill, which outlives the fork',
            invoke: async () => {
                const { schema, sb, v100, fork, mergeBack, refused } = await chat();
                const upstream = await schema.getView(v100, v100);

                const dropped = await fork(sb, 'sb/chat', [DROP_KIND], v100);
                const bare: MigrationRule = { rule: 'restore-column', table: 'messages', column: 'kind' };
                assertTrue((await refused(() => fork(sb, 'sb/chat', [bare], dropped, v100)))?.includes('without a backfill') ?? false,
                    'a column that is not nullable and has no default is not restored without a backfill');
                assertTrue((await refused(() => fork(sb, 'sb/chat', [{ ...bare, backfill: 7 }], dropped, v100)))?.includes('does not satisfy its type') ?? false,
                    'the backfill has to be a value of the column');
                assertTrue((await refused(() => fork(sb, 'sb/chat', [DROP_SUBTITLE], v100)
                    .then((at) => fork(sb, 'sb/chat', [{ ...RESTORE_SUBTITLE, backfill: 'x' }], at, v100))))?.includes('takes none') ?? false,
                    'a nullable column takes no backfill');

                const restored = await fork(sb, 'sb/chat', [RESTORE_KIND], dropped, v100);
                const view = await schema.getView(restored, restored);
                const kind = view.getTable('messages')!.columns['kind'];
                assertEquals(kind.backfill, 'text', 'the resolved column carries the backfill');
                assertTrue(kind.default === undefined && !(kind.nullable ?? false), 'and it is still required: a backfill is not a default');
                assertEquals(view.getColumnIncarnation('messages', 'kind'), upstream.getColumnIncarnation('messages', 'kind'), 'under upstream\'s incarnation');

                // the merge discards the fork's entry, and the backfill is still read
                const merged = await mergeBack(sb, restored, v100);
                const back = await schema.getView(merged, merged);
                assertTrue(back.isOwnLine(), 'the schema is upstream\'s again');
                assertEquals(back.getTable('messages')!.columns['kind'].backfill, 'text', 'and the backfill survives the merge');
                assertEquals(back.getColumnIncarnation('messages', 'kind'), upstream.getColumnIncarnation('messages', 'kind'), 'on the same column');

                // a fork that had reset the column gets upstream's back the same way
                const reset = await fork(sb, 'sb/chat', [DROP_KIND, KIND_AS_NUMBER], v100);
                const unreset = await fork(sb, 'sb/chat', [RESTORE_KIND], reset, v100);
                assertEquals((await schema.getView(unreset, unreset)).getColumnIncarnation('messages', 'kind'), upstream.getColumnIncarnation('messages', 'kind'),
                    'restoring over a reset brings upstream\'s column back');
            }
        },
        {
            name: '[RFORK11] A restore without a base undoes a drop in the schema\'s own line',
            invoke: async () => {
                const { schema, mb, v100, upstream, refused } = await chat();
                const first = await schema.getView(v100, v100);
                const write = async (rules: MigrationRule[], at: Version): Promise<Version> => new Set([await schema.updateSchema(rules, mb, { at })]);

                // a column: dropped, then restored as it was
                const dropped = await write([DROP_SUBTITLE], v100);
                assertEquals(columnsOf(await schema.getView(dropped, dropped), 'messages'), 'body,kind,thread', 'the column is dropped');
                const restored = await write([RESTORE_SUBTITLE], dropped);
                const view = await schema.getView(restored, restored);
                assertEquals(view.getColumnIncarnation('messages', 'subtitle'), first.getColumnIncarnation('messages', 'subtitle'),
                    'a restored column has the incarnation it had: an add would have made a new one');
                assertTrue(view.hasReturned('messages', 'subtitle') && view.isOwnLine(), 'it came back, on the schema\'s own line');

                // what is not dropped, or never was there, is not restored
                assertTrue((await refused(() => write([RESTORE_SUBTITLE], restored)))?.includes('which is not dropped') ?? false,
                    'a column that is live is not restored');
                assertTrue((await refused(() => write([{ rule: 'restore-column', table: 'messages', column: 'never' }], restored))) !== undefined,
                    'a column that never was is not restored');

                // a restore brings back the latest column of that name, not an earlier one
                const again = await write([DROP_SUBTITLE, { rule: 'add-column', table: 'messages', column: 'subtitle', def: { type: 'string', nullable: true } }], restored);
                const second = (await schema.getView(again, again)).getColumnIncarnation('messages', 'subtitle');
                assertFalse(second === first.getColumnIncarnation('messages', 'subtitle'), 'a drop and an add make a new column');
                const latest = await write([RESTORE_SUBTITLE], await write([DROP_SUBTITLE], again));
                assertEquals((await schema.getView(latest, latest)).getColumnIncarnation('messages', 'subtitle'), second,
                    'restoring after that brings the new column back');

                // a required column takes a backfill here too, and a table comes back whole
                const noKind = await upstream([DROP_KIND], v100, '1.1.0');
                assertTrue((await refused(() => write([{ rule: 'restore-column', table: 'messages', column: 'kind' }], noKind)))?.includes('without a backfill') ?? false,
                    'a required column is not restored without a backfill');
                const kindBack = await write([RESTORE_KIND], noKind);
                assertEquals((await schema.getView(kindBack, kindBack)).getTable('messages')!.columns['kind'].backfill, 'text', 'with one it is');

                const noThreads = await write(DROP_THREADS, v100);
                const threadsBack = await write([{ rule: 'restore-table', table: 'threads' }], noThreads);
                const tables = await schema.getView(threadsBack, threadsBack);
                assertEquals(tables.getTableIncarnation('threads'), first.getTableIncarnation('threads'), 'a restored table has the incarnation it had');
                assertEquals(columnsOf(tables, 'threads'), 'title', 'and its columns');
            }
        },
        {
            name: '[RFORK06] A merge back adopts no foreign key: the fork sets it back first',
            invoke: async () => {
                const { schema, sb, v100, fork, mergeBack, refused } = await chat();

                const loose = await fork(sb, 'sb/chat', [{ rule: 'set-fks', table: 'messages', fks: {} }, FLAGGED], v100);
                assertTrue((await refused(() => mergeBack(sb, loose, v100)))?.includes('foreign keys of messages') ?? false,
                    'a merge back that would bring a foreign key back is refused');

                // the fork's next entry no longer changes the foreign key, so upstream's is back
                const tight = await fork(sb, 'sb/chat', [FLAGGED], loose, v100);
                assertEquals(json.toStringNormalized((await schema.getView(tight, tight)).getFKs('messages')),
                    json.toStringNormalized({ thread: 'threads' }), 'a fork entry may adopt a foreign key');

                const merged = await mergeBack(sb, tight, v100);
                assertEquals(shape(await schema.getView(merged, merged)), shape(await schema.getView(v100, v100)),
                    'and then the merge is valid');
            }
        },
        {
            name: '[RFORK07] Forks written apart combine slot by slot, and an entry above both can drop one',
            invoke: async () => {
                const { schema, sb, tc, v100, fork, mergeBack, lines } = await chat();

                const ours = await fork(sb, 'sb/chat', [FLAGGED], v100);
                const theirs = await fork(tc, 'tc/chat', [STARRED], v100);
                const both = union(ours, theirs);

                const together = await schema.getView(both, both);
                assertEquals(columnsOf(together, 'messages'), 'body,flagged,kind,starred,subtitle,thread', 'both forks apply');
                assertEquals(lines(together), 'mb/chat 1.0.0 by mb, sb/chat 1.0.1 by sb, tc/chat 1.0.1 by tc',
                    'and both are in the provenance, with the same number under two names');

                // back to sb's fork alone: its version is the base, and tc's entry is left out
                const alone = await mergeBack(sb, both, ours);
                const view = await schema.getView(alone, alone);
                assertEquals(columnsOf(view, 'messages'), 'body,flagged,kind,subtitle,thread', 'the fork left out of the base is gone');
                assertEquals(lines(view), 'mb/chat 1.0.0 by mb, sb/chat 1.0.1 by sb', 'and so is its entry');
            }
        },
        {
            name: '[RFORK08] The slots between two versions include what a discarded entry wrote',
            invoke: async () => {
                const { schema, sb, v100, fork, mergeBack } = await chat();

                const f1 = await fork(sb, 'sb/chat', [FLAGGED], v100);
                const merged = await mergeBack(sb, f1, v100);

                const slots = slotsWrittenBetween(await schema.loadEntries(), f1, merged);
                assertTrue(slots.has(columnSlot('messages', 'flagged')),
                    'the merge names no column, and the fork\'s column still changes at it');
                assertEquals(slotsWrittenBetween(await schema.loadEntries(), v100, v100).size, 0, 'nothing changes between a version and itself');
            }
        },
        {
            name: '[RFORK09] The schema delta reports what a merge back removes',
            invoke: async () => {
                const { schema, sb, v100, fork, mergeBack } = await chat();

                const f1 = await fork(sb, 'sb/chat', [FLAGGED], v100);
                const merged = await mergeBack(sb, f1, v100);

                const delta = await schema.computeDelta(f1, merged);
                assertEquals(delta.tableChanges.map((c) => c.table).join(','), 'messages', 'only the forked table changed');
                const change = delta.tableChanges[0].columnChanges;
                assertEquals(change.length, 1, 'one column changed');
                assertTrue(change[0].column === 'flagged' && change[0].before !== undefined && change[0].after === undefined,
                    'the fork\'s column is reported as dropped');
            }
        },
        {
            name: '[RFORK12] An update is previewed without writing it: its result, why it would be refused, and what it would bring back',
            invoke: async () => {
                const { schema, sb, v100, fork } = await chat();
                const upstream = await schema.getView(v100, v100);
                const dropped = await fork(sb, 'sb/chat', [DROP_KIND, DROP_SUBTITLE, FLAGGED], v100);
                const before = (await schema.loadEntries()).length;

                // the fork written again on its base, with no rule for what it had dropped
                const plain = await schema.previewUpdate([FLAGGED], { at: dropped, base: v100 });
                assertEquals(plain.returning.map((r) => `${r.table}.${r.column}`).sort().join(','), 'messages.kind,messages.subtitle',
                    'it names what would come back');
                assertTrue(plain.refused?.includes('restore them by name') ?? false, 'and says why the schema would refuse it');
                assertEquals(columnsOf(plain.view, 'messages'), 'body,flagged,kind,subtitle,thread', 'the view is the schema it would result in');

                // with a restore for each, it is valid
                const restored = await schema.previewUpdate([RESTORE_KIND, RESTORE_SUBTITLE, FLAGGED], { at: dropped, base: v100 });
                assertEquals(restored.refused, undefined, 'a restore for each makes it valid');
                assertEquals(restored.view.getColumnIncarnation('messages', 'kind'), upstream.getColumnIncarnation('messages', 'kind'),
                    'and the column is upstream\'s own');
                assertEquals(restored.view.getVersions().join(','), '1.0.2', 'its version is the next patch above the position, as updateSchema gives it');

                // a merge back over a fork that is not mergeable
                const merge = await schema.previewUpdate([], { at: dropped, base: v100 });
                assertTrue(merge.refused !== undefined && merge.returning.length === 2, 'a merge back that would bring something back is refused');

                // an update with no base brings nothing back
                assertEquals((await schema.previewUpdate([STARRED], { at: dropped })).returning.length, 0, 'an update with no base brings nothing back');

                assertEquals((await schema.loadEntries()).length, before, 'nothing was written');
            }
        },
        {
            name: "[RFORK13] A schema's names: its own, and each fork's by its key and path; the latest of a name is that name's",
            invoke: async () => {
                const { schema, mb, sb, tc, v100, upstream, fork, mergeBack } = await chat();
                const names = async () => (await schema.getLines())
                    .map((l) => `${l.author === mb.keyId ? 'mb' : l.author === sb.keyId ? 'sb' : 'tc'}:${l.name}`).join(', ');
                const latest = async (author: OwnIdentity, name: string) => [...(await schema.getLineVersion({ author: author.keyId, name })) ?? []].sort().join(',');
                const key = (v: Version) => [...v].sort().join(',');

                assertEquals(schema.getAuthor(), mb.keyId, 'the author is the key that signed the create');
                assertEquals(await names(), 'mb:mb/chat', 'a new schema has its own name');
                assertEquals(await latest(mb, 'mb/chat'), key(v100), 'which is at its create');
                assertEquals(await schema.getLineVersion({ author: sb.keyId, name: 'mb/chat' }), undefined, 'a name with no entry has no version');

                // a fork that keeps the path: the same path under another key, with no name stored
                const kept = await write(schema, sb, [FLAGGED], v100);
                const moved = await fork(tc, 'tc/chat', [STARRED], v100);
                assertEquals(await names(), 'mb:mb/chat, sb:mb/chat, tc:tc/chat', 'each fork is a name: a key and a path');
                const stored = (await schema.loadEntries()).find((e) => kept.has(e.hash))!.payload as { name?: string };
                assertEquals(stored.name, undefined, 'an entry that keeps the path does not store it');

                // the names move apart, and the frontier holds all of them
                const v110 = await upstream([PINNED], v100, '1.1.0');
                assertEquals(await latest(mb, 'mb/chat'), key(v110), "upstream's latest is its own entry");
                assertEquals(await latest(sb, 'mb/chat'), key(kept), "sb's is sb's");
                assertEquals(await latest(tc, 'tc/chat'), key(moved), "tc's is tc's");
                assertEquals((await (await schema.getScopedDag()).getFrontier()).size, 3, 'the frontier is all three, which no name is at');

                // two heads under one name, and an entry above them
                const branch = await upstream([ARCHIVED], v100, '1.0.1');
                assertEquals(await latest(mb, 'mb/chat'), [...v110, ...branch].sort().join(','), 'a name may have two heads');
                const back = await mergeBack(sb, new Set([...kept, ...v110]), v110);
                assertEquals(await latest(sb, 'mb/chat'), key(back), "a merge back is the latest of the fork's name");
            }
        },
    ],
};

// An entry by `author` with no name of its own: under the schema's path.
async function write(schema: RSchemaImpl, author: OwnIdentity, rules: MigrationRule[], at: Version): Promise<Version> {
    return new Set([await schema.updateSchema(rules, author, { at })]);
}
