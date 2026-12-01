// HIP-20's writer suite: each case writes through the target's writer and checks
// what capture recorded, what ingestion made of it, the row after project-back
// and rdb's row, on every target the factory gives. Tables are projected under
// their schema names, as the ingestion suites project them.

import { assertEquals, assertTrue } from "@hyper-hyper-space/hhs3_util/dist/test.js";
import {
    createBasicCrypto, createIdentity, HASH_BLAKE3, keyIdFromPublicKey, sha256, SIGNING_ED25519, SIGNING_ED25519_ML_DSA_65, SIGNING_ML_DSA_65,
    type OwnIdentity, type PublicKey,
} from "@hyper-hyper-space/hhs3_crypto";
import { deriveRowId, type Row, type RTableGroup } from "@hyper-hyper-space/hhs3_rdb";
import { serializePublicKeyToBase64, type Version } from "@hyper-hyper-space/hhs3_mvt";
import {
    DEFAULT_KEY_DOMAIN, ingestChanges, isWritableTarget, keyValue, projectGroup, QueryEngine, QueryRefusedError, WriteRefusedError,
    type AdapterConfig, type AuthorSetting, type BidirectionalTarget, type CapturedChange, type KeyIndex, type ParamValue,
    type OpEvent, type OpEventQuery, type ProjectedRow, type QueryableTarget, type ReactiveChangeTarget, type RowIdentityIndex, type RowValues, type RowWriter,
    type TargetCommitEvent, type WritableTarget,
} from "@hyper-hyper-space/hhs3_rdb_adapter";

import { createAnonymousGroup, createFkGroup, createGatedGroup, createTypedGroup, makeIdentity, type GroupFixture } from "./group_fixture.js";
import type { IngestionFactory, IngestionHarness } from "./ingestion_suite.js";
import { CrashBeforeSettle, inTime, localRow, rdbRows, recordWriter, rowOps, unhandledRejections, until } from "./ingestion_helpers.js";
import { gatedCommits, hooked } from "./target_hooks.js";

type NamedTest = { name: string; invoke: () => Promise<void> };

function fromHex(hex: string): Uint8Array {
    return Uint8Array.from(hex.match(/../g)!.map((byte) => parseInt(byte, 16)));
}

// A target with no capture, for the writers that can't replicate.
export type BareTargetFactory = () => { target: BidirectionalTarget; cleanup?: () => void | Promise<void> }
    | Promise<{ target: BidirectionalTarget; cleanup?: () => void | Promise<void> }>;

// A target set up as a projection leaves it: the group projected, and the
// writer recorded with the setting.
type Bench = {
    fixture: GroupFixture;
    harness: IngestionHarness;
    target: BidirectionalTarget;
    writer: RowWriter;
    keyId: number | undefined;
    author: AuthorSetting;
    // The local commit events since the bench was set up.
    commits(): number;
    // Ingests the pending changes as the projection would.
    ingest(): Promise<{ accepted: number; rejected: { reason: string }[] }>;
    // Projects rdb back into the target.
    project(): Promise<void>;
    cleanup(): Promise<void>;
};

async function bench(
    factory: IngestionFactory, fixture: GroupFixture, author: AuthorSetting = 'auto',
    opts: { key?: boolean; config?: AdapterConfig; hashSuite?: string } = {},
): Promise<Bench> {
    const harness = await factory();
    const target = harness.target;
    const config: AdapterConfig = { ...opts.config, author };
    await projectGroup(fixture.group, target, config);
    const keyId = await recordWriter(target, author, opts.key === false ? undefined : fixture.admin, opts.hashSuite);
    let commits = 0;
    (target as unknown as ReactiveChangeTarget).addCommitListener((e) => { if (e.source === 'local') commits++; });
    const writer = (target as unknown as WritableTarget).openWriter();
    return {
        fixture, harness, target, writer, keyId, author,
        commits: () => commits,
        ingest: async () => ingestChanges(fixture.group, target, { ...config, ...(opts.key === false ? {} : { writer: fixture.admin }) }),
        project: async () => projectGroup(fixture.group, target, config),
        cleanup: async () => { await harness.cleanup?.(); },
    };
}

// A second device: another target the group is projected into.
async function secondDevice(factory: IngestionFactory, fixture: GroupFixture, config: AdapterConfig = {}): Promise<IngestionHarness> {
    const harness = await factory();
    await projectGroup(fixture.group, harness.target, config);
    return harness;
}

// Each insert op of `table` the group holds, by its label, with the key its
// entry is signed by, or undefined for an anonymous one.
async function insertSigners(group: RTableGroup, table: string): Promise<Map<string, string | undefined>> {
    const signers = new Map<string, string | undefined>();
    for await (const entry of (await group.getScopedDag()).loadAllEntries()) {
        const p = entry.payload as { action?: string; table?: string; op?: { action?: string; author?: string; values?: { label?: unknown } } };
        if (p.action === 'row' && p.table === table && p.op?.action === 'insert') signers.set(String(p.op.values?.label), p.op.author);
    }
    return signers;
}

// What a refused write gives: its reason, or what happened instead.
async function refusal(write: Promise<unknown>): Promise<string> {
    try {
        await write;
        return 'no refusal';
    } catch (e) {
        return e instanceof WriteRefusedError ? e.reason : `another error: ${String(e)}`;
    }
}

// The message a call fails with, or 'no error'.
async function failure(call: Promise<unknown>): Promise<string> {
    try {
        await call;
        return 'no error';
    } catch (e) {
        return e instanceof Error ? e.message : String(e);
    }
}

// What a refused query gives: its reason, or what happened instead.
function queryReason(e: unknown): string {
    return e instanceof QueryRefusedError ? e.reason : `another error: ${String(e)}`;
}

async function queryRefusal(read: Promise<unknown>): Promise<string> {
    try {
        await read;
        return 'no refusal';
    } catch (e) {
        return queryReason(e);
    }
}

// The same, for a query that is refused as it is built.
function builtRefusal(build: () => unknown): string {
    try {
        build();
        return 'no refusal';
    } catch (e) {
        return queryReason(e);
    }
}

// A concurrency flip of a made-up op, as a projection's apply logs it.
const flip = (opHash: string): OpEvent => ({ origin: 'concurrency', direction: 'void', groupId: 'SYN' as OpEvent['groupId'], opHash, kind: 'update' });

// Logs op events as a projection's apply does, for a made-up group at a
// checkpoint of its own. The target's outbox must be empty.
let syntheticCheckpoint = 0;
async function logEvents(target: BidirectionalTarget, ...events: OpEvent[]): Promise<void> {
    await target.apply('SYN' as OpEvent['groupId'], [], [], new Set([`syn-${++syntheticCheckpoint}`]) as unknown as Version, events);
}

// An op event, as the op-event tests compare them.
const tagOf = (event: OpEvent): string => event.origin === 'ingestion' ? `failure ${event.table ?? ''}` : `${event.direction} ${event.opHash}`;

// Whether a read of the op-event log is the mark's (its end) or a reconnect's.
const markRead = (opts: unknown): boolean => (opts as OpEventQuery | undefined)?.order === 'desc';
const catchUpRead = (opts: unknown): boolean => (opts as OpEventQuery | undefined)?.afterId !== undefined;

// The labels of rows, in the order given.
const labelsOf = (rows: ProjectedRow[]): string => rows.map((row) => String(row['label'])).join(',');

// Lets a target deliver what a write announced.
const settle = (): Promise<void> => new Promise((resolve) => setTimeout(resolve, 20));

async function pending(target: BidirectionalTarget): Promise<CapturedChange[]> {
    return (await target.drainChanges()).changes;
}

const lastChange = async (target: BidirectionalTarget): Promise<CapturedChange | undefined> => (await pending(target)).at(-1);

const valuesOf = (change: CapturedChange | undefined): { [column: string]: unknown } =>
    change !== undefined && change.kind !== 'delete' ? change.values : {};

const json = (v: unknown): string => JSON.stringify(v === undefined ? null : v);

async function rdbRow(fixture: GroupFixture, table: string): Promise<Row | undefined> {
    return (await rdbRows(fixture.group, table))[0];
}

async function keyIdOf(target: BidirectionalTarget, who: OwnIdentity): Promise<number> {
    return (target as unknown as KeyIndex).registerKey(DEFAULT_KEY_DOMAIN, who.keyId, serializePublicKeyToBase64(who.publicKey));
}

export function createWriterSuite(label: string, factory: IngestionFactory, bare?: BareTargetFactory): { title: string; tests: NamedTest[] } {
    const tests: NamedTest[] = [
        {
            name: `[${label}-WR01] values of every type read back as written, on the writing device, in rdb and after project-back`,
            invoke: async () => {
                const fixture = await createTypedGroup();
                const b = await bench(factory, fixture);
                try {
                    const values = {
                        label: 'a', level: 7, ratio: 1.5, flag: true, data: { x: [1, 'two', { y: false }] },
                        big: '12345678901234567890', price: '12.30', blob: 'AQID',
                    };
                    const id = await b.writer.insert('things', values);
                    const row = await localRow(b.target, 'things', id);
                    for (const [column, value] of Object.entries(values)) {
                        assertEquals(json(row?.[column]), json(value), `${column} reads back as written`);
                    }
                    const result = await b.ingest();
                    assertTrue(result.accepted === 1 && result.rejected.length === 0, `the insert lands: ${JSON.stringify(result.rejected)}`);
                    const stored = await rdbRow(fixture, 'things');
                    for (const [column, value] of Object.entries(values)) {
                        assertEquals(json(stored?.values[column]), json(value), `${column} reaches rdb as written`);
                    }
                    await b.project();
                    const after = await localRow(b.target, 'things', id);
                    for (const [column, value] of Object.entries(values)) {
                        assertEquals(json(after?.[column]), json(value), `${column} reads the same after project-back`);
                    }
                } finally {
                    await b.cleanup();
                }
            },
        },
        {
            name: `[${label}-WR02] an insert gets the default of a column it leaves out, in the row and in the op, and a column given undefined counts as left out`,
            invoke: async () => {
                const fixture = await createTypedGroup();
                const b = await bench(factory, fixture);
                try {
                    const id = await b.writer.insert('things', { label: 'a', note: undefined, kind: undefined });
                    const row = await localRow(b.target, 'things', id);
                    assertEquals(row?.kind, 'std', 'the nullable column with a default reads its default');
                    assertEquals(row?.level, 1, 'and so does the required one with a default');
                    const change = valuesOf(await lastChange(b.target));
                    assertEquals(change.kind, 'std', 'the captured insert carries the default');
                    assertEquals(change.note ?? null, null, 'and nothing for the column given undefined');
                    assertEquals((await b.ingest()).accepted, 1, 'the insert lands');
                    const [op] = await rowOps(fixture.group, 'things');
                    assertEquals(op?.values.kind, 'std', 'the op carries the default');
                    assertEquals(op?.values.level, 1, 'both defaults');
                    assertEquals((await rdbRow(fixture, 'things'))?.values.kind, 'std', "and rdb's row reads it");
                } finally {
                    await b.cleanup();
                }
            },
        },
        {
            name: `[${label}-WR03] an insert's null reads NULL on the writing device, in rdb and on a second device, also in a column with a default; the op carries it only there`,
            invoke: async () => {
                const fixture = await createTypedGroup();
                const b = await bench(factory, fixture);
                try {
                    const id = await b.writer.insert('things', { label: 'a', note: null, kind: null });
                    const row = await localRow(b.target, 'things', id);
                    assertEquals(row?.note ?? null, null, 'the nullable column reads NULL');
                    assertEquals(row?.kind ?? null, null, 'and so does the one with a default');
                    const change = valuesOf(await lastChange(b.target));
                    assertTrue('note' in change && change.note === null && 'kind' in change && change.kind === null,
                        `the captured insert carries both nulls: ${JSON.stringify(change)}`);
                    assertEquals((await b.ingest()).accepted, 1, 'the insert lands');
                    const [op] = await rowOps(fixture.group, 'things');
                    assertTrue(!('note' in (op?.values ?? {})), 'the op leaves out the null of a column without a default');
                    assertTrue((op?.nulls ?? []).includes('kind') || op?.values.kind === null, `and carries the one with a default: ${JSON.stringify(op)}`);
                    const stored = await rdbRow(fixture, 'things');
                    assertEquals(stored?.values.kind ?? null, null, "rdb's row reads NULL");
                    const second = await secondDevice(factory, fixture);
                    try {
                        const [other] = await (second.target as unknown as QueryableTarget).executeQuery({ table: 'things' });
                        assertEquals(other?.kind ?? null, null, 'and so does a second device');
                        assertEquals(other?.note ?? null, null, 'for both columns');
                    } finally {
                        await second.cleanup?.();
                    }
                } finally {
                    await b.cleanup();
                }
            },
        },
        {
            name: `[${label}-WR04] an update to null clears a column, also on a second device; an update of a null over NULL writes and captures nothing`,
            invoke: async () => {
                const fixture = await createTypedGroup();
                const b = await bench(factory, fixture);
                try {
                    const id = await b.writer.insert('things', { label: 'a', note: 'n' });
                    await b.ingest();
                    assertEquals(await b.writer.update('things', id, { note: null }), true, 'the update resolves true');
                    assertEquals((await b.ingest()).accepted, 1, 'and lands');
                    assertEquals((await rdbRow(fixture, 'things'))?.values.note ?? null, null, "rdb's row is cleared");
                    const second = await secondDevice(factory, fixture);
                    try {
                        assertEquals((await localRow(second.target, 'things', 1))?.note ?? null, null, 'and a second device reads NULL');
                    } finally {
                        await second.cleanup?.();
                    }
                    await b.project();
                    const before = b.commits();
                    assertEquals(await b.writer.update('things', id, { note: null }), true, 'a null over NULL resolves true');
                    await settle();
                    assertEquals((await pending(b.target)).length, 0, 'and captures nothing');
                    assertEquals(b.commits(), before, 'and fires no commit event');
                } finally {
                    await b.cleanup();
                }
            },
        },
        {
            name: `[${label}-WR05] a missing required column throws missing-required, and a null for a column that isn't nullable throws not-null, in an insert and an update, also where it has a default`,
            invoke: async () => {
                const fixture = await createTypedGroup();
                const b = await bench(factory, fixture);
                try {
                    assertEquals(await refusal(b.writer.insert('things', { note: 'x' })), 'missing-required', 'an insert without the required column');
                    assertEquals(await refusal(b.writer.insert('things', { label: null })), 'not-null', "a null for a column that isn't nullable");
                    assertEquals(await refusal(b.writer.insert('things', { label: 'a', level: null })), 'not-null', 'also where it has a default');
                    const id = await b.writer.insert('things', { label: 'a' });
                    assertEquals(await refusal(b.writer.update('things', id, { label: null })), 'not-null', 'and in an update');
                    assertEquals((await pending(b.target)).length, 1, 'only the insert that passed is captured');
                } finally {
                    await b.cleanup();
                }
            },
        },
        {
            name: `[${label}-WR06] updateAlways writes and captures a value the row already has; update writes nothing and fires no commit event`,
            invoke: async () => {
                const fixture = await createTypedGroup();
                const b = await bench(factory, fixture);
                try {
                    const id = await b.writer.insert('things', { label: 'a', note: 'n' });
                    await b.ingest();
                    let before = b.commits();
                    assertEquals(await b.writer.updateAlways('things', id, { note: 'n' }), true, 'updateAlways resolves true');
                    await settle();
                    assertEquals(json(valuesOf(await lastChange(b.target)).note), json('n'), 'and is captured, unchanged value and all');
                    assertEquals(b.commits(), before + 1, 'with a commit event');
                    assertEquals((await b.ingest()).accepted, 1, 'and lands');
                    before = b.commits();
                    assertEquals(await b.writer.update('things', id, { note: 'n' }), true, 'update resolves true');
                    await settle();
                    assertEquals((await pending(b.target)).length, 0, 'and captures nothing');
                    assertEquals(b.commits(), before, 'and fires no commit event');
                } finally {
                    await b.cleanup();
                }
            },
        },
        {
            name: `[${label}-WR07] a form saves every field through update while another device clears a field the form didn't change: after both sync, the field is NULL on both`,
            invoke: async () => {
                const fixture = await createTypedGroup();
                const a = await bench(factory, fixture);
                try {
                    const idA = await a.writer.insert('things', { label: 'a', note: 'n', ratio: 1 });
                    await a.ingest();
                    await a.project();
                    const b = await bench(factory, fixture);
                    try {
                        const idB = (await (b.target as unknown as QueryableTarget).executeQuery({ table: 'things' }))[0]!.id as number;
                        assertEquals(await b.writer.update('things', idB, { note: null }), true, 'the other device clears the note');
                        assertEquals((await b.ingest()).accepted, 1, 'and its clear lands');

                        const form = (await localRow(a.target, 'things', idA))!;
                        assertEquals(await a.writer.update('things', idA, { ...form, ratio: 2 } as RowValues), true,
                            'the form saves every field it read');
                        assertEquals(Object.keys(valuesOf(await lastChange(a.target))).join(','), 'ratio', 'which writes only the field that changed');
                        assertEquals((await a.ingest()).accepted, 1, 'and lands');
                        await a.project();
                        await b.project();
                        for (const [device, target, id] of [['the form', a.target, idA], ['the other', b.target, idB]] as const) {
                            const row = await localRow(target, 'things', id);
                            assertEquals(row?.note ?? null, null, `${device} device reads the note cleared`);
                            assertEquals(row?.ratio, 2, `and the ratio the form saved`);
                        }
                    } finally {
                        await b.cleanup();
                    }
                } finally {
                    await a.cleanup();
                }
            },
        },
        {
            name: `[${label}-WR08] a row spread into updateAlways lands, its own id and author set aside; spread into update it writes only the changed column; a different id or author is refused`,
            invoke: async () => {
                const fixture = await createTypedGroup();
                const b = await bench(factory, fixture);
                try {
                    const id = await b.writer.insert('things', { label: 'a', code: 'C', spec: { s: 1 } });
                    await b.ingest();
                    await b.project();
                    const row = (await localRow(b.target, 'things', id))!;
                    assertEquals(await b.writer.updateAlways('things', id, { ...row, note: 'one' } as RowValues), true, 'the spread updateAlways resolves true');
                    const whole = valuesOf(await lastChange(b.target));
                    assertTrue(!('id' in whole) && !('author_key_id' in whole), `the row's own id and author are set aside: ${JSON.stringify(whole)}`);
                    const result = await b.ingest();
                    assertTrue(result.accepted === 1 && result.rejected.length === 0, `and it lands, readonly columns at their values: ${JSON.stringify(result.rejected)}`);
                    await b.project();
                    const again = (await localRow(b.target, 'things', id))!;
                    await b.writer.update('things', id, { ...again, note: 'two' } as RowValues);
                    assertEquals(Object.keys(valuesOf(await lastChange(b.target))).join(','), 'note', 'update writes only the changed column');
                    await b.ingest();
                    assertEquals(await refusal(b.writer.update('things', id, { ...again, id: id + 1 } as RowValues)), 'id-column', 'a different id is refused');
                    assertEquals(await refusal(b.writer.update('things', id, { ...again, author_key_id: null } as RowValues)), 'author', 'and so is a different author');
                } finally {
                    await b.cleanup();
                }
            },
        },
        {
            name: `[${label}-WR09] an update of one json column writes no other; one with a readonly column at another value is refused whole at ingestion`,
            invoke: async () => {
                const fixture = await createTypedGroup();
                const b = await bench(factory, fixture);
                try {
                    const id = await b.writer.insert('things', { label: 'a', data: { a: 1 }, spec: { s: 1 }, code: 'C' });
                    await b.ingest();
                    await b.writer.update('things', id, { data: { a: 2 } });
                    assertEquals(Object.keys(valuesOf(await lastChange(b.target))).join(','), 'data', 'only the json column given is written');
                    await b.ingest();
                    await b.writer.update('things', id, { code: 'D', note: 'x' });
                    const result = await b.ingest();
                    assertTrue(result.accepted === 0 && result.rejected.length === 1, `the update is refused whole: ${JSON.stringify(result)}`);
                    const row = await localRow(b.target, 'things', id);
                    assertEquals(row?.code, 'C', 'the row is reverted');
                    assertEquals(row?.note ?? null, null, 'both columns');
                } finally {
                    await b.cleanup();
                }
            },
        },
        {
            name: `[${label}-WR10] an update, updateAlways or delete of a missing id writes and captures nothing, fires no commit event and resolves false; of a row the table has it resolves true, also with nothing to write`,
            invoke: async () => {
                const fixture = await createTypedGroup();
                const b = await bench(factory, fixture);
                try {
                    const id = await b.writer.insert('things', { label: 'a', note: 'n' });
                    await b.ingest();
                    const before = b.commits();
                    assertEquals(await b.writer.update('things', id + 100, { note: 'x' }), false, 'an update of a missing id resolves false');
                    assertEquals(await b.writer.updateAlways('things', id + 100, { note: 'x' }), false, 'and so does updateAlways');
                    assertEquals(await b.writer.delete('things', id + 100), false, 'and a delete');
                    assertEquals(await b.writer.update('things', id, {}), true, 'an update given no columns resolves true');
                    assertEquals(await b.writer.update('things', id, { note: 'n' }), true, 'and so does one that changes no column');
                    await settle();
                    assertEquals((await pending(b.target)).length, 0, 'none of them captures anything');
                    assertEquals(b.commits(), before, 'or fires a commit event');
                    assertEquals(await b.writer.delete('things', id), true, 'a delete of the row resolves true');
                    assertEquals((await lastChange(b.target))?.kind, 'delete', 'and is captured');
                    assertEquals((await b.ingest()).accepted, 1, 'and lands');
                    assertEquals((await rdbRows(fixture.group, 'things')).length, 0, 'rdb has no row');
                } finally {
                    await b.cleanup();
                }
            },
        },
        {
            name: `[${label}-WR11] a { pk } interns the key and reads back as its id, the same id twice, and the op carries the key hash; an identity-provider row written with one is accepted`,
            invoke: async () => {
                const fixture = await createTypedGroup();
                const b = await bench(factory, fixture);
                try {
                    const other = await makeIdentity();
                    const pk = keyValue(other.publicKey);
                    const providerId = await b.writer.insert('identities', { key_id: pk, name: 'other' });
                    const keyId = (await localRow(b.target, 'identities', providerId))?.key_id as number;
                    assertEquals(await (b.target as unknown as KeyIndex).keyHashForId(DEFAULT_KEY_DOMAIN, keyId), other.keyId,
                        'the key is interned under the key hash rdb computes');
                    const id = await b.writer.insert('things', { label: 'a', owner_key_id: pk });
                    assertEquals((await localRow(b.target, 'things', id))?.owner_key_id, keyId, 'the same key gets the same id');
                    const result = await b.ingest();
                    assertTrue(result.accepted === 2 && result.rejected.length === 0, `both land: ${JSON.stringify(result.rejected)}`);
                    const provider = (await rdbRows(fixture.group, 'identities')).find((r) => r.values.name === 'other');
                    assertEquals(provider?.values.keyId, other.keyId, "rdb accepts the identity-provider row, with the key's hash");
                    assertEquals((await rdbRow(fixture, 'things'))?.values.owner, other.keyId, 'and the key column carries it');
                } finally {
                    await b.cleanup();
                }
            },
        },
        {
            name: `[${label}-WR12] key values that aren't keys are refused, and leave the key table as it was; a { pk } in a json column is json, and a null in a nullable key column is NULL`,
            invoke: async () => {
                const fixture = await createTypedGroup();
                const b = await bench(factory, fixture);
                try {
                    const other = await makeIdentity();
                    const pk = keyValue(other.publicKey).pk;
                    const keys = b.target as unknown as KeyIndex;
                    const owner = (v: unknown) => b.writer.insert('things', { label: 'a', owner_key_id: v as RowValues[string] });
                    assertEquals(await refusal(owner(pk)), 'wrong-type', 'a bare string');
                    assertEquals(await refusal(owner({ pk: other.keyId })), 'invalid-key', 'a { pk } holding a key hash');
                    const encode = (suite: string, length: number) =>
                        serializePublicKeyToBase64({ suite, key: new Uint8Array(length).fill(7) });
                    assertEquals(await refusal(owner({ pk: encode('no-such-suite', 32) })), 'invalid-key', 'a key of an unknown suite');
                    assertEquals(await refusal(owner({ pk: encode(other.publicKey.suite, other.publicKey.key.length - 1) })), 'invalid-key',
                        'a key of the wrong length');
                    assertEquals(await refusal(owner({ pk: pk.replace(/=+$/, '') + ' ' })), 'invalid-key', "a { pk } whose base64 isn't canonical");
                    assertEquals(await refusal(owner(9999)), 'invalid-key', "a key id the key table doesn't have");
                    assertEquals(await refusal(b.writer.insert('things', { label: null, owner_key_id: { pk } })), 'not-null',
                        'a write refused for another reason');
                    assertEquals(await b.writer.update('things', 9999, { owner_key_id: { pk } }), false, 'and a write to a missing row');
                    assertEquals(await keys.idForKeyHash(DEFAULT_KEY_DOMAIN, other.keyId), undefined, 'leave the key table as it was');

                    const id = await b.writer.insert('things', { label: 'a', data: { pk }, owner_key_id: null });
                    const row = await localRow(b.target, 'things', id);
                    assertEquals(json(row?.data), json({ pk }), 'a { pk } in a json column is stored as json');
                    assertEquals(row?.owner_key_id ?? null, null, 'and a null in a nullable key column reads NULL');
                    assertEquals(await keys.idForKeyHash(DEFAULT_KEY_DOMAIN, other.keyId), undefined, 'interning nothing');
                    assertEquals(await refusal(b.writer.insert('things', { label: 'a', author_key_id: { pk } })), 'author',
                        'a { pk } in the author column is refused');
                    assertEquals(await refusal(b.writer.insert('things', { label: 'a', author_key_id: keyValue(fixture.admin.publicKey) })), 'author',
                        "also the writer key's");
                } finally {
                    await b.cleanup();
                }
            },
        },
        {
            name: `[${label}-WR13] authorship: each cell of the author table, under auto and manual, in a group with an identity provider and in an anonymous one`,
            invoke: async () => {
                type Given = 'nothing' | 'writer key' | 'null' | 'another key';
                const cell = async (fixture: GroupFixture, author: AuthorSetting, given: Given, expect: 'signed' | 'anonymous' | 'refused') => {
                    const b = await bench(factory, fixture, author);
                    try {
                        const other = await keyIdOf(b.target, await makeIdentity());
                        const value = given === 'writer key' ? { author_key_id: b.keyId! } : given === 'null' ? { author_key_id: null }
                            : given === 'another key' ? { author_key_id: other } : {};
                        const what = `${given} under ${author} in ${fixture.group.getIdProvider() === undefined ? 'an anonymous group' : 'a signed group'}`;
                        if (expect === 'refused') {
                            assertEquals(await refusal(b.writer.insert('things', { label: 'a', ...value })), 'author', `${what} is refused`);
                            return;
                        }
                        const id = await b.writer.insert('things', { label: 'a', ...value });
                        const want = expect === 'signed' ? b.keyId! : null;
                        assertEquals((await localRow(b.target, 'things', id))?.author_key_id ?? null, want, `${what}: the writing device reads it`);
                        const result = await b.ingest();
                        assertTrue(result.accepted === 1, `${what} lands: ${JSON.stringify(result.rejected)}`);
                        const stored = await rdbRow(fixture, 'things');
                        assertEquals(stored?.author, expect === 'signed' ? fixture.admin.keyId : undefined, `${what}: rdb's signer`);
                        await b.project();
                        assertEquals((await localRow(b.target, 'things', id))?.author_key_id ?? null, want, `${what}: and after project-back`);
                        const second = await secondDevice(factory, fixture);
                        try {
                            const [row] = await (second.target as unknown as QueryableTarget).executeQuery({ table: 'things' });
                            const secondWant = expect === 'signed' ? await keyIdOf(second.target, fixture.admin) : null;
                            assertEquals(row?.author_key_id ?? null, secondWant, `${what}: and a second device`);
                        } finally {
                            await second.cleanup?.();
                        }
                    } finally {
                        await b.cleanup();
                    }
                };
                const table: [AuthorSetting, Given, 'signed' | 'anonymous' | 'refused'][] = [
                    ['auto', 'nothing', 'signed'], ['auto', 'writer key', 'signed'], ['auto', 'null', 'refused'], ['auto', 'another key', 'refused'],
                    ['manual', 'nothing', 'anonymous'], ['manual', 'writer key', 'signed'], ['manual', 'null', 'anonymous'], ['manual', 'another key', 'refused'],
                ];
                for (const [author, given, expect] of table) await cell(await createTypedGroup(), author, given, expect);
                for (const author of ['auto', 'manual'] as const) {
                    await cell(await createAnonymousGroup(), author, 'nothing', 'anonymous');
                    await cell(await createAnonymousGroup(), author, 'null', 'anonymous');
                    await cell(await createAnonymousGroup(), author, 'writer key', 'refused');
                }
            },
        },
        {
            name: `[${label}-WR14] refused writes throw a WriteRefusedError with their reason, write nothing and fire no commit event`,
            invoke: async () => {
                const fixture = await createTypedGroup();
                const b = await bench(factory, fixture);
                try {
                    const id = await b.writer.insert('things', { label: 'a' });
                    await b.ingest();
                    const before = b.commits();
                    assertEquals(await refusal(b.writer.insert('nope', { label: 'a' })), 'unknown-table', 'an unknown table');
                    assertEquals(await refusal(b.writer.insert('things', { label: 'a', nope: 1 })), 'unknown-column', 'an unknown column');
                    assertEquals(await refusal(b.writer.insert('things', { label: 'a', id: 77 })), 'id-column', 'the id column in an insert');
                    assertEquals(await refusal(b.writer.insert('things', { label: 'a', flag: 'yes' })), 'wrong-type', 'a value of the wrong JSON type');
                    assertEquals(await refusal(b.writer.insert('things', { label: 'a', level: 1.5 })), 'wrong-type', 'a float in an integer column');
                    assertEquals(await refusal(b.writer.insert('things', { label: 'a', data: { a: null } as unknown as RowValues[string] })), 'wrong-type',
                        'a json value with a null inside it');
                    const other = await keyIdOf(b.target, await makeIdentity());
                    assertEquals(await refusal(b.writer.update('things', id, { author_key_id: other })), 'author', 'another author in an update');
                    await settle();
                    assertEquals((await pending(b.target)).length, 0, 'nothing is captured');
                    assertEquals(b.commits(), before, 'and no commit event fires');
                    assertEquals((await (b.target as unknown as QueryableTarget).executeQuery({ table: 'things' })).length, 1, 'and nothing is written');
                } finally {
                    await b.cleanup();
                }
            },
        },
        {
            name: `[${label}-WR15] a delete made void by a concurrent change: the row returns under the same local id, and the op event is void with kind delete`,
            invoke: async () => {
                const fixture = await createGatedGroup();
                const { group, admin } = fixture;
                await (await group.getTable('grants')).insert('g-1', { label: 'delete' }, admin);
                await (await group.getTable('items')).insert('i-1', { name: 'thing' }, admin);
                const b = await bench(factory, fixture);
                try {
                    const checkpoint = (await b.target.getCheckpoint(group.getId()))!;
                    const [item] = await (b.target as unknown as QueryableTarget).executeQuery({ table: 'items' });
                    const id = item!.id as number;
                    // the grant's revoke, concurrent with the delete: both at the checkpoint
                    await (await group.getTable('grants')).delete(deriveRowId('g-1', admin.keyId), admin, checkpoint);
                    assertEquals(await b.writer.delete('items', id), true, 'the delete resolves true');
                    assertEquals((await b.ingest()).accepted, 1, 'and is accepted where it stands');
                    await b.project();
                    assertEquals((await localRow(b.target, 'items', id))?.name, 'thing', 'the row returns under the same local id');
                    const events = await (b.target as unknown as { drainOpEvents(): Promise<{ event: { direction: string; kind?: string; localId?: number } }[]> }).drainOpEvents();
                    assertTrue(events.some((e) => e.event.direction === 'void' && e.event.kind === 'delete'),
                        `the op event is void, of kind delete: ${JSON.stringify(events.map((e) => e.event))}`);
                } finally {
                    await b.cleanup();
                }
            },
        },
        {
            name: `[${label}-WR16] opening a writer and dropping it adds no commit listener, and leaves the outbox and the tables as they were`,
            invoke: async () => {
                const fixture = await createTypedGroup();
                const b = await bench(factory, fixture);
                try {
                    await b.writer.insert('things', { label: 'a' });
                    const target = b.target as unknown as ReactiveChangeTarget & WritableTarget & QueryableTarget;
                    let added = 0;
                    const add = target.addCommitListener.bind(target);
                    target.addCommitListener = (listener) => { added++; add(listener); };
                    const outbox = JSON.stringify(await pending(b.target));
                    const rows = JSON.stringify(await target.executeQuery({ table: 'things' }));
                    for (let i = 0; i < 3; i++) target.openWriter();
                    await settle();
                    assertEquals(added, 0, 'no commit listener is added');
                    assertEquals(JSON.stringify(await pending(b.target)), outbox, 'the outbox is as it was');
                    assertEquals(JSON.stringify(await target.executeQuery({ table: 'things' })), rows, 'and so are the rows');
                } finally {
                    await b.cleanup();
                }
            },
        },
        {
            name: `[${label}-WR17] writers that can't replicate: no capture, no writer key, and capture switched off each refuse, writing nothing; an anonymous group's write needs no key`,
            invoke: async () => {
                if (bare !== undefined) {
                    const { target, cleanup } = await bare();
                    try {
                        assertTrue(isWritableTarget(target), 'a target without capture is still one a writer can be asked of');
                        let reason = 'no refusal';
                        try { (target as unknown as WritableTarget).openWriter(); } catch (e) { reason = e instanceof WriteRefusedError ? e.reason : String(e); }
                        assertEquals(reason, 'no-capture', 'and openWriter refuses it');
                    } finally {
                        await cleanup?.();
                    }
                }
                const signed = await createTypedGroup();
                const b = await bench(factory, signed, 'auto', { key: false });
                try {
                    assertEquals(await refusal(b.writer.insert('things', { label: 'a' })), 'no-writer-key', 'a write to a signed group without a writer key');
                    assertEquals(await refusal(b.writer.writerKeyId()), 'no-writer-key', 'and so does writerKeyId()');
                    assertEquals((await pending(b.target)).length, 0, 'writing nothing');
                } finally {
                    await b.cleanup();
                }
                const anon = await createAnonymousGroup();
                const a = await bench(factory, anon, 'auto', { key: false });
                try {
                    await a.writer.insert('things', { label: 'a' });
                    assertEquals((await pending(a.target)).length, 1, "an anonymous group's write is captured without a key");
                    assertEquals((await a.ingest()).accepted, 1, 'and ingested without one');
                    await a.harness.local.setCaptureEnabled(false);
                    assertEquals(await refusal(a.writer.insert('things', { label: 'b' })), 'no-capture', 'a write after capture is switched off');
                    assertEquals((await (a.target as unknown as QueryableTarget).executeQuery({ table: 'things' })).length, 1, 'writes nothing');
                } finally {
                    await a.cleanup();
                }
            },
        },
        {
            name: `[${label}-WR18] a query source has openWriter only over a target that can write, and its rowHash is undefined until ingestion, then round-trips with localId`,
            invoke: async () => {
                const fixture = await createTypedGroup();
                const b = await bench(factory, fixture);
                try {
                    const engine = new QueryEngine(b.target as unknown as ConstructorParameters<typeof QueryEngine>[0]);
                    assertTrue(isWritableTarget(engine), "an engine over a target that can write has openWriter");
                    const readOnly = new QueryEngine({
                        executeQuery: (q: Parameters<QueryableTarget['executeQuery']>[0]) => (b.target as unknown as QueryableTarget).executeQuery(q),
                        addCommitListener: () => {}, removeCommitListener: () => {},
                    } as unknown as ConstructorParameters<typeof QueryEngine>[0]);
                    assertTrue(!isWritableTarget(readOnly), "one over a target that can't write has none");
                    const id = await engine.openWriter!().insert('things', { label: 'a' });
                    assertEquals(await engine.rowHash('things', id), undefined, 'a new row has no row hash before ingestion');
                    await b.ingest();
                    const rowHash = await engine.rowHash('things', id);
                    assertTrue(rowHash !== undefined && rowHash === (await rdbRow(fixture, 'things'))?.rowId, "after it, rdb's row hash");
                    assertEquals(await engine.localId('things', rowHash!), id, 'which localId maps back to the row');
                } finally {
                    await b.cleanup();
                }
            },
        },
        {
            name: `[${label}-WR19] tableNames gives a member's projected names, for a member name that isn't an SQL identifier and for a table a schema change adds later; an unknown member gives {}`,
            invoke: async () => {
                const fixture = await createTypedGroup();
                const b = await bench(factory, fixture, 'auto', { config: { tablePrefix: 'my_chat' } });
                try {
                    const engine = new QueryEngine(b.target as unknown as ConstructorParameters<typeof QueryEngine>[0]);
                    const names = async (member: string) => JSON.stringify(Object.entries(await engine.tableNames(member)).sort());
                    assertEquals(await names('my-chat'), JSON.stringify([['identities', 'my_chat_identities'], ['things', 'my_chat_things']]),
                        "a member name made safe as an SQL identifier, then '_' and the name in the schema");
                    assertEquals(await names('nobody'), '[]', 'an unknown member gives an empty map');
                    await fixture.schema.updateSchema([{ rule: 'add-table', def: {
                        name: 'later', columns: { note: { type: 'string', nullable: true } }, restrictions: [{ on: 'all', rule: { p: 'true' } }],
                    } }], fixture.admin, 'add later');
                    await fixture.group.deploy(await (await fixture.schema.getScopedDag()).getFrontier());
                    await b.project();
                    assertEquals(JSON.parse(await names('my-chat')).find(([s]: [string]) => s === 'later')?.[1], 'my_chat_later',
                        'a table a schema change adds is named the same way');
                    const id = await b.writer.insert((await engine.tableNames('my-chat')).later!, { note: 'x' });
                    assertTrue(id > 0, 'and takes writes');
                } finally {
                    await b.cleanup();
                }
            },
        },
        {
            name: `[${label}-WR20] a { pk } holding an ed25519 key off the curve or of small order is refused, alone and as a hybrid's classical half, and leaves the key table as it was`,
            invoke: async () => {
                const fixture = await createTypedGroup();
                const b = await bench(factory, fixture);
                try {
                    const keys = b.target as unknown as KeyIndex;
                    const owner = (pk: PublicKey) => b.writer.insert('things', { label: 'a', owner_key_id: keyValue(pk) });
                    const ed25519 = (hex: string): PublicKey => ({ suite: SIGNING_ED25519, key: fromHex(hex) });
                    const offCurve = ed25519('02' + '00'.repeat(31));
                    const neutral = ed25519('01' + '00'.repeat(31));
                    const orderTwo = ed25519('ec' + 'ff'.repeat(30) + '7f');
                    const { publicKey: pq } = await createIdentity(SIGNING_ML_DSA_65, sha256);
                    const hybridKey = new Uint8Array(neutral.key.length + pq.key.length);
                    hybridKey.set(neutral.key, 0);
                    hybridKey.set(pq.key, neutral.key.length);
                    const hybrid: PublicKey = { suite: SIGNING_ED25519_ML_DSA_65, key: hybridKey };
                    const before = b.commits();
                    for (const [pk, what] of [
                        [offCurve, 'an ed25519 key off the curve'], [neutral, 'the neutral point'], [orderTwo, 'the point of order two'],
                        [hybrid, 'a hybrid key with a small-order classical half'],
                    ] as const) {
                        assertEquals(await refusal(owner(pk)), 'invalid-key', what);
                        assertEquals(await keys.idForKeyHash(DEFAULT_KEY_DOMAIN, keyIdFromPublicKey(pk, sha256)), undefined, `${what} isn't interned`);
                    }
                    assertEquals(b.commits(), before, 'and nothing is written');
                } finally {
                    await b.cleanup();
                }
            },
        },
        {
            name: `[${label}-WR21] on a BLAKE3 replica, a { pk } is interned under BLAKE3's key hash, which its op carries, and rdb accepts an identity-provider row written with one`,
            invoke: async () => {
                const blake3 = createBasicCrypto().hash(HASH_BLAKE3);
                const fixture = await createTypedGroup({ hashSuite: blake3 });
                const b = await bench(factory, fixture, 'auto', { hashSuite: HASH_BLAKE3 });
                try {
                    const other = await makeIdentity(blake3);
                    const pk = keyValue(other.publicKey);
                    const providerId = await b.writer.insert('identities', { key_id: pk, name: 'other' });
                    const keyId = (await localRow(b.target, 'identities', providerId))?.key_id as number;
                    const blake3Hash = keyIdFromPublicKey(other.publicKey, blake3);
                    assertTrue(blake3Hash !== keyIdFromPublicKey(other.publicKey, sha256), "the fixture's two hashes differ");
                    assertEquals(await (b.target as unknown as KeyIndex).keyHashForId(DEFAULT_KEY_DOMAIN, keyId), blake3Hash,
                        "the key is interned under BLAKE3's hash, the one rdb computes");
                    await b.writer.insert('things', { label: 'a', owner_key_id: pk });
                    const result = await b.ingest();
                    assertTrue(result.accepted === 2 && result.rejected.length === 0, `both land: ${JSON.stringify(result.rejected)}`);
                    const provider = (await rdbRows(fixture.group, 'identities')).find((r) => r.values.name === 'other');
                    assertEquals(provider?.values.keyId, blake3Hash, 'rdb accepts the identity-provider row, which it checks against the key');
                    assertEquals((await rdbRows(fixture.group, 'things'))[0]?.values.owner, blake3Hash, 'and the key column carries the BLAKE3 hash');
                } finally {
                    await b.cleanup();
                }
            },
        },
        {
            name: `[${label}-WR22] under manual, an insert and its delete, both written before ingestion, sign the insert as its author column said`,
            invoke: async () => {
                const fixture = await createTypedGroup();
                const b = await bench(factory, fixture, 'manual');
                try {
                    const keyId = await b.writer.writerKeyId();
                    const signed = await b.writer.insert('things', { label: 'signed', author_key_id: keyId });
                    const anonymous = await b.writer.insert('things', { label: 'anonymous' });
                    assertTrue(await b.writer.delete('things', signed), 'the signed row is deleted');
                    assertTrue(await b.writer.delete('things', anonymous), 'and so is the anonymous one');
                    const result = await b.ingest();
                    assertTrue(result.accepted === 4 && result.rejected.length === 0, `all four land: ${JSON.stringify(result.rejected)}`);
                    assertEquals((await rdbRows(fixture.group, 'things')).length, 0, 'rdb has neither row');
                    const signers = await insertSigners(fixture.group, 'things');
                    assertEquals(signers.get('signed'), fixture.admin.keyId, 'the insert that named the writer key is signed with it');
                    assertTrue(signers.has('anonymous') && signers.get('anonymous') === undefined, 'and the one that named none is anonymous');
                } finally {
                    await b.cleanup();
                }
            },
        },
        {
            name: `[${label}-WR23] under manual, after a crash between the append and the settle, an insert already appended keeps its signer and its row hash`,
            invoke: async () => {
                const fixture = await createTypedGroup();
                const b = await bench(factory, fixture, 'manual');
                try {
                    const keyId = await b.writer.writerKeyId();
                    const ids = {
                        signed: await b.writer.insert('things', { label: 'signed', author_key_id: keyId }),
                        anonymous: await b.writer.insert('things', { label: 'anonymous' }),
                    };
                    const config: AdapterConfig = { author: 'manual', writer: fixture.admin };
                    const first = await ingestChanges(fixture.group, new CrashBeforeSettle(b.target), config);
                    assertEquals(first.accepted, 2, 'both were appended before the crash');
                    const second = await b.ingest();
                    assertEquals(second.rejected.length, 0, 'the next cycle settles them, refusing neither');
                    const rows = await rdbRows(fixture.group, 'things');
                    for (const [name, author] of [['signed', fixture.admin.keyId], ['anonymous', undefined]] as const) {
                        const row = rows.find((r) => r.values.label === name);
                        assertEquals(row?.author, author, `the ${name} insert keeps its signer`);
                        assertEquals((await b.target.resolveRow('things', ids[name]))?.rowId, row?.rowId,
                            `and its local row maps to the row hash that signer derives`);
                    }
                    assertEquals(rows.length, 2, 'and rdb has no second copy of either');
                } finally {
                    await b.cleanup();
                }
            },
        },
        {
            name: `[${label}-WR24] a settle that only accepts a write still sends its settle event, naming no table and carrying no event`,
            invoke: async () => {
                const fixture = await createTypedGroup();
                const b = await bench(factory, fixture);
                const settles: { revertedTables: string[]; events: unknown[] }[] = [];
                const listener = (e: TargetCommitEvent): void => {
                    if (e.source === 'settle') settles.push({ revertedTables: e.revertedTables, events: e.events });
                };
                const reactive = b.target as unknown as ReactiveChangeTarget;
                reactive.addCommitListener(listener);
                try {
                    await b.writer.insert('things', { label: 'a' });
                    const result = await b.ingest();
                    assertEquals(`${result.accepted} ${result.rejected.length}`, '1 0', 'the insert is accepted');
                    await until(() => settles.length > 0);
                    assertTrue(settles.length > 0, 'its settle sends a settle event');
                    assertTrue(settles.every((s) => s.revertedTables.length === 0 && s.events.length === 0),
                        `which names no table and carries no event, got ${JSON.stringify(settles)}`);
                } finally {
                    reactive.removeCommitListener(listener);
                    await b.cleanup();
                }
            },
        },
        {
            name: `[${label}-WR25] watchRowHash gives a new row's hash once its ingestion settles: the hash rdb has for the row`,
            invoke: async () => {
                const fixture = await createTypedGroup();
                const b = await bench(factory, fixture);
                const engine = new QueryEngine(b.target as unknown as ConstructorParameters<typeof QueryEngine>[0]);
                try {
                    const id = await engine.openWriter!().insert('things', { label: 'a' });
                    const got: string[] = [];
                    engine.watchRowHash('things', id, (hash) => { got.push(hash); });
                    await b.ingest();
                    await until(() => got.length > 0);
                    assertEquals(JSON.stringify(got), JSON.stringify([(await rdbRow(fixture, 'things'))?.rowId]),
                        "it is called once, with rdb's row hash");
                } finally {
                    engine.close();
                    await b.cleanup();
                }
            },
        },
        {
            name: `[${label}-WR26] a json column compares by value: = and IN with a string, a number and a boolean`,
            invoke: async () => {
                const fixture = await createTypedGroup();
                const b = await bench(factory, fixture);
                const engine = new QueryEngine(b.target as unknown as ConstructorParameters<typeof QueryEngine>[0]);
                try {
                    await b.writer.insert('things', { label: 'a', data: 'a' });
                    await b.writer.insert('things', { label: 'b', data: 'b' });
                    await b.writer.insert('things', { label: 'c', data: 'c' });
                    await b.writer.insert('things', { label: 'n', data: 7 });
                    await b.writer.insert('things', { label: 't', data: true });
                    const labels = async (rows: Promise<ProjectedRow[]>): Promise<string> => (await rows).map((row) => String(row['label'])).join(',');
                    const matching = (expr: string, params: { [name: string]: ParamValue }): Promise<string> =>
                        labels(engine.selectFrom('things').where(expr, params).orderBy('label').results());
                    assertEquals(await matching('data = :v', { v: 'b' }), 'b', 'a string');
                    assertEquals(await matching('data = :v', { v: 7 }), 'n', 'a number');
                    assertEquals(await matching('data = :v', { v: true }), 't', 'a boolean');
                    assertEquals(await matching('data IN :vs', { vs: ['a', 7, true] }), 'a,n,t', 'a list of each');
                } finally {
                    engine.close();
                    await b.cleanup();
                }
            },
        },
        {
            name: `[${label}-WR27] rowHash, localId and a row's identity give undefined for a table the target doesn't have`,
            invoke: async () => {
                const fixture = await createTypedGroup();
                const b = await bench(factory, fixture);
                const engine = new QueryEngine(b.target as unknown as ConstructorParameters<typeof QueryEngine>[0]);
                try {
                    const id = await b.writer.insert('things', { label: 'a' });
                    assertEquals(await engine.rowHash('no_such_table', id), undefined, 'rowHash');
                    assertEquals(await engine.localId('no_such_table', 'not-a-row-hash'), undefined, 'localId');
                    assertEquals(await (b.target as unknown as RowIdentityIndex).rowIdentityForLocalId('no_such_table', id), undefined,
                        "the target's rowIdentityForLocalId");
                } finally {
                    engine.close();
                    await b.cleanup();
                }
            },
        },
        {
            name: `[${label}-WR28] a row read through the query engine, spread into an update, is written, and only its changed column is captured`,
            invoke: async () => {
                const fixture = await createTypedGroup();
                const b = await bench(factory, fixture);
                const engine = new QueryEngine(b.target as unknown as ConstructorParameters<typeof QueryEngine>[0]);
                try {
                    const id = await b.writer.insert('things', { label: 'a', note: 'n' });
                    await b.ingest();
                    await b.project();
                    const [whole] = await engine.selectFrom('things').results();
                    assertEquals(whole?.id, id, 'the query reads the row');
                    assertEquals(await b.writer.update('things', id, { ...whole!, label: 'next' } as RowValues), true,
                        'the whole row, spread, is written');
                    assertEquals(Object.keys(valuesOf(await lastChange(b.target))).join(','), 'label', 'and only its changed column is captured');
                    const [picked] = await engine.selectFrom('things').select('label', 'note').results();
                    assertEquals(Object.keys(picked!).sort().join(','), 'id,label,note', 'a query with a selection reads the id and the selection');
                    assertEquals(await b.writer.update('things', id, { ...picked!, note: 'm' } as RowValues), true,
                        'and that row, spread, is written too');
                    assertEquals(Object.keys(valuesOf(await lastChange(b.target))).join(','), 'note', 'with only its changed column');
                } finally {
                    engine.close();
                    await b.cleanup();
                }
            },
        },
        {
            name: `[${label}-WR29] a query of a table the target doesn't have is refused with unknown-table, and a monitor of it shows the rows once a schema change adds the table`,
            invoke: async () => {
                const fixture = await createTypedGroup();
                const b = await bench(factory, fixture);
                const engine = new QueryEngine(b.target as unknown as ConstructorParameters<typeof QueryEngine>[0]);
                try {
                    assertEquals(await queryRefusal(engine.selectFrom('later').results()), 'unknown-table', 'a read through the engine');
                    assertEquals(await queryRefusal((b.target as unknown as QueryableTarget).executeQuery({ table: 'later' })), 'unknown-table',
                        "and the target's own read");
                    const sub = engine.monitor(engine.selectFrom('later'));
                    const stop = sub.subscribe(() => {});
                    try {
                        await sub.whenReady();
                        assertEquals(queryReason(sub.getSnapshot().error), 'unknown-table', 'a monitor shows the refusal');
                        await fixture.schema.updateSchema([{ rule: 'add-table', def: {
                            name: 'later', columns: { note: { type: 'string', nullable: true } }, restrictions: [{ on: 'all', rule: { p: 'true' } }],
                        } }], fixture.admin, 'add later');
                        await fixture.group.deploy(await (await fixture.schema.getScopedDag()).getFrontier());
                        await b.project();
                        await until(() => sub.getSnapshot().error === undefined);
                        assertEquals(`${String(sub.getSnapshot().error)} ${sub.getSnapshot().data.length}`, 'undefined 0',
                            'once a schema change adds the table, the monitor shows its rows: none yet');
                        await b.writer.insert('later', { note: 'x' });
                        await until(() => sub.getSnapshot().data.length > 0);
                        assertEquals(sub.getSnapshot().data.map((row) => row['note']).join(','), 'x', 'then the row a write adds');
                    } finally {
                        stop();
                    }
                } finally {
                    engine.close();
                    await b.cleanup();
                }
            },
        },
        {
            name: `[${label}-WR30] a column the table doesn't have is refused with unknown-column, in select, where and orderBy; the id and author columns are known`,
            invoke: async () => {
                const fixture = await createTypedGroup();
                const b = await bench(factory, fixture);
                const engine = new QueryEngine(b.target as unknown as ConstructorParameters<typeof QueryEngine>[0]);
                try {
                    await b.writer.insert('things', { label: 'a' });
                    const things = () => engine.selectFrom('things');
                    assertEquals(await queryRefusal(things().select('label', 'nope').results()), 'unknown-column', 'in select');
                    assertEquals(await queryRefusal(things().where('nope = 1').results()), 'unknown-column', 'in where');
                    assertEquals(await queryRefusal(things().where('length(nope) + 1 > 2').results()), 'unknown-column', 'inside an expression');
                    assertEquals(await queryRefusal(things().orderBy('nope').results()), 'unknown-column', 'in orderBy');
                    assertEquals(await queryRefusal((b.target as unknown as QueryableTarget).executeQuery({
                        table: 'things', where: { kind: 'isNull', arg: { kind: 'col', name: 'nope' }, not: false },
                    })), 'unknown-column', "and through the target's own read");
                    const rows = await things().select('label', 'author_key_id').where('id > 0 AND author_key_id IS NOT NULL').orderBy('label').results();
                    assertEquals(labelsOf(rows), 'a', 'the id, the author column and the columns of the table are known');
                } finally {
                    engine.close();
                    await b.cleanup();
                }
            },
        },
        {
            name: `[${label}-WR31] a malformed query is refused with invalid-query: a bad predicate, a missing parameter, a list for one value, before with after, and a limit that isn't a whole number of rows`,
            invoke: async () => {
                const fixture = await createTypedGroup();
                const b = await bench(factory, fixture);
                const engine = new QueryEngine(b.target as unknown as ConstructorParameters<typeof QueryEngine>[0]);
                try {
                    await b.writer.insert('things', { label: 'a' });
                    const things = () => engine.selectFrom('things');
                    assertEquals(await queryRefusal(things().where('label = = 1').results()), 'invalid-query', 'a bad predicate');
                    assertEquals(await queryRefusal(things().where('label = :v').results()), 'invalid-query', 'a missing parameter');
                    assertEquals(await queryRefusal(things().where('label = :v', { v: ['a', 'b'] }).results()), 'invalid-query', 'a list for one value');
                    assertEquals(await queryRefusal(things().where('level = 1.2.3').results()), 'invalid-query', 'a number that is not one');
                    assertEquals(builtRefusal(() => things().after(1).before(2)), 'invalid-query', 'before with after, as the query is built');
                    assertEquals(builtRefusal(() => things().limit(-1)), 'invalid-query', 'a negative limit');
                    assertEquals(builtRefusal(() => things().limit(1.5)), 'invalid-query', 'a limit that is not whole');
                    assertEquals(await queryRefusal((b.target as unknown as QueryableTarget).executeQuery({ table: 'things', limit: -1 })), 'invalid-query',
                        "a plan with a negative limit, at the target's own read");
                    assertEquals(labelsOf(await things().limit(0).results()), '', 'a limit of 0 is a limit');
                } finally {
                    engine.close();
                    await b.cleanup();
                }
            },
        },
        {
            name: `[${label}-WR32] a json column compares as SQLite compares it: equal objects in other key orders match, an inline value matches as a parameter does, true is not 1 and "hi" is not 7`,
            invoke: async () => {
                const fixture = await createTypedGroup();
                const b = await bench(factory, fixture);
                const engine = new QueryEngine(b.target as unknown as ConstructorParameters<typeof QueryEngine>[0]);
                try {
                    await b.writer.insert('things', { label: 'o', data: { b: 1, a: 2 } });
                    await b.writer.insert('things', { label: 't', data: true });
                    await b.writer.insert('things', { label: 'n', data: 1 });
                    await b.writer.insert('things', { label: 'h', data: 'hi' });
                    await b.writer.insert('things', { label: 'b', data: 'b' });
                    const matching = async (expr: string, params: { [name: string]: ParamValue } = {}): Promise<string> =>
                        labelsOf(await engine.selectFrom('things').where(expr, params).orderBy('label').results());
                    assertEquals(await matching('data = :v', { v: { a: 2, b: 1 } }), 'o', 'an object, in another key order');
                    assertEquals(await matching('data IN :vs', { vs: [{ a: 2, b: 1 }, 'b'] }), 'b,o', 'and in a list');
                    assertEquals(await matching('data != :v', { v: { a: 2, b: 1 } }), 'b,h,n,t', 'and != leaves it out');
                    assertEquals(await matching('data = true'), 't', 'an inline boolean');
                    assertEquals(await matching("data = 'b'"), 'b', 'an inline string');
                    assertEquals(await matching('data != 1'), 'b,h,o,t', 'true is not 1');
                    assertEquals(await matching('data = 1'), 'n', 'and 1 is not true');
                    assertEquals(await matching("data != 7 AND data = 'hi'"), 'h', '"hi" is not 7');
                } finally {
                    engine.close();
                    await b.cleanup();
                }
            },
        },
        {
            name: `[${label}-WR33] the engine's check of which commits concern a query gives the target's answer for a json column, also after a schema change and a reconnect`,
            invoke: async () => {
                const fixture = await createTypedGroup();
                const a = await bench(factory, fixture);
                const second = await secondDevice(factory, fixture);
                const engine = new QueryEngine(second.target as unknown as ConstructorParameters<typeof QueryEngine>[0]);
                const notOne = engine.monitor(engine.selectFrom('things').where('data != 1'));
                const isObject = engine.monitor(engine.selectFrom('things').where('data = :v', { v: { a: 1 } }));
                const stops = [notOne.subscribe(() => {}), isObject.subscribe(() => {})];
                // A write on the first device, ingested and projected into the second.
                const remotely = async (write: () => Promise<unknown>): Promise<void> => {
                    await write();
                    await a.ingest();
                    await projectGroup(fixture.group, second.target, {});
                };
                try {
                    await notOne.whenReady();
                    await isObject.whenReady();
                    await remotely(() => a.writer.insert('things', { label: 't1', data: true }));
                    await until(() => notOne.getSnapshot().data.length === 1);
                    assertEquals(labelsOf(notOne.getSnapshot().data), 't1', 'a remote insert whose data is true reaches data != 1');
                    let id = 0;
                    await remotely(async () => { id = await a.writer.insert('things', { label: 'o', data: { a: 2 } }); });
                    await remotely(() => a.writer.update('things', id, { data: { a: 1 } }));
                    await until(() => isObject.getSnapshot().data.length === 1);
                    assertEquals(labelsOf(isObject.getSnapshot().data), 'o', 'a remote update to an object reaches a query on that object');

                    await fixture.schema.updateSchema([{ rule: 'add-column', table: 'things', column: 'extra', def: { type: 'string', nullable: true } }],
                        fixture.admin, 'add extra');
                    await fixture.group.deploy(await (await fixture.schema.getScopedDag()).getFrontier());
                    await projectGroup(fixture.group, second.target, {});
                    await a.project();
                    await remotely(() => a.writer.insert('things', { label: 't2', data: true }));
                    await until(() => notOne.getSnapshot().data.length === 3);
                    assertEquals(labelsOf(notOne.getSnapshot().data), 't1,o,t2', 'after a schema change that names the table');

                    (second.target as unknown as ReactiveChangeTarget).notifyExternalCommit({ source: 'reconnect' });
                    await settle();
                    await remotely(() => a.writer.insert('things', { label: 't3', data: true }));
                    await until(() => notOne.getSnapshot().data.length === 4);
                    assertEquals(labelsOf(notOne.getSnapshot().data), 't1,o,t2,t3', 'and after a reconnect');
                } finally {
                    for (const stop of stops) stop();
                    engine.close();
                    await second.cleanup?.();
                    await a.cleanup();
                }
            },
        },
        {
            name: `[${label}-WR34] a json column can't be ordered by, ranged, matched with LIKE, measured, computed with, or compared with another column: each is refused with invalid-query`,
            invoke: async () => {
                const fixture = await createTypedGroup();
                const b = await bench(factory, fixture);
                const engine = new QueryEngine(b.target as unknown as ConstructorParameters<typeof QueryEngine>[0]);
                try {
                    const id = await b.writer.insert('things', { label: 'a', data: 'x' });
                    await b.writer.insert('things', { label: 'b', data: 2 });
                    const things = () => engine.selectFrom('things');
                    for (const [query, what] of [
                        [things().orderBy('data'), 'ordering by it'],
                        [things().orderBy('data').after(id), 'a page in its order'],
                        [things().where('data < 1'), 'a range'],
                        [things().where('data LIKE :p', { p: '%x%' }), 'LIKE'],
                        [things().where('label LIKE data'), 'LIKE with it as the pattern'],
                        [things().where('length(data) = 2'), 'length()'],
                        [things().where('data + 1 = 3'), 'arithmetic'],
                        [things().where('data = label'), 'a comparison with another column'],
                        [things().where('data = spec'), 'and with another json column'],
                    ] as const) {
                        assertEquals(await queryRefusal(query.results()), 'invalid-query', what);
                    }
                    const allowed = await things().select('data')
                        .where('NOT (data = :v) OR data IN :vs AND data IS NOT NULL', { v: 'x', vs: [2, 3] }).orderBy('label').results();
                    assertEquals(allowed.map((row) => JSON.stringify(row['data'])).join(','), '2',
                        'selecting it, IS NOT NULL, = under NOT, and IN under AND and OR all run');
                } finally {
                    engine.close();
                    await b.cleanup();
                }
            },
        },
        {
            name: `[${label}-WR35] a json value written again in another key order keeps the row and the snapshot, and calls no listener`,
            invoke: async () => {
                const fixture = await createTypedGroup();
                const b = await bench(factory, fixture);
                const engine = new QueryEngine(b.target as unknown as ConstructorParameters<typeof QueryEngine>[0]);
                const sub = engine.monitor(engine.selectFrom('things'));
                let calls = 0;
                const stop = sub.subscribe(() => { calls++; });
                try {
                    const id = await b.writer.insert('things', { label: 'a', data: { b: 1, a: 2 } });
                    await until(() => sub.getSnapshot().data.length === 1);
                    await settle();
                    const before = sub.getSnapshot();
                    const seen = calls;
                    await b.harness.local.update('things', id, { data: { a: 2, b: 1 } });
                    await settle();
                    assertEquals(calls - seen, 0, 'no listener is called');
                    assertTrue(sub.getSnapshot() === before, 'the snapshot is the same object');
                    assertTrue(sub.getSnapshot().data[0] === before.data[0], 'and so is its row');
                } finally {
                    stop();
                    engine.close();
                    await b.cleanup();
                }
            },
        },
        {
            name: `[${label}-WR36] lookupKey gives undefined for a key no write named and the id a write interned it under, hashed with the recorded suite, BLAKE3 too; it stores nothing, and throws on a malformed key and on a target with no writer record`,
            invoke: async () => {
                for (const suite of ['sha-256', HASH_BLAKE3]) {
                    const hash = suite === HASH_BLAKE3 ? createBasicCrypto().hash(HASH_BLAKE3) : sha256;
                    const fixture = await createTypedGroup({ hashSuite: hash });
                    const b = await bench(factory, fixture, 'auto', { hashSuite: suite });
                    const engine = new QueryEngine(b.target as unknown as ConstructorParameters<typeof QueryEngine>[0]);
                    const second = await secondDevice(factory, fixture);
                    const unrecorded = new QueryEngine(second.target as unknown as ConstructorParameters<typeof QueryEngine>[0]);
                    try {
                        const other = await makeIdentity(hash);
                        const pk = serializePublicKeyToBase64(other.publicKey);
                        const keys = b.target as unknown as KeyIndex;
                        assertEquals(await engine.lookupKey(pk), undefined, `${suite}: undefined for a key no write named`);
                        assertEquals(await keys.idForKeyHash(DEFAULT_KEY_DOMAIN, keyIdFromPublicKey(other.publicKey, hash)), undefined,
                            `${suite}: and the lookup stored nothing`);
                        const id = await b.writer.insert('things', { label: 'a', owner_key_id: keyValue(other.publicKey) });
                        const interned = (await localRow(b.target, 'things', id))?.owner_key_id;
                        assertTrue(typeof interned === 'number', `${suite}: the write interned the key`);
                        assertEquals(await engine.lookupKey(pk), interned, `${suite}: then lookupKey gives the id it is interned under`);
                        const smallOrder = serializePublicKeyToBase64({ suite: SIGNING_ED25519, key: fromHex('01' + '00'.repeat(31)) });
                        for (const [bad, what] of [['not a key', 'text that is no key'], [smallOrder, 'a key of small order']] as const) {
                            assertTrue((await failure(engine.lookupKey(bad))).includes('not a public key'), `${suite}: it throws on ${what}`);
                        }
                        assertTrue((await failure(unrecorded.lookupKey(pk))).includes('writer record'),
                            `${suite}: and on a target with no writer record`);
                    } finally {
                        unrecorded.close();
                        engine.close();
                        await second.cleanup?.();
                        await b.cleanup();
                    }
                }
            },
        },
        {
            name: `[${label}-WR37] ownKeyId gives the writer key's id from the writer record, without a writer and without capture, and undefined with no writer key or no record`,
            invoke: async () => {
                const fixture = await createTypedGroup();
                const b = await bench(factory, fixture);
                const keyless = await bench(factory, fixture, 'auto', { key: false });
                const second = await secondDevice(factory, fixture);
                const engines = [b, keyless].map((each) => new QueryEngine(each.target as unknown as ConstructorParameters<typeof QueryEngine>[0]));
                const unrecorded = new QueryEngine(second.target as unknown as ConstructorParameters<typeof QueryEngine>[0]);
                try {
                    assertTrue(b.keyId !== undefined, 'the bench records a writer key');
                    assertEquals(await engines[0]!.ownKeyId(), b.keyId, "the writer key's id");
                    assertEquals(await engines[1]!.ownKeyId(), undefined, 'undefined when the record names no writer key');
                    assertEquals(await unrecorded.ownKeyId(), undefined, 'and when there is no record');
                    if (bare !== undefined) {
                        const { target, cleanup } = await bare();
                        const engine = new QueryEngine(target as unknown as ConstructorParameters<typeof QueryEngine>[0]);
                        try {
                            assertEquals(await engine.ownKeyId(), undefined, 'a target without capture and without a record');
                            await projectGroup(fixture.group, target, {});
                            const keyId = await recordWriter(target, 'auto', fixture.admin);
                            assertEquals(await engine.ownKeyId(), keyId, 'the same target, once a record names the key: no capture needed');
                        } finally {
                            engine.close();
                            await cleanup?.();
                        }
                    }
                } finally {
                    unrecorded.close();
                    for (const engine of engines) engine.close();
                    await second.cleanup?.();
                    await keyless.cleanup();
                    await b.cleanup();
                }
            },
        },
        {
            name: `[${label}-WR38] canWrite says whether capture is set up: true on the target and through an engine, also while capture is switched off, false without capture or without openWriter`,
            invoke: async () => {
                const fixture = await createTypedGroup();
                const b = await bench(factory, fixture);
                const reads = b.target as unknown as QueryableTarget & ReactiveChangeTarget;
                const engine = new QueryEngine(reads);
                const stub = {
                    executeQuery: reads.executeQuery.bind(reads),
                    addCommitListener: reads.addCommitListener.bind(reads),
                    removeCommitListener: reads.removeCommitListener.bind(reads),
                    notifyExternalCommit: reads.notifyExternalCommit.bind(reads),
                };
                const readOnly = new QueryEngine(stub);
                const unasked = new QueryEngine({ ...stub, openWriter: () => b.writer });
                try {
                    assertEquals((b.target as unknown as WritableTarget).canWrite?.(), true, 'a target set up for capture can write');
                    assertEquals(engine.canWrite(), true, 'and so can an engine over it');
                    await b.harness.local.setCaptureEnabled(false);
                    assertEquals(engine.canWrite(), true, 'also while capture is switched off');
                    assertEquals(await refusal(b.writer.insert('things', { label: 'a' })), 'no-capture', 'though a write made then is refused');
                    await b.harness.local.setCaptureEnabled(true);
                    assertEquals(readOnly.canWrite(), false, 'an engine over a target without openWriter');
                    assertEquals(unasked.canWrite(), true, 'one with openWriter and no canWrite can write, as isWritableTarget says');
                    if (bare !== undefined) {
                        const { target, cleanup } = await bare();
                        const over = new QueryEngine(target as unknown as ConstructorParameters<typeof QueryEngine>[0]);
                        try {
                            assertEquals((target as unknown as WritableTarget).canWrite?.(), false, 'a target without capture');
                            assertEquals(over.canWrite(), false, 'and an engine over it');
                        } finally {
                            over.close();
                            await cleanup?.();
                        }
                    }
                } finally {
                    unasked.close();
                    readOnly.close();
                    engine.close();
                    await b.cleanup();
                }
            },
        },
        {
            name: `[${label}-WR39] watchRowHash calls onFailure once, and onHash never, for a writer insert that ingestion refuses`,
            invoke: async () => {
                const fixture = await createFkGroup();
                const b = await bench(factory, fixture);
                const engine = new QueryEngine(b.target as unknown as ConstructorParameters<typeof QueryEngine>[0]);
                try {
                    const id = await b.writer.insert('comments', { body: 'orphan', post_id: 9999 });
                    const got: string[] = [];
                    engine.watchRowHash('comments', id, (hash) => { got.push(`hash ${hash}`); }, { onFailure: () => { got.push('failure'); } });
                    const result = await b.ingest();
                    assertEquals(`${result.accepted} ${result.rejected.length}`, '0 1', 'ingestion refuses the insert');
                    await until(() => got.length > 0);
                    await settle();
                    assertEquals(got.join(','), 'failure', 'onFailure is called once, and onHash never');
                } finally {
                    engine.close();
                    await b.cleanup();
                }
            },
        },
        {
            name: `[${label}-WR40] onOpEvents delivers the refusal of a write and the flip of an op that no query shows, each once and in log order, one call per commit, and opEvents reads them from the log`,
            invoke: async () => {
                const fixture = await createFkGroup();
                const b = await bench(factory, fixture);
                const engine = new QueryEngine(b.target as unknown as ConstructorParameters<typeof QueryEngine>[0]);
                const got: string[][] = [];
                const stop = engine.onOpEvents((events) => { got.push(events.map(tagOf)); });
                try {
                    await engine.whenOpEventsReady();
                    await b.writer.insert('comments', { body: 'orphan', post_id: 9999 });
                    await b.ingest();
                    await until(() => got.length > 0);
                    await logEvents(b.target, flip('OP1'));
                    await until(() => got.length > 1);
                    await settle();
                    assertEquals(JSON.stringify(got), JSON.stringify([['failure comments'], ['void OP1']]), 'one call per commit, each event once, in log order');
                    assertEquals((await engine.opEvents()).map((stored) => tagOf(stored.event)).join(','), 'failure comments,void OP1',
                        'and opEvents reads both from the log');
                } finally {
                    stop();
                    engine.close();
                    await b.cleanup();
                }
            },
        },
        {
            name: `[${label}-WR41] while the mark is read, an event logged reaches each listener once, one added meanwhile too, and whenOpEventsReady waits for the read; an event logged before the read runs comes before the mark`,
            invoke: async () => {
                const fixture = await createTypedGroup();
                const b = await bench(factory, fixture);
                try {
                    // The read runs at once, and its answer is held back: what is
                    // logged meanwhile comes after the mark.
                    let open!: () => void;
                    const gate = new Promise<void>((resolve) => { open = resolve; });
                    const slow = new QueryEngine(hooked(b.target, {
                        'after:drainOpEvents': async (opts) => { if (markRead(opts)) await gate; },
                    }) as unknown as ConstructorParameters<typeof QueryEngine>[0]);
                    const first: string[] = [];
                    const second: string[] = [];
                    let ready = false;
                    const stops = [slow.onOpEvents((events) => { first.push(...events.map(tagOf)); })];
                    void slow.whenOpEventsReady().then(() => { ready = true; });
                    stops.push(slow.onOpEvents((events) => { second.push(...events.map(tagOf)); }));
                    await logEvents(b.target, flip('OP1'));
                    await settle();
                    assertEquals(`${ready} ${first.length + second.length}`, 'false 0', 'until the mark is read, nothing is delivered and whenOpEventsReady waits');
                    open();
                    await slow.whenOpEventsReady();
                    await until(() => first.length > 0 && second.length > 0);
                    assertEquals(`${first.join(',')} / ${second.join(',')}`, 'void OP1 / void OP1',
                        'then the event logged meanwhile reaches both listeners, once');
                    await logEvents(b.target, flip('OP2'));
                    await until(() => first.length > 1);
                    assertEquals(first.join(','), 'void OP1,void OP2', 'and one logged after it resolves is delivered');
                    for (const stop of stops) stop();
                    slow.close();

                    // The read runs only later: what is logged before it runs is
                    // at or before the mark.
                    let start!: () => void;
                    const late = new Promise<void>((resolve) => { start = resolve; });
                    const later = new QueryEngine(hooked(b.target, {
                        drainOpEvents: async (opts) => { if (markRead(opts)) await late; },
                    }) as unknown as ConstructorParameters<typeof QueryEngine>[0]);
                    const third: string[] = [];
                    const stop = later.onOpEvents((events) => { third.push(...events.map(tagOf)); });
                    await logEvents(b.target, flip('OP3'));
                    start();
                    await later.whenOpEventsReady();
                    await settle();
                    assertEquals(third.join(','), '', 'an event logged before the read runs is not delivered');
                    await logEvents(b.target, flip('OP4'));
                    await until(() => third.length > 0);
                    assertEquals(third.join(','), 'void OP4', 'and one logged after it is');
                    stop();
                    later.close();
                } finally {
                    await b.cleanup();
                }
            },
        },
        {
            name: `[${label}-WR42] events logged while no listener is attached reach no later listener, also after a reconnect`,
            invoke: async () => {
                const fixture = await createTypedGroup();
                const b = await bench(factory, fixture);
                const engine = new QueryEngine(b.target as unknown as ConstructorParameters<typeof QueryEngine>[0]);
                try {
                    const stopFirst = engine.onOpEvents(() => {});
                    await engine.whenOpEventsReady();
                    stopFirst();
                    await logEvents(b.target, flip('OP1'));
                    const got: string[] = [];
                    const stop = engine.onOpEvents((events) => { got.push(...events.map(tagOf)); });
                    await engine.whenOpEventsReady();
                    (b.target as unknown as ReactiveChangeTarget).notifyExternalCommit({ source: 'reconnect' });
                    await settle();
                    assertEquals(got.join(','), '', 'an event logged while nobody listened is never delivered, also after a reconnect');
                    await logEvents(b.target, flip('OP2'));
                    await until(() => got.length > 0);
                    assertEquals(got.join(','), 'void OP2', 'one logged after the listener came is');
                    stop();
                } finally {
                    engine.close();
                    await b.cleanup();
                }
            },
        },
        {
            name: `[${label}-WR43] after a reconnect, the events missed while disconnected are delivered once and in order, and a commit that arrives during that read comes after them, once, also when the read saw it`,
            invoke: async () => {
                const fixture = await createTypedGroup();
                const b = await bench(factory, fixture);
                const link = gatedCommits(b.target as unknown as BidirectionalTarget & ReactiveChangeTarget);
                let beforeRead: (() => Promise<void>) | undefined;
                let afterRead: (() => Promise<void>) | undefined;
                const take = (which: 'before' | 'after'): (() => Promise<void>) | undefined => {
                    const hook = which === 'before' ? beforeRead : afterRead;
                    if (which === 'before') beforeRead = undefined;
                    else afterRead = undefined;
                    return hook;
                };
                const engine = new QueryEngine(hooked(link.target, {
                    drainOpEvents: async (opts) => { if (catchUpRead(opts)) await take('before')?.(); },
                    'after:drainOpEvents': async (opts) => { if (catchUpRead(opts)) await take('after')?.(); },
                }) as unknown as ConstructorParameters<typeof QueryEngine>[0]);
                const got: string[] = [];
                const stop = engine.onOpEvents((events) => { got.push(...events.map(tagOf)); });
                try {
                    await engine.whenOpEventsReady();
                    await logEvents(b.target, flip('OP1'));
                    await until(() => got.length === 1);
                    link.disconnect();
                    await logEvents(b.target, flip('OP2'));
                    await logEvents(b.target, flip('OP3'));
                    await settle();
                    assertEquals(got.join(','), 'void OP1', 'nothing is heard while disconnected');
                    // Logged after the read ran: the read misses it, and its commit is held.
                    afterRead = () => logEvents(b.target, flip('OP4'));
                    link.reconnect();
                    await until(() => got.length >= 4);
                    await settle();
                    assertEquals(got.join(','), 'void OP1,void OP2,void OP3,void OP4', 'the missed events, then the one logged during the read, each once');
                    link.disconnect();
                    await logEvents(b.target, flip('OP5'));
                    // Logged before the read runs: the read gives it, and its commit is held too.
                    beforeRead = () => logEvents(b.target, flip('OP6'));
                    link.reconnect();
                    await until(() => got.length >= 6);
                    await settle();
                    assertEquals(got.slice(4).join(','), 'void OP5,void OP6', 'an event both read and held is delivered once');
                } finally {
                    stop();
                    engine.close();
                    await b.cleanup();
                }
            },
        },
        {
            name: `[${label}-WR44] close() during the mark's read or a reconnect's read delivers nothing, and a listener that throws is reported while the others still get the batch`,
            invoke: async () => {
                const fixture = await createTypedGroup();
                const b = await bench(factory, fixture);
                const scope = globalThis as { reportError?: (error: unknown) => void };
                const reportError = scope.reportError;
                try {
                    let open!: () => void;
                    const gate = new Promise<void>((resolve) => { open = resolve; });
                    const arming = new QueryEngine(hooked(b.target, {
                        'after:drainOpEvents': async (opts) => { if (markRead(opts)) await gate; },
                    }) as unknown as ConstructorParameters<typeof QueryEngine>[0]);
                    const first: string[] = [];
                    arming.onOpEvents((events) => { first.push(...events.map(tagOf)); });
                    arming.close();
                    open();
                    await logEvents(b.target, flip('OP1'));
                    await settle();
                    assertEquals(first.join(','), '', 'closed while the mark is read: nothing is delivered');

                    const link = gatedCommits(b.target as unknown as BidirectionalTarget & ReactiveChangeTarget);
                    let release!: () => void;
                    const hold = new Promise<void>((resolve) => { release = resolve; });
                    let holding = false;
                    let reading = false;
                    const catching = new QueryEngine(hooked(link.target, {
                        'after:drainOpEvents': async (opts) => {
                            if (!holding || !catchUpRead(opts)) return;
                            reading = true;
                            await hold;
                        },
                    }) as unknown as ConstructorParameters<typeof QueryEngine>[0]);
                    const second: string[] = [];
                    catching.onOpEvents((events) => { second.push(...events.map(tagOf)); });
                    await catching.whenOpEventsReady();
                    link.disconnect();
                    await logEvents(b.target, flip('OP2'));
                    holding = true;
                    link.reconnect();
                    await until(() => reading);
                    catching.close();
                    release();
                    await settle();
                    assertEquals(`${reading} ${second.join(',')}`, 'true ', 'closed while a reconnect reads the log: nothing is delivered');

                    const reported: unknown[] = [];
                    scope.reportError = (error) => { reported.push(error); };
                    const engine = new QueryEngine(b.target as unknown as ConstructorParameters<typeof QueryEngine>[0]);
                    const third: string[] = [];
                    engine.onOpEvents(() => { throw new Error('a listener fails'); });
                    engine.onOpEvents((events) => { third.push(...events.map(tagOf)); });
                    await engine.whenOpEventsReady();
                    await logEvents(b.target, flip('OP3'));
                    await until(() => third.length > 0);
                    assertEquals(third.join(','), 'void OP3', 'the other listener still gets the batch');
                    assertTrue(reported.some((error) => error instanceof Error && error.message === 'a listener fails'), 'and the failure is reported');
                    engine.close();
                } finally {
                    if (reportError === undefined) delete scope.reportError;
                    else scope.reportError = reportError;
                    await b.cleanup();
                }
            },
        },
        {
            name: `[${label}-WR45] a closed engine starts no query: a one-shot read, a set's too, is refused with "QueryEngine is closed", a new subscription is never called and shows the error, and one made before close keeps its last result`,
            invoke: async () => {
                const fixture = await createTypedGroup();
                const b = await bench(factory, fixture);
                const engine = new QueryEngine(b.target as unknown as ConstructorParameters<typeof QueryEngine>[0]);
                const things = () => engine.selectFrom('things');
                const kept = engine.monitor(things());
                const stopKept = kept.subscribe(() => {});
                try {
                    await b.writer.insert('things', { label: 'a' });
                    await until(() => kept.getSnapshot().data.length === 1);
                    const before = kept.getSnapshot();
                    engine.close();
                    assertEquals(await failure(inTime(things().where("label = 'a'").results())), 'QueryEngine is closed', 'a one-shot read is refused');
                    assertEquals(await failure(inTime(things().results())), 'QueryEngine is closed',
                        'also of a query that a subscription made before close still runs');
                    const fresh = engine.monitor(things().where("label = 'b'"));
                    const shown = fresh.getSnapshot();
                    assertTrue(shown === fresh.getSnapshot(), 'a query no monitor runs shows one snapshot');
                    assertEquals(`${shown.loading} ${shown.error instanceof Error ? shown.error.message : String(shown.error)}`, 'false QueryEngine is closed',
                        'which carries the error');
                    let called = 0;
                    const stopFresh = fresh.subscribe(() => { called++; });
                    const set = engine.monitor({ a: things().where("label = 'a'"), c: things().where("label = 'c'") });
                    const setReady = await inTime(set.whenReady());
                    assertEquals(setReady.error instanceof Error ? setReady.error.message : String(setReady.error), 'QueryEngine is closed',
                        "a set's one-shot read is refused");
                    const stopSet = set.subscribe(() => { called++; });
                    const setShown = set.getSnapshot();
                    assertEquals(setShown.error instanceof Error ? setShown.error.message : String(setShown.error), 'QueryEngine is closed',
                        'and the set shows the error');
                    await b.writer.insert('things', { label: 'b' });
                    await settle();
                    assertEquals(called, 0, 'a subscription made after close is never called');
                    assertTrue(kept.getSnapshot() === before, 'one made before close keeps its last result');
                    stopFresh();
                    stopSet();
                } finally {
                    stopKept();
                    engine.close();
                    await b.cleanup();
                }
            },
        },
        {
            name: `[${label}-WR46] a query whose read of the op-event log fails still runs and stays live, one whose target can't be read shows the target's error, and neither leaves a rejection unhandled`,
            invoke: async () => {
                const fixture = await createTypedGroup();
                const b = await bench(factory, fixture);
                const unhandled = unhandledRejections();
                const blind = new QueryEngine(hooked(b.target, {
                    drainOpEvents: async (opts) => { if (markRead(opts)) throw new Error('the log is unreadable'); },
                }) as unknown as ConstructorParameters<typeof QueryEngine>[0]);
                const broken = new QueryEngine(hooked(b.target, {
                    drainOpEvents: async () => { throw new Error('the target is closed'); },
                    executeQuery: async () => { throw new Error('the target is closed'); },
                }) as unknown as ConstructorParameters<typeof QueryEngine>[0]);
                let stop = (): void => {};
                try {
                    await b.writer.insert('things', { label: 'a' });
                    const rows = await inTime(blind.selectFrom('things').results());
                    assertEquals(labelsOf(rows), 'a', 'a failed read of the log leaves the query running');
                    const sub = blind.monitor(blind.selectFrom('things').orderBy('label'));
                    stop = sub.subscribe(() => {});
                    await until(() => sub.getSnapshot().data.length === 1);
                    await b.writer.insert('things', { label: 'b' });
                    await until(() => sub.getSnapshot().data.length === 2);
                    assertEquals(labelsOf(sub.getSnapshot().data), 'a,b', 'and live: a subscription gets a later insert');
                    assertEquals(await failure(inTime(broken.selectFrom('things').results())), 'the target is closed',
                        "a query whose target can't be read shows the target's error");
                    await settle();
                    assertEquals(unhandled.seen.length, 0, `no rejection is left unhandled: ${unhandled.seen.map(String).join('; ')}`);
                } finally {
                    stop();
                    unhandled.stop();
                    blind.close();
                    broken.close();
                    await b.cleanup();
                }
            },
        },
        {
            name: `[${label}-WR47] x NOT LIKE p runs as NOT (x LIKE p): case-sensitive, a NULL dropped, and LIKE on a value or pattern that isn't text is false, so NOT LIKE keeps its row`,
            invoke: async () => {
                const fixture = await createTypedGroup();
                const b = await bench(factory, fixture);
                const engine = new QueryEngine(b.target as unknown as ConstructorParameters<typeof QueryEngine>[0]);
                try {
                    await b.writer.insert('things', { label: 'apple', level: 1, flag: true });
                    await b.writer.insert('things', { label: 'Avocado', level: 12, note: 'x' });
                    await b.writer.insert('things', { label: 'banana', level: 3, note: 'yes', flag: false });
                    const labels = async (where: string, params: { [name: string]: ParamValue } = {}): Promise<string> =>
                        labelsOf(await engine.selectFrom('things').where(where, params).orderBy('label').results());
                    assertEquals(await labels("label NOT LIKE 'a%'"), 'Avocado,banana', 'case-sensitive');
                    assertEquals(await labels("NOT label LIKE 'a%'"), 'Avocado,banana', 'as the prefix form');
                    assertEquals(await labels("note NOT LIKE 'y%'"), 'Avocado', 'a NULL note is dropped');
                    assertEquals(await labels("level NOT LIKE '1%'"), 'Avocado,apple,banana', 'an integer is not text: LIKE is false');
                    assertEquals(await labels("flag NOT LIKE 't%'"), 'apple,banana', 'nor a boolean, and a NULL flag is dropped');
                    assertEquals(await labels('label NOT LIKE :p', { p: 5 }), 'Avocado,apple,banana', 'nor a number given as the pattern');
                } finally {
                    engine.close();
                    await b.cleanup();
                }
            },
        },
        {
            name: `[${label}-WR48] whenTableGroupReady waits while the target has none of a group's tables, resolves with all of their names when the apply that creates them commits, and once they exist resolves at once`,
            invoke: async () => {
                const fixture = await createTypedGroup();
                const harness = await factory();
                let reads = 0;
                const engine = new QueryEngine(hooked(harness.target, {
                    'after:tableNames': async () => { reads++; },
                }) as unknown as ConstructorParameters<typeof QueryEngine>[0]);
                try {
                    let settled = false;
                    const ready = engine.whenTableGroupReady('my-chat');
                    ready.then(() => { settled = true; }, () => { settled = true; });
                    await until(() => reads >= 1);
                    await settle();
                    assertEquals(settled, false, 'it waits after a read that finds no tables');
                    await projectGroup(fixture.group, harness.target, { tablePrefix: 'my_chat' });
                    const names = await inTime(ready);
                    assertEquals(JSON.stringify(Object.entries(names).sort()), JSON.stringify([['identities', 'my_chat_identities'], ['things', 'my_chat_things']]),
                        "the apply that creates the group's tables resolves it, with all of their names");
                    assertEquals((await engine.selectFrom(names.things!).results()).length, 0, 'a query of them then runs');
                    assertEquals(JSON.stringify(await inTime(engine.whenTableGroupReady('my-chat'), 200)), JSON.stringify(names),
                        'once they exist, a wait resolves at once');
                } finally {
                    engine.close();
                    await harness.cleanup?.();
                }
            },
        },
        {
            name: `[${label}-WR49] a wait for a group's tables whose engine missed the apply that created them, as a client's engine does while its connection is down, resolves at the reconnect`,
            invoke: async () => {
                const fixture = await createTypedGroup();
                const harness = await factory();
                const link = gatedCommits(harness.target as unknown as BidirectionalTarget & ReactiveChangeTarget);
                let reads = 0;
                const engine = new QueryEngine(hooked(link.target, {
                    'after:tableNames': async () => { reads++; },
                }) as unknown as ConstructorParameters<typeof QueryEngine>[0]);
                try {
                    link.disconnect();
                    let settled = false;
                    const ready = engine.whenTableGroupReady('my-chat');
                    ready.then(() => { settled = true; }, () => { settled = true; });
                    await until(() => reads >= 1);
                    await projectGroup(fixture.group, harness.target, { tablePrefix: 'my_chat' });
                    await settle();
                    assertEquals(`${settled} ${reads}`, 'false 1', "an apply the engine didn't hear leaves it waiting, with no second read");
                    link.reconnect();
                    const names = await inTime(ready);
                    assertEquals(names.things, 'my_chat_things', 'the reconnect makes it read again, and resolves it');
                } finally {
                    engine.close();
                    await harness.cleanup?.();
                }
            },
        },
        {
            name: `[${label}-WR50] whenTableGroupReady rejects after its timeout, naming the member; with the read's error when reading the names fails; and with "QueryEngine is closed" once the engine is closed, also a wait made before close; none of it left unhandled`,
            invoke: async () => {
                const fixture = await createTypedGroup();
                const b = await bench(factory, fixture, 'auto', { config: { tablePrefix: 'my_chat' } });
                const unhandled = unhandledRejections();
                const engine = new QueryEngine(b.target as unknown as ConstructorParameters<typeof QueryEngine>[0]);
                const unreadable = new QueryEngine(hooked(b.target, {
                    tableNames: async () => { throw new Error('the meta is unreadable'); },
                }) as unknown as ConstructorParameters<typeof QueryEngine>[0]);
                try {
                    assertEquals(await failure(inTime(engine.whenTableGroupReady('nobody', { timeoutMs: 50 }))),
                        "table group 'nobody' has no tables after 50 ms: not projected yet, or no such member", 'a member that never comes times out');
                    assertEquals(await failure(inTime(unreadable.whenTableGroupReady('my-chat'))), 'the meta is unreadable',
                        "a read that fails rejects with the read's error");
                    const waited = failure(engine.whenTableGroupReady('nobody', { timeoutMs: 60_000 }));
                    engine.close();
                    assertEquals(await inTime(waited), 'QueryEngine is closed', 'a wait made before close rejects when the engine closes');
                    assertEquals(await failure(inTime(engine.whenTableGroupReady('my-chat'))), 'QueryEngine is closed',
                        'and a wait made after, also for a group that has tables');
                    await settle();
                    assertEquals(unhandled.seen.length, 0, `no rejection is left unhandled: ${unhandled.seen.map(String).join('; ')}`);
                } finally {
                    unhandled.stop();
                    engine.close();
                    unreadable.close();
                    await b.cleanup();
                }
            },
        },
        {
            name: `[${label}-WR51] update compares a key column's { pk } by the key id it names: given the key the row names, it writes and captures nothing, and given another it writes it; updateAlways writes the row's own key`,
            invoke: async () => {
                const fixture = await createTypedGroup();
                const b = await bench(factory, fixture);
                try {
                    const mine = keyValue((await makeIdentity()).publicKey);
                    const other = keyValue((await makeIdentity()).publicKey);
                    const id = await b.writer.insert('things', { label: 'a', owner_key_id: mine });
                    await b.ingest();
                    const keyId = (await localRow(b.target, 'things', id))?.owner_key_id;
                    const before = b.commits();
                    assertEquals(await b.writer.update('things', id, { owner_key_id: mine }), true, 'update given the key the row names resolves true');
                    await settle();
                    assertEquals((await pending(b.target)).length, 0, 'and captures nothing');
                    assertEquals(b.commits(), before, 'and fires no commit event');
                    assertEquals(await b.writer.updateAlways('things', id, { owner_key_id: mine }), true, 'updateAlways resolves true');
                    assertEquals(valuesOf(await lastChange(b.target)).owner_key_id, keyId, "and writes the row's own key, as its id");
                    assertEquals(await b.writer.update('things', id, { owner_key_id: other }), true, 'update given another key resolves true');
                    const otherId = (await localRow(b.target, 'things', id))?.owner_key_id;
                    assertTrue(typeof otherId === 'number' && otherId !== keyId, `and writes it: ${String(otherId)} after ${String(keyId)}`);
                    assertEquals(Object.keys(valuesOf(await lastChange(b.target))).join(','), 'owner_key_id', 'and only it');
                } finally {
                    await b.cleanup();
                }
            },
        },
        {
            name: `[${label}-WR52] a page after or before a row the WHERE drops starts at that row, read by its id, as on every target`,
            invoke: async () => {
                const fixture = await createTypedGroup();
                const b = await bench(factory, fixture);
                const engine = new QueryEngine(b.target as unknown as ConstructorParameters<typeof QueryEngine>[0]);
                try {
                    await b.writer.insert('things', { label: 'a' });
                    const idB = await b.writer.insert('things', { label: 'b' });
                    await b.writer.insert('things', { label: 'c' });
                    const notB = () => engine.selectFrom('things').where("label != 'b'").orderBy('label');
                    assertEquals(labelsOf(await inTime(notB().after(idB).results())), 'c', 'a page after the row the WHERE drops');
                    assertEquals(labelsOf(await inTime(notB().before(idB).results())), 'a', 'and one before it');
                } finally {
                    engine.close();
                    await b.cleanup();
                }
            },
        },
        {
            name: `[${label}-WR53] a .col() column the upstream table doesn't have is refused with unknown-column on the query that reads it, with a select on the upstream query or without; the upstream query, which another subscription also runs, is left as it is; .col() of the author and id columns reads them`,
            invoke: async () => {
                const fixture = await createTypedGroup();
                const b = await bench(factory, fixture);
                const engine = new QueryEngine(b.target as unknown as ConstructorParameters<typeof QueryEngine>[0]);
                const stops: (() => void)[] = [];
                const shown = (snapshot: { error?: unknown }): string => snapshot.error === undefined ? 'no error'
                    : snapshot.error instanceof QueryRefusedError ? `${snapshot.error.reason}: ${snapshot.error.message}` : String(snapshot.error);
                try {
                    await b.writer.insert('things', { label: 'a', level: 1 });
                    const labels = () => engine.selectFrom('things').select('label');
                    // Another component runs the upstream query on its own.
                    const alone = engine.monitor(labels());
                    stops.push(alone.subscribe(() => {}));
                    const typo = engine.monitor(engine.selectFrom('things').where('level IN :v', { v: labels().col('levle') }));
                    stops.push(typo.subscribe(() => {}));
                    await until(() => !alone.getSnapshot().loading && !typo.getSnapshot().loading);
                    // The upstream query runs again, with what .col() reads.
                    await b.writer.insert('things', { label: 'b', level: 2 });
                    await until(() => alone.getSnapshot().data.length === 2 || alone.getSnapshot().error !== undefined);
                    await settle();
                    assertEquals(shown(typo.getSnapshot()), "unknown-column: 'things' has no column 'levle', which .col() reads",
                        'the query that reads the column is refused');
                    assertEquals(`${shown(alone.getSnapshot())}, ${alone.getSnapshot().data.length}`, 'no error, 2',
                        'and the upstream query, which another subscription runs too, is left as it is');
                    assertEquals(await failure(inTime(engine.selectFrom('things').where('level IN :v', { v: engine.selectFrom('things').col('levle') }).results())),
                        "'things' has no column 'levle', which .col() reads", 'also without a select on the upstream query');
                    const byAuthor = engine.selectFrom('things').where('author_key_id IN :a', { a: labels().col('author_key_id') });
                    assertEquals((await inTime(byAuthor.results())).length, 2, '.col() of the author column reads it');
                    const byId = engine.selectFrom('things').where('id IN :ids', { ids: labels().where("label = 'b'").col('id') });
                    assertEquals(labelsOf(await inTime(byId.results())), 'b', 'and of the id column');
                } finally {
                    for (const stop of stops) stop();
                    engine.close();
                    await b.cleanup();
                }
            },
        },
        {
            name: `[${label}-WR54] a .col() reader of a query another subscription already runs, whose select lacks the column, gets the column's keys: a one-shot read and a new subscription get their rows, and the running query's snapshot stays the same object`,
            invoke: async () => {
                const fixture = await createTypedGroup();
                const b = await bench(factory, fixture);
                const engine = new QueryEngine(b.target as unknown as ConstructorParameters<typeof QueryEngine>[0]);
                const stops: (() => void)[] = [];
                try {
                    await b.writer.insert('things', { label: 'a', level: 1 });
                    await b.writer.insert('things', { label: 'b', level: 2 });
                    await b.writer.insert('things', { label: 'c', level: 9 });
                    const labels = () => engine.selectFrom('things').select('label').where('level < 5');
                    const running = engine.monitor(labels());
                    stops.push(running.subscribe(() => {}));
                    await until(() => !running.getSnapshot().loading);
                    const before = running.getSnapshot();
                    const byLevel = () => engine.selectFrom('things').where('level IN :v', { v: labels().col('level') }).orderBy('label');
                    assertEquals(labelsOf(await inTime(byLevel().results())), 'a,b', 'a one-shot read gets the rows its keys name');
                    const reader = engine.monitor(byLevel());
                    stops.push(reader.subscribe(() => {}));
                    await until(() => !reader.getSnapshot().loading);
                    assertEquals(labelsOf(reader.getSnapshot().data), 'a,b', 'and so does a new subscription, in its first delivery');
                    await settle();
                    assertTrue(running.getSnapshot() === before, "the running query's snapshot is the same object");
                } finally {
                    for (const stop of stops) stop();
                    engine.close();
                    await b.cleanup();
                }
            },
        },
        {
            name: `[${label}-WR55] two .col() readers that attach while a run of their upstream query is under way, planned with neither of their columns, get their rows once that run ends, from one more run of it that fetches both columns`,
            invoke: async () => {
                const fixture = await createTypedGroup();
                const b = await bench(factory, fixture);
                let hold: Promise<void> | undefined;
                let release = (): void => {};
                let held = 0;
                // The columns .col() reads, in each run of the upstream query.
                const upstreamRuns: string[] = [];
                const engine = new QueryEngine(hooked(b.target, {
                    executeQuery: async (plan) => {
                        const select = (plan as { select?: string[] }).select;
                        if (select === undefined || !select.includes('label')) return;
                        upstreamRuns.push(select.filter((column) => column === 'level' || column === 'note').sort().join('+') || 'none');
                        if (hold !== undefined && held === 0) {
                            held++;
                            await hold;
                        }
                    },
                }) as unknown as ConstructorParameters<typeof QueryEngine>[0]);
                const stops: (() => void)[] = [];
                try {
                    await b.writer.insert('things', { label: 'a', level: 1, note: 'x' });
                    await b.writer.insert('things', { label: 'b', level: 2, note: 'y' });
                    const labels = () => engine.selectFrom('things').select('label');
                    const running = engine.monitor(labels());
                    stops.push(running.subscribe(() => {}));
                    await until(() => !running.getSnapshot().loading);
                    hold = new Promise((resolve) => { release = resolve; });
                    await b.writer.insert('things', { label: 'c', level: 3, note: 'z' });
                    await until(() => held === 1);
                    const oneShot = engine.selectFrom('things').where('level IN :v', { v: labels().col('level') }).orderBy('label').results();
                    let done = false;
                    oneShot.then(() => { done = true; }, () => { done = true; });
                    const byNote = engine.monitor(engine.selectFrom('things').where('note IN :n', { n: labels().col('note') }).orderBy('label'));
                    stops.push(byNote.subscribe(() => {}));
                    await settle();
                    assertEquals(done, false, 'the one-shot read waits for the held run to end');
                    hold = undefined;
                    release();
                    assertEquals(labelsOf(await inTime(oneShot)), 'a,b,c', 'then the one-shot read gets its rows');
                    await until(() => !byNote.getSnapshot().loading);
                    assertEquals(labelsOf(byNote.getSnapshot().data), 'a,b,c', 'and so does the subscription');
                    await settle();
                    assertEquals(upstreamRuns.join(', '), 'none, none, level+note', 'the upstream query ran once more, with both columns');
                } finally {
                    hold = undefined;
                    release();
                    for (const stop of stops) stop();
                    engine.close();
                    await b.cleanup();
                }
            },
        },
        {
            name: `[${label}-WR56] a monitor runs one run at a time: a commit during a run makes it run once more when that run ends, so a run that read older rows never ends last`,
            invoke: async () => {
                const fixture = await createTypedGroup();
                const b = await bench(factory, fixture);
                let hold: Promise<void> | undefined;
                let release = (): void => {};
                let held = 0;
                let underWay = 0;
                let mostUnderWay = 0;
                const engine = new QueryEngine(hooked(b.target, {
                    executeQuery: async () => {
                        underWay++;
                        mostUnderWay = Math.max(mostUnderWay, underWay);
                    },
                    // Holds the first read once it has read, with the rows it read.
                    'after:executeQuery': async () => {
                        if (hold !== undefined && held === 0) {
                            held++;
                            await hold;
                        }
                        underWay--;
                    },
                }) as unknown as ConstructorParameters<typeof QueryEngine>[0]);
                let stop = (): void => {};
                try {
                    await b.writer.insert('things', { label: 'a' });
                    const all = engine.monitor(engine.selectFrom('things').orderBy('label'));
                    stop = all.subscribe(() => {});
                    await until(() => !all.getSnapshot().loading);
                    hold = new Promise((resolve) => { release = resolve; });
                    await b.writer.insert('things', { label: 'b' });
                    await until(() => held === 1);
                    await b.writer.insert('things', { label: 'c' });
                    await settle();
                    hold = undefined;
                    release();
                    await until(() => labelsOf(all.getSnapshot().data) === 'a,b,c');
                    await settle();
                    assertEquals(labelsOf(all.getSnapshot().data), 'a,b,c', 'the last run read the latest rows');
                    assertEquals(mostUnderWay, 1, 'one run of the query at a time');
                } finally {
                    hold = undefined;
                    release();
                    stop();
                    engine.close();
                    await b.cleanup();
                }
            },
        },
    ];
    return { title: `[${label}] HIP-20's writer`, tests };
}
