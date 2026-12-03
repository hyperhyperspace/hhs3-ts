// HIP-20's writer on IndexedDB: a second target over the same database, as a
// tab opens one, follows the host's schema changes through its queries and its
// writer, with a commit listener and without one.

import "fake-indexeddb/auto";

import { assertEquals, assertTrue } from "@hyper-hyper-space/hhs3_util/dist/test.js";
import { projectGroup, QueryEngine, syncGroup, TARGET_FORMAT, WriteRefusedError } from "@hyper-hyper-space/hhs3_rdb_adapter";
import { createFkGroup, createTypedGroup, inTime, rdbRows, recordWriter, unhandledRejections, until } from "@hyper-hyper-space/hhs3_rdb_adapter_test";

import { IdbTarget } from "../src/idb_target.js";
import { CAPTURE_CONFIG, FORMAT_KEY } from "../src/idb_schema.js";

let counter = 0;
const uniqueDbName = (label: string): string => `writer-${label}-${Date.now()}-${counter++}`;

async function refusal(write: Promise<unknown>): Promise<string> {
    try {
        await write;
        return 'no refusal';
    } catch (e) {
        return e instanceof WriteRefusedError ? e.reason : `another error: ${String(e)}`;
    }
}

const settle = (): Promise<void> => new Promise((resolve) => setTimeout(resolve, 50));

function observerCase(listening: boolean): { name: string; invoke: () => Promise<void> } {
    const label = listening ? '[ADPTI-12]' : '[ADPTI-13]';
    return {
        name: `${label} a second target over the database, ${listening ? 'with a commit listener' : 'with no commit listener'}, sees through its queries and its writer a column the host adds, one it drops, and a table it creates after the target opened`,
        invoke: async () => {
            const name = uniqueDbName(listening ? 'listening' : 'quiet');
            const host = await IdbTarget.open(name, { captureChanges: true });
            const { schema, group, admin } = await createTypedGroup();
            const deploy = async (rules: Parameters<typeof schema.updateSchema>[0], what: string): Promise<void> => {
                await schema.updateSchema(rules, admin, what);
                await group.deploy(await (await schema.getScopedDag()).getFrontier());
                await syncGroup(group, host, { writer: admin });
                await settle();
            };
            try {
                await projectGroup(group, host);
                await recordWriter(host, 'auto', admin);
                const tab = await IdbTarget.open(name);
                const commits: string[] = [];
                if (listening) tab.addCommitListener((e) => { commits.push(e.source); });
                try {
                    const writer = tab.openWriter();
                    await writer.insert('things', { label: 'before' });

                    await deploy([{ rule: 'add-column', table: 'things', column: 'extra', def: { type: 'string', nullable: true } }], 'add extra');
                    const id = await writer.insert('things', { label: 'added', extra: 'x' });
                    assertEquals((await tab.executeQuery({ table: 'things' })).find((r) => r.id === id)?.extra, 'x',
                        'the second target writes and reads a column the host added');

                    await deploy([{ rule: 'drop-column', table: 'things', column: 'extra' }], 'drop extra');
                    assertEquals(await refusal(writer.insert('things', { label: 'dropped', extra: 'y' })), 'unknown-column',
                        'and refuses one the host dropped');

                    await deploy([{ rule: 'add-table', def: {
                        name: 'later', columns: { note: { type: 'string', nullable: true } }, restrictions: [{ on: 'all', rule: { p: 'true' } }],
                    } }], 'add later');
                    const later = await writer.insert('later', { note: 'z' });
                    assertEquals((await tab.executeQuery({ table: 'later' })).find((r) => r.id === later)?.note, 'z',
                        'and writes and reads a table the host created after it opened');

                    await syncGroup(group, host, { writer: admin });
                    assertEquals((await rdbRows(group, 'things')).map((r) => r.values.label).sort().join(','), 'added,before',
                        "the host ingested the second target's inserts");
                    assertEquals((await rdbRows(group, 'later'))[0]?.values.note, 'z', 'into the new table too');
                    if (listening) assertTrue(commits.includes('apply'), `the listener heard the host's applies: ${commits.join(',')}`);
                } finally {
                    tab.close();
                }
            } finally {
                host.close();
            }
        },
    };
}

// A tab's watch of a row it wrote, settled by the host in another target:
// the settle, broadcast, reaches the tab with no forwarding.
const rowHashCase = {
    name: "[ADPTI-14] a second target's watchRowHash gets the hash of a row written there once the host's settle reaches it over the BroadcastChannel",
    invoke: async () => {
        const name = uniqueDbName('row-hash');
        const host = await IdbTarget.open(name, { captureChanges: true });
        const { group, admin } = await createTypedGroup();
        try {
            await projectGroup(group, host);
            await recordWriter(host, 'auto', admin);
            const tab = await IdbTarget.open(name);
            const engine = new QueryEngine(tab);
            try {
                const id = await tab.openWriter().insert('things', { label: 'a' });
                const got: string[] = [];
                engine.watchRowHash('things', id, (hash) => { got.push(hash); });
                await syncGroup(group, host, { writer: admin });
                await until(() => got.length > 0);
                const row = (await rdbRows(group, 'things'))[0];
                assertEquals(JSON.stringify(got), JSON.stringify([row?.rowId]), "the tab's watch is called once, with rdb's row hash");
            } finally {
                engine.close();
                tab.close();
            }
        } finally {
            host.close();
        }
    },
};

// Capture is set up in the database, so a target opened over it later
// captures with the flag or without it, and says so.
const canWriteCase = {
    name: '[ADPTI-15] canWrite is true on a target opened without the flag over a database set up for capture, and false on one never set up',
    invoke: async () => {
        const name = uniqueDbName('can-write');
        const host = await IdbTarget.open(name, { captureChanges: true });
        assertEquals(host.canWrite(), true, 'the target that set capture up');
        host.close();
        const again = await IdbTarget.open(name);
        assertEquals(again.canWrite(), true, 'a target opened without the flag, over the same database');
        again.close();
        const plain = await IdbTarget.open(uniqueDbName('never-captured'));
        assertEquals(plain.canWrite(), false, 'a database never set up for capture');
        plain.close();
    },
};

const opEventsCase = {
    name: "[ADPTI-16] a second target's onOpEvents gets the refusal of a row written there once the host's settle reaches it over the BroadcastChannel",
    invoke: async () => {
        const name = uniqueDbName('op-events');
        const host = await IdbTarget.open(name, { captureChanges: true });
        const { group, admin } = await createFkGroup();
        try {
            await projectGroup(group, host);
            await recordWriter(host, 'auto', admin);
            const tab = await IdbTarget.open(name);
            const engine = new QueryEngine(tab);
            try {
                const got: string[] = [];
                engine.onOpEvents((events) => { got.push(...events.map((event) => `${event.origin} ${event.direction} ${event.table ?? ''}`)); });
                await engine.whenOpEventsReady();
                await tab.openWriter().insert('comments', { body: 'orphan', post_id: 9999 });
                await syncGroup(group, host, { writer: admin });
                await until(() => got.length > 0);
                await settle();
                assertEquals(got.join(','), 'ingestion failure comments', "the tab hears the refusal once, from the host's settle");
            } finally {
                engine.close();
                tab.close();
            }
        } finally {
            host.close();
        }
    },
};

const closedTargetCase = {
    name: "[ADPTI-17] a query on an open engine whose target is closed rejects with the target's error, in time, and leaves no rejection unhandled",
    invoke: async () => {
        const target = await IdbTarget.open(uniqueDbName('closed-target'), { captureChanges: true });
        const { group, admin } = await createFkGroup();
        await projectGroup(group, target);
        await recordWriter(target, 'auto', admin);
        const engine = new QueryEngine(target);
        const unhandled = unhandledRejections();
        try {
            target.close();
            let error = 'no error';
            try {
                await inTime(engine.selectFrom('comments').results());
            } catch (e) {
                error = e instanceof Error ? e.message : String(e);
            }
            assertEquals(error, 'IdbTarget is closed', "the query shows the closed target's error");
            await new Promise((resolve) => setTimeout(resolve, 20));
            assertEquals(unhandled.seen.length, 0, `no rejection is left unhandled: ${unhandled.seen.map(String).join('; ')}`);
        } finally {
            unhandled.stop();
            engine.close();
        }
    },
};

const request = <T>(req: IDBRequest<T>): Promise<T> => new Promise((resolve, reject) => {
    req.onsuccess = () => resolve(req.result);
    req.onerror = () => reject(req.error);
});

// Runs `step` on the capture config store of an existing database, over a
// connection of its own.
async function withCaptureConfig<T>(name: string, mode: IDBTransactionMode, step: (store: IDBObjectStore) => IDBRequest<T>): Promise<T> {
    const db = await request(indexedDB.open(name));
    try {
        return await request(step(db.transaction(CAPTURE_CONFIG, mode).objectStore(CAPTURE_CONFIG)));
    } finally {
        db.close();
    }
}

const targetFormatCase = {
    name: '[ADPTI-18] a new database records TARGET_FORMAT, inspect reads a database\'s format and pending count and creates none that is missing, and an open target lets a delete through',
    invoke: async () => {
        const missing = uniqueDbName('format-missing');
        assertEquals(await IdbTarget.inspect(missing), undefined, 'no such database');
        assertTrue(!(await indexedDB.databases()).some((d) => d.name === missing), 'and inspect created none');

        const name = uniqueDbName('format');
        const host = await IdbTarget.open(name, { captureChanges: true });
        const { group, admin } = await createTypedGroup();
        try {
            const record = await withCaptureConfig(name, 'readonly', (store) => store.get(FORMAT_KEY)) as { value: number } | undefined;
            assertEquals(record?.value, TARGET_FORMAT, 'a new database records the format');
            assertEquals((await IdbTarget.inspect(name))?.format, TARGET_FORMAT, 'which inspect reads');

            await projectGroup(group, host);
            await recordWriter(host, 'auto', admin);
            const writer = host.openWriter();
            await writer.insert('things', { label: 'a' });
            await writer.insert('things', { label: 'b' });
            await withCaptureConfig(name, 'readwrite', (store) => store.delete(FORMAT_KEY));
            const info = await IdbTarget.inspect(name);
            assertEquals(info?.format, 0, 'a database that recorded no format is format 0');
            assertEquals(info?.pending, 2, 'two inserts not yet ingested');

            // A rebuild deletes the database while targets have it open.
            await request(indexedDB.deleteDatabase(name) as IDBRequest<unknown>);
            assertEquals(await IdbTarget.inspect(name), undefined, 'the delete went through');
        } finally {
            host.close();
        }
    },
};

export const idbWriterTests = {
    title: '[ADPTI] IndexedDB: HIP-20 writer on a second target',
    tests: [observerCase(true), observerCase(false), rowHashCase, canWriteCase, opEventsCase, closedTargetCase, targetFormatCase],
};
