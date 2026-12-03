// HIP-20's writer on SQLite files: a second handle that follows the host's
// schema changes, and writer calls while another process commits to the file.

import * as os from "node:os";
import * as path from "node:path";
import * as fs from "node:fs";
import { spawn } from "node:child_process";
import { assertEquals, assertTrue } from "@hyper-hyper-space/hhs3_util/dist/test.js";
import Database from "better-sqlite3";
import { ingestChanges, projectGroup, QueryEngine, syncGroup, TARGET_FORMAT, WriteRefusedError, type TargetCommitEvent } from "@hyper-hyper-space/hhs3_rdb_adapter";
import { createFkGroup, createTypedGroup, inTime, rdbRows, recordWriter, unhandledRejections, until } from "@hyper-hyper-space/hhs3_rdb_adapter_test";

import { SqliteTarget } from "../src/sqlite_target.js";

async function refusal(write: Promise<unknown>): Promise<string> {
    try {
        await write;
        return 'no refusal';
    } catch (e) {
        return e instanceof WriteRefusedError ? e.reason : `another error: ${String(e)}`;
    }
}

function tempFile(): { file: string; remove: () => void } {
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'hip20-writer-'));
    return { file: path.join(dir, 'projection.sqlite'), remove: () => fs.rmSync(dir, { recursive: true, force: true }) };
}

export const sqliteWriterTests = {
    title: '[ADPTS] SQLite: HIP-20 writer on a projection file',
    tests: [
        {
            name: '[ADPTS-SQL29] a second handle, opened as a client opens it, sees through its queries and its writer a column the host adds, one it drops, and a table it creates after the handle opened',
            invoke: async () => {
                const { file, remove } = tempFile();
                const hostDb = new Database(file);
                const host = new SqliteTarget(hostDb, { captureChanges: true, dbPath: file });
                const { schema, group, admin } = await createTypedGroup();
                // The host's cycle: it ingests what the client wrote, then projects.
                const deploy = async (rules: Parameters<typeof schema.updateSchema>[0], what: string): Promise<void> => {
                    await schema.updateSchema(rules, admin, what);
                    await group.deploy(await (await schema.getScopedDag()).getFrontier());
                    await syncGroup(group, host, { writer: admin });
                };
                try {
                    await projectGroup(group, host);
                    await recordWriter(host, 'auto', admin);
                    const clientDb = new Database(file);
                    const client = new SqliteTarget(clientDb, { dbPath: file });
                    try {
                        const writer = client.openWriter();
                        await writer.insert('things', { label: 'before' });

                        await deploy([{ rule: 'add-column', table: 'things', column: 'extra', def: { type: 'string', nullable: true } }], 'add extra');
                        const id = await writer.insert('things', { label: 'added', extra: 'x' });
                        assertEquals((await client.executeQuery({ table: 'things' })).find((r) => r.id === id)?.extra, 'x',
                            'the client writes and reads a column the host added');

                        await deploy([{ rule: 'drop-column', table: 'things', column: 'extra' }], 'drop extra');
                        assertEquals(await refusal(writer.insert('things', { label: 'dropped', extra: 'y' })), 'unknown-column',
                            'and refuses one the host dropped');
                        assertTrue((await client.executeQuery({ table: 'things' })).every((r) => !('extra' in r)), 'which its queries no longer show');

                        await deploy([{ rule: 'add-table', def: {
                            name: 'later', columns: { note: { type: 'string', nullable: true } }, restrictions: [{ on: 'all', rule: { p: 'true' } }],
                        } }], 'add later');
                        const later = await writer.insert('later', { note: 'z' });
                        assertEquals((await client.executeQuery({ table: 'later' })).find((r) => r.id === later)?.note, 'z',
                            'and writes and reads a table the host created after it opened');
                        await syncGroup(group, host, { writer: admin });
                        assertEquals((await rdbRows(group, 'things')).map((r) => r.values.label).sort().join(','), 'added,before',
                            "the host ingested the client's inserts");
                        assertEquals((await rdbRows(group, 'later'))[0]?.values.note, 'z', 'into the new table too');
                    } finally {
                        client.close();
                        clientDb.close();
                    }
                } finally {
                    host.close();
                    hostDb.close();
                    remove();
                }
            },
        },
        {
            name: '[ADPTS-SQL30] writer calls succeed while another process commits to the same file in a loop',
            invoke: async () => {
                const { file, remove } = tempFile();
                const hostDb = new Database(file);
                const host = new SqliteTarget(hostDb, { captureChanges: true, dbPath: file });
                const { group, admin } = await createTypedGroup();
                try {
                    await projectGroup(group, host);
                    await recordWriter(host, 'auto', admin);
                    hostDb.exec('CREATE TABLE race (n INTEGER)');
                    // The other process: an immediate transaction that reads, then
                    // writes, then commits, over and over, until told to stop.
                    const script = `
                        const Database = require('better-sqlite3');
                        const db = new Database(${JSON.stringify(file)});
                        let n = 0;
                        const step = db.transaction(() => {
                            db.prepare('SELECT COUNT(*) FROM race').get();
                            db.prepare('INSERT INTO race (n) VALUES (?)').run(n++);
                        });
                        process.stdout.write('ready\\n');
                        const until = Date.now() + 20000;
                        const pause = new Int32Array(new SharedArrayBuffer(4));
                        while (Date.now() < until && !require('fs').existsSync(${JSON.stringify(file + '.stop')})) { step.immediate(); Atomics.wait(pause, 0, 0, 1); }
                        process.stdout.write('commits ' + n + '\\n');
                    `;
                    const child = spawn(process.execPath, ['-e', script], { cwd: process.cwd(), stdio: ['ignore', 'pipe', 'inherit'] });
                    let out = '';
                    const ready = new Promise<void>((resolve) => child.stdout.on('data', (d: Buffer) => {
                        out += d.toString();
                        if (out.includes('ready')) resolve();
                    }));
                    const done = new Promise<void>((resolve) => child.on('exit', () => resolve()));
                    await ready;
                    const clientDb = new Database(file);
                    const client = new SqliteTarget(clientDb, { dbPath: file });
                    let written = 0;
                    try {
                        const writer = client.openWriter();
                        for (let i = 0; i < 40; i++) {
                            const id = await writer.insert('things', { label: `race ${i}` });
                            assertTrue(await writer.update('things', id, { note: `n ${i}` }), `the update of insert ${i} lands`);
                            written++;
                        }
                    } finally {
                        fs.writeFileSync(file + '.stop', '');
                        await done;
                        client.close();
                        clientDb.close();
                    }
                    const commits = Number(/commits (\d+)/.exec(out)?.[1] ?? '0');
                    assertEquals(written, 40, 'every writer call succeeds');
                    assertTrue(commits > 0, `while the other process committed (${commits} commits)`);
                    assertEquals((await host.drainChanges()).changes.length, 80, 'and capture recorded each of them');
                } finally {
                    host.close();
                    hostDb.close();
                    remove();
                }
            },
        },
        {
            name: "[ADPTS-SQL31] a client handle's watchRowHash gets the hash of a row it wrote once the host's settle reaches it, forwarded or after a reconnect, and never without it",
            invoke: async () => {
                const { file, remove } = tempFile();
                const hostDb = new Database(file);
                const host = new SqliteTarget(hostDb, { captureChanges: true, dbPath: file });
                const { group, admin } = await createTypedGroup();
                try {
                    await projectGroup(group, host);
                    await recordWriter(host, 'auto', admin);
                    const clientDb = new Database(file);
                    const client = new SqliteTarget(clientDb, { dbPath: file });
                    const engine = new QueryEngine(client);
                    try {
                        const writer = client.openWriter();
                        const got: string[] = [];
                        const hashOf = async (label: string): Promise<string | undefined> =>
                            (await rdbRows(group, 'things')).find((r) => r.values.label === label)?.rowId;

                        // The client's own watcher announces only its outbox
                        // growing: the host's settle reaches it only through
                        // the host's commits.
                        const first = await writer.insert('things', { label: 'first' });
                        engine.watchRowHash('things', first, (hash) => { got.push(`first ${hash}`); });
                        await syncGroup(group, host, { writer: admin });
                        await new Promise((resolve) => setTimeout(resolve, 200));
                        assertEquals(got.length, 0, "without the host's commits, the client never hears of the settle");
                        // A client's watch of the host's commits starts with a reconnect.
                        client.notifyExternalCommit({ source: 'reconnect' });
                        await until(() => got.length > 0);
                        assertEquals(got.join(','), `first ${await hashOf('first')}`, "a reconnect delivers it, read through the client's handle");

                        const forward = (commit: TargetCommitEvent): void => { client.notifyExternalCommit(commit); };
                        host.addCommitListener(forward);
                        try {
                            const second = await writer.insert('things', { label: 'second' });
                            engine.watchRowHash('things', second, (hash) => { got.push(`second ${hash}`); });
                            await syncGroup(group, host, { writer: admin });
                            await until(() => got.length > 1);
                            assertEquals(got[1], `second ${await hashOf('second')}`, "with the host's commits forwarded, its settle delivers it");
                        } finally {
                            host.removeCommitListener(forward);
                        }
                    } finally {
                        engine.close();
                        client.close();
                        clientDb.close();
                    }
                } finally {
                    host.close();
                    hostDb.close();
                    remove();
                }
            },
        },
        {
            name: "[ADPTS-SQL32] a native write of json text in another key order, which its settle rewrites in canonical form, keeps the query's snapshot and its row, and calls no listener",
            invoke: async () => {
                const fixture = await createTypedGroup();
                const db = new Database(':memory:');
                const target = new SqliteTarget(db, { captureChanges: true });
                const config = { author: 'auto' as const };
                await projectGroup(fixture.group, target, config);
                await recordWriter(target, 'auto', fixture.admin);
                // The app's own SQL, with the keys of the json text out of order.
                db.prepare('INSERT INTO "things" ("label", "data") VALUES (?, ?)').run('x', '{"b":1,"a":2}');
                const engine = new QueryEngine(target);
                const sub = engine.monitor(engine.selectFrom('things'));
                let calls = 0;
                const stop = sub.subscribe(() => { calls++; });
                try {
                    await sub.whenReady();
                    await until(() => sub.getSnapshot().data.length === 1);
                    const before = sub.getSnapshot();
                    const seen = calls;
                    const result = await ingestChanges(fixture.group, target, { ...config, writer: fixture.admin });
                    assertEquals(`${result.accepted} ${result.rejected.length}`, '1 0', 'the native insert lands');
                    const stored = (db.prepare('SELECT "data" FROM "things"').get() as { data: string }).data;
                    assertEquals(stored, '{"a":2,"b":1}', 'and its settle stores the text in canonical form');
                    await new Promise((resolve) => setTimeout(resolve, 50));
                    assertEquals(calls - seen, 0, 'no listener is called');
                    assertTrue(sub.getSnapshot() === before, 'the snapshot is the same object');
                    assertTrue(sub.getSnapshot().data[0] === before.data[0], 'and so is its row');
                } finally {
                    stop();
                    engine.close();
                    target.close();
                }
            },
        },
        {
            name: '[ADPTS-SQL33] canWrite is true on a handle opened without the flag over a database set up for capture, and false on one never set up, also once closed',
            invoke: async () => {
                const { file, remove } = tempFile();
                try {
                    const host = new SqliteTarget(new Database(file), { captureChanges: true, dbPath: file });
                    assertEquals(host.canWrite(), true, 'the handle that set capture up');
                    host.close();
                    const client = new SqliteTarget(new Database(file), { dbPath: file });
                    assertEquals(client.canWrite(), true, 'a handle opened without the flag, over the same database');
                    client.close();
                    assertEquals(client.canWrite(), true, 'and once closed, it answers what it knew');
                    const plain = new SqliteTarget(new Database(':memory:'));
                    assertEquals(plain.canWrite(), false, 'a database never set up for capture');
                    plain.close();
                } finally {
                    remove();
                }
            },
        },
        {
            name: "[ADPTS-SQL34] a client handle's onOpEvents gets the refusals of the host's settles while the host's commits are forwarded, and those it missed, once, after a reconnect",
            invoke: async () => {
                const { file, remove } = tempFile();
                const hostDb = new Database(file);
                const host = new SqliteTarget(hostDb, { captureChanges: true, dbPath: file });
                const { group, admin } = await createFkGroup();
                try {
                    await projectGroup(group, host);
                    await recordWriter(host, 'auto', admin);
                    const clientDb = new Database(file);
                    const client = new SqliteTarget(clientDb, { dbPath: file });
                    const engine = new QueryEngine(client);
                    const forward = (commit: TargetCommitEvent): void => { client.notifyExternalCommit(commit); };
                    try {
                        const writer = client.openWriter();
                        const got: string[] = [];
                        engine.onOpEvents((events) => { got.push(...events.map((event) => `${event.origin} ${event.direction}`)); });
                        await engine.whenOpEventsReady();

                        host.addCommitListener(forward);
                        await writer.insert('comments', { body: 'orphan', post_id: 9999 });
                        await syncGroup(group, host, { writer: admin });
                        await until(() => got.length > 0);
                        assertEquals(got.join(','), 'ingestion failure', "the host's settle, forwarded, delivers its refusal");

                        host.removeCommitListener(forward);
                        await writer.insert('comments', { body: 'orphan', post_id: 9998 });
                        await writer.insert('comments', { body: 'orphan', post_id: 9997 });
                        await syncGroup(group, host, { writer: admin });
                        await new Promise((resolve) => setTimeout(resolve, 100));
                        assertEquals(got.length, 1, "without the host's commits, the client hears nothing");
                        // A client's watch of the host's commits starts with a reconnect.
                        client.notifyExternalCommit({ source: 'reconnect' });
                        await until(() => got.length >= 3);
                        await new Promise((resolve) => setTimeout(resolve, 50));
                        assertEquals(got.join(','), 'ingestion failure,ingestion failure,ingestion failure',
                            'a reconnect delivers the two it missed, once each');
                    } finally {
                        host.removeCommitListener(forward);
                        engine.close();
                        client.close();
                        clientDb.close();
                    }
                } finally {
                    host.close();
                    hostDb.close();
                    remove();
                }
            },
        },
        {
            name: "[ADPTS-SQL35] a query on an open engine whose target is closed rejects with the target's error, in time, and leaves no rejection unhandled",
            invoke: async () => {
                const db = new Database(':memory:');
                const target = new SqliteTarget(db, { captureChanges: true });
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
                    assertEquals(error, 'SqliteTarget is closed', "the query shows the closed target's error");
                    await new Promise((resolve) => setTimeout(resolve, 20));
                    assertEquals(unhandled.seen.length, 0, `no rejection is left unhandled: ${unhandled.seen.map(String).join('; ')}`);
                } finally {
                    unhandled.stop();
                    engine.close();
                    if (db.open) db.close();
                }
            },
        },
        {
            name: '[ADPTS-SQL36] a new file records TARGET_FORMAT once projected, an old one never does, and inspect reads an old file\'s format and pending count without writing',
            invoke: async () => {
                const { file, remove } = tempFile();
                const readOnly = (): Database.Database => new Database(file, { readonly: true, fileMustExist: true });
                const schemaOf = (db: Database.Database): string => JSON.stringify(db.prepare('SELECT type, name, sql FROM sqlite_master ORDER BY name').all());
                try {
                    const empty = new Database(file);
                    assertEquals(SqliteTarget.inspect(empty), undefined, 'an empty file holds no target');
                    empty.close();

                    const hostDb = new Database(file);
                    const host = new SqliteTarget(hostDb, { captureChanges: true, dbPath: file });
                    const { group, admin } = await createTypedGroup();
                    await projectGroup(group, host);
                    await recordWriter(host, 'auto', admin);
                    assertEquals(hostDb.pragma('user_version', { simple: true }), TARGET_FORMAT, 'a new file records the format');
                    const writer = host.openWriter();
                    await writer.insert('things', { label: 'a' });
                    await writer.insert('things', { label: 'b' });
                    hostDb.pragma('user_version = 0');
                    host.close();
                    if (hostDb.open) hostDb.close();

                    const db = readOnly();
                    const before = schemaOf(db);
                    const info = SqliteTarget.inspect(db);
                    assertEquals(info?.format, 0, 'a file that recorded no format is format 0');
                    assertEquals(info?.pending, 2, 'two inserts not yet ingested');
                    assertEquals(schemaOf(db), before, 'inspect changes nothing');
                    db.close();

                    const again = new SqliteTarget(new Database(file), { captureChanges: true, dbPath: file });
                    await again.hasPendingChanges();
                    again.close();
                    const after = readOnly();
                    assertEquals(after.pragma('user_version', { simple: true }), 0, 'opening an old file as a target leaves it at 0');
                    after.close();
                } finally {
                    remove();
                }
            },
        },
    ],
};
