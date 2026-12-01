import { existsSync, promises as fs, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import Database from "better-sqlite3";

import { createBasicCrypto, createIdentity, HASH_BLAKE3, HASH_SHA256, keyIdFromPublicKey, SIGNING_ED25519 } from "@hyper-hyper-space/hhs3_crypto";
import { serializePublicKeyToBase64 } from "@hyper-hyper-space/hhs3_mvt";
import type { RCatalogImpl } from "@hyper-hyper-space/hhs3_rdb";
import { MemoryKeyVault, RdbRuntime } from "@hyper-hyper-space/hhs3_rdb_runtime";
import type { Rhost } from "@hyper-hyper-space/hhs3_rhost";
import { isHostStatus, type ClientEvent, type ClientStatus } from "@hyper-hyper-space/hhs3_rhost_client";
import { createNodeSyncMeshFactory, initApp, KeyStore, openApp } from "@hyper-hyper-space/hhs3_rhost_node";
import { exportRelease, releaseFileName, serializeReleaseFile } from "@hyper-hyper-space/hhs3_rpack";
import { testing } from "@hyper-hyper-space/hhs3_util";
import { assertEquals, assertTrue } from "@hyper-hyper-space/hhs3_util/dist/test.js";

import { hostKey, openClient, openProjection, projectionPath } from "../src/index.js";

const EDITOR_SQL = join(process.cwd(), '../rdb/examples/editor.sql');
const hashSuite = createBasicCrypto().hash(HASH_SHA256);

function nameRef(text: string) {
    return { kind: 'name' as const, text, parts: text.split('.'), span: { start: 0, end: text.length, line: 1, column: 1 } };
}

let release: Promise<string> | undefined;

// The editor catalog at 1.0.0, as a release file.
function editorRelease(): Promise<string> {
    release ??= (async () => {
        const dir = await fs.mkdtemp(join(tmpdir(), 'rhost-releases-'));
        process.once('exit', () => { rmSync(dir, { recursive: true, force: true }); });
        const runtime = await RdbRuntime.openMemory({ keyVault: new MemoryKeyVault() });
        try {
            await runtime.session.createKey('admin', 'pw');
            runtime.session.selectAuthor('admin');
            await runtime.execute(await fs.readFile(EDITOR_SQL, 'utf8'));
            const catalogId = (await runtime.workspace.roots.resolveCatalog(nameRef('editor'))).id;
            const catalog = (await runtime.workspace.replica.getObject(catalogId)) as unknown as RCatalogImpl;
            const frontier = await (await catalog.getScopedDag()).getFrontier();
            const [hash] = (await catalog.getIndex()).findReleasesByVersion('1.0.0', frontier);
            const path = join(dir, releaseFileName('editor', '1.0.0', hash!));
            await fs.writeFile(path, serializeReleaseFile(await exportRelease(runtime.workspace.replica, catalogId, hash!)));
            return path;
        } finally {
            await runtime.close();
        }
    })();
    return release;
}

async function waitFor(check: () => Promise<boolean> | boolean, what: string, timeoutMs = 15_000): Promise<void> {
    const start = Date.now();
    while (Date.now() - start < timeoutMs) {
        if (await check()) return;
        await new Promise((resolve) => setTimeout(resolve, 50));
    }
    if (await check()) return;
    throw new Error(`timed out waiting for ${what}`);
}

type Fixture = { dir: string; keystore: string; hostDir: string; app: Rhost };

// An app with a started 'default' host, key 'me' with passphrase 'pw' in a
// keystore beside the app.
async function withRunningHost(fn: (fixture: Fixture) => Promise<void>): Promise<void> {
    const dir = await fs.mkdtemp(join(tmpdir(), 'rh-cn-'));
    const appDir = join(dir, 'app');
    const keystore = join(dir, 'user-keys.json');
    await (await KeyStore.open(keystore, hashSuite)).create('me', 'pw');
    await initApp(appDir, { releases: [await editorRelease()], params: { admin: '$me' } });
    const app = await openApp(appDir, {
        keystore,
        passphrase: async () => 'pw',
        meshFactory: createNodeSyncMeshFactory({ folderRoot: join(dir, 'mesh') }),
    });
    try {
        await app.create(undefined, { key: 'me', passphrase: 'prompt', mesh: { scope: 'localhost' } });
        await app.start('default');
        await fn({ dir, keystore, hostDir: join(appDir, 'hosts', 'default'), app });
    } finally {
        await app.close();
        await fs.rm(dir, { recursive: true, force: true });
    }
}

async function newPublicKey(): Promise<string> {
    return serializePublicKeyToBase64((await createIdentity(SIGNING_ED25519, hashSuite)).publicKey);
}

// An app write that the host's key may not make: it has no writer cap.
function rejectedWrite(hostDir: string): void {
    const db = new Database(projectionPath(hostDir));
    db.pragma('busy_timeout = 5000');
    try {
        db.prepare('INSERT INTO doc_pages (title, deleted) VALUES (?, ?)').run('not a writer', 0);
    } finally {
        db.close();
    }
}

const tests: { name: string; invoke: () => Promise<void> }[] = [
    {
        name: '[RHOST_CLIENT_NODE01] on a running host: me, registerKey and events agree with the projection; status comes from run/rhost.sock',
        invoke: async () => {
            await withRunningHost(async ({ hostDir, app }) => {
                const host = await app.host('default');
                const projection = host.projection!;
                const client = openClient(hostDir);
                try {
                    assertEquals(projectionPath(hostDir), join(hostDir, 'db', 'data.sqlite'), 'the default projection file');
                    const me = await client.me();
                    const key = app.keyVault.resolvePublic('me');
                    assertEquals(me.label, 'me', 'the key label');
                    assertEquals(me.keyId, key.keyId, 'the host key');
                    assertEquals(me.publicKey, serializePublicKeyToBase64(key.publicKey), 'its public key');
                    assertEquals(me.id, await projection.idForKeyHash(me.keyId), "me's id is the projection's");
                    assertEquals((await hostKey(hostDir)).keyId, me.keyId, 'hostKey reads the same key');
                    assertEquals(JSON.stringify(await host.client.me()), JSON.stringify(me), 'and so does the in-process client');

                    const bob = await newPublicKey();
                    const bobId = await client.registerKey(bob);
                    assertEquals(await client.registerKey(bob), bobId, 'registerKey is idempotent');
                    assertEquals(await host.client.registerKey(bob), bobId, 'the projection gives the same id');
                    const carol = await newPublicKey();
                    const carolId = await host.client.registerKey(carol);
                    assertEquals(await client.registerKey(carol), carolId, 'and the other way around');

                    const watched: ClientEvent[] = [];
                    const unwatch = client.events.watch((batch) => { watched.push(...batch); });
                    rejectedWrite(hostDir);
                    await waitFor(() => watched.some((e) => e.origin === 'ingestion' && e.direction === 'failure' && e.table === 'doc_pages'),
                        'the rejected write reaches the watch');
                    unwatch();
                    const fromFile = await client.events.since();
                    const inProcess = await host.client.events.since();
                    assertEquals(JSON.stringify(fromFile), JSON.stringify(inProcess), 'the file and the projection give the same events');
                    assertEquals((await client.events.since(fromFile[0]!.id)).length, fromFile.length - 1, 'since skips up to an id');

                    const status = await client.status();
                    assertTrue(isHostStatus(status) && status.running && typeof status.peers === 'number' && status.host === 'default',
                        `the socket status (${JSON.stringify(status)})`);

                    const statuses: ClientStatus[] = [];
                    const stopWatch = client.watchStatus((s) => { statuses.push(s); });
                    await waitFor(() => statuses.some((s) => s.running), 'the first watch push');
                    stopWatch();
                } finally {
                    await client.close();
                }
            });
        },
    },
    {
        name: '[RHOST_CLIENT_NODE02] on a stopped host: status says so from host.json; keys and events still work, without the keystore; the watch reconnects',
        invoke: async () => {
            await withRunningHost(async ({ keystore, hostDir, app }) => {
                rejectedWrite(hostDir);
                const host = await app.host('default');
                await waitFor(async () => (await host.client.events.since()).length > 0, 'the event is logged');
                const running = openClient(hostDir);
                const me = await running.me();
                await running.close();
                await app.stop('default');
                await fs.rm(keystore);

                const client = openClient(hostDir);
                try {
                    const status = await client.status();
                    assertTrue(!isHostStatus(status) && !status.running, 'a stopped status');
                    assertEquals(status.host, 'default', 'the host folder');
                    assertEquals(status.database, host.record.database, 'the database from host.json');
                    assertTrue(status.created && status.catalog === 'editor', 'created, with its catalog');

                    assertEquals((await client.me()).id, me.id, 'me works offline, with no keystore');
                    const dave = await newPublicKey();
                    const daveId = await client.registerKey(dave);
                    assertEquals(await client.registerKey(dave), daveId, 'registerKey works offline');
                    assertTrue((await client.events.since()).some((e) => e.table === 'doc_pages'), 'events work offline');

                    const statuses: ClientStatus[] = [];
                    const stopWatch = client.watchStatus((s) => { statuses.push(s); });
                    await waitFor(() => statuses.some((s) => !s.running), 'the watch reports the stopped host');
                    await app.start('default');
                    await waitFor(() => statuses.some((s) => s.running), 'and reconnects when it starts');
                    stopWatch();
                    const projection = (await app.host('default')).projection!;
                    assertEquals(await projection.idForKeyHash((await hostKey(hostDir)).keyId), me.id, 'the offline ids stay');
                } finally {
                    await client.close();
                }
            });
        },
    },
    {
        name: '[RHOST_CLIENT_NODE03] projectionPath: app.json\'s projection.path, unless host.json overrides it; hostKey reads host.json only',
        invoke: async () => {
            const dir = await fs.mkdtemp(join(tmpdir(), 'rhost-cn-path-'));
            try {
                const hostDir = join(dir, 'app', 'hosts', 'default');
                await fs.mkdir(hostDir, { recursive: true });
                const record = {
                    database: 'DB', catalog: 'editor', created: true,
                    key: { label: 'me', keyId: 'KID', publicKey: 'PK' }, mesh: { scope: 'localhost' },
                };
                const writeRecord = (extra: object) => fs.writeFile(join(hostDir, 'host.json'), JSON.stringify({ ...record, ...extra }));

                await writeRecord({});
                let missing = '';
                try { projectionPath(hostDir); } catch (e) { missing = String(e); }
                assertTrue(missing.includes("the app's app.json"), `a missing app.json is named (${missing})`);

                await fs.writeFile(join(dir, 'app', 'app.json'), JSON.stringify({ projection: { path: 'custom/app.sqlite' } }));
                assertEquals(projectionPath(hostDir), join(hostDir, 'custom', 'app.sqlite'), "app.json's path, in the host folder");

                await writeRecord({ projection: { path: 'mine.sqlite' } });
                assertEquals(projectionPath(hostDir), join(hostDir, 'mine.sqlite'), "host.json's override");

                assertEquals(JSON.stringify(await hostKey(hostDir)), '{"label":"me","keyId":"KID","publicKey":"PK"}', 'the key as host.json has it');
                await writeRecord({ key: 'me' });
                let noKey = '';
                try { await hostKey(hostDir); } catch (e) { noKey = String(e); }
                assertTrue(noKey.includes('has no key with a label, keyId and publicKey'), `a key without its parts is refused (${noKey})`);
            } finally {
                await fs.rm(dir, { recursive: true, force: true });
            }
        },
    },
    {
        name: '[RHOST_CLIENT_NODE04] registerKey hashes with the suite the writer record names, BLAKE3 too, and throws on a projection with no writer record',
        invoke: async () => {
            const dir = await fs.mkdtemp(join(tmpdir(), 'rhost-cn-suite-'));
            const db = new Database(join(dir, 'projection.sqlite'));
            try {
                // The two tables the client reads, as the projection's target keeps them.
                db.exec('CREATE TABLE rdb_keys (id INTEGER PRIMARY KEY, key_hash TEXT NOT NULL UNIQUE, public_key TEXT);'
                    + 'CREATE TABLE rdb_writer_record (id INTEGER PRIMARY KEY CHECK (id = 1), writer_key_id INTEGER, hash_suite TEXT NOT NULL, author TEXT NOT NULL);');
                const client = openClient(dir, { db });
                const identity = await createIdentity(SIGNING_ED25519, createBasicCrypto().hash(HASH_SHA256));
                const pk = serializePublicKeyToBase64(identity.publicKey);
                let refused = 'no error';
                try { await client.registerKey(pk); } catch (e) { refused = String(e); }
                assertTrue(refused.includes('writer record'), `without a writer record it throws, naming it: ${refused}`);
                assertEquals((db.prepare('SELECT COUNT(*) AS n FROM rdb_keys').get() as { n: number }).n, 0, 'and interns nothing');

                db.prepare("INSERT INTO rdb_writer_record (id, hash_suite, author) VALUES (1, 'blake3', 'auto')").run();
                const id = await client.registerKey(pk);
                const { key_hash } = db.prepare('SELECT key_hash FROM rdb_keys WHERE id = ?').get(id) as { key_hash: string };
                assertEquals(key_hash, keyIdFromPublicKey(identity.publicKey, createBasicCrypto().hash(HASH_BLAKE3)),
                    "on a BLAKE3 replica the key is interned under BLAKE3's hash, the one rdb computes");
                assertTrue(key_hash !== identity.keyId, "not SHA-256's");
            } finally {
                db.close();
                rmSync(dir, { recursive: true, force: true });
            }
        },
    },
    {
        name: "[RHOST_CLIENT_NODE05] lookupKey gives a key's id without storing it, or undefined, with the recorded suite, BLAKE3 too; it and registerKey throw on a malformed key and store nothing, and lookupKey throws on a projection with no writer record",
        invoke: async () => {
            const dir = await fs.mkdtemp(join(tmpdir(), 'rhost-cn-lookup-'));
            const db = new Database(join(dir, 'projection.sqlite'));
            try {
                db.exec('CREATE TABLE rdb_keys (id INTEGER PRIMARY KEY, key_hash TEXT NOT NULL UNIQUE, public_key TEXT);'
                    + 'CREATE TABLE rdb_writer_record (id INTEGER PRIMARY KEY CHECK (id = 1), writer_key_id INTEGER, hash_suite TEXT NOT NULL, author TEXT NOT NULL);');
                const client = openClient(dir, { db });
                const keys = () => (db.prepare('SELECT COUNT(*) AS n FROM rdb_keys').get() as { n: number }).n;
                const pk = await newPublicKey();
                assertTrue((await threw(client.lookupKey(pk))).includes('writer record'), 'without a writer record lookupKey throws, naming it');

                db.prepare("INSERT INTO rdb_writer_record (id, hash_suite, author) VALUES (1, 'blake3', 'auto')").run();
                assertEquals(await client.lookupKey(pk), undefined, "a key the projection doesn't have gives undefined");
                assertEquals(keys(), 0, 'and lookupKey stores nothing');
                const id = await client.registerKey(pk);
                assertEquals(await client.lookupKey(pk), id, 'a key it has gives the id registerKey gave, under the BLAKE3 hash');

                const neutral = serializePublicKeyToBase64({ suite: SIGNING_ED25519, key: Uint8Array.from({ length: 32 }, (_, i) => (i === 0 ? 1 : 0)) });
                for (const [bad, what] of [['not a key', 'a bare word'], [neutral, 'a small-order ed25519 key']] as const) {
                    assertTrue((await threw(client.registerKey(bad))) !== '', `registerKey throws on ${what}`);
                    assertTrue((await threw(client.lookupKey(bad))) !== '', `and so does lookupKey`);
                }
                assertEquals(keys(), 1, 'and neither stores a key');
            } finally {
                db.close();
                rmSync(dir, { recursive: true, force: true });
            }
        },
    },
    {
        name: "[RHOST_CLIENT_NODE06] on a running host, the in-process client's lookupKey and registerKey agree with the file's, and both refuse a malformed key without storing it",
        invoke: async () => {
            await withRunningHost(async ({ hostDir, app }) => {
                const host = await app.host('default');
                const client = openClient(hostDir);
                const file = new Database(projectionPath(hostDir), { readonly: true });
                try {
                    const keys = () => (file.prepare('SELECT COUNT(*) AS n FROM rdb_keys').get() as { n: number }).n;
                    const pk = await newPublicKey();
                    const before = keys();
                    assertEquals(await host.client.lookupKey(pk), undefined, "the in-process client: a key the projection doesn't have");
                    assertEquals(await client.lookupKey(pk), undefined, 'and the file client agrees');
                    assertEquals(keys(), before, 'neither stores it');
                    const id = await host.client.registerKey(pk);
                    assertEquals(await host.client.lookupKey(pk), id, 'once registered, the in-process client finds its id');
                    assertEquals(await client.lookupKey(pk), id, 'and so does the file client');
                    assertTrue((await threw(host.client.registerKey('not a key'))) !== '', "the in-process registerKey refuses a malformed key");
                    assertTrue((await threw(host.client.lookupKey('not a key'))) !== '', 'and so does its lookupKey');
                    assertEquals(keys(), before + 1, 'storing nothing for it');
                } finally {
                    file.close();
                    await client.close();
                }
            });
        },
    },
    {
        name: "[RHOST_CLIENT_NODE07] openProjection on a running host: its source writes; a refused insert reaches onOpEvents and watchRowHash's onFailure; an accepted one shows in a query at once and gets rdb's hash from the host's settle; close() leaves no handle behind, and a query after it is refused",
        invoke: async () => {
            await withRunningHost(async ({ hostDir, app }) => {
                const handles = (): { [kind: string]: number } => {
                    const counts: { [kind: string]: number } = {};
                    for (const kind of process.getActiveResourcesInfo()) counts[kind] = (counts[kind] ?? 0) + 1;
                    return counts;
                };
                const watched = ['PipeWrap', 'FSEventWrap', 'StatWatcher'];
                const before = handles();
                const { source, client, close } = openProjection(hostDir);
                try {
                    assertEquals(source.canWrite(), true, 'the host set capture up, so the source can write');
                    const me = await client.me();
                    assertEquals(await source.ownKeyId(), me.id, "ownKeyId is the host key's id");
                    const events: string[] = [];
                    source.onOpEvents((batch) => { events.push(...batch.map((event) => `${event.origin} ${event.direction} ${event.table ?? ''}`)); });
                    await source.whenOpEventsReady();
                    const writer = source.openWriter!();

                    // The host key has no writer cap yet: ingestion refuses the page.
                    const page = await writer.insert('doc_pages', { title: 'not yet', deleted: false });
                    let failed = 0;
                    source.watchRowHash('doc_pages', page, () => { failed -= 100; }, { onFailure: () => { failed++; } });
                    await waitFor(() => failed === 1 && events.includes('ingestion failure doc_pages'), 'the refusal reaches onOpEvents and onFailure');

                    // A manager may grant itself the writer cap.
                    const cap = await writer.insert('user_caps', { label: 'writer', grantee_key_id: me.id });
                    const caps = await source.selectFrom('user_caps').where("label = 'writer'").results();
                    assertEquals(caps.map((row) => row.id).join(','), `${cap}`, 'the accepted insert shows in a query at once');
                    let hash: string | undefined;
                    source.watchRowHash('user_caps', cap, (rowHash) => { hash = rowHash; });
                    await waitFor(() => hash !== undefined, "the host's settle, forwarded, gives the row its hash");
                    const projection = (await app.host('default')).projection!;
                    assertEquals(hash, await projection.rowHash('user_caps', cap), "the hash is the one the host's projection has");
                } finally {
                    await close();
                }
                await close();
                let refused = 'no error';
                try {
                    await source.opEvents();
                } catch (error) {
                    refused = String(error);
                }
                assertTrue(refused.includes('closed'), `the database handle is closed: ${refused}`);
                const unhandled: unknown[] = [];
                const record = (reason: unknown): void => { unhandled.push(reason); };
                process.on('unhandledRejection', record);
                try {
                    assertEquals(await threw(inTime(source.selectFrom('user_caps').results())), 'Error: QueryEngine is closed',
                        'a query on the source after close() is refused');
                    await new Promise((resolve) => setTimeout(resolve, 20));
                    assertEquals(unhandled.length, 0, `and leaves no rejection unhandled: ${unhandled.map(String).join('; ')}`);
                } finally {
                    process.off('unhandledRejection', record);
                }
                await waitFor(() => watched.every((kind) => (handles()[kind] ?? 0) <= (before[kind] ?? 0)),
                    'no socket or file watcher is left from the projection');
            });
        },
    },
    {
        name: "[RHOST_CLIENT_NODE08] before the host's first start, openProjection throws and creates no projection file",
        invoke: async () => {
            const dir = await fs.mkdtemp(join(tmpdir(), 'rh-cn-unstarted-'));
            const appDir = join(dir, 'app');
            const keystore = join(dir, 'user-keys.json');
            await (await KeyStore.open(keystore, hashSuite)).create('me', 'pw');
            await initApp(appDir, { releases: [await editorRelease()], params: { admin: '$me' } });
            const app = await openApp(appDir, {
                keystore,
                passphrase: async () => 'pw',
                meshFactory: createNodeSyncMeshFactory({ folderRoot: join(dir, 'mesh') }),
            });
            try {
                await app.create(undefined, { key: 'me', passphrase: 'prompt', mesh: { scope: 'localhost' } });
                const hostDir = join(appDir, 'hosts', 'default');
                let refused = 'no error';
                try {
                    openProjection(hostDir);
                } catch (error) {
                    refused = String(error);
                }
                assertTrue(refused.includes('no projection yet'), `it throws: ${refused}`);
                assertTrue(!existsSync(projectionPath(hostDir)), 'and creates no projection file');
            } finally {
                await app.close();
                await fs.rm(dir, { recursive: true, force: true });
            }
        },
    },
];

// The message of what `call` threw, or '' when it resolved.
async function threw(call: Promise<unknown>): Promise<string> {
    try {
        await call;
        return '';
    } catch (e) {
        return String(e);
    }
}

// What a call settles to within `ms`; past that it rejects with "still
// pending", so a test fails instead of hanging.
async function inTime<T>(call: Promise<T>, ms = 1000): Promise<T> {
    let timer: ReturnType<typeof setTimeout> | undefined;
    const late = new Promise<never>((_, reject) => {
        timer = setTimeout(() => reject(new Error(`still pending after ${ms} ms`)), ms);
    });
    try {
        return await Promise.race([call, late]);
    } finally {
        clearTimeout(timer);
    }
}

async function main() {
    const filters = process.argv.slice(2);

    console.log('Running tests for Hyper Hyper Space v3 rhost_client_node module'
        + (filters.length > 0 ? ' (applying filter: ' + filters.toString() + ')' : '') + '\n');

    console.log('rhost_client_node');

    for (const test of tests) {
        let match = true;
        for (const filter of filters) {
            match = match && test.name.indexOf(filter) >= 0;
        }

        if (match) {
            testing.exitIfFailed(await testing.run(test.name, test.invoke));
        } else {
            await testing.skip(test.name);
        }
    }

    console.log();
}

main();
