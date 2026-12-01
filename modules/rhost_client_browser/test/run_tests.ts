import "fake-indexeddb/auto";

import { readFile } from "node:fs/promises";
import { resolve } from "node:path";

import { createBasicCrypto, createIdentity, HASH_BLAKE3, HASH_SHA256, keyIdFromPublicKey, SIGNING_ED25519 } from "@hyper-hyper-space/hhs3_crypto";
import { serializePublicKeyToBase64 } from "@hyper-hyper-space/hhs3_mvt";
import type { BroadcastChannelCtor } from "@hyper-hyper-space/hhs3_mesh_bc";
import type { RCatalogImpl } from "@hyper-hyper-space/hhs3_rdb";
import { IdbTarget } from "@hyper-hyper-space/hhs3_rdb_adapter_idb";
import { MemoryDirectory } from "@hyper-hyper-space/hhs3_rdb_projection";
import { MemoryKeyVault, RdbRuntime } from "@hyper-hyper-space/hhs3_rdb_runtime";
import { Rhost, type AppConfig, type FilesMountConfig, type MeshConfig } from "@hyper-hyper-space/hhs3_rhost";
import { browserProjectionDatabase, isHostStatus, type ClientEvent } from "@hyper-hyper-space/hhs3_rhost_client";
import { browserPlatform, createQueueLocks, serve, type BrowserFiles } from "@hyper-hyper-space/hhs3_rhost_browser";
import { exportRelease, type ReleaseFile } from "@hyper-hyper-space/hhs3_rpack";
import { testing } from "@hyper-hyper-space/hhs3_util";
import { assertEquals, assertTrue } from "@hyper-hyper-space/hhs3_util/dist/test.js";

import { openClient, openProjection } from "../src/index.js";

const EDITOR_SQL = resolve('../rdb/examples/editor.sql');
const APP = 'client-app';
const hashSuite = createBasicCrypto().hash(HASH_SHA256);

const buses = new Map<string, Set<FakeBroadcastChannel>>();

class FakeBroadcastChannel {
    readonly name: string;
    onmessage: ((ev: { data: unknown }) => void) | null = null;
    private closed = false;
    constructor(name: string) {
        this.name = name;
        let set = buses.get(name);
        if (set === undefined) {
            set = new Set();
            buses.set(name, set);
        }
        set.add(this);
    }
    postMessage(message: unknown): void {
        if (this.closed) return;
        const copy = structuredClone(message);
        for (const peer of buses.get(this.name) ?? []) {
            if (peer === this || peer.closed) continue;
            const ev = { data: copy };
            queueMicrotask(() => { if (!peer.closed) peer.onmessage?.(ev); });
        }
    }
    close(): void {
        if (this.closed) return;
        this.closed = true;
        this.onmessage = null;
        buses.get(this.name)?.delete(this);
    }
}

(globalThis as unknown as { BroadcastChannel: typeof FakeBroadcastChannel }).BroadcastChannel = FakeBroadcastChannel;
const channelCtor = FakeBroadcastChannel as unknown as BroadcastChannelCtor;

const QUIET_MESH: MeshConfig = {
    scope: 'localhost',
    transports: { ws: false, webrtc: false },
    discovery: [{ type: 'broadcast-channel' }],
};

function nameRef(text: string) {
    return { kind: 'name' as const, text, parts: text.split('.'), span: { start: 0, end: text.length, line: 1, column: 1 } };
}

let editorRelease: Promise<ReleaseFile> | undefined;

function editor(): Promise<ReleaseFile> {
    editorRelease ??= (async () => {
        const runtime = await RdbRuntime.openMemory({ keyVault: new MemoryKeyVault() });
        try {
            await runtime.session.createKey('admin', 'pw');
            runtime.session.selectAuthor('admin');
            await runtime.execute(await readFile(EDITOR_SQL, 'utf8'));
            const catalogId = (await runtime.workspace.roots.resolveCatalog(nameRef('editor'))).id;
            const catalog = (await runtime.workspace.replica.getObject(catalogId)) as unknown as RCatalogImpl;
            const frontier = await (await catalog.getScopedDag()).getFrontier();
            const [hash] = (await catalog.getIndex()).findReleasesByVersion('1.0.0', frontier);
            if (hash === undefined) throw new Error('no editor 1.0.0');
            return await exportRelease(runtime.workspace.replica, catalogId, hash);
        } finally {
            await runtime.close();
        }
    })();
    return editorRelease;
}

function appConfig(): AppConfig {
    return { releases: 'catalogs/', params: { admin: '$me' }, projection: { path: 'db/data.sqlite' } };
}

function memoryFiles(): BrowserFiles {
    const dirs = new Map<string, MemoryDirectory>();
    return {
        async directory(host: string, mount: FilesMountConfig) {
            const key = `${host}/${mount.path}`;
            let dir = dirs.get(key);
            if (dir === undefined) {
                dir = new MemoryDirectory();
                dirs.set(key, dir);
            }
            return dir;
        },
        async removeHost() {},
    };
}

async function newPublicKey(): Promise<string> {
    return serializePublicKeyToBase64((await createIdentity(SIGNING_ED25519, hashSuite)).publicKey);
}

async function rejects(fn: () => Promise<unknown>, fragment: string, what: string): Promise<void> {
    try {
        await fn();
    } catch (err) {
        assertTrue(String(err).includes(fragment), `${what}: expected '${fragment}' in '${String(err)}'`);
        return;
    }
    throw new Error(`${what}: expected an error`);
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

async function waitFor(check: () => Promise<boolean> | boolean, what: string, timeoutMs = 15_000): Promise<void> {
    const start = Date.now();
    while (Date.now() - start < timeoutMs) {
        if (await check()) return;
        await new Promise((resolve) => setTimeout(resolve, 50));
    }
    if (await check()) return;
    throw new Error(`timed out waiting for ${what}`);
}

function txDone(tx: { oncomplete: ((ev: Event) => void) | null; onabort: ((ev: Event) => void) | null; onerror: ((ev: Event) => void) | null; error: DOMException | null }): Promise<void> {
    return new Promise((resolve, reject) => {
        tx.oncomplete = () => resolve();
        tx.onabort = () => reject(tx.error ?? new Error('transaction aborted'));
        tx.onerror = () => reject(tx.error ?? new Error('transaction failed'));
    });
}

const tests: { name: string; invoke: () => Promise<void> }[] = [
    {
        name: '[RHOST_CLIENT_BROWSER01] me, registerKey and events match the projection, including while stopped; a tab that never served sees running, then stopped',
        invoke: async () => {
            const life = new AbortController();
            const platform = browserPlatform({
                name: APP,
                releases: [await editor()],
                passphrase: async () => 'pw',
                locks: createQueueLocks(),
                files: memoryFiles(),
                BroadcastChannel: FakeBroadcastChannel,
                mesh: { BroadcastChannelCtor: channelCtor },
                signal: life.signal,
            });
            await (await platform.keyVault()).create('me', 'pw');
            const app = await Rhost.open(appConfig(), platform);
            const clientOptions = { BroadcastChannel: FakeBroadcastChannel, indexedDB };
            try {
                await app.create('default', { key: 'me', passphrase: 'prompt', mesh: QUIET_MESH });
                const early = openClient(APP, 'default', clientOptions);
                assertEquals(JSON.stringify(await early.events.since()), '[]', 'no events before the first start');
                await rejects(() => early.me(), 'no key table', 'me needs the projection');
                const earlyKey = await newPublicKey();
                await rejects(() => early.registerKey(earlyKey), 'no key table', 'registerKey needs the projection');
                await early.close();

                await serve(app, 'default');
                const host = await app.host('default');
                const client = openClient(APP, 'default', clientOptions);
                const other = openClient(APP, 'default', clientOptions);
                try {
                    const me = await client.me();
                    assertEquals(JSON.stringify(me), JSON.stringify(await host.client.me()), 'me matches the projection');
                    const bob = await newPublicKey();
                    const bobId = await client.registerKey(bob);
                    assertEquals(await client.registerKey(bob), bobId, 'registerKey is idempotent');
                    assertEquals(await host.client.registerKey(bob), bobId, 'the projection gives the same id');
                    const carol = await newPublicKey();
                    const carolId = await host.client.registerKey(carol);
                    assertEquals(await client.registerKey(carol), carolId, 'and the other way around');

                    const watched: ClientEvent[] = [];
                    const unwatch = client.events.watch((batch) => { watched.push(...batch); });
                    const target = await IdbTarget.open(browserProjectionDatabase(APP, 'default'), { captureChanges: true, indexedDB });
                    try {
                        const tx = target.database.transaction('doc_pages', 'readwrite');
                        const done = txDone(tx);
                        const add = tx.objectStore('doc_pages').add({ title: 'not a writer', deleted: false });
                        await new Promise((resolve, reject) => {
                            add.onsuccess = () => resolve(add.result);
                            add.onerror = () => reject(add.error);
                        });
                        await done;
                    } finally {
                        target.close();
                    }
                    await waitFor(() => watched.some((event) => event.table === 'doc_pages'), 'the rejected write reaches the watch');
                    unwatch();
                    assertEquals(JSON.stringify(await client.events.since()), JSON.stringify(await host.client.events.since()),
                        'events match the projection');

                    const live = await other.status();
                    assertTrue(isHostStatus(live) && live.running && live.host === 'default', `a third tab sees the host running (${JSON.stringify(live)})`);

                    const saved = me.id;
                    await app.stop('default');
                    assertEquals((await client.me()).id, saved, 'me works while the host is stopped');
                    assertTrue((await client.events.since()).some((event) => event.table === 'doc_pages'), 'events work while it is stopped');
                    const stopped = await other.status();
                    assertTrue(!isHostStatus(stopped) && stopped.running === false && stopped.catalog === 'editor',
                        `the third tab sees it stopped (${JSON.stringify(stopped)})`);
                } finally {
                    await client.close();
                    await other.close();
                }
            } finally {
                life.abort();
                await app.close().catch(() => undefined);
                await platform.close();
            }
        },
    },
    {
        name: '[RHOST_CLIENT_BROWSER02] registerKey hashes with the suite the writer record names, BLAKE3 too, and throws on a projection with no writer record',
        invoke: async () => {
            const app = `suite-${Date.now()}`;
            const target = await IdbTarget.open(browserProjectionDatabase(app, 'default'), { captureChanges: true });
            const client = openClient(app, 'default');
            try {
                const identity = await createIdentity(SIGNING_ED25519, hashSuite);
                const pk = serializePublicKeyToBase64(identity.publicKey);
                await rejects(() => client.registerKey(pk), 'writer record', 'without a writer record it throws, naming it');
                await target.recordWriter({ hashSuite: HASH_BLAKE3, author: 'auto' });
                const id = await client.registerKey(pk);
                assertEquals(await target.keyHashForId('default', id), keyIdFromPublicKey(identity.publicKey, createBasicCrypto().hash(HASH_BLAKE3)),
                    "on a BLAKE3 replica the key is interned under BLAKE3's hash, the one rdb computes");
            } finally {
                await client.close();
                target.close();
            }
        },
    },
    {
        name: "[RHOST_CLIENT_BROWSER03] lookupKey gives a key's id without storing it, or undefined, with the recorded suite, BLAKE3 too; it and registerKey throw on a malformed key and store nothing, and lookupKey throws on a projection with no writer record",
        invoke: async () => {
            const app = `lookup-${Date.now()}`;
            const target = await IdbTarget.open(browserProjectionDatabase(app, 'default'), { captureChanges: true });
            const client = openClient(app, 'default');
            try {
                const identity = await createIdentity(SIGNING_ED25519, hashSuite);
                const pk = serializePublicKeyToBase64(identity.publicKey);
                const blake3Hash = keyIdFromPublicKey(identity.publicKey, createBasicCrypto().hash(HASH_BLAKE3));
                await rejects(() => client.lookupKey(pk), 'writer record', 'without a writer record lookupKey throws, naming it');
                await target.recordWriter({ hashSuite: HASH_BLAKE3, author: 'auto' });
                assertEquals(await client.lookupKey(pk), undefined, "a key the projection doesn't have gives undefined");
                assertEquals(await target.idForKeyHash('default', blake3Hash), undefined, 'and lookupKey stores nothing');
                const id = await client.registerKey(pk);
                assertEquals(await client.lookupKey(pk), id, 'a key it has gives the id registerKey gave, under the BLAKE3 hash');

                const neutral = serializePublicKeyToBase64({ suite: SIGNING_ED25519, key: Uint8Array.from({ length: 32 }, (_, i) => (i === 0 ? 1 : 0)) });
                for (const [bad, what] of [['not a key', 'a bare word'], [neutral, 'a small-order ed25519 key']] as const) {
                    await rejects(() => client.registerKey(bad), 'not a public key', `registerKey throws on ${what}`);
                    await rejects(() => client.lookupKey(bad), 'not a public key', `and so does lookupKey`);
                }
                assertEquals(await target.keyHashForId('default', id + 1), undefined, 'and neither stores a key');
            } finally {
                await client.close();
                target.close();
            }
        },
    },
    {
        name: "[RHOST_CLIENT_BROWSER04] openProjection on a served host: its source writes; a refused insert reaches onOpEvents and watchRowHash's onFailure; an accepted one shows in a query at once and gets rdb's hash from the host's settle; close() leaves no channel listener and no open database behind, and a query after it is refused",
        invoke: async () => {
            const name = `projection-${Date.now()}`;
            const life = new AbortController();
            const platform = browserPlatform({
                name,
                releases: [await editor()],
                passphrase: async () => 'pw',
                locks: createQueueLocks(),
                files: memoryFiles(),
                BroadcastChannel: FakeBroadcastChannel,
                mesh: { BroadcastChannelCtor: channelCtor },
                signal: life.signal,
            });
            await (await platform.keyVault()).create('me', 'pw');
            const app = await Rhost.open(appConfig(), platform);
            const database = browserProjectionDatabase(name, 'default');
            const channel = `hhs3-rdb-idb:${database}`;
            let closed = false;
            try {
                await app.create('default', { key: 'me', passphrase: 'prompt', mesh: QUIET_MESH });
                await serve(app, 'default');
                // The channels on the projection's name made while openProjection
                // runs: its target's, which carries the host's commits.
                const made: FakeBroadcastChannel[] = [];
                const scope = globalThis as unknown as { BroadcastChannel: typeof FakeBroadcastChannel };
                scope.BroadcastChannel = class extends FakeBroadcastChannel {
                    constructor(channelName: string) {
                        super(channelName);
                        if (channelName === channel) made.push(this);
                    }
                };
                let opened: Awaited<ReturnType<typeof openProjection>>;
                try {
                    opened = await openProjection(name, 'default');
                } finally {
                    scope.BroadcastChannel = FakeBroadcastChannel;
                }
                const listening = (): number => made.filter((each) => buses.get(channel)?.has(each) === true).length;
                const { source, client, close } = opened;
                try {
                    assertEquals(source.canWrite(), true, 'the host set capture up, so the source can write');
                    const me = await client.me();
                    assertEquals(await source.ownKeyId(), me.id, "ownKeyId is the host key's id");
                    const events: string[] = [];
                    source.onOpEvents((batch) => { events.push(...batch.map((event) => `${event.origin} ${event.direction} ${event.table ?? ''}`)); });
                    await source.whenOpEventsReady();
                    assertEquals(listening(), 1, "the source's target listens on the projection's channel");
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
                    await waitFor(() => hash !== undefined, "the host's settle gives the row its hash");
                    const projection = (await app.host('default')).projection!;
                    assertEquals(hash, await projection.rowHash('user_caps', cap), "the hash is the one the host's projection has");
                } finally {
                    await close();
                }
                await close();
                assertEquals(listening(), 0, 'after close() it no longer does');
                const unhandled: unknown[] = [];
                const record = (reason: unknown): void => { unhandled.push(reason); };
                process.on('unhandledRejection', record);
                try {
                    await rejects(() => inTime(source.selectFrom('user_caps').results()), 'QueryEngine is closed',
                        'a query on the source after close() is refused');
                    await new Promise((resolve) => setTimeout(resolve, 20));
                    assertEquals(unhandled.length, 0, `and leaves no rejection unhandled: ${unhandled.map(String).join('; ')}`);
                } finally {
                    process.off('unhandledRejection', record);
                }
                life.abort();
                await app.close();
                await platform.close();
                closed = true;
                const deleted = await new Promise<string>((resolve) => {
                    const request = indexedDB.deleteDatabase(database);
                    request.onsuccess = () => resolve('deleted');
                    request.onerror = () => resolve('failed');
                    request.onblocked = () => resolve('blocked');
                });
                assertEquals(deleted, 'deleted', 'and once the host stops, no connection holds the database open');
            } finally {
                if (!closed) {
                    life.abort();
                    await app.close().catch(() => undefined);
                    await platform.close();
                }
            }
        },
    },
    {
        name: "[RHOST_CLIENT_BROWSER05] before the host's first start, openProjection throws and leaves no database",
        invoke: async () => {
            const name = `unstarted-${Date.now()}`;
            const life = new AbortController();
            const platform = browserPlatform({
                name,
                releases: [await editor()],
                passphrase: async () => 'pw',
                locks: createQueueLocks(),
                files: memoryFiles(),
                BroadcastChannel: FakeBroadcastChannel,
                mesh: { BroadcastChannelCtor: channelCtor },
                signal: life.signal,
            });
            await (await platform.keyVault()).create('me', 'pw');
            const app = await Rhost.open(appConfig(), platform);
            try {
                await app.create('default', { key: 'me', passphrase: 'prompt', mesh: QUIET_MESH });
                await rejects(() => openProjection(name, 'default'), 'no projection yet', 'openProjection before the first start');
                const database = browserProjectionDatabase(name, 'default');
                const names = (await indexedDB.databases()).map((info) => info.name);
                assertTrue(!names.includes(database), `and it leaves no database: ${JSON.stringify(names)}`);
            } finally {
                life.abort();
                await app.close().catch(() => undefined);
                await platform.close();
            }
        },
    },
];

async function main() {
    const filters = process.argv.slice(2);
    console.log('Running tests for Hyper Hyper Space v3 rhost_client_browser module'
        + (filters.length > 0 ? ' (applying filter: ' + filters.toString() + ')' : '') + '\n');
    console.log('rhost_client_browser');
    for (const test of tests) {
        let match = true;
        for (const filter of filters) match = match && test.name.indexOf(filter) >= 0;
        if (match) testing.exitIfFailed(await testing.run(test.name, test.invoke));
        else await testing.skip(test.name);
    }
    console.log();
}

main();
