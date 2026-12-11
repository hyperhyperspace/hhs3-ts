import "fake-indexeddb/auto";

import { readFile } from "node:fs/promises";
import { resolve } from "node:path";

import { createBasicCrypto, HASH_SHA256 } from "@hhs3/crypto";
import { testing } from "@hhs3/util";
import { assertEquals, assertTrue } from "@hhs3/util/dist/test.js";
import type { BroadcastChannelCtor } from "@hhs3/mesh_bc";
import { createBrowserMesh } from "@hhs3/mesh_browser";
import type { RCatalogImpl } from "@hhs3/rdb";
import { MemoryDirectory } from "@hhs3/rdb_projection";
import {
    formatKeystoreFile, KeyImportError, MemoryKeyVault, parseKeystoreFile, RdbRuntime, type StoredKeyRecord,
} from "@hhs3/rdb_runtime";
import { CAPTURE_CONFIG, FORMAT_KEY, IdbTarget } from "@hhs3/rdb_adapter_idb";
import {
    OutdatedProjectionError, Rhost, TARGET_FORMAT,
    type AppConfig, type FilesMountConfig, type HostKeyConfig, type MeshConfig, type ScopedMeshConfig,
} from "@hhs3/rhost";
import { browserProjectionDatabase, browserReplicaDatabase } from "@hhs3/rhost_client";
import { exportRelease, type ReleaseFile } from "@hhs3/rpack";

import { browserPlatform, createQueueLocks, IdbKeyStore, serve, type BrowserFiles } from "../src/index.js";

const EDITOR_SQL = resolve('../rdb/examples/editor.sql');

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

// Each test gets its own BroadcastChannel base, so a mesh that is still
// finishing discovery cannot meet the next test's mesh.
function quietMesh(base: string): MeshConfig {
    return {
        scope: 'localhost',
        transports: { ws: false, webrtc: false, broadcastChannel: { base } },
        discovery: [{ type: 'broadcast-channel' }],
    };
}

// The name a statement writes as `$<label>:<path>`: `$admin:editor`.
function nameRef(label: string, path: string) {
    const span = { start: 0, end: 0, line: 1, column: 1 };
    return { kind: 'name' as const, text: path, parts: [path], key: { kind: 'variable' as const, name: label, span }, span };
}

let editorRelease: Promise<ReleaseFile> | undefined;

function editor(): Promise<ReleaseFile> {
    editorRelease ??= (async () => {
        const runtime = await RdbRuntime.openMemory({ keyVault: new MemoryKeyVault() });
        try {
            await runtime.session.createKey('admin', 'pw');
            runtime.session.selectAuthor('admin');
            await runtime.execute(await readFile(EDITOR_SQL, 'utf8'));
            const catalogId = (await runtime.workspace.roots.resolveCatalog(nameRef('admin', 'editor'))).id;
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
    return {
        releases: 'catalogs/',
        params: { admin: '$me' },
        projection: { path: 'db/data.sqlite', files: [{ name: 'media', path: 'files/media' }] },
    };
}

function memoryFiles(): { dirs: Map<string, MemoryDirectory>; files: BrowserFiles } {
    const dirs = new Map<string, MemoryDirectory>();
    return {
        dirs,
        files: {
            async directory(host: string, mount: FilesMountConfig) {
                const key = `${host}/${mount.path}`;
                let dir = dirs.get(key);
                if (dir === undefined) {
                    dir = new MemoryDirectory();
                    dirs.set(key, dir);
                }
                return dir;
            },
            async removeHost(host: string) {
                for (const key of [...dirs.keys()]) {
                    if (key === host || key.startsWith(`${host}/`)) dirs.delete(key);
                }
            },
        },
    };
}

async function resetDatabases(): Promise<void> {
    const names = (await indexedDB.databases()).map((db) => db.name).filter((name): name is string => name !== undefined);
    for (const name of names) {
        await new Promise<void>((resolve, reject) => {
            const req = indexedDB.deleteDatabase(name);
            req.onsuccess = () => resolve();
            req.onerror = () => reject(req.error);
            req.onblocked = () => resolve();
        });
    }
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

async function waitFor(check: () => Promise<boolean> | boolean, what: string, timeoutMs = 15_000): Promise<void> {
    const start = Date.now();
    while (Date.now() - start < timeoutMs) {
        if (await check()) return;
        await new Promise((resolve) => setTimeout(resolve, 50));
    }
    if (await check()) return;
    throw new Error(`timed out waiting for ${what}`);
}

async function projectionKeyCount(app: string, host: string): Promise<number> {
    const db = await new Promise<IDBDatabase>((resolve, reject) => {
        const req = indexedDB.open(browserProjectionDatabase(app, host));
        req.onsuccess = () => resolve(req.result);
        req.onerror = () => reject(req.error);
    });
    try {
        const tx = db.transaction('keys', 'readonly');
        const keys = await new Promise<unknown[]>((resolve, reject) => {
            const req = tx.objectStore('keys').getAll();
            req.onsuccess = () => resolve(req.result as unknown[]);
            req.onerror = () => reject(req.error);
        });
        return keys.length;
    } finally {
        db.close();
    }
}

// Deletes the format record of a projection database, as a database made
// before there was one has none.
async function dropFormatRecord(name: string): Promise<void> {
    const db = await new Promise<IDBDatabase>((resolve, reject) => {
        const req = indexedDB.open(name);
        req.onsuccess = () => resolve(req.result);
        req.onerror = () => reject(req.error);
    });
    try {
        await new Promise<void>((resolve, reject) => {
            const req = db.transaction(CAPTURE_CONFIG, 'readwrite').objectStore(CAPTURE_CONFIG).delete(FORMAT_KEY);
            req.onsuccess = () => resolve();
            req.onerror = () => reject(req.error);
        });
    } finally {
        db.close();
    }
}

// A key the rkeys bin made and exported (`rkeys create alice`, then `rkeys
// export alice`), with the passphrase 'alice pw'.
const RKEYS_EXPORT = `{
  "version": 1,
  "keys": [
    {
      "label": "alice",
      "keyId": "qWUnr7AjycS8f6GfgDT8XeCYj303da7RiekmLGX3XhU=",
      "publicKey": {
        "suite": "ed25519",
        "key": "bEeTlVmr07GKIBBl9FjutHzyuRAajyJZ7ZdBe00cVPE="
      },
      "kdf": {
        "name": "scrypt",
        "salt": "cJqt3QWc9KwqDuk5/U7TYw==",
        "N": 32768,
        "r": 8,
        "p": 1,
        "dkLen": 32
      },
      "aead": {
        "name": "chacha20-poly1305",
        "nonce": "gWEuslqo/KM845Ck",
        "ciphertext": "SmCCcH3W21RQqWwNX8tyAyr5pcafbcAR5yzIHMxbez+lp2gbg44zLnTHD5G4a1f6lX/36qMeGMqGRnjNFqsFUSMNfK5iHMWDKPTi0XUotLWRY5GBKSU3GmptONyucSpl0U0+P8+KbiesZFE2NMH6jqRmAp+17FNlSe7yP4v/kuImr+SYOwBBfu4kH4rVDXBfEfGt9gxNSO03FzxlySdLc8Q="
      }
    }
  ]
}
`;

const tests: { name: string; invoke: () => Promise<void> }[] = [
    {
        name: '[RHOST_BROWSER01] create deploys into IndexedDB, the mesh factory gets the merged config, project fills the projection and releases the lock, remove deletes the host',
        invoke: async () => {
            await resetDatabases();
            const release = await editor();
            const locks = createQueueLocks();
            const { dirs, files } = memoryFiles();
            const bare = browserPlatform({ name: 'phrases', releases: [], locks, files, BroadcastChannel: FakeBroadcastChannel });
            const key = (passphrase?: string): HostKeyConfig => ({ label: 'me', keyId: 'k', publicKey: 'pk', ...(passphrase !== undefined ? { passphrase } : {}) });
            assertEquals(await bare.passphrase(key()), '', 'a key stored without a passphrase');
            await rejects(() => bare.passphrase(key('prompt')), 'prompt callback', 'prompt needs a callback');
            await rejects(() => bare.passphrase(key('env:SECRET')), 'a browser has no environment variables', 'there is no environment');
            await bare.close();

            const seen: ScopedMeshConfig[] = [];
            const platform = browserPlatform({
                name: 'editor',
                releases: [release],
                passphrase: async () => 'pw',
                locks,
                files,
                BroadcastChannel: FakeBroadcastChannel,
                mesh: { BroadcastChannelCtor: channelCtor },
                meshFactory: async (config, runtime) => {
                    seen.push(config);
                    return createBrowserMesh(config, runtime, { BroadcastChannelCtor: channelCtor });
                },
            });
            await (await platform.keyVault()).create('me', 'pw');
            const app = await Rhost.open(appConfig(), platform);
            try {
                const host = await app.create('default', { key: 'me', passphrase: 'prompt', mesh: quietMesh('b01') });
                const [created] = await app.status('default');
                assertEquals(created.deployed.map((item) => item.version).join(','), '1.0.0', 'the shipped release is deployed');
                assertEquals(created.database.length > 0, true, 'the database id is stored');

                await app.start('default');
                assertEquals(seen[0]?.scope, 'localhost', 'the factory got the merged scope');
                assertEquals(seen[0]?.discovery?.[0]?.type, 'broadcast-channel', 'and the host discovery');
                assertEquals(seen[0]?.transports?.ws, false, 'and the host transports');
                await app.stop('default');

                await host.project();
                assertTrue(await projectionKeyCount('editor', 'default') > 0, 'project wrote the host key into the projection');
                assertEquals((await locks.query()).held?.length ?? 0, 0, 'project did not leave the lock held');

                dirs.set('default/sentinel', new MemoryDirectory());
                await app.remove('default');
                assertEquals((await app.hosts()).join(','), '', 'the host record is gone');
                assertEquals(dirs.has('default/sentinel'), false, 'the host file directory is gone');
                const names = (await indexedDB.databases()).map((db) => db.name);
                assertEquals(names.includes(browserReplicaDatabase('editor', 'default')), false, 'the replica database is gone');
            } finally {
                await app.close();
                await platform.close();
            }
        },
    },
    {
        name: '[RHOST_BROWSER02] a queued serve takes over when the holder closes, stop leaves it idle, and a browser-illegal mesh fails in the factory',
        invoke: async () => {
            await resetDatabases();
            const release = await editor();
            const locks = createQueueLocks();
            const { files } = memoryFiles();
            const base = {
                releases: [release],
                passphrase: async () => 'pw',
                locks,
                files,
                BroadcastChannel: FakeBroadcastChannel,
                mesh: { BroadcastChannelCtor: channelCtor },
            };

            const lifeA = new AbortController();
            const lifeB = new AbortController();
            const platformA = browserPlatform({ ...base, name: 'takeover', signal: lifeA.signal });
            await (await platformA.keyVault()).create('me', 'pw');
            const appA = await Rhost.open(appConfig(), platformA);
            const platformB = browserPlatform({ ...base, name: 'takeover', signal: lifeB.signal });
            const appB = await Rhost.open(appConfig(), platformB);
            try {
                await appA.create('default', { key: 'me', passphrase: 'prompt', mesh: quietMesh('takeover') });
                await serve(appA, 'default');
                const running = await (await appA.host('default')).status();
                assertEquals(running.running, true, 'A is serving');

                await serve(appB, 'default');
                assertEquals((await appB.host('default')).running, false, 'B is queued and has not started');
                lifeA.abort();
                await waitFor(async () => (await appB.host('default')).running, 'B serves after A closes');
            } finally {
                lifeB.abort();
                await appA.close().catch(() => undefined);
                await appB.close().catch(() => undefined);
                await platformA.close();
                await platformB.close();
            }
            const stopA = new AbortController();
            const stopB = new AbortController();
            const holdA = browserPlatform({ ...base, name: 'idle', signal: stopA.signal });
            await (await holdA.keyVault()).create('me', 'pw');
            const idleA = await Rhost.open(appConfig(), holdA);
            const holdB = browserPlatform({ ...base, name: 'idle', signal: stopB.signal });
            const idleB = await Rhost.open(appConfig(), holdB);
            try {
                await idleA.create('default', { key: 'me', passphrase: 'prompt', mesh: quietMesh('idle') });
                await serve(idleA, 'default');
                await serve(idleB, 'default');
                await idleA.stop('default');
                await new Promise((resolve) => setTimeout(resolve, 100));
                assertEquals((await idleB.host('default')).running, false, 'stop does not hand the host to B');
                const [stopped] = await idleA.status('default');
                assertEquals(stopped.running, false, 'A is stopped');
            } finally {
                stopA.abort();
                stopB.abort();
                await idleA.close().catch(() => undefined);
                await idleB.close().catch(() => undefined);
                await holdA.close();
                await holdB.close();
            }

            const meshPlatform = browserPlatform({ ...base, name: 'mesh' });
            await (await meshPlatform.keyVault()).create('me', 'pw');
            const meshApp = await Rhost.open(appConfig(), meshPlatform);
            try {
                await meshApp.create('ws', {
                    key: 'me', passphrase: 'prompt',
                    mesh: { scope: 'localhost', transports: { ws: { listen: 'ws://127.0.0.1:7400' }, webrtc: false } },
                });
                await rejects(() => meshApp.start('ws'), 'the browser cannot listen on ws', 'a tab cannot bind a port');
                await meshApp.create('folder', {
                    key: 'me', passphrase: 'prompt',
                    mesh: { scope: 'localhost', transports: { ws: false, webrtc: false }, discovery: [{ type: 'folder' }] },
                });
                await rejects(() => meshApp.start('folder'), 'folder discovery is only available on Node', 'folder discovery is refused');
                assertEquals((await locks.query()).held?.length ?? 0, 0, 'a failed start released the lock');
            } finally {
                await meshApp.close().catch(() => undefined);
                await meshPlatform.close();
            }
        },
    },
    {
        name: '[RHOST_BROWSER03] update replaces the record in the host\'s row, and never makes a host',
        invoke: async () => {
            await resetDatabases();
            const release = await editor();
            const { files } = memoryFiles();
            const platform = browserPlatform({
                name: 'editor',
                releases: [release],
                passphrase: async () => 'pw',
                locks: createQueueLocks(),
                files,
                BroadcastChannel: FakeBroadcastChannel,
                mesh: { BroadcastChannelCtor: channelCtor },
            });
            await (await platform.keyVault()).create('me', 'pw');
            const app = await Rhost.open(appConfig(), platform);
            try {
                await app.create('default', { key: 'me', passphrase: 'prompt', mesh: quietMesh('b03') });
                const hosts = platform.hosts;
                const before = await hosts.read('default');
                assertTrue(before !== undefined && before.listedAt === undefined, 'a new record names no position');

                const listedAt = { group: 'user', frontier: ['H1', 'H2'] };
                await hosts.update('default', { ...before!, listedAt });
                const after = await hosts.read('default');
                assertEquals(JSON.stringify(after?.listedAt), JSON.stringify(listedAt), 'the position reads back');
                assertEquals(JSON.stringify({ ...after, listedAt: undefined }), JSON.stringify(before), 'the other fields are unchanged');
                assertEquals((await hosts.list()).join(','), 'default', 'the host is still published');

                await rejects(() => hosts.update('other', { ...before!, listedAt }), "no host 'other'", 'a host that never was');
                await app.remove('default');
                await rejects(() => hosts.update('default', { ...before!, listedAt }), "no host 'default'", 'a host that was removed');
                assertEquals((await hosts.list()).join(','), '', 'no host is made');
                assertEquals(await hosts.read('default'), undefined, 'and no record');
            } finally {
                await app.close();
                await platform.close();
            }
        },
    },
    {
        name: '[RHOST_BROWSER04] without Web Locks the platform refuses to start, and on a page that is not a secure context it says why',
        invoke: async () => {
            const navigatorWas = Object.getOwnPropertyDescriptor(globalThis, 'navigator');
            const secureWas = Object.getOwnPropertyDescriptor(globalThis, 'isSecureContext');
            const restore = (name: string, was: PropertyDescriptor | undefined) => {
                if (was !== undefined) Object.defineProperty(globalThis, name, was);
                else delete (globalThis as { [name: string]: unknown })[name];
            };
            const thrown = (fn: () => unknown): string => {
                try {
                    fn();
                } catch (err) {
                    return (err as Error).message;
                }
                return '';
            };
            try {
                Object.defineProperty(globalThis, 'navigator', { value: {}, configurable: true, writable: true });
                const { files } = memoryFiles();
                const options = { name: 'locks', releases: [], files, BroadcastChannel: FakeBroadcastChannel };
                assertEquals(thrown(() => browserPlatform(options)), 'no Web Lock manager; pass locks', 'with no navigator.locks, it names the option');
                Object.defineProperty(globalThis, 'isSecureContext', { value: false, configurable: true, writable: true });
                assertEquals(thrown(() => browserPlatform(options)),
                    "no Web Lock manager: this page isn't a secure context, and browsers give Web Locks only to https and localhost pages; pass locks",
                    'on an insecure page, it says why there are none');
                const given = browserPlatform({ ...options, locks: createQueueLocks() });
                await given.close();
            } finally {
                restore('navigator', navigatorWas);
                restore('isSecureContext', secureWas);
            }
            assertTrue(globalThis.navigator?.locks !== undefined, 'the globals are restored');
        },
    },
    {
        name: '[RHOST_BROWSER05] a projection database in an older format is rebuilt when its outbox is empty, refused before anything starts when it holds changes, and rebuilt anyway by serve with forceRebuild, as the status shows',
        invoke: async () => {
            await resetDatabases();
            const release = await editor();
            const { files } = memoryFiles();
            // The status's projection, as JSON: at once, and while a start
            // runs (its mesh starts after the check, before the projection
            // opens, and the start waits for the status meanwhile).
            const projectionState = async (): Promise<string | undefined> =>
                JSON.stringify((await (await app.host('default')).status()).projection);
            let meshes = 0;
            let during: string | undefined;
            const platform = browserPlatform({
                name: 'format',
                releases: [release],
                passphrase: async () => 'pw',
                locks: createQueueLocks(),
                files,
                BroadcastChannel: FakeBroadcastChannel,
                mesh: { BroadcastChannelCtor: channelCtor },
                meshFactory: async (config, runtime) => {
                    meshes++;
                    during = await projectionState();
                    return createBrowserMesh(config, runtime, { BroadcastChannelCtor: channelCtor });
                },
            });
            await (await platform.keyVault()).create('me', 'pw');
            const app = await Rhost.open(appConfig(), platform);
            const name = browserProjectionDatabase('format', 'default');
            const active = JSON.stringify({ state: 'active' });
            const rebuilding = JSON.stringify({ state: 'rebuilding', from: 0 });
            try {
                await app.create('default', { key: 'me', passphrase: 'prompt', mesh: quietMesh('b05') });
                await app.start('default');
                assertEquals((await IdbTarget.inspect(name))?.format, TARGET_FORMAT, 'a new projection records the format');
                assertEquals(during, undefined, 'a new database is no rebuild');
                assertEquals(await projectionState(), active, 'the running host shows its projection active');
                await app.stop('default');

                await dropFormatRecord(name);
                await app.start('default');
                assertEquals((await IdbTarget.inspect(name))?.format, TARGET_FORMAT, 'an older one with nothing pending is rebuilt in this format');
                assertTrue(await projectionKeyCount('format', 'default') > 0, 'and projected again');
                assertEquals(during, rebuilding, 'the status shows the rebuild while the start runs');
                assertEquals(await projectionState(), active, 'and the projection active once it has started');
                await app.stop('default');

                // A tab writes while the host is stopped: the change waits in the outbox.
                const tab = await IdbTarget.open(name);
                await tab.openWriter().insert('doc_pages', { title: 'pending', deleted: false });
                tab.close();
                await dropFormatRecord(name);
                meshes = 0;
                during = undefined;
                const host = await app.host('default');
                let refused: unknown;
                try { await app.start('default'); } catch (err) { refused = err; }
                assertTrue(refused instanceof OutdatedProjectionError, `refused with OutdatedProjectionError, not ${String(refused)}`);
                assertEquals((refused as OutdatedProjectionError).pending, 1, 'the error counts the change');
                assertEquals(host.lastError, (refused as OutdatedProjectionError).message, 'the host shows it as its last error');
                assertTrue(!host.running, 'the host is not running');
                assertEquals(meshes, 0, 'no mesh was started');
                assertEquals(JSON.stringify(await IdbTarget.inspect(name)), JSON.stringify({ format: 0, pending: 1 }), 'the database is left as it was');
                assertEquals(await projectionState(), JSON.stringify({ state: 'outdated', format: 0, current: TARGET_FORMAT, pending: 1 }),
                    'the status shows the refused database');

                // serve refuses it too, and leaves no rejection unhandled.
                const unhandled: unknown[] = [];
                const onUnhandled = (reason: unknown) => { unhandled.push(reason); };
                process.on('unhandledRejection', onUnhandled);
                let served: unknown;
                try { await serve(app, 'default'); } catch (err) { served = err; }
                await new Promise((resolve) => setTimeout(resolve, 0));
                process.off('unhandledRejection', onUnhandled);
                assertTrue(served instanceof OutdatedProjectionError, `serve refuses it too, not ${String(served)}`);
                assertEquals(unhandled.length, 0, 'and leaves no rejection unhandled');

                await serve(app, 'default', { forceRebuild: true });
                assertTrue(host.running, 'serve with forceRebuild starts the host');
                assertEquals(JSON.stringify(await IdbTarget.inspect(name)), JSON.stringify({ format: TARGET_FORMAT, pending: 0 }),
                    'in a rebuilt database, without the change');
                assertEquals(during, rebuilding, 'the status shows the forced rebuild while the start runs');
                assertEquals(await projectionState(), active, 'and the projection active once it has started');
                await app.stop('default');
                assertEquals(await projectionState(), undefined, 'and a stopped host shows nothing');
            } finally {
                await app.close();
                await platform.close();
            }
        },
    },
    {
        name: '[RHOST_BROWSER06] the keystore takes in an rkeys export as it is, lists whole records that move to another keystore, and refuses an import with a bad record whole',
        invoke: async () => {
            await resetDatabases();
            const hashSuite = createBasicCrypto().hash(HASH_SHA256);
            const open = () => browserPlatform({
                name: 'keys', releases: [], locks: createQueueLocks(), files: memoryFiles().files, BroadcastChannel: FakeBroadcastChannel,
            });
            const platform = open();
            const other = await IdbKeyStore.open('other-keys', indexedDB, hashSuite);
            try {
                const vault = await platform.keyVault();
                const exported = parseKeystoreFile(RKEYS_EXPORT, 'the rkeys export');
                const alice = exported[0]!;
                assertEquals(JSON.stringify(await vault.importRecords(exported)), JSON.stringify([{ label: 'alice', keyId: alice.keyId, present: false }]),
                    'the platform keystore imports alice');
                assertEquals((await vault.unlock('alice', 'alice pw')).keyId, alice.keyId, 'who unlocks with the passphrase rkeys made her with');
                assertEquals(JSON.stringify(vault.resolveRecord('alice')), JSON.stringify(alice), 'the record is kept whole');
                assertEquals(JSON.stringify(await vault.importRecords(exported)), JSON.stringify([{ label: 'alice', keyId: alice.keyId, present: true }]),
                    'importing her again is a no-op');

                await vault.create('bob', 'bob pw');
                const moved = await other.importRecords(parseKeystoreFile(formatKeystoreFile(vault.list()), 'the export'));
                assertEquals(moved.map((key) => key.label).join(','), 'alice,bob', 'a keystore file of list() moves both keys');
                assertEquals((await other.unlock('bob', 'bob pw')).keyId, vault.resolveRecord('bob').keyId, 'bob unlocks in the other keystore');

                await other.create('carol', 'carol pw');
                const carol = other.resolveRecord('carol');
                const otherId = (alice.keyId.startsWith('A') ? 'B' : 'A') + alice.keyId.slice(1);
                const before = JSON.stringify(vault.list());
                let refused: unknown;
                try {
                    await vault.importRecords([
                        carol,
                        { ...alice, label: 'alias' },
                        { ...carol, label: 'bob' },
                        { ...alice, label: 'forged', keyId: otherId },
                        { label: 'junk' } as unknown as StoredKeyRecord,
                    ]);
                } catch (e) {
                    refused = e;
                }
                assertTrue(refused instanceof KeyImportError, `an import with bad records is refused (${String(refused)})`);
                assertEquals((refused as KeyImportError).problems.join(' | '), [
                    "Key 'alias' is already held as 'alice'",
                    "Key label 'bob' already exists with another key",
                    "Key 'forged' does not match its public key",
                    'Entry 5 is not a key record',
                ].join(' | '), 'naming every bad record');
                assertEquals(JSON.stringify(vault.list()), before, 'and imports nothing, not even carol');
            } finally {
                other.close();
                await platform.close();
            }

            const reopened = open();
            try {
                const vault = await reopened.keyVault();
                assertEquals(vault.list().map((key) => key.label).sort().join(','), 'alice,bob', 'the keys are in IndexedDB');
                assertEquals((await vault.unlock('alice', 'alice pw')).keyId, parseKeystoreFile(RKEYS_EXPORT, 'the rkeys export')[0]!.keyId,
                    'and alice unlocks after a reopen');
            } finally {
                await reopened.close();
            }
        },
    },
];

async function main() {
    const filters = process.argv.slice(2);
    console.log('Running tests for Hyper Hyper Space v3 rhost_browser module'
        + (filters.length > 0 ? ' (applying filter: ' + filters.toString() + ')' : '') + '\n');
    console.log('rhost_browser');
    for (const test of tests) {
        let match = true;
        for (const filter of filters) match = match && test.name.indexOf(filter) >= 0;
        if (match) testing.exitIfFailed(await testing.run(test.name, test.invoke));
        else await testing.skip(test.name);
    }
    console.log();
}

main();
