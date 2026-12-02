// What a status listener hears: every change (peers, the database's
// references, file mounts), only changes, at most once a second, one run at a
// time. Each test ends by checking that, once settled, the last status heard
// is the current one: a part left stale by an input not wired to it fails
// there.

import { assertEquals, assertTrue } from "@hyper-hyper-space/hhs3_util/dist/test.js";

import type { HostStatus } from "@hyper-hyper-space/hhs3_rhost_client";

import { Rhost, type Host } from "../src/index.js";

import { MemPlatform, SharedMesh, appConfig, editor, hostSetup, waitFor, withFiles, withGroup } from "./fixtures.js";

// Longer than the host's one-second limit between status runs.
const SETTLE_MS = 1500;

const sleep = (ms: number) => new Promise<void>((resolve) => setTimeout(resolve, ms));

type Heard = { statuses: HostStatus[]; at: number[]; last(): HostStatus | undefined; unwatch(): void };

function listen(host: Host): Heard {
    const statuses: HostStatus[] = [];
    const at: number[] = [];
    const unwatch = host.onStatus((status) => { statuses.push(status); at.push(Date.now()); });
    return { statuses, at, last: () => statuses[statuses.length - 1], unwatch };
}

// Counts the runs of one of the host's private status parts, by start time.
// `delayMs` slows each run; `active`/`maxActive` count runs at once.
type Calls = { starts: number[]; maxActive: number; restore(): void };

function countCalls(host: Host, part: 'databasePart' | 'filesPart', delayMs = 0): Calls {
    const own = host as unknown as Record<string, (...args: unknown[]) => unknown>;
    const original = own[part]!;
    let active = 0;
    const calls: Calls = {
        starts: [],
        maxActive: 0,
        restore: () => { delete own[part]; },
    };
    own[part] = (...args: unknown[]) => {
        calls.starts.push(Date.now());
        active += 1;
        calls.maxActive = Math.max(calls.maxActive, active);
        const done = () => { active -= 1; };
        if (delayMs === 0) {
            const result = original.apply(host, args);
            if (result instanceof Promise) return result.finally(done);
            done();
            return result;
        }
        return sleep(delayMs).then(() => original.apply(host, args)).finally(done);
    };
    return calls;
}

async function settled(host: Host, heard: Heard): Promise<void> {
    await sleep(SETTLE_MS);
    assertEquals(JSON.stringify(heard.last()), JSON.stringify(await host.status()), 'once settled, the last status heard is the current one');
}

// A row write that changes no status field: a capability row in the user group.
async function writeRow(host: Host, n: number): Promise<void> {
    await host.runtime.execute(`INSERT INTO user.caps (label, grantee) VALUES ('row-${n}', $me) BY $me;`);
}

async function asAuthor(host: Host): Promise<void> {
    await host.runtime.session.unlockKey('me', 'pw');
    host.runtime.session.selectAuthor('me');
}

const versions = (status: HostStatus) => status.deployed.map((r) => r.version).join(',');

export const statusTests: { name: string; invoke: () => Promise<void> }[] = [
    {
        name: '[RHOST31] a status listener hears peers come and go, with nothing else changing',
        invoke: async () => {
            const { v100 } = await editor();
            const mesh = new SharedMesh();
            const platformA = await MemPlatform.withKey([v100], mesh);
            const platformB = await MemPlatform.withKey([v100], mesh);
            const appA = await Rhost.open(appConfig(), platformA);
            const appB = await Rhost.open(appConfig(), platformB);
            try {
                const a = await appA.create(undefined, hostSetup());
                await appA.start('default');
                const heard = listen(a);

                await appB.join(a.db.getId(), undefined, hostSetup());
                await appB.start('default');
                await waitFor(() => (heard.last()?.peers ?? 0) >= 1, 'A hears that B connected');

                await sleep(SETTLE_MS);
                const database = countCalls(a, 'databasePart');
                await appB.close();
                await waitFor(() => heard.last()?.peers === 0, 'A hears that B left');
                assertEquals(database.starts.length, 0, "B leaving doesn't read A's database");
                database.restore();

                await settled(a, heard);
                heard.unwatch();
            } finally {
                await appB.close();
                await appA.close();
                mesh.close();
            }
        },
    },
    {
        name: "[RHOST32] a status listener hears a group that a peer's deploy adds, though only other objects than the database grow",
        invoke: async () => {
            const { v100, v110 } = await withGroup();
            const mesh = new SharedMesh();
            const platformB = await MemPlatform.withKey([v100], mesh);
            const platformA = await MemPlatform.withKey([v100], mesh);
            let appB = await Rhost.open(appConfig(), platformB);
            const appA = await Rhost.open(appConfig(), platformA);
            try {
                const database = (await appB.create(undefined, hostSetup())).db.getId();
                await appB.start('default');
                const a = await appA.join(database, undefined, hostSetup());
                const heard = listen(a);
                await appA.start('default');
                await waitFor(async () => versions(await a.status()) === '1.0.0', "A syncs B's database");

                // B comes back shipping 1.1.0, and its start deploys it.
                await appB.close();
                platformB.releases = [v100, v110];
                appB = await Rhost.open(appConfig(), platformB);
                await appB.start('default');
                const b = await appB.host('default');
                assertEquals(versions(await b.status()), '1.1.0', 'B deploys 1.1.0, which adds the notes group');
                await waitFor(async () => (await a.status()).members.some((m) => m.name === 'notes' && m.present && m.state === 'ok'),
                    'A has the notes group, at its version');
                assertTrue(heard.statuses.length > 0, 'A heard statuses');

                await settled(a, heard);
                heard.unwatch();
            } finally {
                await appA.close();
                await appB.close();
                mesh.close();
            }
        },
    },
    {
        name: "[RHOST33] a status listener hears a file mount count a new file, and an idle mount's scans call nothing",
        invoke: async () => {
            const { v110 } = await withFiles();
            const mesh = new SharedMesh();
            const platform = await MemPlatform.withKey([v110], mesh);
            const app = await Rhost.open(appConfig({ projection: { path: 'data.sqlite', files: [{ name: 'media', path: 'media' }] } }), platform);
            try {
                const host = await app.create(undefined, hostSetup());
                await app.start('default');
                const heard = listen(host);

                await platform.folders.get('default/media')!.writeText('common/a.txt', 'one');
                await waitFor(() => heard.last()?.files?.[0]?.files === 1, 'the listener hears the file counted');

                await sleep(SETTLE_MS);
                const files = countCalls(host, 'filesPart');
                const database = countCalls(host, 'databasePart');
                const before = heard.statuses.length;
                await sleep(6000);
                assertEquals(heard.statuses.length, before, 'over a 5 s scan of an idle folder, nothing is heard');
                assertEquals(files.starts.length, 0, 'and the files part is not read');
                assertEquals(database.starts.length, 0, 'nor the database part: an idle host computes no status');
                files.restore();
                database.restore();

                await settled(host, heard);
                heard.unwatch();
            } finally {
                await app.close();
                mesh.close();
            }
        },
    },
    {
        name: '[RHOST34] status delivery: only changes, a late listener, at most once a second, one run at a time, and a lone change at once',
        invoke: async () => {
            const { v100 } = await editor();
            const mesh = new SharedMesh();
            const platform = await MemPlatform.withKey([v100], mesh);
            const app = await Rhost.open(appConfig(), platform);
            try {
                const host = await app.create(undefined, hostSetup());
                await app.start('default');
                await asAuthor(host);
                const one = listen(host);
                let n = 0;

                // The first status after subscribing reaches the listener.
                await writeRow(host, n++);
                await waitFor(() => one.statuses.length >= 1, 'a first status is heard');
                await sleep(SETTLE_MS);

                // Writes that change no field: the status is computed, and not sent.
                let database = countCalls(host, 'databasePart');
                const heardBefore = one.statuses.length;
                for (let i = 0; i < 20; i++) await writeRow(host, n++);
                await sleep(SETTLE_MS);
                assertEquals(one.statuses.length, heardBefore, '20 row writes send nothing: no status field changed');
                assertTrue(database.starts.length >= 1, 'though the database part was read again');
                database.restore();

                // A late listener gets the next status, equal or not.
                const two = listen(host);
                await writeRow(host, n++);
                await waitFor(() => two.statuses.length === 1, 'a listener added later hears the next status');
                await sleep(SETTLE_MS);
                assertEquals(one.statuses.length, heardBefore, 'which the first listener, with the same status, does not');
                two.unwatch();

                // A stream of changes: at most one run a second, and one after the last change.
                database = countCalls(host, 'databasePart');
                const burstStart = Date.now();
                let lastWrite = 0;
                while (Date.now() - burstStart < 2500) {
                    await writeRow(host, n++);
                    lastWrite = Date.now();
                    await sleep(50);
                }
                await sleep(SETTLE_MS);
                assertTrue(database.starts.length <= 4, `at most one run a second over 4 s (${database.starts.length})`);
                assertTrue(database.starts.some((t) => t >= lastWrite), 'and a run after the last write');
                database.restore();

                // A slow status: never two runs at once, and the newest status heard last.
                database = countCalls(host, 'databasePart', 300);
                const slowStart = Date.now();
                while (Date.now() - slowStart < 2000) {
                    await writeRow(host, n++);
                    await sleep(50);
                }
                await sleep(SETTLE_MS);
                assertEquals(database.maxActive, 1, 'one run at a time');
                database.restore();
                await settled(host, one);

                // A lone change after a quiet second is sent at once.
                await sleep(SETTLE_MS);
                await host.stop();
                const stopped = Date.now();
                await waitFor(() => one.last()?.running === false, 'the listener hears the stop');
                const at = one.at[one.at.length - 1]!;
                assertTrue(at - stopped < 100, `the stop is heard at once (${at - stopped} ms)`);

                await settled(host, one);
                one.unwatch();
            } finally {
                await app.close();
                mesh.close();
            }
        },
    },
];
