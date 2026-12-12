import { promises as fs } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import Database from "better-sqlite3";

import { createBasicCrypto, HASH_SHA256 } from "@hhs3/crypto";
import { KeyStore } from "@hhs3/rhost_node";
import { assertEquals, assertTrue } from "@hhs3/util/dist/test.js";

import { runBin, type Run } from "./run_bin.js";

const hashSuite = createBasicCrypto().hash(HASH_SHA256);

const SOURCE = `CREATE SCHEMA $dev:hhs/user AS (
  TABLE identities (
    keyId string PUB READONLY,
    publicKey string PUB READONLY,
    name string NULL PUB
  ) IDENTITY PROVIDER,
  TABLE caps (
    label string PUB READONLY,
    grantee identity PUB READONLY
  ) CONCURRENT DELETES ALLOW all IF true
);

CREATE SCHEMA $dev:hhs/doc AS (
  TABLE pages (
    title string,
    deleted boolean
  ) ALLOW all IF true,

  -- blocks go away
  TABLE blocks (
    pageId string,
    content string
  ) ALLOW all IF true
);

CREATE CATALOG $dev:editor PARAMS (:admin identity) AS (
  TABLEGROUP user USING SCHEMA $dev:hhs/user
    USING IDENTITIES identities
    WITH ROWS (
      identities (keyId = :admin, publicKey = publicKey(:admin), name = 'Admin'),
      caps (label = 'manager', grantee = :admin)
    ),
  TABLEGROUP doc USING SCHEMA $dev:hhs/doc
    BIND user => user
    USING IDENTITIES user.identities
);
`;

const SAMPLES_100 = `INSERT INTO user.identities (keyId, publicKey, name) VALUES ($alice, publicKey($alice), 'Alice') BY $admin;
INSERT INTO user.caps (label, grantee) VALUES ('writer', $alice) BY $admin;
INSERT INTO doc.pages (title, deleted) VALUES ('Welcome', false) BY $alice;
INSERT INTO doc.blocks (pageId, content) VALUES ('p', 'hello') BY $alice;
`;

const V110 = SOURCE
    .replace('deleted boolean', 'deleted boolean,\n    summary string NULL')
    .replace('PARAMS (:admin identity)', 'PARAMS (:admin identity, :moderator identity)');

const SAMPLES_110 = `INSERT INTO doc.pages (title, deleted, summary) VALUES ('Notes', false, 'hi') BY $alice;\n`;

const V101 = SOURCE.replace('deleted boolean', 'deleted boolean,\n    tag string NULL');

const SAMPLES_101 = `INSERT INTO doc.pages (title, deleted, tag) VALUES ('Patch', false, 'p') BY $alice;\n`;

function titles(path: string): string[] {
    const db = new Database(path, { readonly: true, fileMustExist: true });
    try {
        return (db.prepare('SELECT title FROM doc_pages').all() as { title: string }[]).map((r) => r.title).sort();
    } finally {
        db.close();
    }
}

function columns(path: string, table: string): string[] {
    const db = new Database(path, { readonly: true, fileMustExist: true });
    try {
        return (db.prepare(`PRAGMA table_info(${table})`).all() as { name: string }[]).map((r) => r.name);
    } finally {
        db.close();
    }
}

function hasTable(path: string, table: string): boolean {
    const db = new Database(path, { readonly: true, fileMustExist: true });
    try {
        return db.prepare("SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?").get(table) !== undefined;
    } finally {
        db.close();
    }
}

const exists = (path: string) => fs.access(path).then(() => true, () => false);

export const stageTests = [
    {
        name: '[RDB_TOOLS59] rpack stage replays a released folder with no key, stages a version through a merge, and refuses a bad sample row',
        invoke: async () => {
            const dir = await fs.mkdtemp(join(tmpdir(), 'rpack-stage-'));
            try {
                const keystore = join(dir, 'user-keys.json');
                const keys = await KeyStore.open(keystore, hashSuite);
                await keys.create('dev', 'pw');
                const repo = join(dir, 'editor');
                await fs.mkdir(repo);
                const folder = (version: string, at = repo) => join(at, 'work', version);
                const rpack = (args: string[], input?: string, at = repo) => runBin('rpack', ['-C', at, '--keystore', keystore, ...args], input);
                const read = (path: string) => fs.readFile(join(repo, path), 'utf8');
                const ok = (run: Run, what: string) => assertEquals(run.code, 0, `${what} (${run.stdout}${run.stderr})`);
                const release = async (version: string, source: string, samples: string) => {
                    ok(await rpack(['new', version]), `new ${version}`);
                    await fs.writeFile(join(folder(version), 'target-catalog.sql'), source);
                    await fs.writeFile(join(folder(version), 'test-data.sql'), samples);
                    ok(await rpack(['release', '--passphrase-stdin'], 'pw\n', folder(version)), `release ${version}`);
                };

                ok(await rpack(['init', 'editor', '--key', 'dev']), 'init');
                await release('1.0.0', SOURCE, SAMPLES_100);
                await release('1.1.0', V110, SAMPLES_110);
                await release('1.0.1', V101, SAMPLES_101);

                const staged = await rpack(['stage'], undefined, folder('1.1.0'));
                ok(staged, 'stage 1.1.0 with no passphrase');
                assertTrue(staged.stdout.startsWith('staged editor-1.1.0-') && staged.stdout.includes('1.0.0, 1.1.0'),
                    `replays both releases (${staged.stdout})`);
                const app = join(folder('1.1.0'), 'stage');
                const data = join(app, 'hosts', 'default', 'db', 'data.sqlite');
                const status = await runBin('rhost', ['--app', app, 'status']);
                ok(status, 'status');
                assertTrue(status.stdout.includes('host      default') && status.stdout.includes('deployed  1.1.0'), `deployed 1.1.0 (${status.stdout})`);
                assertEquals(titles(data).join(','), 'Notes,Welcome', "the rows from each release's folder");
                assertTrue(columns(data, 'doc_pages').includes('summary'), 'in 1.1.0\'s shape');
                assertTrue(hasTable(data, 'doc_blocks'), 'blocks is still there');
                const standIns = await KeyStore.open(join(app, 'keys.json'), hashSuite);
                assertEquals(standIns.list().map((k) => k.label).sort().join(','), 'admin,alice', 'stand-in keys');
                const appConfig = JSON.parse(await fs.readFile(join(app, 'app.json'), 'utf8')) as Record<string, any>;
                assertEquals(appConfig['keystore'], 'keys.json', "the app signs with the stand-ins' keystore");
                assertEquals(appConfig['params'].moderator, '$me', 'the new param is set');
                assertTrue(appConfig['sync'] === undefined && appConfig['identity'] === undefined, `app.json has no host settings (${JSON.stringify(appConfig)})`);
                const record = JSON.parse(await fs.readFile(join(app, 'hosts', 'default', 'host.json'), 'utf8')) as Record<string, any>;
                assertTrue(record['key'].label === 'admin' && record['key'].keyId === standIns.resolveRecord('admin').keyId
                    && record['key'].passphrase === undefined, `the host signs as admin, with no passphrase (${JSON.stringify(record['key'])})`);
                assertEquals(JSON.stringify(record['mesh']), '{"scope":"localhost"}', 'and meshes on localhost by default');

                await fs.writeFile(join(app, 'marker'), 'keep');
                ok(await rpack(['stage'], undefined, folder('1.1.0')), 'stage again');
                assertEquals(await exists(join(app, 'marker')), false, 'stage always rebuilds');

                const before = (await fs.readdir(join(repo, 'releases'))).sort();
                ok(await rpack(['new', '2.0.0']), 'new 2.0.0');
                const merged = await read('work/2.0.0/target-catalog.sql');
                assertTrue(merged.includes('summary string NULL') && merged.includes('tag string NULL'), 'the merge keeps both lines\' columns');
                await fs.writeFile(join(folder('2.0.0'), 'target-catalog.sql'), merged.replace(/\n\n  -- blocks go away\n  TABLE blocks \([\s\S]*?IF true/, ''));

                const stagingJson = join(folder('2.0.0'), 'staging.json');
                await fs.writeFile(stagingJson, '{ "mesh": { "scope": "localhost" }, "identity": { "key": "admin" } }\n');
                const unknownField = await rpack(['stage', '--passphrase-stdin'], 'pw\n', folder('2.0.0'));
                assertTrue(unknownField.code === 1 && unknownField.stderr.includes("staging.json: 'identity' is not a known field"),
                    `staging.json is strict (${unknownField.stderr})`);
                await fs.writeFile(stagingJson, '{ "mesh": { "scope": "localhost", "allow": ["user.identities.keyId"] } }\n');
                const nestedAllow = await rpack(['stage', '--passphrase-stdin'], 'pw\n', folder('2.0.0'));
                assertTrue(nestedAllow.code === 1 && nestedAllow.stderr.includes('mesh.allow is not a known field'),
                    `allow is not a mesh setting (${nestedAllow.stderr})`);
                await fs.writeFile(stagingJson, '{ "params": { "nope": 1 } }\n');
                const undeclared = await rpack(['stage', '--passphrase-stdin'], 'pw\n', folder('2.0.0'));
                assertTrue(undeclared.code === 1 && undeclared.stderr.includes("staging.json sets :nope, which 2.0.0 doesn't declare"),
                    `a param the release doesn't declare (${undeclared.stderr})`);
                await fs.writeFile(stagingJson, JSON.stringify({
                    mesh: { scope: 'localhost', transports: { ws: { listen: 'ws://127.0.0.1:7600' } } },
                    allow: ['user.identities.keyId'],
                }) + '\n');

                const next = await rpack(['stage', '--passphrase-stdin'], 'pw\n', folder('2.0.0'));
                ok(next, 'stage 2.0.0');
                assertTrue(next.stdout.startsWith('staged 2.0.0 as it would be released in work/2.0.0/stage/'), `names the folder (${next.stdout})`);
                assertTrue(next.stdout.includes('blocks:') && next.stdout.includes('gone'), `the dropped table's rows are gone (${next.stdout})`);
                assertEquals((await fs.readdir(join(repo, 'releases'))).sort().join(','), before.join(','), 'nothing was released');
                const nextApp = join(folder('2.0.0'), 'stage');
                const shipped = await fs.readdir(join(nextApp, 'catalogs'));
                assertTrue(shipped.some((f) => f.startsWith('editor-2.0.0-')), `the planned file is in the staging app (${shipped.join(', ')})`);
                const nextConfig = JSON.parse(await fs.readFile(join(nextApp, 'app.json'), 'utf8')) as Record<string, unknown>;
                assertEquals(JSON.stringify(nextConfig['allow']), '["user.identities.keyId"]', "staging.json's allow goes to app.json");
                const nextRecord = JSON.parse(await fs.readFile(join(nextApp, 'hosts', 'default', 'host.json'), 'utf8')) as Record<string, unknown>;
                assertEquals(JSON.stringify(nextRecord['mesh']), '{"scope":"localhost","transports":{"ws":{"listen":"ws://127.0.0.1:7600"}}}', 'and its mesh to host.json');
                const nextData = join(nextApp, 'hosts', 'default', 'db', 'data.sqlite');
                assertEquals(hasTable(nextData, 'doc_blocks'), false, 'blocks is dropped');
                assertEquals(titles(nextData).join(','), 'Notes,Patch,Welcome', 'the merge kept every line\'s rows');

                const fresh = join(dir, 'fresh');
                await fs.mkdir(fresh);
                const freshPack = (args: string[], input?: string, at = fresh) => runBin('rpack', ['-C', at, '--keystore', keystore, ...args], input);
                ok(await freshPack(['init', 'editor', '--key', 'dev']), 'fresh init');
                ok(await freshPack(['new', '1.0.0']), 'fresh new');
                await fs.writeFile(join(folder('1.0.0', fresh), 'target-catalog.sql'), SOURCE);
                const first = await freshPack(['stage'], undefined, folder('1.0.0', fresh));
                ok(first, 'stage before any release');
                assertTrue(first.stdout.startsWith('staged 1.0.0 as it would be released'), `no passphrase was needed (${first.stdout}${first.stderr})`);

                await fs.writeFile(join(folder('1.0.0', fresh), 'test-data.sql'), '-- not a row\nCREATE SCHEMA nope BY $dev AS (TABLE t (v string));\n');
                ok(await freshPack(['release', '--passphrase-stdin'], 'pw\n', folder('1.0.0', fresh)), 'release with a bad sample');
                const refused = await freshPack(['stage'], undefined, folder('1.0.0', fresh));
                assertEquals(refused.code, 1, `a bad sample fails (${refused.stdout}${refused.stderr})`);
                assertTrue(refused.stderr.includes('test-data.sql:2:'), `with its file and line (${refused.stderr})`);
                const left = await fs.readdir(folder('1.0.0', fresh));
                assertTrue(left.includes('stage') && !left.some((n) => n.startsWith('.stage.')),
                    `the failed stage kept the previous one and left nothing of its own (${left.join(', ')})`);
            } finally {
                await fs.rm(dir, { recursive: true, force: true });
            }
        },
    },
    {
        name: "[RDB_TOOLS78] rpack stage of a first release takes a source that writes the repository's key by its id, whole or by its start, as it takes $dev",
        invoke: async () => {
            const dir = await fs.mkdtemp(join(tmpdir(), 'rpack-stage-id-'));
            try {
                const keystore = join(dir, 'user-keys.json');
                const keys = await KeyStore.open(keystore, hashSuite);
                const devId = (await keys.create('dev', 'pw')).keyId;
                const ok = (run: Run, what: string) => assertEquals(run.code, 0, `${what} (${run.stdout}${run.stderr})`);
                // A fresh repository, its first version written with `source`, staged before any release
                const staged = async (name: string, source: string) => {
                    const repo = join(dir, name);
                    await fs.mkdir(repo);
                    const rpack = (args: string[], at = repo) => runBin('rpack', ['-C', at, '--keystore', keystore, ...args]);
                    ok(await rpack(['init', 'editor', '--key', 'dev']), `${name}: init`);
                    ok(await rpack(['new', '1.0.0']), `${name}: new`);
                    const folder = join(repo, 'work', '1.0.0');
                    await fs.writeFile(join(folder, 'target-catalog.sql'), source);
                    const run = await rpack(['stage'], folder);
                    ok(run, `${name}: stage before any release`);
                    return run.stdout;
                };
                const byName = await staged('by-name', SOURCE);
                assertTrue(byName.startsWith('staged 1.0.0 as it would be released') && /doc\s+created/.test(byName) && /user\s+created/.test(byName),
                    `$dev stages and deploys both groups (${byName})`);
                const prefix = `#${devId.slice(0, 8)}`;
                const byId = (id: string) => SOURCE.split('$dev:').join(`${id}:`);
                assertEquals(await staged('by-prefix', byId(prefix)), byName, 'by the start of the key id, it stages as $dev does');
                assertEquals(await staged('by-whole-id', byId(`#${devId}`)), byName, 'and by the whole id');
                assertEquals(await staged('in-using', SOURCE.split('USING SCHEMA $dev:').join(`USING SCHEMA ${prefix}:`)), byName,
                    'and by the id in a USING SCHEMA only');
            } finally {
                await fs.rm(dir, { recursive: true, force: true });
            }
        },
    },
    {
        name: "[RDB_TOOLS79] rpack stage of a first release that imports a schema the catalog's own key signed: the release describes the source, and its group is deployed",
        invoke: async () => {
            const dir = await fs.mkdtemp(join(tmpdir(), 'rpack-stage-own-import-'));
            try {
                const keystore = join(dir, 'user-keys.json');
                const keys = await KeyStore.open(keystore, hashSuite);
                await keys.create('dev', 'pw');
                const registry = join(dir, 'registry');
                const thing = join(dir, 'thing');
                const app = join(dir, 'app');
                await fs.mkdir(thing);
                await fs.mkdir(app);
                const ok = (run: Run, what: string) => assertEquals(run.code, 0, `${what} (${run.stdout}${run.stderr})`);
                const rpack = (at: string, args: string[], input?: string) => runBin('rpack', ['-C', at, '--keystore', keystore, ...args], input);

                // dev's thing, as rpack new writes it, released and published
                ok(await rpack(thing, ['init', '--schema', 'thing', '--key', 'dev']), 'init the schema repository');
                ok(await rpack(thing, ['new', '1.0.0']), 'new thing 1.0.0');
                ok(await rpack(join(thing, 'work', '1.0.0'), ['release', '--passphrase-stdin'], 'pw\n'), 'release thing 1.0.0');
                ok(await rpack(thing, ['publish', '--registry', registry]), 'publish thing');

                // A catalog under the same key that imports it, staged before its first release
                ok(await rpack(app, ['init', 'app', '--key', 'dev']), 'init the catalog');
                ok(await rpack(app, ['new', '1.0.0']), 'new app 1.0.0');
                const folder = join(app, 'work', '1.0.0');
                ok(await rpack(folder, ['import', 'dev:thing', '1.0.0', '--registry', registry]), 'import dev:thing');
                await fs.writeFile(join(folder, 'target-catalog.sql'),
                    "IMPORT SCHEMA $dev:thing VERSION '1.0.0';\n\nCREATE CATALOG $dev:app AS (\n  TABLEGROUP main USING SCHEMA $dev:thing\n);\n");
                const staged = await rpack(folder, ['stage']);
                ok(staged, 'stage before the first release');
                assertTrue(staged.stdout.startsWith('staged 1.0.0 as it would be released') && /main\s+created/.test(staged.stdout),
                    `the release describes the source, and its group is deployed (${staged.stdout})`);
            } finally {
                await fs.rm(dir, { recursive: true, force: true });
            }
        },
    },
    {
        name: '[RDB_TOOLS75] an imported schema, staged with its rows over four releases: adopted as it is, forked with a required column dropped, restored with a backfill, and merged back',
        invoke: async () => {
            const dir = await fs.mkdtemp(join(tmpdir(), 'rpack-fork-'));
            try {
                const keystore = join(dir, 'user-keys.json');
                const keys = await KeyStore.open(keystore, hashSuite);
                await keys.create('dev', 'pw');
                await keys.create('lib', 'pw');
                const registry = join(dir, 'registry');
                const chat = join(dir, 'chat');
                const server = join(dir, 'server');
                await fs.mkdir(chat);
                await fs.mkdir(server);
                const ok = (run: Run, what: string) => assertEquals(run.code, 0, `${what} (${run.stdout}${run.stderr})`);
                const rpack = (at: string, args: string[], input?: string) => runBin('rpack', ['-C', at, '--keystore', keystore, ...args], input);
                const folder = (version: string) => join(server, 'work', version);

                // mb/chat, signed by its author, with a column every message must have
                ok(await rpack(chat, ['init', '--schema', 'mb/chat', '--key', 'lib']), 'init the schema repository');
                ok(await rpack(chat, ['new', '1.2.2']), 'new mb/chat 1.2.2');
                await fs.writeFile(join(chat, 'work', '1.2.2', 'target-schema.sql'),
                    'CREATE SCHEMA $me:mb/chat AS (\n  TABLE messages (\n    body string,\n    kind string\n  ) ALLOW all IF true\n);\n');
                ok(await rpack(join(chat, 'work', '1.2.2'), ['release', '--passphrase-stdin'], 'pw\n'), 'release mb/chat 1.2.2');
                ok(await rpack(chat, ['publish', '--registry', registry]), 'publish mb/chat');

                // The catalog: one release per step, each with a row written under it
                // The schema is its author's, `$lib:mb/chat`, and the catalog's fork of it is the catalog's own, `$dev:sb/chat`.
                // The group runs the one it names.
                const source = (rules?: string) => `IMPORT SCHEMA $lib:mb/chat VERSION '1.2.2';\n\n`
                    + (rules === undefined ? '' : `ALTER SCHEMA $lib:mb/chat FORK TO $dev:sb/chat AS (\n  ${rules}\n);\n\n`)
                    + `CREATE CATALOG $dev:chat_server AS (\n  TABLEGROUP chat USING SCHEMA ${rules === undefined ? '$lib:mb/chat' : '$dev:sb/chat'}\n);\n`;
                const FLAGGED = 'ADD COLUMN messages.flagged boolean DEFAULT false';
                const release = async (version: string, text: string, samples: string) => {
                    ok(await rpack(server, ['new', version]), `new ${version}`);
                    if (version === '1.0.0') {
                        // `lib` is a key of this keystore, so its label names it for the project with no key id to give
                        ok(await rpack(server, ['publisher', 'add', 'lib']), 'rpack publisher add lib');
                        ok(await rpack(folder(version), ['import', 'lib:mb/chat', '--registry', registry]), 'import lib:mb/chat');
                    }
                    await fs.writeFile(join(folder(version), 'target-catalog.sql'), text);
                    await fs.writeFile(join(folder(version), 'test-data.sql'), samples);
                    const released = await rpack(folder(version), ['release', '--passphrase-stdin'], 'pw\n');
                    ok(released, `release ${version}`);
                };
                ok(await rpack(server, ['init', 'chat_server', '--key', 'dev']), 'init the catalog');
                await release('1.0.0', source(), "INSERT INTO chat.messages (body, kind) VALUES ('first', 'text');\n");
                await release('1.1.0', source(`DROP COLUMN messages.kind,\n  ${FLAGGED}`), "INSERT INTO chat.messages (body) VALUES ('second');\n");
                await release('1.2.0', source(`RESTORE COLUMN messages.kind BACKFILL 'note',\n  ${FLAGGED}`), "INSERT INTO chat.messages (body, kind) VALUES ('third', 'text');\n");
                await release('1.3.0', source(), "INSERT INTO chat.messages (body, kind) VALUES ('fourth', 'text');\n");

                // Stages a released version, and reads the messages a host has after deploying up to it
                const staged = async (version: string) => {
                    const run = await rpack(folder(version), ['stage']);
                    ok(run, `stage ${version}`);
                    const data = join(folder(version), 'stage', 'hosts', 'default', 'db', 'data.sqlite');
                    const db = new Database(data, { readonly: true, fileMustExist: true });
                    try {
                        const rows = db.prepare('SELECT * FROM chat_messages ORDER BY body').all() as Record<string, unknown>[];
                        return { columns: columns(data, 'chat_messages'), rows: Object.fromEntries(rows.map((r) => [r['body'] as string, r])) };
                    } finally {
                        db.close();
                    }
                };

                // On the fork, the column is gone, and a message is written without it
                const forked = await staged('1.1.0');
                assertTrue(forked.columns.includes('flagged') && !forked.columns.includes('kind'), `the fork's shape: its own column, and no kind (${forked.columns.join(', ')})`);
                assertEquals(Object.keys(forked.rows).sort().join(','), 'first,second', 'both messages are there');

                // The fork restores it: the value it held is back, and the message written meanwhile reads the backfill
                const restored = await staged('1.2.0');
                assertTrue(restored.columns.includes('kind') && restored.columns.includes('flagged'), `kind is back beside the fork's column (${restored.columns.join(', ')})`);
                assertEquals(restored.rows['first']!['kind'], 'text', 'the message from before the drop has the value it held');
                assertEquals(restored.rows['second']!['kind'], 'note', 'the message written while the column was gone reads the backfill');
                assertEquals(restored.rows['third']!['kind'], 'text', 'and a new message has its own');

                // Merged back: the schema is mb/chat's again, and the backfill is still read
                const merged = await staged('1.3.0');
                assertTrue(merged.columns.includes('kind') && !merged.columns.includes('flagged'), `upstream's shape: the fork's column is gone (${merged.columns.join(', ')})`);
                assertEquals(['first', 'second', 'third', 'fourth'].map((body) => merged.rows[body]?.['kind']).join(','), 'text,note,text,text',
                    'every message keeps its kind, and the one the fork left without a value still reads the backfill');
                const status = await runBin('rhost', ['--app', join(folder('1.3.0'), 'stage'), 'status']);
                assertTrue(status.stdout.includes('deployed  1.3.0'), `the host deployed all four releases (${status.stdout})`);

                // The release files say which line the schema is on
                const fileOf = async (version: string) => join(server, 'releases', (await fs.readdir(join(server, 'releases'))).filter((n) => n.includes(`-${version}-`))[0]!);
                const onFork = await rpack(server, ['verify', await fileOf('1.2.0')]);
                assertTrue(onFork.stdout.includes('schema   $dev:sb/chat 1.2.4, on $lib:mb/chat 1.2.2 ') && onFork.stdout.startsWith('release  $dev:chat_server 1.2.0 '),
                    `verify shows the fork by its name and what it is on, each key by the keystore's label (${onFork.stdout}${onFork.stderr})`);
                const inspected = await rpack(server, ['inspect', await fileOf('1.2.0')]);
                assertTrue(inspected.code === 0 && /1\.2\.3\s+\$dev:sb\/chat\s+[0-9a-f]{8}\s+discarded/.test(inspected.stdout)
                    && /1\.2\.4\s+\$dev:sb\/chat\s+[0-9a-f]{8}\s+base 1\.2\.2, pinned/.test(inspected.stdout) && /1\.2\.2\s+\$lib:mb\/chat\s+[0-9a-f]{8}/.test(inspected.stdout),
                    `rpack inspect lists the schema's entries, the fork's too (${inspected.stdout}${inspected.stderr})`);
                const back = await rpack(server, ['verify', await fileOf('1.3.0')]);
                assertTrue(back.stdout.includes('schema   $lib:mb/chat 1.2.2 '), `and the schema on its own line again after the merge (${back.stdout}${back.stderr})`);
                // With no keystore to read, the repository's publishers still name the keys in it...
                const noKeys = join(dir, 'missing', 'keys.json');
                const inRepo = await runBin('rpack', ['-C', server, '--keystore', noKeys, 'verify', await fileOf('1.3.0')]);
                assertTrue(inRepo.code === 0 && inRepo.stdout.includes('schema   $lib:mb/chat 1.2.2 '), `verify needs no keystore (${inRepo.stdout}${inRepo.stderr})`);
                // ...and outside it, with no names at all, a key is shown by the start of its id
                const bare = await runBin('rpack', ['-C', dir, '--keystore', noKeys, 'verify', await fileOf('1.3.0')]);
                assertTrue(bare.code === 0 && /schema   #\S{8}:mb\/chat 1\.2\.2 /.test(bare.stdout), `nor any name (${bare.stdout}${bare.stderr})`);
            } finally {
                await fs.rm(dir, { recursive: true, force: true });
            }
        },
    },
];
