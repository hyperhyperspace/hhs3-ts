import { promises as fs } from "node:fs";
import { createServer } from "node:http";
import type { AddressInfo } from "node:net";
import { homedir, tmpdir } from "node:os";
import { basename, join, resolve } from "node:path";

import { createBasicCrypto, HASH_SHA256 } from "@hhs3/crypto";
import { initApp, KeyStore } from "@hhs3/rhost_node";
import { hexOf, HttpRegistry } from "@hhs3/rpack";
import { assertEquals, assertTrue } from "@hhs3/util/dist/test.js";

import { NodeProject } from "../src/rpack/node_project.js";
import {
    defaultRegistryDir, registryFolder, registryReader, resolveRegistryLocation, type RegistryLocation,
} from "../src/rpack/registry_location.js";
import { runBin, type Run } from "./run_bin.js";

const hashSuite = createBasicCrypto().hash(HASH_SHA256);

// The folder a registry has for the one package of `keyId` at `path`: the key's
// id, the path, and the id of the schema or the catalog, the ids in hex.
async function packageFolder(registry: string, keyId: string, path: string): Promise<string> {
    const at = join(registry, hexOf(keyId), ...path.split('/'));
    const objects = (await fs.readdir(at)).filter((name) => /^[0-9a-f]{16,}$/.test(name));
    if (objects.length !== 1) throw new Error(`${at} holds ${objects.length} packages`);
    return join(at, objects[0]!);
}
// The same, from the registry's root: what its index and its messages say.
const inRegistry = (registry: string, folder: string) => folder.slice(registry.length + 1);

const SOURCE = `-- The editor app.

CREATE SCHEMA $dev:hhs/user AS (
  TABLE identities (
    keyId string PUB READONLY,
    publicKey string PUB READONLY,
    name string NULL PUB
  ) IDENTITY PROVIDER,

  TABLE caps (
    label string PUB READONLY,
    grantee identity PUB READONLY
  ) CONCURRENT DELETES
    ALLOW insert IF EXISTS (caps AS c WHERE c.label = 'manager' AND c.grantee = $author)
);

CREATE SCHEMA $dev:hhs/doc AS (
  -- the pages of a document
  TABLE pages (
    title string,
    deleted boolean
  ) ALLOW all IF EXISTS (user.caps WHERE user.caps.label = 'writer' AND user.caps.grantee = $author)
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

const ok = (run: Run, what: string) => assertEquals(run.code, 0, `${what} (${run.stdout}${run.stderr})`);

// Runs `fn` with an environment variable set, or unset when `value` is
// undefined, and puts back what it was.
async function withEnv<T>(name: string, value: string | undefined, fn: () => Promise<T>): Promise<T> {
    const before = process.env[name];
    if (value === undefined) delete process.env[name];
    else process.env[name] = value;
    try {
        return await fn();
    } finally {
        if (before === undefined) delete process.env[name];
        else process.env[name] = before;
    }
}

type ServedFolder = { url: string; requests: string[]; close: () => Promise<void> };

// Serves a folder's files over HTTP on this machine under `mount`, as a static
// host does: a file's bytes, and 404 for a folder or anything that isn't there.
// `requests` gets the path of every request.
async function serveFolder(dir: string, mount: string): Promise<ServedFolder> {
    const requests: string[] = [];
    const server = createServer((req, res) => {
        const path = decodeURIComponent(new URL(req.url ?? '/', 'http://localhost').pathname);
        requests.push(path);
        const inside = path.startsWith(mount) ? path.slice(mount.length).split('/') : undefined;
        if (inside === undefined || inside.some((part) => part === '' || part === '..')) {
            res.writeHead(404).end();
            return;
        }
        fs.readFile(join(dir, ...inside)).then(
            (data) => { res.writeHead(200).end(data); },
            () => { res.writeHead(404).end(); },
        );
    });
    await new Promise<void>((done) => { server.listen(0, '127.0.0.1', done); });
    const { port } = server.address() as AddressInfo;
    return {
        url: `http://127.0.0.1:${port}${mount}`,
        requests,
        close: () => new Promise<void>((done) => {
            server.closeAllConnections();
            server.close(() => { done(); });
        }),
    };
}

// A URL on this machine that nothing listens at.
async function deadUrl(): Promise<string> {
    const served = await serveFolder(tmpdir(), '/');
    await served.close();
    return served.url;
}

// What only a registry given as a URL has to answer for, run by the round trip
// once it has published a schema (hhs/comments) and a catalog (blog) into
// `registry`, which `served` serves.
async function urlRegistryChecks(at: { dir: string; keystore: string; registry: string; served: ServedFolder; schemaRepo: string; dev: string }): Promise<void> {
    const { dir, keystore, registry, served, dev } = at;
    const rpackAt = (repo: string, args: string[], cwd = repo) => runBin('rpack', ['-C', cwd, '--keystore', keystore, ...args]);
    const failsWith = (run: Run, message: string, what: string) => {
        assertEquals(run.code, 1, `${what} fails (${run.stdout}${run.stderr})`);
        assertTrue(run.stderr.includes(message), `${what} says why (${run.stderr})`);
    };

    assertTrue(served.requests.includes('/registry/index.json') && served.requests.some((path) => path.startsWith(`/registry/${hexOf(dev)}/hhs/comments/`)),
        `rpack import read the index and the schema from the server (${served.requests.join(' ')})`);

    // publish and index write, so they refuse a URL and say what named it
    failsWith(await rpackAt(at.schemaRepo, ['publish', '--registry', served.url]),
        `rpack publish writes into a folder, and --registry is a URL (${served.url}): pass --registry <dir>`, 'rpack publish to a URL');
    failsWith(await withEnv('HHS_REGISTRY', served.url, () => rpackAt(at.schemaRepo, ['index'])),
        `rpack index writes into a folder, and $HHS_REGISTRY is a URL (${served.url}): pass --registry <dir>`, 'rpack index of a URL');

    // $HHS_REGISTRY may be a URL, and so may rpack.json's registry
    const stall = join(dir, 'stall');
    await fs.mkdir(stall);
    const work = join(stall, 'work', '1.0.0');
    ok(await rpackAt(stall, ['init', 'stall', '--key', 'dev']), 'rpack init stall');
    ok(await rpackAt(stall, ['new', '1.0.0']), 'rpack new 1.0.0 in stall');
    ok(await withEnv('HHS_REGISTRY', served.url, () => rpackAt(stall, ['import', 'dev:hhs/comments'], work)), 'rpack import with a URL in $HHS_REGISTRY');
    const imported = (await fs.readdir(join(stall, 'imports'))).filter((name) => name.endsWith('.rpack'));
    assertEquals(imported.length, 1, `one schema release in imports/ (${imported.join(', ')})`);
    assertTrue(imported[0]!.startsWith('dev_hhs_comments-1.0.0-'), `named by the label of its key and its path (${imported[0]})`);
    const commentsFolder = await packageFolder(registry, dev, 'hhs/comments');
    assertEquals(await fs.readFile(join(stall, 'imports', imported[0]!), 'utf8'), await fs.readFile(join(commentsFolder, imported[0]!.replace('dev_hhs_', '')), 'utf8'),
        "imports/ holds the registry's file");
    const config = JSON.parse(await fs.readFile(join(stall, 'rpack.json'), 'utf8'));
    await fs.writeFile(join(stall, 'rpack.json'), JSON.stringify({ ...config, registry: served.url }, undefined, 2) + '\n');
    const before = served.requests.length;
    ok(await withEnv('HHS_REGISTRY', undefined, () => rpackAt(stall, ['import', '$dev:hhs/comments', '1.0.0'], work)), "rpack import with a URL in rpack.json's registry");
    assertTrue(served.requests.length > before, 'which read the server again');
    failsWith(await withEnv('HHS_REGISTRY', undefined, () => rpackAt(stall, ['publish'])),
        `rpack publish writes into a folder, and rpack.json is a URL (${served.url}): pass --registry <dir>`, "rpack publish with a URL in rpack.json's registry");

    // A URL with no registry at it, one that is not a folder's, and one nothing listens at
    failsWith(await rpackAt(stall, ['import', 'dev:hhs/comments', '--registry', `${served.url}elsewhere/`], work),
        `${served.url}elsewhere/index.json: there is no registry index here`, 'rpack import from a URL with no registry');
    failsWith(await rpackAt(stall, ['import', 'dev:hhs/comments', '--registry', `${served.url}?tab=1`], work),
        "--registry: a registry's URL is the folder it is served at", 'rpack import from a URL with a query');
    const dead = await deadUrl();
    failsWith(await rpackAt(stall, ['import', 'dev:hhs/comments', '--registry', dead], work), `${dead}index.json: fetch failed`, 'rpack import from a URL nothing listens at');
    // A name says whose it is: a path alone is refused, and so is a label the keystore lacks
    failsWith(await rpackAt(stall, ['import', 'hhs/comments', '--registry', served.url], work), "'hhs/comments' is not a name: a name says whose it is, as in $label:hhs/comments", 'rpack import of a path with no key');
    failsWith(await rpackAt(stall, ['import', 'nobody:hhs/comments', '--registry', served.url], work), '$nobody names no key here', 'rpack import under a name nobody gave');
    // ...and a key needs no label: the start of its id finds it among the registry's keys
    ok(await rpackAt(stall, ['import', `#${dev.slice(0, 12)}:hhs/comments`, '1.0.0', '--registry', served.url], work), 'rpack import by the start of the key id');
    const noApp = join(dir, 'no-app');
    failsWith(await runBin('rhost', ['--app', noApp, 'init', '--catalog', `#${dev.slice(0, 12)}:blog`, '--registry', dead, '--param', 'admin=$me']),
        `${dead}index.json: fetch failed`, 'rhost init --catalog from a URL nothing listens at');
    assertEquals(await fs.access(join(noApp, 'app.json')).then(() => true, () => false), false, 'and it initializes nothing');
}

// The round trip through a registry: a schema and a catalog are published into
// its folder, and rpack import, rhost init --catalog and rhost update --pull
// read it. Given 'folder' they read the folder; given 'http', a URL a server
// here serves it at.
async function registryRoundTrip(readVia: 'folder' | 'http'): Promise<void> {
    const dir = await fs.mkdtemp(join(tmpdir(), 'rpack-comp-'));
    let served: ServedFolder | undefined;
    try {
        const keystore = join(dir, 'user-keys.json');
        const keys = await KeyStore.open(keystore, hashSuite);
        const dev = (await keys.create('dev', 'pw')).keyId;
        await keys.create('me', 'pw');

        const registry = join(dir, 'registry');
        // What the commands that read are given: the folder, or a URL it is served at
        if (readVia === 'http') served = await serveFolder(registry, '/registry/');
        const readFrom = served?.url ?? registry;
        const schemaRepo = join(dir, 'comments');
        const catRepo = join(dir, 'blog');
        await fs.mkdir(schemaRepo);
        await fs.mkdir(catRepo);

        const rpackSchema = (args: string[], at = schemaRepo, input?: string) => runBin('rpack', ['-C', at, '--keystore', keystore, ...args], input);
        const rpackCat = (args: string[], input?: string, at = catRepo) => runBin('rpack', ['-C', at, '--keystore', keystore, ...args], input);

        // 1. Schema repo: init --schema, new 1.0.0, stage refusal, release, publish
        ok(await rpackSchema(['init', '--schema', 'hhs/comments', '--key', 'dev']), 'rpack init --schema');
        ok(await rpackSchema(['new', '1.0.0']), 'rpack new 1.0.0 in schema repo');
        const stageRefusal = await rpackSchema(['stage'], join(schemaRepo, 'work', '1.0.0'));
        assertEquals(stageRefusal.code, 1, 'rpack stage in schema repo fails');
        assertTrue(stageRefusal.stderr.includes('a schema pack has no catalog'), `stage refusal message (${stageRefusal.stderr})`);

        const comments100 = `CREATE SCHEMA $me:hhs/comments PARAMS (:maxLen integer DEFAULT 200) AS (
  TABLE comments (
    targetId string READONLY REFERENCES target.items,
    body string PUB,
    len integer READONLY
  ) ALLOW insert IF comments.len <= :maxLen
);
`;
        await fs.writeFile(join(schemaRepo, 'work', '1.0.0', 'target-schema.sql'), comments100);
        ok(await rpackSchema(['release', '--passphrase-stdin'], join(schemaRepo, 'work', '1.0.0'), 'pw\n'), 'release of schema 1.0.0, signed by its key');
        ok(await rpackSchema(['publish', '--registry', registry]), 'publish schema 1.0.0');

        // 2. Catalog repo: init, new 1.0.0, import hhs/comments, release, publish
        ok(await rpackCat(['init', 'blog', '--key', 'dev']), 'rpack init blog');
        ok(await rpackCat(['new', '1.0.0']), 'rpack new 1.0.0 in blog');
        // the schema is named with its key: `dev` is the keystore's label for it (a shell would expand a `$`)
        ok(await rpackCat(['import', 'dev:hhs/comments', '--registry', readFrom], undefined, join(catRepo, 'work', '1.0.0')),
            'rpack import dev:hhs/comments');
        const imported = await fs.readFile(join(catRepo, 'work', '1.0.0', 'target-catalog.sql'), 'utf8');
        assertTrue(imported.includes("IMPORT SCHEMA $dev:hhs/comments VERSION '1.0.0';"), `the import is written with the key's label (${imported})`);
        const locked = JSON.parse(await fs.readFile(join(catRepo, 'rpack.json'), 'utf8')) as { imports?: { [name: string]: unknown } };
        assertEquals(await fs.readFile(join(catRepo, 'publishers.json'), 'utf8'), `{\n  "dev": "${dev}"\n}\n`, "publishers.json has the repository's own key under its label, from rpack init");
        assertEquals(Object.keys(locked.imports ?? {}).join(','), '$dev:hhs/comments', 'and rpack.json locks the import by its name');

        const blog100 = `IMPORT SCHEMA $me:hhs/comments VERSION '1.0.0';

CREATE SCHEMA $dev:blog/user AS (
  TABLE identities (
    keyId string PUB READONLY,
    publicKey string PUB READONLY,
    name string NULL PUB
  ) IDENTITY PROVIDER
);

CREATE SCHEMA $dev:blog/posts AS (
  TABLE articles (
    title string PUB
  )
);

CREATE CATALOG $dev:blog PARAMS (:admin identity) AS (
  TABLEGROUP user USING SCHEMA $dev:blog/user
    USING IDENTITIES identities
    WITH ROWS (
      identities (keyId = :admin, publicKey = publicKey(:admin), name = 'Admin')
    ),
  TABLEGROUP posts USING SCHEMA $dev:blog/posts
    BIND user => user
    USING IDENTITIES user.identities,
  TABLEGROUP post_comments USING SCHEMA $dev:hhs/comments
    BIND user => user, target => posts (items => articles)
    USING IDENTITIES user.identities
    WITH PARAMS (:maxLen = 500)
);
`;
        await fs.writeFile(join(catRepo, 'work', '1.0.0', 'target-catalog.sql'), blog100);
        ok(await rpackCat(['release', '--passphrase-stdin'], 'pw\n', join(catRepo, 'work', '1.0.0')), 'release blog 1.0.0');
        ok(await rpackCat(['publish', '--registry', registry]), 'publish blog 1.0.0');

        if (served !== undefined) await urlRegistryChecks({ dir, keystore, registry, served, schemaRepo, dev });

        // 3. rhost init --catalog blog --registry <registry>, then rhost create
        const app = join(dir, 'app');
        const rhost = (...args: string[]) => runBin('rhost', ['--app', app, ...args]);
        // A device has no label for the developer's key: the catalog is named by the start of that key's id
        const missing = await rhost('init', '--catalog', 'blog', '--registry', readFrom, '--param', 'admin=$me');
        assertEquals(missing.code, 1, 'rhost init --catalog with a name that has no key fails');
        assertTrue(missing.stderr.includes("'blog' is not a name: a name says whose it is"), `and says why (${missing.stderr})`);
        ok(await rhost('init', '--catalog', `#${dev.slice(0, 12)}:blog`, '--registry', readFrom, '--param', 'admin=$me'), 'rhost init --catalog #<key id>:blog');
        const shipped = await fs.readdir(join(app, 'catalogs'));
        assertEquals(shipped.length, 1, `one release in catalogs/ (${shipped.join(', ')})`);
        assertEquals(await fs.readFile(join(app, 'catalogs', shipped[0]!), 'utf8'), await fs.readFile(join(await packageFolder(registry, dev, 'blog'), shipped[0]!), 'utf8'),
            "catalogs/ holds the registry's file");
        const appCfg = JSON.parse(await fs.readFile(join(app, 'app.json'), 'utf8'));
        await fs.writeFile(join(app, 'app.json'), JSON.stringify({ ...appCfg, keystore: '../user-keys.json' }, undefined, 2) + '\n');

        process.env['RPACK_TEST_PASS'] = 'pw';
        try {
            ok(await rhost('create', '--key', 'me', '--mesh', '{"scope":"localhost"}', '--passphrase-env', 'RPACK_TEST_PASS'),
                'rhost create at 1.0.0');
            assertTrue((await rhost('status')).stdout.includes('deployed  1.0.0'), 'host deployed 1.0.0');

            // 4. Release & publish hhs/comments 1.1.0 and blog 1.1.0, then rhost update --pull
            ok(await rpackSchema(['new', '1.1.0']), 'new schema 1.1.0');
            await fs.writeFile(join(schemaRepo, 'work', '1.1.0', 'target-schema.sql'),
                comments100.replace('len integer READONLY\n', 'len integer READONLY,\n    pinned boolean NULL\n'));
            ok(await rpackSchema(['release', '--passphrase-stdin'], join(schemaRepo, 'work', '1.1.0'), 'pw\n'), 'release schema 1.1.0');
            ok(await rpackSchema(['publish', '--registry', registry]), 'publish schema 1.1.0');

            ok(await rpackCat(['new', '1.1.0']), 'new blog 1.1.0');
            ok(await rpackCat(['import', '$dev:hhs/comments', '--registry', readFrom], undefined, join(catRepo, 'work', '1.1.0')),
                'import $dev:hhs/comments 1.1.0');
            ok(await rpackCat(['release', '--passphrase-stdin'], 'pw\n', join(catRepo, 'work', '1.1.0')), 'release blog 1.1.0');
            ok(await rpackCat(['publish', '--registry', registry]), 'publish blog 1.1.0');

            const upd = await rhost('update', '--pull', '--registry', readFrom);
            ok(upd, 'rhost update --pull');
            assertTrue(upd.stdout.includes('pulled blog 1.1.0') && upd.stdout.includes('deployed 1.1.0'),
                `rhost update --pull pulled and deployed 1.1.0 (${upd.stdout})`);
            if (served !== undefined) {
                assertTrue(served.requests.some((path) => path.startsWith(`/registry/${hexOf(dev)}/blog/`) && path.includes('/blog-1.1.0-')),
                    `rhost update --pull fetched blog 1.1.0 from the server (${served.requests.join(' ')})`);
            }
        } finally {
            delete process.env['RPACK_TEST_PASS'];
        }
    } finally {
        await served?.close();
        await fs.rm(dir, { recursive: true, force: true });
    }
}

export const rpackTests = [
    {
        name: '[RDB_TOOLS58] the rpack bin: init, new, build, release, a lower release and its merge, log, a re-release with --yes; rhost deploys the merge',
        invoke: async () => {
            const dir = await fs.mkdtemp(join(tmpdir(), 'rpack-cli-'));
            try {
                const keystore = join(dir, 'user-keys.json');
                const keys = await KeyStore.open(keystore, hashSuite);
                await keys.create('dev', 'pw');
                await keys.create('me', 'pw');
                const repo = join(dir, 'editor');
                await fs.mkdir(repo);
                const folder = (version: string) => join(repo, 'work', version);
                const rpack = (args: string[], input?: string, at = repo) => runBin('rpack', ['-C', at, '--keystore', keystore, ...args], input);
                const read = (path: string) => fs.readFile(join(repo, path), 'utf8');
                const released = async () => JSON.parse(await read('rpack.json')).released as { [folder: string]: string };

                ok(await rpack(['init', 'editor', '--key', 'dev']), 'init');
                assertEquals(JSON.stringify(await released()), '{}', 'init writes rpack.json with nothing released');
                const unknown = await rpack(['nosuch']);
                assertEquals(unknown.code, 1, 'an unknown command fails');
                assertTrue(unknown.stderr.startsWith("Unknown command 'nosuch'\n"), `and names the error (${unknown.stderr})`);
                assertTrue(unknown.stderr.includes('Usage:'), 'then the command list');
                const outside = await rpack(['build']);
                assertEquals(outside.code, 1, 'build outside a version folder fails');
                assertTrue(outside.stderr.includes('rpack build runs inside a version folder'), `and says where it runs (${outside.stderr})`);
                assertTrue(!outside.stderr.includes('Usage:'), 'which is not a usage error');

                const created = await rpack(['new', '1.0.0']);
                ok(created, 'new 1.0.0');
                assertEquals(created.stdout, 'Created work/1.0.0/ for editor 1.0.0, the first release.\n', `new prints one line (${created.stdout})`);
                assertEquals(await read('work/1.0.0/version.json'), '{\n  "base": []\n}\n', 'and writes version.json');
                await fs.writeFile(join(folder('1.0.0'), 'target-catalog.sql'), SOURCE);
                const built = await rpack(['build'], undefined, folder('1.0.0'));
                ok(built, 'build');
                assertEquals(built.stdout, 'Generated build/update.sql\n', `build prints that it wrote the file (${built.stdout})`);
                assertTrue((await read('work/1.0.0/build/update.sql')).includes("CREATE CATALOG $dev:editor VERSION '1.0.0'"), 'update.sql has the genesis');
                const unsigned = await rpack(['release'], undefined, folder('1.0.0'));
                assertEquals(unsigned.code, 1, 'release without a terminal or --passphrase-stdin fails');
                assertTrue(unsigned.stderr.includes('--passphrase-stdin'), `and says how (${unsigned.stderr})`);
                const wrong = await rpack(['release', '--passphrase-stdin'], 'nope\n', folder('1.0.0'));
                assertEquals(wrong.code, 1, 'a wrong passphrase fails the release');
                const flagged = await rpack(['release', '--passphrase-stdin', '--note', 'initial'], 'pw\n', folder('1.0.0'));
                assertEquals(flagged.code, 1, 'release takes no --note');
                assertTrue(flagged.stderr.includes(`the "note" in its folder's version.json`), `and says where the note goes (${flagged.stderr})`);
                await fs.writeFile(join(folder('1.0.0'), 'version.json'), '{\n  "base": [],\n  "note": "initial"\n}\n');
                ok(await rpack(['release', '--passphrase-stdin'], 'pw\n', folder('1.0.0')), 'release 1.0.0');
                const r100 = (await released())['1.0.0']!;
                assertTrue(/^editor-1\.0\.0-[0-9a-f]{8}$/.test(r100), `rpack.json maps the folder to ${r100}`);
                assertEquals(JSON.parse(await read(`releases/${r100}.rpack`)).manifest.note, 'initial', "the release has version.json's note");
                assertEquals(await read('work/1.0.0/.released/target-catalog.sql'), SOURCE, '.released/ keeps the source');

                const v110 = SOURCE.replace('deleted boolean', 'deleted boolean,\n    summary string NULL');
                ok(await rpack(['new', '1.1.0']), 'new 1.1.0');
                const refused = SOURCE.replace('    title string,', '    title integer DEFAULT 0,');
                await fs.writeFile(join(folder('1.1.0'), 'target-catalog.sql'), refused);
                const refusal = await rpack(['build'], undefined, folder('1.1.0'));
                assertEquals(refusal.code, 1, 'a refused build exits 1');
                assertTrue(refusal.stdout.includes("to reset the column, add to upgrade-manual.sql:  ALTER SCHEMA $dev:hhs/doc AS (DROP COLUMN pages.title);"),
                    `and says how to reset (${refusal.stdout})`);
                await fs.writeFile(join(folder('1.1.0'), 'target-catalog.sql'), v110);
                await fs.writeFile(join(folder('1.1.0'), 'staging.json'), '{ "sync": { "scope": "localhost" } }\n');
                ok(await rpack(['release', '--passphrase-stdin'], 'pw\n', folder('1.1.0')), 'release 1.1.0');
                assertEquals(await read('work/1.1.0/target-catalog.sql'), v110, 'release never writes target-catalog.sql');
                assertEquals(await read('work/1.1.0/staging.json'), '{ "sync": { "scope": "localhost" } }\n', 'or staging.json');

                ok(await rpack(['new', '1.0.1']), 'new 1.0.1');
                assertEquals(await read('work/1.0.1/target-catalog.sql'), SOURCE, "1.0.1 starts from 1.0.0's source");
                assertEquals(await read('work/1.0.1/staging.json'), '{}\n', "and 1.0.0's staging config");
                await fs.writeFile(join(folder('1.0.1'), 'target-catalog.sql'), SOURCE.replace('deleted boolean', 'deleted boolean,\n    tag string NULL'));
                ok(await rpack(['release', '--passphrase-stdin'], 'pw\n', folder('1.0.1')), 'release 1.0.1');

                ok(await rpack(['new', '1.2.0', '--base', '1.1.0', '+', '1.0.1']), 'new 1.2.0 on both');
                const merged = await read('work/1.2.0/target-catalog.sql');
                assertTrue(merged.includes('-- the pages of a document') && merged.includes('summary string NULL,\n    tag string NULL'),
                    `the merge keeps 1.1.0's text and gains 1.0.1's column:\n${merged}`);
                const mergePlan = await rpack(['build'], undefined, folder('1.2.0'));
                ok(mergePlan, 'build 1.2.0');
                assertTrue(mergePlan.stdout.startsWith('Generated build/update.sql\n'), `build names the file (${mergePlan.stdout})`);
                const update = await read('work/1.2.0/build/update.sql');
                assertTrue(update.includes('UPDATE SCHEMA $dev:hhs/doc TO LATEST ON doc'), `update.sql sets the doc group (${update})`);
                ok(await rpack(['release', '--passphrase-stdin'], 'pw\n', folder('1.2.0')), 'release 1.2.0');

                const log = await rpack(['log']);
                ok(log, 'log');
                assertTrue(/1\.2\.0 +[0-9a-f]{8}  after 1\.(0\.1|1\.0) \+ 1\.(0\.1|1\.0)/.test(log.stdout), `log shows the merge (${log.stdout})`);
                for (const name of await fs.readdir(join(repo, 'releases'))) {
                    ok(await runBin('rpack', ['verify', join(repo, 'releases', name)]), `verify ${name}`);
                }

                const files = await fs.readdir(join(repo, 'releases'));
                const file = (version: string) => join(repo, 'releases', files.find((f) => f.startsWith(`editor-${version}-`))!);
                const app = join(dir, 'app');
                await initApp(app, { releases: [file('1.0.1')], params: { admin: '$me' } });
                const config = JSON.parse(await fs.readFile(join(app, 'app.json'), 'utf8'));
                await fs.writeFile(join(app, 'app.json'), JSON.stringify({ ...config, keystore: '../user-keys.json' }, undefined, 2) + '\n');
                const rhost = (...args: string[]) => runBin('rhost', ['--app', app, ...args]);
                process.env['RPACK_TEST_PASS'] = 'pw';
                try {
                    ok(await rhost('create', '--key', 'me', '--mesh', '{"scope":"localhost"}', '--passphrase-env', 'RPACK_TEST_PASS'), 'rhost create at 1.0.1');
                    assertTrue((await rhost('status')).stdout.includes('deployed  1.0.1'), 'the host runs 1.0.1');
                    for (const version of ['1.1.0', '1.2.0']) await fs.copyFile(file(version), join(app, 'catalogs', basename(file(version))));
                    const deploy = await rhost('deploy');
                    ok(deploy, 'rhost deploys the merge');
                    const status = await rhost('status');
                    assertTrue(status.stdout.includes('deployed  1.2.0'), `the host moved to 1.2.0 (${status.stdout})`);
                } finally {
                    delete process.env['RPACK_TEST_PASS'];
                }

                const before = { ...await released() };
                await fs.writeFile(join(folder('1.1.0'), 'target-catalog.sql'), v110.replace('summary string NULL', 'summary string NULL,\n    cover string NULL'));
                const unconfirmed = await rpack(['release', '--force', '--passphrase-stdin'], 'pw\n', folder('1.1.0'));
                assertEquals(unconfirmed.code, 1, 'a re-release with releases built on it, and no terminal, fails');
                assertTrue(unconfirmed.stderr.includes('--yes'), `and says how to go ahead (${unconfirmed.stderr})`);
                const redone = await rpack(['release', '--force', '--yes', '--passphrase-stdin'], 'pw\n', folder('1.1.0'));
                ok(redone, 're-release 1.1.0 with --yes');
                const after = await released();
                assertTrue(after['1.1.0'] !== before['1.1.0'] && after['1.2.0'] !== before['1.2.0'], `1.1.0 and 1.2.0 are re-released (${redone.stdout})`);
                assertEquals(after['1.0.0'] + after['1.0.1'], before['1.0.0']! + before['1.0.1']!, 'the others are kept');
                const shipped = (await fs.readdir(join(repo, 'releases'))).sort();
                assertEquals(shipped.join(','), Object.values(after).map((n) => `${n}.rpack`).sort().join(','), 'releases/ holds one file per version');
            } finally {
                await fs.rm(dir, { recursive: true, force: true });
            }
        },
    },
    {
        name: '[RDB_TOOLS62] rpack finds the repository and the version folder from the folder it runs in',
        invoke: async () => {
            // Inside the module, where the loader resolves.
            await fs.mkdir(join(process.cwd(), 'test-build'), { recursive: true });
            const dir = await fs.mkdtemp(join(process.cwd(), 'test-build', 'rpack-cwd-'));
            try {
                const keystore = join(dir, 'user-keys.json');
                await (await KeyStore.open(keystore, hashSuite)).create('dev', 'pw');
                const repo = join(dir, 'editor');
                await fs.mkdir(repo);
                const rpack = (cwd: string, args: string[], input?: string) => runBin('rpack', ['--keystore', keystore, ...args], input, cwd);
                const folder = join(repo, 'work', '1.0.0');

                ok(await rpack(repo, ['init', 'editor', '--key', 'dev']), 'init makes the current folder a repository');
                ok(await rpack(join(repo, 'releases'), ['new', '1.0.0']), 'new runs anywhere in the repository');
                await fs.writeFile(join(folder, 'target-catalog.sql'), SOURCE);
                const status = await rpack(folder, ['status']);
                ok(status, 'status in the version folder');
                assertTrue(status.stdout.includes('Version: 1.0.0'), `names the folder's version (${status.stdout})`);
                const outside = await rpack(repo, ['status']);
                assertEquals(outside.code, 1, 'status at the top of the repository fails');
                assertTrue(outside.stderr.includes('cd work/1.0.0, or pass -C work/1.0.0'), `and names the version folder to run it in (${outside.stderr})`);
                ok(await rpack(folder, ['release', '--passphrase-stdin'], 'pw\n'), 'release in the version folder');
                const deeper = await rpack(join(folder, '.released'), ['status']);
                ok(deeper, 'status below the version folder');
                assertTrue(deeper.stdout.includes('Released as editor-1.0.0-'), `names the release (${deeper.stdout})`);

                ok(await rpack(folder, ['new', '1.1.0']), 'new from inside another folder');
                const same = await rpack(join(repo, 'work', '1.1.0'), ['set', 'base', '1.0.0']);
                ok(same, 'set base');
                assertTrue(same.stdout.includes('is already after 1.0.0'), `works on the folder it runs in (${same.stdout})`);
                const nowhere = await rpack(dir, ['log']);
                assertEquals(nowhere.code, 1, 'outside a repository fails');
                assertTrue(nowhere.stderr.includes('rpack init'), `and says how to start one (${nowhere.stderr})`);
            } finally {
                await fs.rm(dir, { recursive: true, force: true });
            }
        },
    },
    {
        name: '[RDB_TOOLS67] rpack init --schema, publish, import, and rhost init --catalog / update --pull via registry',
        invoke: () => registryRoundTrip('folder'),
    },
    {
        name: "[RDB_TOOLS69] after a re-release, rpack publish and rpack import exit 1 and name --force; with it publish replaces the registry's file and import the lock and the copy; a re-released first version is another object, published beside the old one",
        invoke: async () => {
            const dir = await fs.mkdtemp(join(tmpdir(), 'rpack-force-'));
            try {
                const keystore = join(dir, 'user-keys.json');
                const keys = await KeyStore.open(keystore, hashSuite);
                const dev = (await keys.create('dev', 'pw')).keyId;

                const registry = join(dir, 'registry');
                const schemaRepo = join(dir, 'notes');
                const catRepo = join(dir, 'blog');
                await fs.mkdir(schemaRepo);
                await fs.mkdir(catRepo);
                const schemaFolder = (version: string) => join(schemaRepo, 'work', version);
                const catFolder = join(catRepo, 'work', '1.0.0');
                const rpackSchema = (args: string[], at = schemaRepo, input?: string) => runBin('rpack', ['-C', at, '--keystore', keystore, ...args], input);
                const rpackCat = (args: string[], input?: string, at = catRepo) => runBin('rpack', ['-C', at, '--keystore', keystore, ...args], input);
                const packs = async (folder: string) => (await fs.readdir(folder)).filter((name) => name.endsWith('.rpack')).sort();

                // A schema at 1.0.0 and 1.1.0, and a catalog that imports 1.1.0, all released and published
                const notes = (extra = '') => `CREATE SCHEMA $me:hhs/notes AS (\n  TABLE notes (\n    body string PUB${extra}\n  )\n);\n`;
                ok(await rpackSchema(['init', '--schema', 'hhs/notes', '--key', 'dev']), 'rpack init --schema');
                ok(await rpackSchema(['new', '1.0.0']), 'rpack new 1.0.0 in the schema repo');
                await fs.writeFile(join(schemaFolder('1.0.0'), 'target-schema.sql'), notes());
                ok(await rpackSchema(['release', '--passphrase-stdin'], schemaFolder('1.0.0'), 'pw\n'), 'release the schema');
                ok(await rpackSchema(['new', '1.1.0']), 'rpack new 1.1.0 in the schema repo');
                await fs.writeFile(join(schemaFolder('1.1.0'), 'target-schema.sql'), notes(',\n    pinned boolean NULL'));
                ok(await rpackSchema(['release', '--passphrase-stdin'], schemaFolder('1.1.0'), 'pw\n'), 'release the schema at 1.1.0');
                ok(await rpackSchema(['publish', '--registry', registry]), 'publish the schema');
                const notesFolder = await packageFolder(registry, dev, 'hhs/notes');
                const notesIn = inRegistry(registry, notesFolder);
                const [first, old] = await packs(notesFolder);
                assertTrue(first!.startsWith('notes-1.0.0-') && old!.startsWith('notes-1.1.0-'), `the registry holds both, each named by the last segment of its path (${first}, ${old})`);

                ok(await rpackCat(['init', 'blog', '--key', 'dev']), 'rpack init blog');
                ok(await rpackCat(['new', '1.0.0']), 'rpack new 1.0.0 in blog');
                ok(await rpackCat(['import', 'dev:hhs/notes', '--registry', registry], undefined, catFolder), 'rpack import dev:hhs/notes');
                await fs.writeFile(join(catFolder, 'target-catalog.sql'),
                    "IMPORT SCHEMA $dev:hhs/notes VERSION '1.1.0';\n\nCREATE CATALOG $dev:blog AS (\n  TABLEGROUP notes USING SCHEMA $dev:hhs/notes\n);\n");
                ok(await rpackCat(['release', '--passphrase-stdin'], 'pw\n', catFolder), 'release blog 1.0.0');
                ok(await rpackCat(['publish', '--registry', registry]), 'publish blog 1.0.0');
                const blogFolder = await packageFolder(registry, dev, 'blog');
                const [oldBlog] = await packs(blogFolder);

                // The schema's 1.1.0 is re-released with another column: the same schema, another entry for the version
                await fs.writeFile(join(schemaFolder('1.1.0'), 'target-schema.sql'), notes(',\n    pinned boolean NULL,\n    tag string NULL'));
                const redone = await rpackSchema(['release', '--force', '--yes', '--passphrase-stdin'], schemaFolder('1.1.0'), 'pw\n');
                ok(redone, 'rpack release --force in the schema repo');
                assertTrue(redone.stdout.includes('rpack publish --force replaces it there'), `the re-release names the next command (${redone.stdout})`);

                // publish: refused, then --force
                const refused = await rpackSchema(['publish', '--registry', registry]);
                assertEquals(refused.code, 1, 'publishing over the old release fails');
                assertTrue(refused.stderr.includes(`'hhs/notes' 1.1.0 is already in the registry with a different hash (${notesIn}/${old}): rpack publish --force replaces it`),
                    `and names the file and the flag (${refused.stderr})`);
                const forced = await rpackSchema(['publish', '--registry', registry, '--force']);
                ok(forced, 'rpack publish --force');
                assertTrue(forced.stdout.includes(`removed ${notesIn}/${old} from the registry`), `it says what it removed (${forced.stdout})`);
                const now = await packs(notesFolder);
                assertTrue(now.length === 2 && now[0] === first && now[1] !== old, `the registry holds the new 1.1.0 in the place of the old one (${now.join(', ')})`);

                // import: refused, then --force
                const locked = await rpackCat(['import', 'dev:hhs/notes', '--registry', registry], undefined, catFolder);
                assertEquals(locked.code, 1, 'importing over the lock fails');
                assertTrue(locked.stderr.includes('rpack.json already locks $dev:hhs/notes 1.1.0 at #') && locked.stderr.includes(`rpack import --force replaces the lock and imports/dev_hhs_${old}`),
                    `and names the flag and the copy (${locked.stderr})`);
                const relocked = await rpackCat(['import', 'dev:hhs/notes', '--registry', registry, '--force'], undefined, catFolder);
                ok(relocked, 'rpack import --force');
                assertTrue(relocked.stdout.includes(`removed imports/dev_hhs_${old}`), `it says what it replaced (${relocked.stdout})`);
                assertEquals((await fs.readdir(join(catRepo, 'imports'))).join(','), `dev_hhs_${now[1]}`, 'imports/ holds the new copy alone');

                // The catalog, re-released on it, is another catalog: the registry files it beside the old one, and says so
                ok(await rpackCat(['release', '--force', '--yes', '--passphrase-stdin'], 'pw\n', catFolder), 'rpack release --force in blog');
                const beside = await rpackCat(['publish', '--registry', registry]);
                ok(beside, 'publishing the new catalog beside the old one');
                assertTrue(beside.stdout.includes(`Warning: the registry now holds 2 catalogs named blog under the key #${dev.slice(0, 8)}`), `it says the name is now of two catalogs (${beside.stdout})`);
                assertEquals((await packs(blogFolder)).join(','), oldBlog, 'the old catalog is as it was');
                const catalogs = (await fs.readdir(join(registry, hexOf(dev), 'blog'))).length;
                assertEquals(catalogs, 2, 'and the new one has a folder of its own');
                // rhost then asks which one
                const which = await runBin('rhost', ['--app', join(dir, 'app'), 'init', '--catalog', `#${dev.slice(0, 12)}:blog`, '--registry', registry]);
                assertEquals(which.code, 1, 'rhost init --catalog with a name of two catalogs fails');
                assertTrue(which.stderr.includes('names 2 catalogs in the registry') && which.stderr.includes('add the start of an id'), `and says how to pick one (${which.stderr})`);
            } finally {
                await fs.rm(dir, { recursive: true, force: true });
            }
        },
    },
    {
        name: '[RDB_TOOLS72] rpack publish leaves an index.json in the registry, and rpack index rebuilds it, in or out of a repository',
        invoke: async () => {
            const dir = await fs.mkdtemp(join(tmpdir(), 'rpack-index-'));
            try {
                const keystore = join(dir, 'user-keys.json');
                const dev = await (await KeyStore.open(keystore, hashSuite)).create('dev', 'pw');
                const registry = join(dir, 'registry');
                const schemaRepo = join(dir, 'notes');
                await fs.mkdir(schemaRepo);
                const schemaFolder = join(schemaRepo, 'work', '1.0.0');
                const rpack = (args: string[], at = schemaRepo, input?: string) => runBin('rpack', ['-C', at, '--keystore', keystore, ...args], input);

                // No registry yet: index refuses, and makes no folder
                const none = await rpack(['index', '--registry', registry]);
                assertEquals(none.code, 1, 'rpack index without a registry fails');
                assertTrue(none.stderr.includes(`There is no registry at ${registry}`), `and says so (${none.stderr})`);
                assertTrue(!(await fs.readdir(dir)).includes('registry'), 'no folder is made');

                // publish writes the index
                ok(await rpack(['init', '--schema', 'hhs/notes', '--key', 'dev']), 'rpack init --schema');
                ok(await rpack(['new', '1.0.0']), 'rpack new 1.0.0');
                await fs.writeFile(join(schemaFolder, 'target-schema.sql'), 'CREATE SCHEMA $me:hhs/notes AS (\n  TABLE notes (\n    body string PUB\n  )\n);\n');
                ok(await rpack(['release', '--passphrase-stdin'], schemaFolder, 'pw\n'), 'release the schema');
                const published = await rpack(['publish', '--registry', registry]);
                ok(published, 'publish the schema');
                assertTrue(published.stdout.includes('updated index.json'), `publish says it updated the index (${published.stdout})`);
                const notesFolder = await packageFolder(registry, dev.keyId, 'hhs/notes');
                const notesIn = inRegistry(registry, notesFolder);
                const [file] = await fs.readdir(notesFolder);
                assertTrue(published.stdout.includes(`to ${notesIn}/${file}`), `publish says where it filed the release (${published.stdout})`);
                const text = await fs.readFile(join(registry, 'index.json'), 'utf8');
                const index = JSON.parse(text) as { format: number; packages: { key: string; name: string; kind: string; object: string; releases: { version: string; release: string; file: string; tables: string[] }[] }[] };
                assertEquals(index.format, 4, 'format 4');
                assertEquals(index.packages.map((pkg) => pkg.name).join(','), 'hhs/notes', 'the package is listed');
                const listed = index.packages[0]!;
                assertEquals(listed.kind, 'schema', 'as a schema');
                assertEquals(listed.key, dev.keyId, 'under the key that signs its releases');
                assertEquals(listed.object, listed.releases[0]!.release, "with the schema's id, which its first release is");
                assertEquals(notesIn, `${hexOf(dev.keyId)}/hhs/notes/${hexOf(listed.object)}`, 'its folder is the key, the path and the id');
                assertEquals(listed.releases.map((r) => `${r.version} ${r.file} ${r.tables.join('+')}`).join(','),
                    `1.0.0 ${notesIn}/${file} notes`, 'with its release, its file and its tables');

                // index: unchanged, then rebuilt after the file is lost, with strays in the folder
                const same = await rpack(['index', '--registry', registry]);
                ok(same, 'rpack index');
                assertEquals(same.stdout, 'index.json is up to date: 1 package, 1 release\n', 'an unchanged registry');
                await fs.writeFile(join(registry, 'README'), 'a file with a plain name');
                await fs.mkdir(join(registry, '.git'));
                await fs.writeFile(join(registry, '.git', 'HEAD'), 'ref');
                await fs.copyFile(join(notesFolder, file!), join(registry, 'misplaced.rpack'));
                await fs.rm(join(registry, 'index.json'));
                // Out of a repository, taking the registry from the environment
                const rebuilt = await withEnv('HHS_REGISTRY', registry, () => runBin('rpack', ['-C', dir, 'index']));
                ok(rebuilt, 'rpack index outside a repository');
                assertTrue(rebuilt.stdout.startsWith('wrote index.json: 1 package, 1 release\n'), `it writes the index (${rebuilt.stdout})`);
                assertTrue(rebuilt.stdout.includes(`Warning: misplaced.rpack holds hhs/notes 1.0.0, which belongs at ${notesIn}/${file}`), `and warns about the stray (${rebuilt.stdout})`);
                assertEquals(await fs.readFile(join(registry, 'index.json'), 'utf8'), text, 'the same bytes as publish wrote');

                // In a repository, the registry of rpack.json
                const config = JSON.parse(await fs.readFile(join(schemaRepo, 'rpack.json'), 'utf8')) as { [key: string]: unknown };
                config['registry'] = '../registry';
                await fs.writeFile(join(schemaRepo, 'rpack.json'), JSON.stringify(config, null, 2) + '\n');
                await fs.rm(join(registry, 'misplaced.rpack'));
                const configured = await withEnv('HHS_REGISTRY', undefined, () => rpack(['index'], schemaFolder));
                ok(configured, 'rpack index in a repository');
                assertEquals(configured.stdout, 'index.json is up to date: 1 package, 1 release\n', "it reads rpack.json's registry");

                const extra = await rpack(['index', 'extra']);
                assertEquals(extra.code, 1, 'an argument is a usage error');
                assertTrue(extra.stderr.includes("Unexpected argument 'extra'") && extra.stderr.includes('index [--registry <dir>]'), `with the usage (${extra.stderr})`);
            } finally {
                await fs.rm(dir, { recursive: true, force: true });
            }
        },
    },
    {
        name: '[RDB_TOOLS73] the same round trip with the registry read over HTTP: import, init --catalog and update --pull take a URL, publish and index refuse one',
        invoke: () => registryRoundTrip('http'),
    },
    {
        name: '[RDB_TOOLS74] a registry location is a folder or a URL, named by --registry, $HHS_REGISTRY or rpack.json; plain http to another machine gets a warning',
        invoke: async () => {
            const shown = (location: RegistryLocation) => JSON.stringify(location);
            await withEnv('HHS_REGISTRY', undefined, async () => {
                assertEquals(shown(resolveRegistryLocation('some/where')), shown({ kind: 'dir', dir: resolve('some/where'), from: '--registry' }),
                    'a path in the flag, against the working folder');
                assertEquals(shown(resolveRegistryLocation('HTTPS://Blocks.test/registry')), shown({ kind: 'url', url: 'https://blocks.test/registry/', from: '--registry' }),
                    'a URL in the flag, ending in a slash');
                assertEquals(shown(resolveRegistryLocation(undefined, { root: '/repo/packs', registry: '../registry' })),
                    shown({ kind: 'dir', dir: resolve('/repo/registry'), from: 'rpack.json' }), "a path in rpack.json, against the repository");
                assertEquals(shown(resolveRegistryLocation(undefined, { root: '/repo/packs', registry: 'http://localhost:5199/registry/' })),
                    shown({ kind: 'url', url: 'http://localhost:5199/registry/', from: 'rpack.json' }), 'a URL in rpack.json');
                assertEquals(shown(resolveRegistryLocation(undefined, { root: '/repo/packs', registry: undefined })), shown({ kind: 'dir', dir: defaultRegistryDir() }),
                    'the default folder, when nothing names one');
                assertEquals(defaultRegistryDir(), join(homedir(), '.hhs', 'registry'), 'which is ~/.hhs/registry');
                for (const [text, message] of [
                    ['https://blocks.test/registry/?v=2', "a registry's URL is the folder it is served at, with no '?' or '#'"],
                    ['https://blocks.test/registry/#top', "a registry's URL is the folder it is served at, with no '?' or '#'"],
                    ['http://', "--registry: 'http://' is not a URL"],
                ] as const) {
                    let said = '';
                    try {
                        resolveRegistryLocation(text);
                    } catch (err) {
                        said = (err as Error).message;
                    }
                    assertTrue(said.includes(message), `'${text}' is refused (${said})`);
                }
            });
            await withEnv('HHS_REGISTRY', 'https://env.test/r', async () => {
                assertEquals(shown(resolveRegistryLocation(undefined, { root: '/repo/packs', registry: '../registry' })),
                    shown({ kind: 'url', url: 'https://env.test/r/', from: '$HHS_REGISTRY' }), '$HHS_REGISTRY comes before rpack.json');
                assertEquals(shown(resolveRegistryLocation('/flag/registry', { root: '/repo/packs', registry: '../registry' })),
                    shown({ kind: 'dir', dir: resolve('/flag/registry'), from: '--registry' }), 'and the flag before both');
            });
            await withEnv('HHS_REGISTRY', '', async () => {
                assertEquals(shown(resolveRegistryLocation(undefined)), shown({ kind: 'dir', dir: defaultRegistryDir() }), 'an empty $HHS_REGISTRY names nothing');
            });

            // What reads a location, and the warning
            const warnings: string[] = [];
            const warn = (line: string) => { warnings.push(line); };
            const url = (text: string): RegistryLocation => ({ kind: 'url', url: text, from: '--registry' });
            assertTrue(registryReader({ kind: 'dir', dir: '/some/registry' }, warn) instanceof NodeProject, 'a folder is read from disk');
            const overHttps = registryReader(url('https://blocks.test/registry/'), warn);
            assertTrue(overHttps instanceof HttpRegistry && overHttps.baseUrl === 'https://blocks.test/registry/', 'a URL is read over HTTP');
            for (const local of ['http://localhost:5199/registry/', 'http://dev.localhost/registry/', 'http://127.0.0.1:8080/', 'http://[::1]:8080/']) {
                registryReader(url(local), warn);
            }
            assertEquals(warnings.length, 0, `no warning for https, nor for http on this machine (${warnings.join(' ')})`);
            registryReader(url('http://blocks.test/registry/'), warn);
            assertEquals(warnings.length, 1, 'one warning for http to another machine');
            assertTrue(warnings[0]!.startsWith('Warning: http://blocks.test/registry/ is not encrypted'), `which names the URL (${warnings[0]})`);

            // What writes takes a folder only
            assertEquals(registryFolder({ kind: 'dir', dir: '/some/registry' }, 'rpack publish'), '/some/registry', "a folder's path, for a command that writes");
            let refused = '';
            try {
                registryFolder(url('https://blocks.test/registry/'), 'rpack publish');
            } catch (err) {
                refused = (err as Error).message;
            }
            assertEquals(refused, 'rpack publish writes into a folder, and --registry is a URL (https://blocks.test/registry/): pass --registry <dir>', 'a URL is refused');
        },
    },
    {
        name: "[RDB_TOOLS76] names for keys: rkeys publisher keeps a developer's own beside the keystore, rpack publisher the project's; an import asks before adding one to the project, and a report shows the names of whoever reads it",
        invoke: async () => {
            const dir = await fs.mkdtemp(join(tmpdir(), 'rpack-publishers-'));
            try {
                // Two developers, each with a keystore of their own: lib publishes a schema, dev builds a catalog on it
                const libKeys = join(dir, 'lib-home', 'keys.json');
                const devKeys = join(dir, 'dev-home', 'keys.json');
                await fs.mkdir(join(dir, 'lib-home'));
                await fs.mkdir(join(dir, 'dev-home'));
                const lib = (await (await KeyStore.open(libKeys, hashSuite)).create('lib', 'pw')).keyId;
                const dev = (await (await KeyStore.open(devKeys, hashSuite)).create('dev', 'pw')).keyId;
                const registry = join(dir, 'registry');
                const tags = join(dir, 'tags');
                const blog = join(dir, 'blog');
                await fs.mkdir(tags);
                await fs.mkdir(blog);
                const as = (keystore: string) => (at: string, args: string[], input?: string) => runBin('rpack', ['-C', at, '--keystore', keystore, ...args], input);
                const asLib = as(libKeys);
                const asDev = as(devKeys);
                const rkeys = (...args: string[]) => runBin('rkeys', ['--keystore', devKeys, ...args]);
                const fails = (run: Run, message: string, what: string) => {
                    assertEquals(run.code, 1, `${what} fails (${run.stdout}${run.stderr})`);
                    assertTrue(run.stderr.includes(message), `${what} says why (${run.stderr})`);
                };

                ok(await asLib(tags, ['init', '--schema', 'lib/tags', '--key', 'lib']), 'lib: rpack init --schema');
                ok(await asLib(tags, ['new', '1.0.0']), 'lib: rpack new');
                await fs.writeFile(join(tags, 'work', '1.0.0', 'target-schema.sql'), 'CREATE SCHEMA $me:lib/tags AS (\n  TABLE tags (\n    label string PUB\n  )\n);\n');
                ok(await asLib(join(tags, 'work', '1.0.0'), ['release', '--passphrase-stdin'], 'pw\n'), 'lib: rpack release');
                ok(await asLib(tags, ['publish', '--registry', registry]), 'lib: rpack publish');

                // dev's catalog. Nothing of dev's names lib's key yet
                const init = await asDev(blog, ['init', 'blog', '--key', 'dev']);
                ok(init, 'dev: rpack init');
                assertTrue(init.stdout.includes('Wrote rpack.json and publishers.json'), `init says it wrote both (${init.stdout})`);
                ok(await asDev(blog, ['new', '1.0.0']), 'dev: rpack new');
                const work = join(blog, 'work', '1.0.0');
                fails(await asDev(work, ['import', 'robert:lib/tags', '--registry', registry]), '$robert names no key here', 'an import under a name nobody gave');

                // rkeys publisher: dev's own name for lib's key, kept beside dev's keystore
                fails(await rkeys('publisher', 'add', 'robert', lib.slice(0, 10)), 'is not a whole key id', 'a name for the start of a key id');
                fails(await rkeys('publisher', 'add', 'dev', lib), "'dev' is a key in your keystore", 'a name that is a label of the keystore');
                fails(await rkeys('publisher', 'add', 'mine', dev), "is a key in your keystore, 'dev': its label is its name", 'a name for a key of the keystore');
                const added = await rkeys('publisher', 'add', 'robert', `#${lib}`);
                ok(added, 'rkeys publisher add');
                assertEquals(added.stdout, `added robert (#${lib.slice(0, 8)}) to ${join(dir, 'dev-home', 'publishers.json')}\n`, 'it says where the name is kept');
                assertEquals(await fs.readFile(join(dir, 'dev-home', 'publishers.json'), 'utf8'), `{\n  "robert": "${lib}"\n}\n`, 'beside the keystore');
                assertEquals((await rkeys('publisher', 'list')).stdout, `robert  ${lib}\n`, 'rkeys publisher list');
                fails(await rkeys('publisher', 'add', 'bobby', lib), `#${lib.slice(0, 8)} is already 'robert'`, 'a second name for the key');

                // The import: dev has the name and the project does not, so it asks. With nobody to ask, it refuses
                fails(await asDev(work, ['import', 'robert:lib/tags', '--registry', registry]),
                    "'robert' is not one of this project's publishers, and the import needs it: rpack publisher add robert", 'the import with no terminal');
                assertEquals((await fs.readdir(blog)).includes('imports'), false, 'and copies nothing');
                const imported = await asDev(work, ['import', 'robert:lib/tags', '--registry', registry, '--yes']);
                ok(imported, 'rpack import --yes');
                assertTrue(imported.stdout.includes(`added robert (#${lib.slice(0, 8)}) to publishers.json`), `it says it added the name (${imported.stdout})`);
                assertEquals(await fs.readFile(join(blog, 'publishers.json'), 'utf8'), `{\n  "dev": "${dev}",\n  "robert": "${lib}"\n}\n`, "the project's publishers.json has both names");
                assertEquals((await fs.readdir(join(blog, 'imports'))).map((name) => name.slice(0, -15)).join(','), 'robert_lib_tags-1.0.0', "and the import's copy is named by the project's name");

                // rpack publisher: the project's own list
                const listed = await asDev(blog, ['publisher', 'list']);
                assertEquals(listed.stdout, `dev     #${dev}  (signs this repository, in your keystore)\nrobert  #${lib}\n`, 'rpack publisher list');
                fails(await asDev(blog, ['publisher', 'remove', 'robert']), "'robert' names the publisher of $robert:lib/tags, which this project imports", 'removing the name of an import');
                fails(await asDev(blog, ['publisher', 'add', 'carol']), "'carol' is not one of your publishers, nor a key in your keystore", 'adding a name nobody has, with no key id');
                // the start of a key id is completed among the keys the registry has
                const second = join(dir, 'shop');
                await fs.mkdir(second);
                ok(await asDev(second, ['init', 'shop', '--key', 'dev']), 'dev: rpack init shop');
                const byStart = await asDev(second, ['publisher', 'add', 'lib', `#${lib.slice(0, 10)}`, '--registry', registry]);
                ok(byStart, 'rpack publisher add, by the start of a key id');
                assertEquals(byStart.stdout, `added lib (#${lib.slice(0, 8)}) to publishers.json\n`, 'it says what it added');
                ok(await asDev(second, ['publisher', 'remove', 'lib']), 'rpack publisher remove');
                // ...and a name dev already has needs no key id, and no question at the import
                ok(await asDev(second, ['publisher', 'add', 'robert']), 'rpack publisher add, a name of the developer');
                ok(await asDev(second, ['new', '1.0.0']), 'dev: rpack new in shop');
                ok(await asDev(join(second, 'work', '1.0.0'), ['import', 'robert:lib/tags', '--registry', registry]), 'an import under a name the project has asks nothing');
                fails(await asDev(blog, ['publisher']), 'Publisher needs what to do: add, remove or list', 'rpack publisher with nothing to do');

                // The release, and what its reports show: the project's names inside it, and the reader's own outside
                await fs.writeFile(join(work, 'target-catalog.sql'),
                    "IMPORT SCHEMA $robert:lib/tags VERSION '1.0.0';\n\nCREATE CATALOG $dev:blog AS (\n  TABLEGROUP tags USING SCHEMA $robert:lib/tags\n);\n");
                ok(await asDev(work, ['release', '--passphrase-stdin'], 'pw\n'), 'dev: rpack release');
                const [released] = (await fs.readdir(join(blog, 'releases'))).filter((name) => name.endsWith('.rpack'));
                const file = join(blog, 'releases', released!);
                const inProject = await asDev(blog, ['verify', file]);
                assertTrue(inProject.stdout.startsWith('release  $dev:blog 1.0.0 ') && inProject.stdout.includes('schema   $robert:lib/tags 1.0.0 '), `in the project, its names (${inProject.stdout})`);
                const outside = await asLib(dir, ['verify', file]);
                assertTrue(outside.stdout.includes('schema   $lib:lib/tags 1.0.0 ') && outside.stdout.startsWith(`release  #${dev.slice(0, 8)}:blog 1.0.0 `),
                    `lib, outside it, sees their own label for their key, and no name for dev's (${outside.stdout})`);
                const text = await fs.readFile(file, 'utf8');
                assertTrue(!text.includes('robert'), "and the release file carries nobody's names");

                // rhost takes the developer's names too: `robert` is dev's, and RDB_KEYSTORE says which keystore is dev's
                ok(await asDev(blog, ['publish', '--registry', registry]), 'dev: rpack publish');

                // rpack list: what the registry holds, each key by the reader's name for it
                const everyone = await asDev(blog, ['list', '--registry', registry]);
                assertEquals(everyone.stdout, `$dev     #${dev}  blog (catalog)\n$robert  #${lib}  lib/tags (schema)\n`, `the registry's keys, by the project's names (${everyone.stderr})`);
                assertEquals((await asDev(blog, ['list', 'robert', '--registry', registry])).stdout, '$robert:lib/tags  schema  1.0.0\n', 'the packages of one key');
                assertEquals((await asDev(blog, ['list', `#${lib.slice(0, 10)}`, '--registry', registry])).stdout, '$robert:lib/tags  schema  1.0.0\n', 'the same, by the start of the key id');
                const releases = await asDev(blog, ['list', 'robert:lib/tags', '--registry', registry]);
                assertTrue(releases.stdout.startsWith('$robert:lib/tags  schema  #') && /\n {2}1\.0\.0 {2}[0-9a-f]{8} {2}tables: tags\n$/.test(releases.stdout), `the releases of one package (${releases.stdout})`);
                const elsewhere = await asLib(dir, ['list', '--registry', registry]);
                assertEquals(elsewhere.stdout, `#${dev.slice(0, 8)}  #${dev}  blog (catalog)\n$lib       #${lib}  lib/tags (schema)\n`, 'outside the project, with another keystore, that reader\'s names');
                fails(await asDev(blog, ['list', 'nobody', '--registry', registry]), '$nobody names no key here', 'rpack list of a name nobody gave');

                // rpack verify and rpack inspect take a name and a version in place of a file
                const verifiedByName = await asDev(blog, ['verify', 'robert:lib/tags', '1.0.0', '--registry', registry]);
                ok(verifiedByName, 'rpack verify by name and version');
                assertTrue(verifiedByName.stdout.startsWith('release  $robert:lib/tags 1.0.0 ') && verifiedByName.stdout.endsWith('\nok\n'), `it verifies the registry's file (${verifiedByName.stdout})`);
                const inspectedByName = await asDev(blog, ['inspect', 'dev:blog', '--registry', registry]);
                ok(inspectedByName, 'rpack inspect by name, at its highest version');
                assertTrue(inspectedByName.stdout.startsWith('release  $dev:blog 1.0.0 ') && inspectedByName.stdout.includes('created as $robert:lib/tags\n'), `it lists what the catalog holds (${inspectedByName.stdout})`);
                fails(await asDev(blog, ['verify', 'robert:lib/tags', '9.9.9', '--registry', registry]), 'the registry has no $robert:lib/tags 9.9.9: it has 1.0.0', 'a version the registry lacks');
                fails(await asDev(blog, ['verify', 'nothing.rpack']), 'There is no file nothing.rpack, and it is not a name', 'neither a file nor a name');
                const app = join(dir, 'app');
                const byName = await withEnv('RDB_KEYSTORE', libKeys, () => runBin('rhost', ['--app', app, 'init', '--catalog', 'friend:blog', '--registry', registry]));
                fails(byName, '$friend names no key here', 'rhost init --catalog under a name the keystore in use lacks');
                await fs.writeFile(join(dir, 'lib-home', 'publishers.json'), `{ "friend": "${dev}" }\n`);
                ok(await withEnv('RDB_KEYSTORE', libKeys, () => runBin('rhost', ['--app', app, 'init', '--catalog', 'friend:blog', '--registry', registry])),
                    'rhost init --catalog under a name of the developer');
                assertEquals((await fs.readdir(join(app, 'catalogs'))).length, 1, 'which fetched the catalog');
            } finally {
                await fs.rm(dir, { recursive: true, force: true });
            }
        },
    },
    {
        name: "[RDB_TOOLS80] rpack says what it can: publish names the key as the repository does, the refusal at a repository's root names its version folders, and init refuses a name with its key before it chooses a key",
        invoke: async () => {
            const dir = await fs.mkdtemp(join(tmpdir(), 'rpack-says-'));
            try {
                const keystore = join(dir, 'user-keys.json');
                await (await KeyStore.open(keystore, hashSuite)).create('dev', 'pw');
                const registry = join(dir, 'registry');
                const repo = join(dir, 'thing');
                await fs.mkdir(repo);
                const rpack = (args: string[], at = repo, input?: string) => runBin('rpack', ['-C', at, '--keystore', keystore, ...args], input);

                // publish names the key as the repository's publishers.json does
                ok(await rpack(['init', '--schema', 'thing', '--key', 'dev']), 'rpack init --schema');
                ok(await rpack(['new', '1.0.0']), 'rpack new 1.0.0');
                ok(await rpack(['release', '--passphrase-stdin'], join(repo, 'work', '1.0.0'), 'pw\n'), 'release thing');
                const published = await rpack(['publish', '--registry', registry]);
                ok(published, 'publish thing');
                assertTrue(published.stdout.startsWith('published $dev:thing 1.0.0 to '), `publish names the key $dev (${published.stdout})`);

                // At the root, a command that runs in a version folder names the folders, and runs in none
                const one = await rpack(['status']);
                assertEquals(one.code, 1, 'status at the root fails');
                assertTrue(one.stderr.includes('rpack status runs inside a version folder: cd work/1.0.0, or pass -C work/1.0.0\n'), `naming the one folder (${one.stderr})`);
                ok(await rpack(['new', '1.1.0']), 'rpack new 1.1.0');
                const two = await rpack(['import', 'dev:thing', '1.0.0', '--registry', registry]);
                assertEquals(two.code, 1, 'import at the root fails too');
                assertTrue(two.stderr.includes('rpack import runs inside a version folder: cd work/<version>, or pass -C work/<version>. The version folders are work/1.0.0, work/1.1.0.'),
                    `naming both folders (${two.stderr})`);

                // init refuses a name with its key before it chooses a key: no key is made, and nothing is written
                const other = join(dir, 'other');
                await fs.mkdir(other);
                const keyed = await rpack(['init', 'mb:user', '--key', 'fresh'], other);
                assertEquals(keyed.code, 1, 'init with a name and its key fails');
                assertTrue(keyed.stderr.includes("'mb:user' is not a path: rpack init takes the path alone, 'user', and the key with --key"), `and says the path (${keyed.stderr})`);
                assertEquals((await fs.readdir(other)).join(','), '', 'nothing is written');
                assertEquals((await KeyStore.open(keystore, hashSuite)).list().map((record) => record.label).join(','), 'dev', 'and no key is made');
            } finally {
                await fs.rm(dir, { recursive: true, force: true });
            }
        },
    },
];
