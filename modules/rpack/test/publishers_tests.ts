// Names for keys: a repository's publishers.json, a developer's own, and the
// keystore's labels.

import { assertEquals, assertTrue } from "@hhs3/util/dist/test.js";
import type { KeyVault, MemoryKeyVault } from "@hhs3/rdb_runtime";

import {
    addPublisher, buildVersion, importSchema, initProject, listPublishers, newVersion, publishRelease, releaseVersion, removePublisher, statusOf,
    type RpackContext,
} from "../src/commands.js";
import { parseReleaseFile } from "../src/format.js";
import { KeyDirectory } from "../src/keys.js";
import { MemoryProject, parsePublishers, parseRpackConfig, SCHEMA_SOURCE_FILE, SOURCE_FILE, workPath, type Publishers } from "../src/project.js";
import { registryKeys } from "../src/registry.js";
import { verifyRelease } from "../src/verify.js";
import { devKeys, expectThrows, PASSPHRASE, type DevKeys } from "./fixtures.js";

const TAGS = (key: string) => `CREATE SCHEMA $${key}:lib/tags AS (\n  TABLE tags (\n    label string PUB\n  )\n);\n`;

// A registry with lib/tags 1.0.0, published by a developer whose only key is
// `bob`: nobody else holds it.
async function bobsRegistry(): Promise<{ registry: MemoryProject; bob: string; side: DevKeys }> {
    const side = await devKeys(['bob']);
    const bob = side.keys.get('bob')!.keyId;
    const registry = new MemoryProject();
    const repo = new MemoryProject();
    const ctx: RpackContext = { project: repo, vault: side.vault };
    await initProject(repo, 'lib/tags', 'bob', { kind: 'schema', keyId: bob });
    await newVersion(ctx, '1.0.0');
    await repo.write(workPath('1.0.0', SCHEMA_SOURCE_FILE), TAGS('bob'));
    await releaseVersion(ctx, '1.0.0', (label) => side.vault.unlock(label, PASSPHRASE));
    await publishRelease(repo, registry);
    return { registry, bob, side };
}

const publishersOf = (project: MemoryProject): Publishers => parsePublishers(project.files.get('publishers.json') ?? '{}');
const names = (publishers: Publishers) => Object.keys(publishers).sort().join(',');

// A keystore that holds the keys of `vault`, with one of them under another label.
function relabelled(vault: MemoryKeyVault, from: string, to: string): KeyVault {
    const there = (ref: string) => (ref === to ? from : ref);
    return {
        list: () => vault.list().map((record) => (record.label === from ? { ...record, label: to } : record)),
        create: (label, passphrase, signingName) => vault.create(label, passphrase, signingName),
        unlock: (ref, passphrase) => vault.unlock(there(ref), passphrase),
        resolvePublic: (ref) => vault.resolvePublic(there(ref)),
        resolveRecord: (ref) => {
            const record = vault.resolveRecord(there(ref));
            return record.label === from ? { ...record, label: to } : record;
        },
    };
}

const catalog = (schema: string) => `CREATE CATALOG $dev:blog AS (\n  TABLEGROUP tags USING SCHEMA ${schema}\n);\n`;

export const publishersTests = [
    {
        name: "[RPACK41] a publisher whose key the developer does not hold: named by hand, added to the project when an import needs it, and the release ships the publisher's schema as signed",
        invoke: async () => {
            const { registry, bob } = await bobsRegistry();
            const me = await devKeys(['dev']);
            const dev = me.keys.get('dev')!.keyId;
            const blog = new MemoryProject();
            await initProject(blog, 'blog', 'dev', { keyId: dev });
            assertEquals(JSON.stringify(publishersOf(blog)), JSON.stringify({ dev }), "init records the repository's own key in publishers.json, under its label");
            assertTrue(!blog.files.get('rpack.json')!.includes(dev), 'and rpack.json holds no key');
            const ctx: RpackContext = { project: blog, vault: me.vault };
            await newVersion(ctx, '1.0.0');

            // Nothing here knows a `bob`: a pack and a registry name nobody
            const own = KeyDirectory.of({ vault: me.vault });
            await expectThrows(() => importSchema(blog, registry, '1.0.0', 'bob:lib/tags', undefined, { keys: own, confirm: async () => true }),
                "$bob names no key here: it is not one of the project's publishers, nor one of yours, nor a key in your keystore. "
                + "rpack publisher add bob '#<key id>' names a key for this project, and rkeys publisher add bob '<key id>' names one for you; rpack list shows the keys a registry holds",
                'a name nobody gave: the error says how one is given');

            // The developer's own name for the key, kept beside their keystore
            const mine = KeyDirectory.of({ vault: me.vault, mine: { robert: bob } });
            await expectThrows(() => importSchema(blog, registry, '1.0.0', 'robert:lib/tags', undefined, { keys: mine }),
                "'robert' is not one of this project's publishers, and the import needs it: rpack publisher add robert", 'with nobody to ask');
            const asked: string[] = [];
            await expectThrows(() => importSchema(blog, registry, '1.0.0', 'robert:lib/tags', undefined, { keys: mine, confirm: async (q) => { asked.push(q); return false; } }),
                "'robert' was not added to this project's publishers, so $robert:lib/tags is not imported", 'the answer was no');
            assertEquals(asked.join('|'), "Add robert (publisher of lib/tags) to this project's publishers?", 'the question names the publisher and what it publishes');
            assertEquals(names(publishersOf(blog)), 'dev', 'a refused import adds nothing');
            assertEquals((await blog.list('imports')).length, 0, 'and copies nothing');

            const imported = await importSchema(blog, registry, '1.0.0', 'robert:lib/tags', undefined, { keys: mine, confirm: async () => true });
            assertEquals(JSON.stringify(publishersOf(blog)), JSON.stringify({ dev, robert: bob }), "with a yes, the name is the project's too, with its key");
            assertTrue(imported.lines.includes(`added robert (#${bob.slice(0, 8)}) to publishers.json`), `and the import says so:\n${imported.lines.join('\n')}`);
            assertEquals(Object.keys(parseRpackConfig(blog.files.get('rpack.json')!).imports ?? {}).join(','), '$robert:lib/tags', 'the import is locked under the name');
            const copies = await blog.list('imports');
            assertTrue(copies.length === 1 && /^robert_lib_tags-1\.0\.0-[0-9a-f]{8}\.rpack$/.test(copies[0]!), `and its copy is named by it (${copies.join(', ')})`);
            const source = blog.files.get(workPath('1.0.0', SOURCE_FILE))!;
            assertTrue(source.includes("IMPORT SCHEMA $robert:lib/tags VERSION '1.0.0';"), `the source names the import as the project does:\n${source}`);
            // The same import again asks nothing: the name is the project's now
            await importSchema(blog, registry, '1.0.0', 'robert:lib/tags', undefined, { keys: own });

            // A source's names are the project's: one only the developer has is refused, with the name the project has for
            // that key, since a key has one name in a project
            const others = { ...ctx, publishers: { bobby: bob } };
            await blog.write(workPath('1.0.0', SOURCE_FILE), `IMPORT SCHEMA $robert:lib/tags VERSION '1.0.0';\n\n${catalog('$bobby:lib/tags')}`);
            const said = await buildVersion(others, '1.0.0').then(() => 'it built', (err) => ((err as { lines?: string[] }).lines ?? [String(err)]).join('\n'));
            assertTrue(said.includes('target-catalog.sql:4:32: $bobby is your name for the key this project calls $robert: write $robert'),
                `the build says which name, where, and what the project calls its key:\n${said}`);
            await expectThrows(() => addPublisher(others, 'bobby'), `the key #${bob.slice(0, 8)} is already 'robert' in this project: a key has one name in publishers.json`, 'a second name for a key');

            // The release: the publisher's schema as bob signed it, in a catalog signed by dev.
            // dev's key is found by its id: this keystore holds it as `santi`, and the project calls it `dev`.
            await blog.write(workPath('1.0.0', SOURCE_FILE), `IMPORT SCHEMA $robert:lib/tags VERSION '1.0.0';\n\n${catalog('$robert:lib/tags')}`);
            const santis = relabelled(me.vault, 'dev', 'santi');
            const unlocked: string[] = [];
            const released = await releaseVersion({ project: blog, vault: santis }, '1.0.0', (label) => { unlocked.push(label); return santis.unlock(label, PASSPHRASE); });
            assertEquals(unlocked.join(','), 'santi', "the keystore is asked for the key under the label it has there");
            const text = blog.files.get(`releases/${released.produced.name}.rpack`)!;
            const file = parseReleaseFile(text);
            const shipped = file.objects.find((object) => object.create['name'] === 'lib/tags')!;
            assertEquals(shipped.create['author'], bob, "the release ships bob's schema, as bob signed it");
            assertEquals(file.objects[file.objects.length - 1]!.create['author'], dev, "in dev's catalog");
            const report = await verifyRelease(text, { labels: KeyDirectory.of({ vault: me.vault }).inProject(publishersOf(blog)).labels() });
            assertTrue(report.ok, `it verifies: ${report.problems.join('; ')}`);
            assertEquals(report.summary!.schemas[0]!.line, '$robert:lib/tags 1.0.0', "and a report in the project shows the project's name for the key");
            assertEquals((await verifyRelease(text)).summary!.schemas[0]!.line, `#${bob.slice(0, 8)}:lib/tags 1.0.0`, 'with no names, the start of its id: a pack carries none');
            assertTrue(!text.includes('robert') && !text.includes('santi'), "the release file has nobody's names in it");

            // Another machine: the project's names mean the same keys there, whatever that developer calls them
            const them = await devKeys(['robert']);
            const elsewhere: RpackContext = { project: blog, vault: them.vault };
            const status = await statusOf(elsewhere, '1.0.0');
            assertEquals(status.draft.refusals.length, 0, `the released folder reads the same on another machine:\n${status.lines.join('\n')}`);
            const warned = status.lines.filter((line) => line.startsWith('Warning: this project calls'));
            assertEquals(warned.join('\n'), `Warning: this project calls the key #${bob.slice(0, 8)} 'robert', and in your keystore 'robert' is #${them.keys.get('robert')!.keyId.slice(0, 8)}: here it is the project's`,
                'and a name the project gives to another key than they do is the project\'s there, with a warning');
            await newVersion(elsewhere, '1.1.0');
            await blog.write(workPath('1.1.0', SOURCE_FILE), blog.files.get(workPath('1.1.0', SOURCE_FILE))!.replace('CREATE CATALOG $dev:blog AS (', 'CREATE CATALOG $dev:blog PARAMS (:admin identity) AS ('));
            await expectThrows(() => releaseVersion(elsewhere, '1.1.0', (label) => them.vault.unlock(label, PASSPHRASE)),
                `rpack.json's key 'dev' is the key #${dev.slice(0, 8)}, which is not in your keystore: only whoever holds it signs this repository's releases`, 'a release by someone who does not hold the key');
        },
    },
    {
        name: '[RPACK42] rpack publisher add, remove and list: a name the developer has, a key id whole or by its start, one name for a key, and the names a project relies on stay',
        invoke: async () => {
            const { registry, bob } = await bobsRegistry();
            const me = await devKeys(['dev', 'alice']);
            const dev = me.keys.get('dev')!.keyId;
            const alice = me.keys.get('alice')!.keyId;
            const shop = new MemoryProject();
            await initProject(shop, 'shop', 'dev', { keyId: dev });
            const ctx: RpackContext = { project: shop, vault: me.vault, publishers: { robert: bob } };
            await newVersion(ctx, '1.0.0');

            // A name the developer already has: one of their publishers, or a key of their keystore
            assertEquals((await addPublisher(ctx, 'robert')).join('|'), `added robert (#${bob.slice(0, 8)}) to publishers.json`, 'one of their own publishers, with its key');
            assertEquals((await addPublisher(ctx, 'alice')).join('|'), `added alice (#${alice.slice(0, 8)}) to publishers.json`, 'a key of their keystore, by its label');
            assertEquals((await addPublisher(ctx, 'dev')).join('|'), `dev is already #${dev.slice(0, 8)} in publishers.json`, "the repository's own key is there from init");
            assertEquals(JSON.stringify(publishersOf(shop)), JSON.stringify({ alice, dev, robert: bob }), 'publishers.json has them, by name');
            assertEquals(shop.files.get('publishers.json'), `{\n  "alice": "${alice}",\n  "dev": "${dev}",\n  "robert": "${bob}"\n}\n`, 'one name on each line');
            await expectThrows(() => addPublisher(ctx, 'carol'), "'carol' is not one of your publishers, nor a key in your keystore: give its key id, as in rpack publisher add carol '#<key id>'", 'a name nobody has');

            // One name for a key, one key for a name
            await expectThrows(() => addPublisher(ctx, 'bob', bob), `the key #${bob.slice(0, 8)} is already 'robert' in this project`, 'a second name for a key');
            await expectThrows(() => addPublisher(ctx, 'robert', alice), `this project already calls the key #${bob.slice(0, 8)} 'robert'`, 'a name that is taken');
            for (const [bad, why] of [['me', 'already means something in a statement'], ['9lives', 'is not a name'], ['a-b', 'is not a name']] as const) {
                await expectThrows(() => addPublisher(ctx, bad, bob), why, `the name '${bad}'`);
            }

            // remove, then by key id: whole, or by its start among the keys known here
            assertEquals((await removePublisher(ctx, 'robert')).join('|'), 'removed robert from publishers.json', 'a name nothing relies on goes');
            await expectThrows(() => removePublisher(ctx, 'robert'), "'robert' is not one of this project's publishers", 'a name that is not there');
            const none: RpackContext = { project: shop, vault: me.vault };
            await expectThrows(() => addPublisher(none, 'bob', `#${bob.slice(0, 10)}`), `#${bob.slice(0, 10)} is the start of no key known here`, 'the start of a key nothing here knows');
            const completed = await addPublisher(none, 'bob', `#${bob.slice(0, 10)}`, { known: await registryKeys(registry) });
            assertEquals(completed.join('|'), `added bob (#${bob.slice(0, 8)}) to publishers.json`, 'the start of a key the registry has packages under');
            assertEquals(publishersOf(shop)['bob'], bob, 'is completed to the whole id');
            await removePublisher(none, 'bob');
            assertEquals((await addPublisher(none, 'bob', bob)).join('|'), `added bob (#${bob.slice(0, 8)}) to publishers.json`, 'and a whole key id needs nothing to complete it');
            // a name for another key than the developer's own of that name: the project's stands, and the command says so
            const clash = await addPublisher({ project: shop, vault: me.vault, publishers: { carol: alice } }, 'carol', `#${dev}`).catch((err: Error) => [err.message]);
            assertTrue(clash.join('|').includes(`the key #${dev.slice(0, 8)} is already 'dev' in this project`), `a key the project already names: ${clash.join('|')}`);

            // list: each name with its key, and what the developer has of it
            const listed = (await listPublishers(ctx)).join('\n');
            assertEquals(listed, [
                `alice  #${alice}  (in your keystore)`,
                `bob    #${bob}  (yours as robert)`,
                `dev    #${dev}  (signs this repository, in your keystore)`,
            ].join('\n'), 'the list');

            // What the project relies on stays: the name of an import, and its own key
            await importSchema(shop, registry, '1.0.0', 'bob:lib/tags', undefined, { keys: KeyDirectory.of({ vault: me.vault }) });
            await expectThrows(() => removePublisher(ctx, 'bob'), "'bob' names the publisher of $bob:lib/tags, which this project imports", 'the name of an import');
            await expectThrows(() => removePublisher(ctx, 'dev'), "'dev' is this repository's own key, which signs its releases", "the repository's own key");

            // Importing by the start of the key id in a project that has a name for the key writes the name
            assertTrue(shop.files.get(workPath('1.0.0', SOURCE_FILE))!.includes("IMPORT SCHEMA $bob:lib/tags VERSION '1.0.0';"), 'the source has the import by name');
            // ...and in one that has none, the whole key id: no name is made up
            const bare = new MemoryProject();
            await initProject(bare, 'bare', 'dev', { keyId: dev });
            const bareCtx: RpackContext = { project: bare, vault: me.vault };
            await newVersion(bareCtx, '1.0.0');
            await importSchema(bare, registry, '1.0.0', `#${bob.slice(0, 10)}:lib/tags`, undefined, { keys: KeyDirectory.of({ vault: me.vault }) });
            assertEquals(names(publishersOf(bare)), 'dev', 'an import by key id adds no name');
            assertEquals(Object.keys(parseRpackConfig(bare.files.get('rpack.json')!).imports ?? {}).join(','), `#${bob}:lib/tags`, 'and is locked under the whole key id');
            await bare.write(workPath('1.0.0', SOURCE_FILE), `IMPORT SCHEMA #${bob.slice(0, 10)}:lib/tags VERSION '1.0.0';\n\nCREATE CATALOG $me:bare AS (\n  TABLEGROUP tags USING SCHEMA #${bob.slice(0, 10)}:lib/tags\n);\n`);
            const built = await buildVersion(bareCtx, '1.0.0');
            assertEquals(built.draft.refusals.length, 0, `a source may write the key by the start of its id: ${JSON.stringify(built.draft.refusals)}`);
            const update = bare.files.get(workPath('1.0.0', 'build/update.sql'))!;
            assertTrue(update.includes(`IMPORT SCHEMA #${bob}:lib/tags VERSION '1.0.0';`), `and what rpack writes has it whole:\n${update}`);
        },
    },
    {
        name: "[RPACK43] the names a command goes by: the project's first, then the developer's own, then the keystore's; the developer's two files may not disagree",
        invoke: async () => {
            const me = await devKeys(['dev', 'alice']);
            const dev = me.keys.get('dev')!.keyId;
            const alice = me.keys.get('alice')!.keyId;
            const stranger = (await devKeys(['x'])).keys.get('x')!.keyId;

            const own = KeyDirectory.of({ vault: me.vault, mine: { bob: stranger } });
            assertEquals(`${own.get('dev')?.keyId},${own.get('bob')?.keyId}`, `${dev},${stranger}`, "the keystore's labels and the developer's publishers are names");
            assertEquals(own.get('bob')?.publicKey, '', 'a publisher is known by its key id alone');
            assertEquals(own.labels().keyId?.(stranger), 'bob', 'and a key is shown by its name');
            assertEquals(own.held(stranger), undefined, 'a publisher is not a key the developer holds');
            assertEquals(own.held(dev)?.label, 'dev', 'a key of the keystore is');
            assertEquals(own.warnings.length, 0, 'nothing to warn about');
            await expectThrows(async () => KeyDirectory.of({ vault: me.vault, mine: { alice: stranger } }),
                `your publishers call the key #${stranger.slice(0, 8)} 'alice', and 'alice' is a key in your keystore (#${alice.slice(0, 8)}): one of the two has to change`, "the developer's own two files disagreeing");

            // In a project: its names first
            const project = own.inProject({ bob: alice, lib: stranger });
            assertEquals(project.get('bob')?.keyId, alice, "a name the project gives another key is the project's");
            assertEquals(project.warnings.join('|'), `this project calls the key #${alice.slice(0, 8)} 'bob', and in your publishers 'bob' is #${stranger.slice(0, 8)}: here it is the project's`, 'with a warning');
            assertEquals(project.labels().keyId?.(stranger), 'lib', "a key is shown by the project's name for it");
            assertEquals(project.labels().keyId?.(alice), 'bob', 'whatever the developer calls it');
            assertEquals(project.get('alice')?.keyId, alice, "the developer's other names still resolve");
            assertEquals(project.held(alice)?.label, 'alice', 'and the keystore still says what it holds, under its own label');
            assertEquals(project.keys().map((key) => key.label).sort().join(','), 'bob,dev,lib', 'each key once, under the name it is called by here');

            // publishers.json: its text, and what it refuses
            assertEquals(JSON.stringify(parsePublishers(`{ "mb": "${dev}" }`)), JSON.stringify({ mb: dev }), 'a file of names and key ids');
            for (const [text, why] of [
                ['[]', 'must be a JSON object'], ['{ "me": "x" }', 'already means something in a statement'], ['{ "a b": "x" }', 'is not a name'],
                ['{ "mb": 3 }', "'mb' must be a key id"], [`{ "mb": "${dev}", "sb": "${dev}" }`, "'mb' and 'sb' name the same key"], ['nope', 'is not valid JSON'],
            ] as const) {
                await expectThrows(async () => parsePublishers(text), why, `publishers.json as ${text}`);
            }
        },
    },
    {
        name: "[RPACK54] names checked as keys: rpack.json's key that names no key is refused at status and build in either kind of repository, one that publishers.json names is enough to build, and the developer's name for the repository's key says what the repository calls it",
        invoke: async () => {
            const dev = await devKeys(['mb', 'bob']);
            const mb = dev.keys.get('mb')!.keyId;
            // The developer's keystore calls the repository's key memoblocks; the repositories call it mb
            const vault = relabelled(dev.vault, 'mb', 'memoblocks');
            const carol = (await devKeys(['carol'])).keys.get('carol')!.keyId;
            const SCHEMA = (key: string) => `CREATE SCHEMA $${key}:user AS (\n  TABLE users (\n    name string PUB\n  )\n);\n`;
            const CATALOG = (key: string) => `CREATE SCHEMA $${key}:hhs/doc AS (\n  TABLE pages (\n    title string PUB\n  )\n);\n\nCREATE CATALOG $me:app AS (\n  TABLEGROUP doc USING SCHEMA $${key}:hhs/doc\n);\n`;
            // A repository under `key`, which its publishers.json names when `keyId` is given, its 1.0.0 written with `key`'s source
            const repository = async (kind: 'schema' | 'catalog', key: string, keyId: string | undefined, sourceKey = key) => {
                const project = new MemoryProject();
                const ctx: RpackContext = { project, vault };
                await initProject(project, kind === 'schema' ? 'user' : 'app', key, { ...(kind === 'schema' ? { kind: 'schema' as const } : {}), ...(keyId !== undefined ? { keyId } : {}) });
                await newVersion(ctx, '1.0.0');
                await project.write(workPath('1.0.0', kind === 'schema' ? SCHEMA_SOURCE_FILE : SOURCE_FILE), kind === 'schema' ? SCHEMA(sourceKey) : CATALOG(sourceKey));
                return ctx;
            };
            // What a command says, whether it fails or not
            const said = async (run: () => Promise<{ lines: string[] }>) => {
                try {
                    return (await run()).lines.join('\n');
                } catch (err) {
                    return [...((err as { lines?: string[] }).lines ?? []), err instanceof Error ? err.message : String(err)].join('\n');
                }
            };

            // A key that no file names: status and build refuse it, in either kind of repository
            const unknown = "rpack.json's key 'nokey' is not a key in your keystore, and publishers.json does not say which key it is";
            for (const kind of ['schema', 'catalog'] as const) {
                const ctx = await repository(kind, 'nokey', undefined);
                for (const [command, run] of [['status', () => statusOf(ctx, '1.0.0')], ['build', () => buildVersion(ctx, '1.0.0')]] as const) {
                    const text = await said(run);
                    assertTrue(text.includes(unknown), `a ${kind} repository's ${command} refuses a key that names no key:\n${text}`);
                }
            }

            // A key that publishers.json names and the keystore doesn't hold passes the check: a schema repository builds.
            // A catalog goes on to need its author's public key, which the keystore or an import would give.
            const named = await repository('schema', 'carol', carol);
            const built = await buildVersion(named, '1.0.0');
            assertEquals(built.draft.refusals.length, 0, `a schema repository whose key is named and not held builds: ${built.lines.join('\n')}`);
            assertTrue((await said(() => statusOf(named, '1.0.0'))).includes('Version: 1.0.0'), 'and has a status');
            const namedCatalog = await said(async () => buildVersion(await repository('catalog', 'carol', carol), '1.0.0'));
            assertTrue(!namedCatalog.includes(unknown) && namedCatalog.includes('the catalog writes the public key of $carol, which is not known here'),
                `a catalog's goes past the check, to its author's public key:\n${namedCatalog}`);

            // The developer's name for the repository's key: refused, with the repository's name for it
            const mine = await said(async () => statusOf(await repository('schema', 'mb', mb, 'memoblocks'), '1.0.0'));
            assertTrue(mine.includes('target-schema.sql writes $memoblocks:user: this project calls that key $mb, so write $mb:user or $me:user'),
                `a schema source is told what the project calls the key:\n${mine}`);
            const ours = await said(async () => statusOf(await repository('catalog', 'mb', mb, 'memoblocks'), '1.0.0'));
            assertTrue(ours.includes('$memoblocks is your name for the key this project calls $mb: write $mb'), `and so is a catalog source:\n${ours}`);

            // A name of another key, which the developer's keystore has and the project doesn't: as before
            const bobs = await said(async () => statusOf(await repository('schema', 'mb', mb, 'bob'), '1.0.0'));
            assertTrue(bobs.includes("target-schema.sql creates a schema under another key than rpack.json's, which signs its releases: write $mb:user or $me:user"),
                `a schema under another key:\n${bobs}`);
            const bobsCatalog = await said(async () => statusOf(await repository('catalog', 'mb', mb, 'bob'), '1.0.0'));
            assertTrue(bobsCatalog.includes("$bob is not one of this project's publishers: rpack publisher add bob"), `a catalog source with another key's name:\n${bobsCatalog}`);
        },
    },
];
