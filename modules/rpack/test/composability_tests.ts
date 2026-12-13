import { assertEquals, assertFalse, assertTrue } from "@hhs3/util/dist/test.js";
import { createBasicCrypto, HASH_SHA256 } from "@hhs3/crypto";
import { dag, position } from "@hhs3/dag";

import {
    buildVersion, importSchema as importCommand, indexRegistry, initProject, logReleases, newVersion, produceVersion, publishRelease, releaseVersion, registryName, RpackError,
    statusOf, type RpackContext,
} from "../src/commands.js";
import { isSchemaReleaseFile, parseAnyReleaseFile, parseReleaseFile, parseSchemaReleaseFile } from "../src/format.js";
import { formatReleaseConfirm, formatReleasePreview, type ReleasePreview } from "../src/format_draft.js";
import { HttpRegistry, type RegistryFetch } from "../src/http_registry.js";
import { formatInspectReport, inspectRelease } from "../src/inspect.js";
import { KeyDirectory } from "../src/keys.js";
import { NameError, resolveKey, type NameKeys } from "../src/names.js";
import {
    formatVersionFile, MemoryProject, parsePublishers, parseRpackConfig, readRepository, SCHEMA_SOURCE_FILE, SOURCE_FILE, UPGRADE_MANUAL_FILE, VERSION_FILE, workPath,
    type RegistryReader,
} from "../src/project.js";
import {
    buildRegistryIndex, formatRegistryIndex, hexOf, importFileName, listRegistry, packageDir, parseRegistryIndex, readLockedImports, readReleaseNamed, registryFileName,
    resolveCatalogInRegistry, writeRegistryIndex,
} from "../src/registry.js";
import type { AnyReleaseFile } from "../src/format.js";
import { Released } from "../src/released.js";
import { readSource } from "../src/source.js";
import { verifyRelease } from "../src/verify.js";
import { writeSource } from "../src/write_source.js";
import { devKeys as newDevKeys, expectThrows, PASSPHRASE, type DevKeys } from "./fixtures.js";
import type { RegistryOptions } from "../src/registry.js";

// The keys of the test in hand: a name's label is looked up in them, as the
// command line looks it up in the developer's keystore.
let cast: DevKeys;
async function devKeys(labels?: string[]): Promise<DevKeys> {
    cast = await newDevKeys(labels);
    return cast;
}
// A name the repository lacks is added to its publishers: the tests say yes, as a developer at a terminal would.
const importSchema = (project: MemoryProject, registry: RegistryReader, folder: string, name: string, version?: string, options: RegistryOptions = {}) =>
    importCommand(project, registry, folder, name, version, { confirm: async () => true, ...options, keys: cast.keys });
// A repository's publishers.json.
const publishersOf = (project: MemoryProject) => parsePublishers(project.files.get('publishers.json') ?? '{}');
// A name as a registry is asked for it.
const named = (name: string) => registryName(name, cast.keys);

// Where a registry files a release: under the key that signs it, its path and
// the id of its object.
function folderIn(key: string, file: AnyReleaseFile): string {
    return packageDir({ key, path: file.manifest.name, object: isSchemaReleaseFile(file) ? file.manifest.schema : file.manifest.catalog });
}
function placeIn(key: string, file: AnyReleaseFile): string {
    return `${folderIn(key, file)}/${registryFileName(file.manifest.name, file.manifest.version, file.manifest.release)}`;
}
// A release of `project`, by the name it has in releases/.
const releaseOf = (project: MemoryProject, name: string) => parseAnyReleaseFile(project.files.get(`releases/${name}.rpack`)!);
// The file names of releases in a registry folder and in imports/, from their
// names in releases/ (hhs_comments-1.1.0-91e03d12): a registry writes the last
// segment of the path, and imports/ the label of the key before it.
const inRegistry = (...names: string[]) => names.map((n) => `${n.slice(n.lastIndexOf('_') + 1)}.rpack`).sort().join(',');
const inImports = (...names: string[]) => names.map((n) => `alice_${n}.rpack`).sort().join(',');

const COMMENTS_100 = `CREATE SCHEMA $me:hhs/comments PARAMS (:maxLen integer DEFAULT 200) AS (
  TABLE comments (
    targetId string READONLY REFERENCES target.items,
    body string PUB,
    len integer READONLY
  ) ALLOW insert IF comments.len <= :maxLen
);
`;

const COMMENTS_110 = `CREATE SCHEMA $me:hhs/comments PARAMS (:maxLen integer DEFAULT 200, :allowAnon boolean DEFAULT false) AS (
  TABLE comments (
    targetId string READONLY REFERENCES target.items,
    body string PUB,
    len integer READONLY,
    pinned boolean NULL
  ) ALLOW insert IF comments.len <= :maxLen
);
`;

// The cast: `alice` is the author of the reusable schemas, and signs their
// releases. `dev` signs the catalogs that import them.
const unlockOf = (dev: DevKeys) => (label: string) => dev.vault.unlock(label, PASSPHRASE);

// A schema repository, signed by `key`. `release` writes a version's source
// and releases it, on `base` when given.
async function schemaRepo(dev: DevKeys, name: string, key = 'alice') {
    const project = new MemoryProject();
    const ctx: RpackContext = { project, vault: dev.vault };
    await initProject(project, name, key, { kind: 'schema' });
    const release = async (version: string, source: string, base?: string[]) => {
        await newVersion(ctx, version, base !== undefined ? { base } : {});
        await project.write(workPath(version, SCHEMA_SOURCE_FILE), source);
        return releaseVersion(ctx, version, unlockOf(dev));
    };
    return { project, ctx, release };
}

// A catalog repository, signed by `dev`.
async function catalogRepo(dev: DevKeys, name: string) {
    const project = new MemoryProject();
    const ctx: RpackContext = { project, vault: dev.vault };
    await initProject(project, name, 'dev');
    return { project, ctx };
}

// A catalog's source with one schema and one group on it, each name under a
// key as written: the schema is created under `create`, the group names it
// under `group`, and the catalog is created under `owner`.
const docCatalog = (create: string, group = create, owner = create) =>
    `CREATE SCHEMA ${create}:hhs/doc AS (\n  TABLE pages (\n    title string PUB\n  )\n);\n\nCREATE CATALOG ${owner}:app AS (\n  TABLEGROUP doc USING SCHEMA ${group}:hhs/doc\n);\n`;

// The schema a release file ships under the path `schema`, as verify reports it to a reader with the test's keystore.
async function shipped(project: MemoryProject, releaseName: string, schema: string) {
    const report = await verifyRelease(project.files.get(`releases/${releaseName}.rpack`)!, { labels: cast.keys.labels() });
    assertTrue(report.ok, `${releaseName} verifies: ${report.problems.join('; ')}`);
    return report.summary!.schemas.find((s) => s.name === schema)!;
}

const THINGS_100 = `CREATE SCHEMA $me:acme/deep/things AS (
  TABLE things (
    title string PUB
  )
);
`;

const THINGS_110 = `CREATE SCHEMA $me:acme/deep/things AS (
  TABLE things (
    title string PUB
  ),
  TABLE tags (
    label string PUB
  )
);
`;

const SHOP_100 = `IMPORT SCHEMA $alice:acme/deep/things VERSION '1.0.0';

CREATE CATALOG $dev:shop AS (
  TABLEGROUP things USING SCHEMA $alice:acme/deep/things
);
`;

type ShopRegistry = {
    registry: MemoryProject;
    published: string[];
    things100: string;
    things110: string;
    shop100: string;
    // The catalog's repository, to release more of it.
    shop: { project: MemoryProject; ctx: RpackContext; unlock: ReturnType<typeof unlockOf> };
    // The key id of the schema's author, who signs its releases, and of the
    // catalog's.
    author: string;
    owner: string;
};

// A registry holding the schema acme/deep/things at 1.0.0 and 1.1.0 (which adds
// a table), signed by alice, and the catalog shop 1.0.0 made on the schema's
// 1.0.0, signed by dev.
async function shopRegistry(): Promise<ShopRegistry> {
    const dev = await devKeys();
    const registry = new MemoryProject();
    const author = dev.keys.get('alice')!.keyId;
    const owner = dev.keys.get('dev')!.keyId;

    const things = await schemaRepo(dev, 'acme/deep/things');
    const s100 = await things.release('1.0.0', THINGS_100);
    const s110 = await things.release('1.1.0', THINGS_110);
    const published = await publishRelease(things.project, registry);

    const { project: catProj, ctx: catCtx } = await catalogRepo(dev, 'shop');
    await newVersion(catCtx, '1.0.0');
    await importSchema(catProj, registry, '1.0.0', 'alice:acme/deep/things', '1.0.0');
    await catProj.write(workPath('1.0.0', SOURCE_FILE), SHOP_100);
    await catProj.write(workPath('1.0.0', VERSION_FILE), formatVersionFile({ base: [], note: 'the first shop' }));
    const unlock = unlockOf(dev);
    const c100 = await releaseVersion(catCtx, '1.0.0', unlock);
    published.push(...await publishRelease(catProj, registry));

    return {
        registry,
        published,
        things100: placeIn(author, releaseOf(things.project, s100.produced.name)),
        things110: placeIn(author, releaseOf(things.project, s110.produced.name)),
        shop100: placeIn(owner, releaseOf(catProj, c100.produced.name)),
        shop: { project: catProj, ctx: catCtx, unlock },
        author,
        owner,
    };
}

async function expectRpackError(fn: () => Promise<unknown>, check: (err: RpackError) => void, what: string): Promise<void> {
    try {
        await fn();
    } catch (err) {
        if (err instanceof RpackError) {
            check(err);
            return;
        }
        throw err;
    }
    throw new Error(`${what}: expected RpackError`);
}

export const composabilityTests = [
    {
        name: '[RPACK20] schema repository: init with a key, build, release as signed entries, params, verify, and tamper checks',
        invoke: async () => {
            const dev = await devKeys();
            const unlock = unlockOf(dev);
            const alice = dev.keys.get('alice')!.keyId;
            const schemaProj = new MemoryProject();
            const ctx: RpackContext = { project: schemaProj, vault: dev.vault };

            await expectThrows(() => initProject(schemaProj, 'hhs/comments', '', { kind: 'schema' }), 'needs a key', 'a schema repository without a key');
            await initProject(schemaProj, 'hhs/comments', 'alice', { kind: 'schema' });
            const cfg = parseRpackConfig(schemaProj.files.get('rpack.json')!);
            assertEquals(cfg.kind, 'schema', 'rpack.json records kind = schema');
            assertEquals(cfg.name, 'hhs/comments', 'rpack.json records schema name');
            assertEquals(cfg.key, 'alice', 'and the key that signs its releases');

            // 1.0.0
            await newVersion(ctx, '1.0.0');
            assertTrue(schemaProj.files.get(workPath('1.0.0', SCHEMA_SOURCE_FILE))!.includes('CREATE SCHEMA $alice:hhs/comments'),
                'schema skeleton written to target-schema.sql');

            // BY in target-schema.sql is refused
            await schemaProj.write(workPath('1.0.0', SCHEMA_SOURCE_FILE),
                COMMENTS_100.replace('CREATE SCHEMA $me:hhs/comments', 'CREATE SCHEMA $me:hhs/comments BY $alice'));
            await expectRpackError(
                () => buildVersion(ctx, '1.0.0'),
                (err) => assertTrue(err.lines.join('\n').includes('remove BY'), `expected a BY refusal, got: ${err.lines.join('\n')}`),
                'BY in target-schema.sql',
            );

            // ...and so is a name under another key than the repository's
            await schemaProj.write(workPath('1.0.0', SCHEMA_SOURCE_FILE), COMMENTS_100.replace('$me:hhs/comments', '$dev:hhs/comments'));
            await expectRpackError(
                () => buildVersion(ctx, '1.0.0'),
                (err) => assertTrue(err.lines.join('\n').includes("under another key than rpack.json's, which signs its releases: write $alice:hhs/comments or $me:hhs/comments"),
                    `expected a refusal of the key, got: ${err.lines.join('\n')}`),
                'another key in target-schema.sql',
            );

            await schemaProj.write(workPath('1.0.0', SCHEMA_SOURCE_FILE), COMMENTS_100);
            const b100 = await buildVersion(ctx, '1.0.0');
            assertEquals(b100.draft.refusals.length, 0, '1.0.0 builds cleanly');
            assertTrue(schemaProj.files.get(workPath('1.0.0', 'build/update.sql'))!.includes(':maxLen integer DEFAULT 200'),
                'build/update.sql renders PARAMS');

            // The first release is the schema's create, signed by rpack.json's key
            const r100 = await releaseVersion(ctx, '1.0.0', unlock);
            const f100Text = schemaProj.files.get(`releases/${r100.produced.name}.rpack`)!;
            const f100 = parseSchemaReleaseFile(f100Text);
            assertTrue(isSchemaReleaseFile(f100), 'produced file is a SchemaReleaseFile');
            assertEquals(f100.manifest.kind, 'schema', 'manifest.kind is schema');
            assertEquals(f100.manifest.release, f100.manifest.schema, 'the first release is the create, whose hash is the schema\'s id');
            assertEquals(f100.objects.length, 1, 'the file holds one object, the schema');
            assertEquals(f100.objects[0]!.entries.length, 0, 'with no entry beyond its create');
            assertEquals(f100.objects[0]!.create['author'], alice, 'the create is signed by the key, which is the schema\'s author');
            const v100 = await verifyRelease(f100Text);
            assertTrue(v100.ok, '1.0.0 verifies');
            assertEquals(v100.summary?.signer, alice, 'verify reports who signed the release');

            // 1.1.0: adding a param without DEFAULT on ALTER SCHEMA is refused
            await newVersion(ctx, '1.1.0');
            await schemaProj.write(workPath('1.1.0', SCHEMA_SOURCE_FILE),
                COMMENTS_110.replace(':allowAnon boolean DEFAULT false', ':allowAnon boolean'));
            const bBadParam = await buildVersion(ctx, '1.1.0');
            assertTrue(bBadParam.draft.refusals.some((r) => r.message.includes('needs a DEFAULT')),
                'new parameter without DEFAULT on schema update is refused');
            assertFalse(bBadParam.lines.some((l) => l.startsWith('Removed')), 'a refusal with no earlier build removes nothing, and says nothing');

            // A refused or failed build removes the build/update.sql an earlier one left
            const update110 = workPath('1.1.0', 'build/update.sql');
            await schemaProj.write(workPath('1.1.0', SCHEMA_SOURCE_FILE), COMMENTS_110);
            await buildVersion(ctx, '1.1.0');
            assertTrue(schemaProj.files.has(update110), '1.1.0 builds');
            await schemaProj.write(workPath('1.1.0', SCHEMA_SOURCE_FILE),
                COMMENTS_110.replace(':allowAnon boolean DEFAULT false', ':allowAnon boolean'));
            const refusedAfter = await buildVersion(ctx, '1.1.0');
            assertTrue(refusedAfter.draft.refusals.length > 0, 'the build is refused again');
            assertFalse(schemaProj.files.has(update110), 'a refused schema build removes the earlier build/update.sql');
            assertEquals(refusedAfter.lines[refusedAfter.lines.length - 1], 'Removed the earlier build/update.sql',
                `and says so last:\n${refusedAfter.lines.join('\n')}`);
            await schemaProj.write(workPath('1.1.0', SCHEMA_SOURCE_FILE), COMMENTS_110);
            await buildVersion(ctx, '1.1.0');
            await schemaProj.write(workPath('1.1.0', SCHEMA_SOURCE_FILE), 'NOT SQL\n');
            await expectRpackError(
                () => buildVersion(ctx, '1.1.0'),
                (err) => {
                    assertEquals(err.lines[0], 'Error assembling 1.1.0', `a failed build names the version:\n${err.lines.join('\n')}`);
                    assertEquals(err.lines[err.lines.length - 1], 'Removed the earlier build/update.sql', `and says it removed the earlier build:\n${err.lines.join('\n')}`);
                },
                'unreadable target-schema.sql fails build',
            );
            assertFalse(schemaProj.files.has(update110), 'a failed schema build removes the earlier build/update.sql');
            await expectRpackError(
                () => statusOf(ctx, '1.1.0'),
                (err) => assertEquals(err.lines[0], 'Schema "hhs/comments"', `a failed status names the schema:\n${err.lines.join('\n')}`),
                'unreadable target-schema.sql fails status',
            );

            // 1.1.0 with DEFAULT builds and releases: an update of the same schema, on 1.0.0
            await schemaProj.write(workPath('1.1.0', SCHEMA_SOURCE_FILE), COMMENTS_110);
            const r110 = await releaseVersion(ctx, '1.1.0', unlock);
            const f110Text = schemaProj.files.get(`releases/${r110.produced.name}.rpack`)!;
            const f110 = parseSchemaReleaseFile(f110Text);
            assertEquals(f110.manifest.schema, f100.manifest.schema, '1.1.0 is a release of the same schema');
            assertEquals(f110.objects[0]!.entries.map((e) => e.hash).join(','), f110.manifest.release, '1.1.0 ships the create and its own entry');
            assertEquals(f110.manifest.parents.join(','), f100.manifest.release, 'whose parent is 1.0.0');
            assertEquals((f110.objects[0]!.entries[0]!.payload as { author: string }).author, alice, 'signed by the same key');
            const v110 = await verifyRelease(f110Text);
            assertTrue(v110.ok, '1.1.0 verifies');

            // Status and log work in a schema repo
            const st = await statusOf(ctx, '1.1.0');
            assertEquals(st.lines[0], 'Schema "hhs/comments"', `status names the schema, not a catalog:\n${st.lines.join('\n')}`);
            assertTrue(st.lines.join('\n').includes('hhs/comments 1.1.0'), 'status prints schema header');
            assertEquals(st.draft.refusals.length, 0, `the released folder's status is not refused:\n${st.lines.join('\n')}`);
            assertEquals(st.lines[4], `Released as ${r110.produced.name}`, 'status names the release made from the folder');
            const log = await logReleases(ctx);
            assertEquals(log.length, 2, 'log lists 1.0.0 and 1.1.0');

            // An entry that was changed no longer hashes to what the file records
            const tampered = JSON.parse(f110Text);
            tampered.objects[0].entries[0].payload.version = '1.2.0';
            const badVer = await verifyRelease(JSON.stringify(tampered));
            assertFalse(badVer.ok, 'a tampered entry fails verification');

            // ...and one that records its new hash is still not signed by its author
            const forged = JSON.parse(f110Text);
            const entry = forged.objects[0].entries[0];
            entry.payload.note = 'not what alice signed';
            entry.hash = dag.createEntry(entry.payload, {}, position(...entry.prevs), createBasicCrypto().hash(HASH_SHA256)).hash;
            forged.manifest.release = entry.hash;
            forged.manifest.note = entry.payload.note;
            const badSignature = await verifyRelease(JSON.stringify(forged));
            assertTrue(!badSignature.ok && badSignature.problems.join(' ').includes('signature'),
                `a wrongly signed entry fails verification: ${badSignature.problems.join('; ')}`);
        },
    },
    {
        name: '[RPACK21] registry publish & import: a schema is imported as it is, with its id and entries; tableMaps, and effective group params',
        invoke: async () => {
            const dev = await devKeys();
            const unlock = unlockOf(dev);
            const alice = dev.keys.get('alice')!.keyId;
            const registry = new MemoryProject();

            // 1. Create and publish hhs/comments 1.0.0 and 1.1.0
            const comments = await schemaRepo(dev, 'hhs/comments');
            await comments.release('1.0.0', COMMENTS_100);
            await comments.release('1.1.0', COMMENTS_110);

            const pubLines = await publishRelease(comments.project, registry);
            assertEquals(pubLines.filter((line) => line.startsWith('published ')).length, 2, 'published both 1.0.0 and 1.1.0 to registry');
            assertEquals(pubLines.length, 3, `and the index is the only other line:\n${pubLines.join('\n')}`);
            const index = parseRegistryIndex(registry.files.get('index.json')!).packages.find((pkg) => pkg.name === 'hhs/comments')!;
            assertEquals(index.key, alice, 'the index lists the package under the key that signs it');
            assertEquals((await registry.list(packageDir({ key: alice, path: 'hhs/comments', object: index.object }))).length, 2,
                'and the registry files it under that key, its path, and the id of its schema');

            // 2. Initialize catalog repo `blog` and import hhs/comments 1.0.0
            const { project: catProj, ctx: catCtx } = await catalogRepo(dev, 'blog');
            await newVersion(catCtx, '1.0.0');

            const imp100 = await importSchema(catProj, registry, '1.0.0', 'alice:hhs/comments', '1.0.0');
            assertEquals(imp100.file.manifest.version, '1.0.0', 'imported 1.0.0');
            const lock = parseRpackConfig(catProj.files.get('rpack.json')!).imports?.['$alice:hhs/comments'];
            assertEquals(lock?.versions['1.0.0'], imp100.file.manifest.release, 'rpack.json locks the entry of hhs/comments 1.0.0');
            assertEquals(lock?.schema, imp100.file.manifest.schema, 'the schema\'s id');
            assertEquals(JSON.stringify(publishersOf(catProj)), JSON.stringify({ alice }), "and the repository's publishers.json has the name its import is under, with its key");
            assertTrue(!catProj.files.get('rpack.json')!.includes(alice), 'which is not in rpack.json');
            assertTrue(imp100.lines.some((line) => line === `added alice (#${alice.slice(0, 8)}) to publishers.json`), `the import says it added the name:\n${imp100.lines.join('\n')}`);
            assertEquals(index.object, lock?.schema, 'the id the registry has the name under');

            const blog100 = `IMPORT SCHEMA $alice:hhs/comments VERSION '1.0.0';

CREATE SCHEMA $me:blog/posts AS (
  TABLE articles (
    title string PUB
  )
);

CREATE CATALOG $dev:blog AS (
  TABLEGROUP posts USING SCHEMA $dev:blog/posts,
  TABLEGROUP post_comments USING SCHEMA $alice:hhs/comments
    BIND target => posts (items => articles)
    WITH PARAMS (:maxLen = 500)
);
`;
            await catProj.write(workPath('1.0.0', SOURCE_FILE), blog100);
            const built100 = await buildVersion(catCtx, '1.0.0');
            assertTrue(!built100.draft.schemas.some((step) => (step.kind === 'create' ? step.schema.name : step.schema) === 'hhs/comments'),
                'the release signs nothing for the imported schema');
            const rel100 = await releaseVersion(catCtx, '1.0.0', unlock);
            const rel100File = parseReleaseFile(catProj.files.get(`releases/${rel100.produced.name}.rpack`)!);
            assertTrue((await verifyRelease(rel100File)).ok, 'blog 1.0.0 release verifies');
            const commentsObj100 = rel100File.objects.find((o) => o.create['name'] === 'hhs/comments')!;
            assertEquals(commentsObj100.id, imp100.file.manifest.schema, 'the catalog ships the schema itself, under its own id');
            assertEquals(commentsObj100.create['author'], alice, 'with the create its author signed');
            assertEquals(commentsObj100.entries.length, 0, 'hhs/comments at 1.0.0 is at genesis in blog 1.0.0');

            // 3. Start blog 1.1.0: writeFresh preserves IMPORT SCHEMA and renders BIND tableMaps + WITH PARAMS
            await newVersion(catCtx, '1.1.0');
            const fresh110 = catProj.files.get(workPath('1.1.0', SOURCE_FILE))!;
            assertTrue(fresh110.includes("IMPORT SCHEMA $alice:hhs/comments VERSION '1.0.0';"),
                `fresh 1.1.0 keeps IMPORT SCHEMA: ${fresh110}`);
            assertTrue(fresh110.includes('items => articles') && fresh110.includes(':maxLen = 500'),
                `fresh 1.1.0 keeps tableMaps and WITH PARAMS: ${fresh110}`);

            // Upgrade hhs/comments to 1.1.0 via rpack import (omitting version picks highest = 1.1.0)
            const imp110 = await importSchema(catProj, registry, '1.1.0', 'alice:hhs/comments');
            assertEquals(imp110.file.manifest.version, '1.1.0', 'import without version picks highest (1.1.0)');
            const updated110 = catProj.files.get(workPath('1.1.0', SOURCE_FILE))!;
            assertTrue(updated110.includes("IMPORT SCHEMA $alice:hhs/comments VERSION '1.1.0';"),
                'rpack import updates IMPORT SCHEMA VERSION in target-catalog.sql in place');

            // Effective parameter comparison: removing :maxLen = 500 (differs from default 200) is refused!
            await catProj.write(workPath('1.1.0', SOURCE_FILE), updated110.replace('\n    WITH PARAMS (:maxLen = 500)', ''));
            const bRemovedOverride = await buildVersion(catCtx, '1.1.0');
            assertTrue(bRemovedOverride.draft.refusals.some((r) => r.message.includes('param :maxLen is removed from WITH PARAMS') && (r.hint ?? '').includes("write the default's value")),
                `removing non-default group param override is refused with hint: ${JSON.stringify(bRemovedOverride.draft.refusals)}`);

            // Updating :maxLen = 1000 and setting :allowAnon = false (same as default false) succeeds
            await catProj.write(workPath('1.1.0', SOURCE_FILE),
                updated110.replace(':maxLen = 500', ':maxLen = 1000, :allowAnon = false'));
            const rel110 = await releaseVersion(catCtx, '1.1.0', unlock);
            const rel110File = parseReleaseFile(catProj.files.get(`releases/${rel110.produced.name}.rpack`)!);
            assertTrue((await verifyRelease(rel110File)).ok, 'blog 1.1.0 release verifies');
            const commentsObj110 = rel110File.objects.find((o) => o.create['name'] === 'hhs/comments')!;
            assertEquals(commentsObj110.id, commentsObj100.id, 'the schema is the same object across releases');
            assertEquals(commentsObj110.entries.map((e) => e.hash).join(','), imp110.file.manifest.release, 'blog 1.1.0 ships the author\'s 1.1.0 entry, as it is');

            // Another catalog that imports the schema holds the same id and the same entries
            const { project: wiki, ctx: wikiCtx } = await catalogRepo(dev, 'wiki');
            await newVersion(wikiCtx, '1.0.0');
            await importSchema(wiki, registry, '1.0.0', 'alice:hhs/comments', '1.1.0');
            await wiki.write(workPath('1.0.0', SOURCE_FILE), blog100.replace("VERSION '1.0.0'", "VERSION '1.1.0'").replace(/blog/g, 'wiki').replace('\n    WITH PARAMS (:maxLen = 500)', ''));
            const wikiRel = await releaseVersion(wikiCtx, '1.0.0', unlock);
            const wikiObj = parseReleaseFile(wiki.files.get(`releases/${wikiRel.produced.name}.rpack`)!).objects.find((o) => o.create['name'] === 'hhs/comments')!;
            assertEquals(JSON.stringify(wikiObj), JSON.stringify(commentsObj110), 'two catalogs that import one schema hold the same object');

            // 4. Publish blog 1.0.0 and 1.1.0 to registry and resolve via resolveCatalogInRegistry
            await publishRelease(catProj, registry);
            const resolvedLatest = await resolveCatalogInRegistry(registry, named('dev:blog'));
            assertEquals(resolvedLatest?.file.manifest.version, '1.1.0', 'resolveCatalogInRegistry picks 1.1.0');
            const resolvedDescendant = await resolveCatalogInRegistry(registry, named('dev:blog'), {
                catalogId: rel100File.manifest.catalog,
                afterRelease: rel100File.manifest.release,
                maxMajor: 1,
            });
            assertEquals(resolvedDescendant?.file.manifest.version, '1.1.0', 'resolveCatalogInRegistry finds descendant for rhost update --pull');

            // Refusal when trying to resolve a schema pack as a catalog
            let schemaAsCatalogThrew = false;
            try {
                await resolveCatalogInRegistry(registry, named('alice:hhs/comments'));
            } catch (err) {
                schemaAsCatalogThrew = (err as Error).message.includes("'$alice:hhs/comments' is a schema, not a catalog");
            }
            assertTrue(schemaAsCatalogThrew, 'resolveCatalogInRegistry refuses a schema pack');
        },
    },
    {
        name: '[RPACK22] an import and a schema the catalog creates are two names: a group does not move from one to the other, and an import does not take a name the catalog created',
        invoke: async () => {
            const dev = await devKeys();
            const unlock = unlockOf(dev);
            const registry = new MemoryProject();

            // Publish alice's hhs/comments 1.0.0 and 2.0.0
            const comments = await schemaRepo(dev, 'hhs/comments');
            await comments.release('1.0.0', COMMENTS_100);
            await comments.release('2.0.0', COMMENTS_110);
            await publishRelease(comments.project, registry);

            // Release blog 1.0.0 with imported $alice:hhs/comments 1.0.0
            const { project: catProj, ctx: catCtx } = await catalogRepo(dev, 'blog');
            await newVersion(catCtx, '1.0.0');
            await importSchema(catProj, registry, '1.0.0', 'alice:hhs/comments', '1.0.0');
            const posts = (commentsName: string) => `CREATE SCHEMA $me:blog/posts AS (
  TABLE items (
    title string PUB
  )
);

CREATE CATALOG $dev:blog AS (
  TABLEGROUP target USING SCHEMA $dev:blog/posts,
  TABLEGROUP comments USING SCHEMA ${commentsName} BIND target => target
);
`;
            await catProj.write(workPath('1.0.0', SOURCE_FILE), `IMPORT SCHEMA $alice:hhs/comments VERSION '1.0.0';\n\n${posts('$alice:hhs/comments')}`);
            await releaseVersion(catCtx, '1.0.0', unlock);

            // In 1.1.0 the import is replaced by a CREATE SCHEMA with the same path and a column more.
            // What the catalog creates is under its own key, so it is another name: the group's is not defined any more
            await newVersion(catCtx, '1.1.0');
            const inline = COMMENTS_100.replace('len integer READONLY\n', 'len integer READONLY,\n    edited boolean NULL\n');
            await catProj.write(workPath('1.1.0', SOURCE_FILE), `${inline}\n${posts('$alice:hhs/comments')}`);
            await expectRpackError(
                () => buildVersion(catCtx, '1.1.0'),
                (err) => assertTrue(err.lines.join('\n').includes("Unknown schema '$alice:hhs/comments' (there is $dev:hhs/comments)"),
                    `a group on a name the source no longer has, and the name it does have, by its label:\n${err.lines.join('\n')}`),
                'a group on an import the source dropped',
            );
            // ...and with the group on the new schema, the import is missing and the group would change schema
            await catProj.write(workPath('1.1.0', SOURCE_FILE), `${inline}\n${posts('$dev:hhs/comments')}`);
            const b110 = await buildVersion(catCtx, '1.1.0');
            const refused110 = b110.draft.refusals.map((r) => r.message).join('\n');
            assertTrue(refused110.includes("schema $alice:hhs/comments is missing from target-catalog.sql (group comments uses it); schemas can't be removed"),
                `replacing an import with a schema of the catalog's own is refused:\n${refused110}`);

            // The other way: a catalog that created $dev:hhs/comments does not move its group to alice's
            const { project: own, ctx: ownCtx } = await catalogRepo(dev, 'blog');
            await newVersion(ownCtx, '1.0.0');
            await own.write(workPath('1.0.0', SOURCE_FILE), `${COMMENTS_100}\n${posts('$dev:hhs/comments')}`);
            await releaseVersion(ownCtx, '1.0.0', unlock);
            await newVersion(ownCtx, '1.1.0');
            await importSchema(own, registry, '1.1.0', 'alice:hhs/comments', '1.0.0');
            await own.write(workPath('1.1.0', SOURCE_FILE), `IMPORT SCHEMA $alice:hhs/comments VERSION '1.0.0';\n\n${posts('$alice:hhs/comments')}`);
            const moved = (await buildVersion(ownCtx, '1.1.0')).draft.refusals.map((r) => r.message).join('\n');
            assertTrue(moved.includes("schema $dev:hhs/comments is missing from target-catalog.sql (group comments uses it); schemas can't be removed"),
                `a schema the catalog created is not dropped for an import:\n${moved}`);

            // ...and an import under the catalog's own key, another schema with the name the catalog created, does not replace it
            // (the same CREATE SCHEMA signed by the same key would be the very schema the catalog created: this one has a column more)
            const mine = await schemaRepo(dev, 'hhs/comments', 'dev');
            await mine.release('1.0.0', COMMENTS_110);
            await publishRelease(mine.project, registry);
            await importSchema(own, registry, '1.1.0', 'dev:hhs/comments', '1.0.0');
            await own.write(workPath('1.1.0', SOURCE_FILE), `IMPORT SCHEMA $dev:hhs/comments VERSION '1.0.0';\n\n${posts('$dev:hhs/comments')}`);
            const swapped = await buildVersion(ownCtx, '1.1.0');
            assertTrue(swapped.draft.refusals.some((r) => r.message.includes('schema $dev:hhs/comments: the import is another schema') && r.message.includes("can't be replaced")),
                `an import cannot take the place of a schema the catalog created: ${JSON.stringify(swapped.draft.refusals)}`);
        },
    },
    {
        name: '[RPACK23] multi-version import, a fork of the import, and branch merge',
        invoke: async () => {
            const dev = await devKeys();
            const unlock = unlockOf(dev);
            const registry = new MemoryProject();
            const notes100 = `CREATE SCHEMA $me:hhs/notes AS (
  TABLE notes (
    body string PUB
  ) ALLOW insert IF true
);
`;
            const notes110 = `CREATE SCHEMA $me:hhs/notes AS (
  TABLE notes (
    body string PUB,
    pinned boolean NULL
  ) ALLOW insert IF false
);
`;
            const notes101 = `CREATE SCHEMA $me:hhs/notes AS (
  TABLE notes (
    body string PUB,
    flagged boolean NULL
  ) ALLOW insert IF true
);
`;
            const notes = await schemaRepo(dev, 'hhs/notes');
            await notes.release('1.0.0', notes100);
            await notes.release('1.1.0', notes110);
            await notes.release('1.0.1', notes101, ['1.0.0']);
            await publishRelease(notes.project, registry);

            const catalogOf = (name: string, versions: string, alter = '') => `${versions}
${alter}

CREATE CATALOG $dev:${name} AS (
  TABLEGROUP notes USING SCHEMA ${alter.includes('FORK TO $dev:blog/notes') ? '$dev:blog/notes' : '$alice:hhs/notes'}
);
`;
            const FORK = `ALTER SCHEMA $alice:hhs/notes FORK TO $dev:blog/notes AS (\n  ADD COLUMN notes.modNote string NULL,\n  SET ALLOW RULES notes (\n    ALLOW insert IF false\n  )\n);`;

            const { project: blog, ctx: blogCtx } = await catalogRepo(dev, 'blog');
            await newVersion(blogCtx, '1.0.0');
            await importSchema(blog, registry, '1.0.0', 'alice:hhs/notes', '1.0.0');

            // What a catalog changes in an import is a fork, and has to be named
            await blog.write(workPath('1.0.0', SOURCE_FILE), catalogOf('blog', `IMPORT SCHEMA $alice:hhs/notes VERSION '1.0.0';`, FORK.replace(' FORK TO $dev:blog/notes', '')));
            await expectRpackError(
                () => buildVersion(blogCtx, '1.0.0'),
                (err) => assertTrue(err.lines.join('\n').includes('makes a fork of it: add FORK TO'), `an ALTER SCHEMA on an import with no FORK TO: ${err.lines.join('\n')}`),
                'ALTER SCHEMA on an import without FORK TO',
            );

            await blog.write(workPath('1.0.0', SOURCE_FILE), catalogOf('blog', `IMPORT SCHEMA $alice:hhs/notes VERSION '1.0.0';`, FORK));
            const forked = await buildVersion(blogCtx, '1.0.0');
            assertEquals(forked.draft.refusals.length, 0, `the fork builds: ${JSON.stringify(forked.draft.refusals)}`);
            const update = blog.files.get(workPath('1.0.0', 'build/update.sql'))!;
            assertTrue(update.includes("ALTER SCHEMA $alice:hhs/notes FORK TO $dev:blog/notes VERSION '1.0.1' AS (   -- on: $alice:hhs/notes 1.0.0"),
                `the fork's entry takes the next version above the import, with no reserved range: ${update}`);
            assertTrue(!update.includes('CREATE SCHEMA'), `the import is not created again: ${update}`);
            assertTrue(forked.lines.join('\n').includes('fork $dev:blog/notes on $alice:hhs/notes 1.0.0\n  mergeable: yes'), `the build says where the fork stands:\n${forked.lines.join('\n')}`);
            const first = await releaseVersion(blogCtx, '1.0.0', unlock);
            assertEquals((await shipped(blog, first.produced.name, 'hhs/notes')).line, '$dev:blog/notes 1.0.1, on $alice:hhs/notes 1.0.0', 'the release ships the schema on the fork');

            await newVersion(blogCtx, '1.1.0');
            await importSchema(blog, registry, '1.1.0', 'alice:hhs/notes', '1.1.0');
            await blog.write(workPath('1.1.0', SOURCE_FILE), catalogOf('blog', `IMPORT SCHEMA $alice:hhs/notes VERSION '1.1.0';`,
                `ALTER SCHEMA $alice:hhs/notes FORK TO $dev:blog/notes VERSION '9.0.0' AS (\n  ADD COLUMN notes.extra string NULL\n);`));
            await expectRpackError(
                () => buildVersion(blogCtx, '1.1.0'),
                (err) => assertTrue(err.lines.join('\n').includes('remove VERSION'), `version on a fork: ${err.lines.join('\n')}`),
                'VERSION on the ALTER SCHEMA of an import',
            );

            // The fork follows upstream: it is written again, with the new import as its base
            await blog.write(workPath('1.1.0', SOURCE_FILE), catalogOf('blog', `IMPORT SCHEMA $alice:hhs/notes VERSION '1.1.0';`, FORK));
            const warned = await buildVersion(blogCtx, '1.1.0');
            assertEquals(warned.draft.refusals.length, 0, `the kept fork builds: ${JSON.stringify(warned.draft.refusals)}`);
            const followed = blog.files.get(workPath('1.1.0', 'build/update.sql'))!;
            assertTrue(/ALTER SCHEMA \$alice:hhs\/notes FORK TO \$dev:blog\/notes VERSION '1\.1\.1' BASE \{#[^}]+\} AS \(   -- base: \$alice:hhs\/notes 1\.1\.0/.test(followed),
                `the fork's entry names its base: ${followed}`);
            assertTrue(warned.draft.warnings.some((w) => w.message.includes('the restrictions of table notes') && w.message.includes('the fork $dev:blog/notes also writes')),
                `an upstream restriction change the fork writes over warns: ${warned.draft.warnings.map((w) => w.message).join('; ')}`);

            // A column reset is stated in the fork itself
            await blog.write(workPath('1.1.0', SOURCE_FILE), catalogOf('blog', `IMPORT SCHEMA $alice:hhs/notes VERSION '1.1.0';`,
                `ALTER SCHEMA $alice:hhs/notes FORK TO $dev:blog/notes AS (\n  ADD COLUMN notes.modNote string NULL,\n  DROP COLUMN notes.body,\n  ADD COLUMN notes.body integer NULL\n);`));
            const reset = await buildVersion(blogCtx, '1.1.0');
            assertEquals(reset.draft.refusals.length, 0, `column reset builds: ${JSON.stringify(reset.draft.refusals)}`);
            assertTrue(reset.draft.warnings.some((w) => w.message.includes('resets column notes.body')), `and the draft says what it resets: ${reset.draft.warnings.map((w) => w.message).join('; ')}`);
            assertTrue(/mergeable: no\n    notes\.body\s+reset: the fork has a column of its own in its place\. Upstream requires it: RESTORE COLUMN notes\.body BACKFILL <value>/.test(reset.lines.join('\n')),
                `the report names it as what a merge lacks:\n${reset.lines.join('\n')}`);

            // upgrade-manual.sql does not alter an import
            await blog.write(workPath('1.1.0', UPGRADE_MANUAL_FILE), `ALTER SCHEMA $alice:hhs/notes AS (\n  DROP COLUMN notes.body\n);\n`);
            const manual = await buildVersion(blogCtx, '1.1.0');
            assertTrue(manual.draft.refusals.some((r) => r.message.includes('is imported') && r.message.includes('FORK TO')),
                `upgrade-manual.sql on an import is refused: ${JSON.stringify(manual.draft.refusals)}`);

            const { project: merge, ctx: mergeCtx } = await catalogRepo(dev, 'merge');
            await newVersion(mergeCtx, '1.0.0');
            await importSchema(merge, registry, '1.0.0', 'alice:hhs/notes', '1.0.0');
            await importSchema(merge, registry, '1.0.0', 'alice:hhs/notes', '1.1.0');
            const collapsed = merge.files.get(workPath('1.0.0', SOURCE_FILE))!;
            assertTrue(collapsed.includes("VERSION '1.1.0'") && !collapsed.includes("'1.0.0'"),
                `importing a descendant replaces its ancestor: ${collapsed}`);
            await merge.write(workPath('1.0.0', SOURCE_FILE), catalogOf('merge', `IMPORT SCHEMA $alice:hhs/notes VERSION '1.0.0', '1.1.0';`));
            await expectRpackError(
                () => buildVersion(mergeCtx, '1.0.0'),
                (err) => assertTrue(err.lines.join('\n').includes('not concurrent'), `antichain: ${err.lines.join('\n')}`),
                'importing an ancestor and its descendant',
            );
            await importSchema(merge, registry, '1.0.0', 'alice:hhs/notes', '1.0.1');
            const both = merge.files.get(workPath('1.0.0', SOURCE_FILE))!;
            assertTrue(both.includes("'1.0.1'") && both.includes("'1.1.0'"), `concurrent imports stay: ${both}`);
            await merge.write(workPath('1.0.0', SOURCE_FILE), catalogOf('merge', `IMPORT SCHEMA $alice:hhs/notes VERSION '1.0.1', '1.1.0';`));
            const merged = await releaseVersion(mergeCtx, '1.0.0', unlock);
            const heads = (await shipped(merge, merged.produced.name, 'hhs/notes')).versions;
            assertTrue(heads.includes('1.0.1') && heads.includes('1.1.0'), `two upstream heads: ${heads.join(', ')}`);
        },
    },
    {
        name: '[RPACK25] import edge cases: merge, sibling history, pins, leaving a branch, and slot warnings',
        invoke: async () => {
            const dev = await devKeys();
            const unlock = unlockOf(dev);
            const registry = new MemoryProject();
            const notesOf = (columns: string, allow: string) => `CREATE SCHEMA $me:hhs/notes AS (
  TABLE notes (
    body string PUB${columns}
  ) ALLOW insert IF ${allow}
);
`;
            const notes = await schemaRepo(dev, 'hhs/notes');
            await notes.release('1.0.0', notesOf('', 'true'));
            await notes.release('1.1.0', notesOf(',\n    pinned boolean NULL', 'true'));
            await notes.release('1.2.0', notesOf(',\n    pinned boolean NULL', 'false'));
            await notes.release('1.0.1', notesOf(',\n    flagged boolean NULL', 'true'), ['1.0.0']);
            await notes.release('1.0.2', notesOf(',\n    flagged boolean NULL,\n    extra string NULL', 'true'), ['1.0.1']);
            await publishRelease(notes.project, registry);

            const posts = (extra = '') => `CREATE SCHEMA $me:blog/posts AS (
  TABLE items (
    title string PUB${extra}
  )
);
`;
            // `@notes` in `groups` is the name the notes group runs: the catalog's fork where `before` makes one, else the import.
            const catalog = (name: string, before: string, groups: string) => `${before}
CREATE CATALOG $dev:${name} AS (
  ${groups.replace('@notes', before.includes('FORK TO $dev:blog/notes') ? '$dev:blog/notes' : '$alice:hhs/notes')}
);
`;

            const { project: wide, ctx: wideCtx } = await catalogRepo(dev, 'blog');
            await newVersion(wideCtx, '1.0.0');
            await wide.write(workPath('1.0.0', SOURCE_FILE), catalog('blog', posts(), 'TABLEGROUP posts USING SCHEMA $me:blog/posts'));
            await releaseVersion(wideCtx, '1.0.0', unlock);
            await newVersion(wideCtx, '1.1.0');
            await wide.write(workPath('1.1.0', SOURCE_FILE), catalog('blog', posts(',\n    tag string NULL'), 'TABLEGROUP posts USING SCHEMA $me:blog/posts'));
            await releaseVersion(wideCtx, '1.1.0', unlock);
            await newVersion(wideCtx, '1.0.1', { base: ['1.0.0'] });
            await importSchema(wide, registry, '1.0.1', 'alice:hhs/notes', '1.0.0');
            await wide.write(workPath('1.0.1', SOURCE_FILE), catalog('blog',
                `${posts()}\nIMPORT SCHEMA $alice:hhs/notes VERSION '1.0.0';`,
                'TABLEGROUP posts USING SCHEMA $me:blog/posts,\n  TABLEGROUP notes USING SCHEMA @notes'));
            await releaseVersion(wideCtx, '1.0.1', unlock);
            await newVersion(wideCtx, '1.2.0', { base: ['1.1.0', '1.0.1'] });
            const mergedSource = wide.files.get(workPath('1.2.0', SOURCE_FILE))!;
            assertTrue(mergedSource.includes("IMPORT SCHEMA $alice:hhs/notes VERSION '1.0.0';"), `the lower parent's import is kept:\n${mergedSource}`);
            assertTrue(!mergedSource.includes('hhs/notes AS ('), `the imported schema is not inlined:\n${mergedSource}`);
            const mergedBuild = await buildVersion(wideCtx, '1.2.0');
            assertEquals(mergedBuild.draft.refusals.length, 0, `the merge builds: ${JSON.stringify(mergedBuild.draft.refusals)}`);

            const packs = await readLockedImports(wide, (await readRepository(wide))!);
            const patched = `IMPORT SCHEMA $alice:hhs/notes VERSION '1.0.0';

ALTER SCHEMA $alice:hhs/notes FORK TO $dev:blog/notes AS (
  ADD COLUMN notes.modNote string NULL
);

CREATE CATALOG $dev:blog AS (
  TABLEGROUP notes USING SCHEMA $dev:blog/notes
);
`;
            const patchedModel = (await readSource(patched, dev.keys, 'dev', SOURCE_FILE, { imports: packs })).model;
            assertEquals(patchedModel.schemas.get('$dev:blog/notes')!.of, '$alice:hhs/notes', 'the model has the fork the source names, as a fork of the import');
            patchedModel.schemas.get('$alice:hhs/notes')!.origin = undefined;
            const blank = await writeSource('', patchedModel, dev.keys, 'dev', {
                imports: packs,
                importedVersions: new Map([['$alice:hhs/notes', ['1.0.0']]]),
            });
            assertTrue(blank.includes("IMPORT SCHEMA $alice:hhs/notes VERSION '1.0.0';"), `blank text keeps the import:\n${blank}`);
            assertTrue(blank.includes('ALTER SCHEMA $alice:hhs/notes FORK TO $dev:blog/notes AS (') && blank.includes('ADD COLUMN notes.modNote'), `blank text keeps the fork, by its name:\n${blank}`);
            assertTrue(!blank.includes('CREATE SCHEMA') && blank.includes('TABLEGROUP notes USING SCHEMA $dev:blog/notes'), `blank text does not inline the import, and its group runs the fork:\n${blank}`);

            const bothAlters = `IMPORT SCHEMA $alice:hhs/notes VERSION '1.0.0';

-- keep me
ALTER SCHEMA $alice:hhs/notes FORK TO $dev:blog/notes AS (
  ADD COLUMN notes.modNote string NULL
);

CREATE SCHEMA $me:blog/posts AS (
  TABLE items (
    title string PUB
  )
);

-- drop me
ALTER SCHEMA $alice:hhs/notes FORK TO $dev:blog/notes AS (
  ADD COLUMN notes.flagged boolean NULL
);

CREATE CATALOG $dev:blog AS (
  TABLEGROUP notes USING SCHEMA $dev:blog/notes,
  TABLEGROUP posts USING SCHEMA $dev:blog/posts
);
`;
            const oneAlter = bothAlters.replace(/\n-- drop me\nALTER SCHEMA \$alice:hhs\/notes FORK TO \$dev:blog\/notes AS \(\n  ADD COLUMN notes\.flagged boolean NULL\n\);\n/, '\n');
            const kept = await writeSource(bothAlters, (await readSource(oneAlter, dev.keys, 'dev', SOURCE_FILE, { imports: packs })).model, dev.keys, 'dev', { imports: packs });
            assertTrue(kept.includes('CREATE SCHEMA $me:blog/posts'), `the statement between the alters survives:\n${kept}`);
            assertTrue(kept.includes('ADD COLUMN notes.modNote') && !kept.includes('flagged'), `only the still-needed alter remains:\n${kept}`);
            const bare = oneAlter.replace(/\n-- keep me\nALTER SCHEMA \$alice:hhs\/notes FORK TO \$dev:blog\/notes AS \(\n  ADD COLUMN notes\.modNote string NULL\n\);\n/, '\n')
                .replace('TABLEGROUP notes USING SCHEMA $dev:blog/notes', 'TABLEGROUP notes USING SCHEMA $alice:hhs/notes');
            const cleared = await writeSource(bothAlters, (await readSource(bare, dev.keys, 'dev', SOURCE_FILE, { imports: packs })).model, dev.keys, 'dev', { imports: packs });
            assertTrue(!cleared.includes('ALTER SCHEMA') && !cleared.includes('keep me') && !cleared.includes('drop me'), `a fork the merge no longer needs is removed with its comment:\n${cleared}`);
            assertTrue(cleared.includes('CREATE SCHEMA $me:blog/posts'), `removing the alters leaves the schema between them:\n${cleared}`);
            assertTrue(cleared.includes('TABLEGROUP notes USING SCHEMA $alice:hhs/notes,') && !cleared.includes('$dev:blog/notes'), `and the group runs the import again:\n${cleared}`);

            // Two ALTER SCHEMA statements on one import name one fork
            await expectThrows(() => readSource(bothAlters.replace('-- drop me\nALTER SCHEMA $alice:hhs/notes FORK TO $dev:blog/notes', '-- drop me\nALTER SCHEMA $alice:hhs/notes FORK TO $dev:other/notes'),
                dev.keys, 'dev', SOURCE_FILE, { imports: packs }), 'name two forks', 'two fork names for one import');

            const { project: side, ctx: sideCtx } = await catalogRepo(dev, 'blog');
            await newVersion(sideCtx, '1.0.0');
            await importSchema(side, registry, '1.0.0', 'alice:hhs/notes', '1.0.0');
            await side.write(workPath('1.0.0', SOURCE_FILE), catalog('blog', `IMPORT SCHEMA $alice:hhs/notes VERSION '1.0.0';`, 'TABLEGROUP notes USING SCHEMA @notes'));
            await releaseVersion(sideCtx, '1.0.0', unlock);
            await newVersion(sideCtx, '1.1.0');
            await importSchema(side, registry, '1.1.0', 'alice:hhs/notes', '1.1.0');
            await side.write(workPath('1.1.0', SOURCE_FILE), catalog('blog', `IMPORT SCHEMA $alice:hhs/notes VERSION '1.1.0';`, 'TABLEGROUP notes USING SCHEMA @notes'));
            await releaseVersion(sideCtx, '1.1.0', unlock);
            await newVersion(sideCtx, '1.0.1', { base: ['1.0.0'] });
            await importSchema(side, registry, '1.0.1', 'alice:hhs/notes', '1.0.1');
            await side.write(workPath('1.0.1', SOURCE_FILE), catalog('blog', `IMPORT SCHEMA $alice:hhs/notes VERSION '1.0.1';`, 'TABLEGROUP notes USING SCHEMA @notes'));
            const sibling = await buildVersion(sideCtx, '1.0.1');
            assertEquals(sibling.draft.refusals.length, 0, `a sibling release's import does not block another branch: ${JSON.stringify(sibling.draft.refusals)}`);

            await newVersion(sideCtx, '1.2.0', { base: ['1.0.0'] });
            await side.write(workPath('1.2.0', SOURCE_FILE), catalog('blog', `IMPORT SCHEMA $alice:hhs/notes VERSION '1.1.0';`, 'TABLEGROUP notes USING SCHEMA @notes'));
            const repin = await buildVersion(sideCtx, '1.2.0');
            assertEquals(repin.draft.refusals.length, 0, `repin builds: ${JSON.stringify(repin.draft.refusals)}`);
            const repinPin = repin.draft.pins.get('$alice:hhs/notes');
            assertTrue(repinPin?.kind === 'entries' && repinPin.entries.length === 1, `the import's entry is pinned: ${JSON.stringify(repinPin)}`);
            const repinned = await releaseVersion(sideCtx, '1.2.0', unlock);
            const repinVersions = (await shipped(side, repinned.produced.name, 'hhs/notes')).versions;
            assertTrue(repinVersions.includes('1.1.0'), `the release pins 1.1.0: ${repinVersions.join(', ')}`);

            await newVersion(sideCtx, '1.3.0', { base: ['1.0.0'] });
            await importSchema(side, registry, '1.3.0', 'alice:hhs/notes', '1.0.1');
            await side.write(workPath('1.3.0', SOURCE_FILE), catalog('blog', `IMPORT SCHEMA $alice:hhs/notes VERSION '1.1.0', '1.0.1';`, 'TABLEGROUP notes USING SCHEMA @notes'));
            const covered = await buildVersion(sideCtx, '1.3.0');
            assertEquals(covered.draft.refusals.length, 0, `covering build: ${JSON.stringify(covered.draft.refusals)}`);
            const coveredPin = covered.draft.pins.get('$alice:hhs/notes');
            assertTrue(coveredPin?.kind === 'entries' && coveredPin.entries.length === 2 && covered.draft.schemas.length === 0,
                `two imported versions are pinned as they are, with nothing written: ${JSON.stringify(coveredPin)}`);
            const coveredRelease = await releaseVersion(sideCtx, '1.3.0', unlock);
            const coveredVersions = (await shipped(side, coveredRelease.produced.name, 'hhs/notes')).versions;
            assertTrue(coveredVersions.includes('1.1.0') && coveredVersions.includes('1.0.1'), `both heads are pinned: ${coveredVersions.join(', ')}`);

            // Leaving a branch: the parents are on 1.0.2, and the source imports 1.1.0 alone. The pin
            // never moves back, so the release writes an entry on both with 1.1.0 as its base.
            const { project: hist, ctx: histCtx } = await catalogRepo(dev, 'blog');
            await newVersion(histCtx, '1.0.0');
            await importSchema(hist, registry, '1.0.0', 'alice:hhs/notes', '1.0.2');
            await hist.write(workPath('1.0.0', SOURCE_FILE), catalog('blog', `IMPORT SCHEMA $alice:hhs/notes VERSION '1.0.2';`, 'TABLEGROUP notes USING SCHEMA @notes'));
            await releaseVersion(histCtx, '1.0.0', unlock);
            await newVersion(histCtx, '1.1.0');
            await importSchema(hist, registry, '1.1.0', 'alice:hhs/notes', '1.1.0');
            await hist.write(workPath('1.1.0', SOURCE_FILE), catalog('blog', `IMPORT SCHEMA $alice:hhs/notes VERSION '1.1.0';`, 'TABLEGROUP notes USING SCHEMA @notes'));
            const left = await buildVersion(histCtx, '1.1.0');
            assertEquals(left.draft.refusals.length, 0, `leaving a branch builds: ${JSON.stringify(left.draft.refusals)}`);
            const leaving = left.draft.schemas[0]!;
            assertTrue(leaving.kind === 'update' && leaving.rules.length === 0 && leaving.imported?.base?.length === 1 && leaving.imported.fork === undefined,
                `with an entry that has the import as its base and no rules: ${JSON.stringify(leaving)}`);
            assertTrue(left.draft.warnings.some((w) => w.message.includes('drops column notes.flagged') && w.message.includes('drops column notes.extra') && w.message.includes('not a major bump')),
                `and the draft says what the branch's columns come to: ${left.draft.warnings.map((w) => w.message).join('; ')}`);
            const leftRelease = await releaseVersion(histCtx, '1.1.0', unlock);
            assertEquals((await shipped(hist, leftRelease.produced.name, 'hhs/notes')).line, '$alice:hhs/notes 1.1.0', 'the schema is at 1.1.0 alone');

            const allow = (rule: string) => `ALTER SCHEMA $alice:hhs/notes FORK TO $dev:blog/notes AS (
  SET ALLOW RULES notes (
    ALLOW insert IF ${rule}
  )
);`;
            const { project: warn, ctx: warnCtx } = await catalogRepo(dev, 'blog');
            await newVersion(warnCtx, '1.0.0');
            await importSchema(warn, registry, '1.0.0', 'alice:hhs/notes', '1.0.0');
            await warn.write(workPath('1.0.0', SOURCE_FILE), catalog('blog', `IMPORT SCHEMA $alice:hhs/notes VERSION '1.0.0';\n\n${allow('false')}`, 'TABLEGROUP notes USING SCHEMA @notes'));
            await releaseVersion(warnCtx, '1.0.0', unlock);
            await newVersion(warnCtx, '1.1.0');
            await importSchema(warn, registry, '1.1.0', 'alice:hhs/notes', '1.2.0');
            await warn.write(workPath('1.1.0', SOURCE_FILE), catalog('blog', `IMPORT SCHEMA $alice:hhs/notes VERSION '1.2.0';\n\n${allow('true')}`, 'TABLEGROUP notes USING SCHEMA @notes'));
            const edited = await buildVersion(warnCtx, '1.1.0');
            assertEquals(edited.draft.refusals.length, 0, `edited fork builds: ${JSON.stringify(edited.draft.refusals)}`);
            const overridden = edited.draft.warnings.filter((w) => w.message.includes('the fork $dev:blog/notes also writes'));
            assertTrue(overridden.length === 1 && overridden[0]!.message.includes('the restrictions of table notes'),
                `the warning names only the slot both wrote, and not the column upstream added: ${edited.draft.warnings.map((w) => w.message).join('; ')}`);
            await warn.write(workPath('1.1.0', SOURCE_FILE), catalog('blog', `IMPORT SCHEMA $alice:hhs/notes VERSION '1.2.0';`, 'TABLEGROUP notes USING SCHEMA @notes'));
            const removed = await buildVersion(warnCtx, '1.1.0');
            assertEquals(removed.draft.refusals.length, 0, `dropping the ALTER SCHEMA merges the fork back: ${JSON.stringify(removed.draft.refusals)}`);
            assertTrue(!removed.draft.warnings.some((w) => w.message.includes('also writes')), `and no fork is left to warn about: ${removed.draft.warnings.map((w) => w.message).join('; ')}`);

            const { project: added, ctx: addedCtx } = await catalogRepo(dev, 'blog');
            await newVersion(addedCtx, '1.0.0');
            await importSchema(added, registry, '1.0.0', 'alice:hhs/notes', '1.0.0');
            await added.write(workPath('1.0.0', SOURCE_FILE), catalog('blog', `IMPORT SCHEMA $alice:hhs/notes VERSION '1.0.0';`, 'TABLEGROUP notes USING SCHEMA @notes'));
            await releaseVersion(addedCtx, '1.0.0', unlock);
            await newVersion(addedCtx, '1.1.0');
            await importSchema(added, registry, '1.1.0', 'alice:hhs/notes', '1.2.0');
            await added.write(workPath('1.1.0', SOURCE_FILE), catalog('blog', `IMPORT SCHEMA $alice:hhs/notes VERSION '1.2.0';\n\n${allow('true')}`, 'TABLEGROUP notes USING SCHEMA @notes'));
            const introduced = await buildVersion(addedCtx, '1.1.0');
            assertTrue(introduced.draft.warnings.some((w) => w.message.includes('the restrictions of table notes') && w.message.includes('the fork $dev:blog/notes also writes')),
                `a fork that starts with the upstream change it writes over warns: ${introduced.draft.warnings.map((w) => w.message).join('; ')}`);
        },
    },
    {
        name: '[RPACK28] a released schema folder: status and build work in it, and the update it makes decides whether it changed since release',
        invoke: async () => {
            const dev = await devKeys();
            const unlock = unlockOf(dev);
            const project = new MemoryProject();
            const ctx: RpackContext = { project, vault: dev.vault };
            await initProject(project, 'hhs/comments', 'alice', { kind: 'schema' });
            await newVersion(ctx, '1.0.0');
            await project.write(workPath('1.0.0', SCHEMA_SOURCE_FILE), COMMENTS_100);
            const r100 = (await releaseVersion(ctx, '1.0.0', unlock)).produced.name;

            // The first version, when releases/ holds its release alone
            const first = await statusOf(ctx, '1.0.0');
            assertEquals(first.draft.refusals.length, 0, `the first version's status is not refused:\n${first.lines.join('\n')}`);
            assertEquals(first.lines[4], `Released as ${r100}`, 'status names the release');
            const built = await buildVersion(ctx, '1.0.0');
            assertEquals(built.matches, true, `build makes the release:\n${built.lines.join('\n')}`);
            assertEquals(built.lines[1], `work/1.0.0/ still makes ${r100}`, 'and says so');

            // ...and with a release built on it
            await newVersion(ctx, '1.1.0');
            await project.write(workPath('1.1.0', SCHEMA_SOURCE_FILE), COMMENTS_110);
            const r110 = (await releaseVersion(ctx, '1.1.0', unlock)).produced.name;
            const under = await statusOf(ctx, '1.0.0');
            assertEquals(under.draft.refusals.length, 0, `1.0.0 under 1.1.0 is not refused:\n${under.lines.join('\n')}`);
            assertEquals(under.lines[4], `Released as ${r100}`, '1.0.0 is as released with 1.1.0 built on it');
            assertEquals((await statusOf(ctx, '1.1.0')).lines[4], `Released as ${r110}`, '1.1.0 is as released');

            // Comments and layout are not part of the update
            await project.write(workPath('1.0.0', SCHEMA_SOURCE_FILE), `-- the comments schema\n${COMMENTS_100.replace('body string PUB,', 'body   string   PUB,')}`);
            assertEquals((await statusOf(ctx, '1.0.0')).lines[4], `Released as ${r100}`, 'a comment and spacing leave the folder as released');
            assertEquals((await buildVersion(ctx, '1.0.0')).matches, true, 'and build still makes the release');

            // A column is
            await project.write(workPath('1.1.0', SCHEMA_SOURCE_FILE), COMMENTS_110.replace('pinned boolean NULL', 'pinned boolean NULL,\n    lang string NULL'));
            const changed = await statusOf(ctx, '1.1.0');
            assertEquals(changed.draft.refusals.length, 0, `the changed folder still drafts:\n${changed.lines.join('\n')}`);
            assertEquals(changed.lines[4], `Released as ${r110}; changed since release`, 'a new column is a change');
            const rebuilt = await buildVersion(ctx, '1.1.0');
            assertEquals(rebuilt.matches, false, 'build makes another release');
            assertEquals(rebuilt.lines[1], `work/1.1.0/ no longer makes ${r110}: rpack release --force re-releases 1.1.0`, 'and names the way out');

            // ...and so is the note
            await project.write(workPath('1.1.0', SCHEMA_SOURCE_FILE), COMMENTS_110);
            assertEquals((await statusOf(ctx, '1.1.0')).lines[4], `Released as ${r110}`, 'the source as released again');
            const versionPath = workPath('1.1.0', 'version.json');
            const versionText = project.files.get(versionPath)!;
            await project.write(versionPath, JSON.stringify({ ...JSON.parse(versionText), note: 'pins' }));
            assertEquals((await statusOf(ctx, '1.1.0')).lines[4], `Released as ${r110}; changed since release`, 'a new note is a change');
            await project.write(versionPath, versionText);

            // A source that can't be read keeps the header
            await project.write(workPath('1.0.0', SCHEMA_SOURCE_FILE), 'CREATE SCHEMA $me:hhs/comments AS (');
            await expectRpackError(() => statusOf(ctx, '1.0.0'), (err) => {
                assertEquals(err.lines[4], `Released as ${r100}`, `the failure names the release:\n${err.lines.join('\n')}`);
                assertEquals(err.lines[6], 'Error assembling 1.0.0', `then that it could not be assembled:\n${err.lines.join('\n')}`);
            }, 'an unreadable source in a released folder');
        },
    },
    {
        name: '[RPACK29] schema re-release: --force replaces a release and makes the ones built on it again; no writes nothing, and one that does not build fails it',
        invoke: async () => {
            const dev = await devKeys();
            const unlock = unlockOf(dev);
            const project = new MemoryProject();
            const ctx: RpackContext = { project, vault: dev.vault };
            const snapshot = () => JSON.stringify([...project.files.entries()].sort());
            const baseOf = (folder: string) => (JSON.parse(project.files.get(workPath(folder, 'version.json'))!).base as string[]).join(',');
            await initProject(project, 'hhs/comments', 'alice', { kind: 'schema' });
            await newVersion(ctx, '1.0.0');
            await project.write(workPath('1.0.0', SCHEMA_SOURCE_FILE), COMMENTS_100);
            const r100 = (await releaseVersion(ctx, '1.0.0', unlock)).produced.name;
            await newVersion(ctx, '1.1.0');
            await project.write(workPath('1.1.0', SCHEMA_SOURCE_FILE), COMMENTS_110);
            const r110 = (await releaseVersion(ctx, '1.1.0', unlock)).produced.name;
            await newVersion(ctx, '1.2.0');
            assertEquals(baseOf('1.2.0'), r110, 'the unreleased 1.2.0 is on 1.1.0');

            // A released folder needs --force, and an unchanged one has nothing to re-release
            const asReleased = snapshot();
            await expectThrows(() => releaseVersion(ctx, '1.0.0', unlock), `1.0.0 is released as ${r100}; rpack release --force re-releases it`, 'a released folder without --force');
            await expectThrows(() => releaseVersion(ctx, '1.0.0', unlock, { force: true }), `nothing to re-release: work/1.0.0/ makes ${r100} as it is`,
                'an unchanged folder has nothing to re-release');
            assertEquals(snapshot(), asReleased, 'neither writes anything');

            // 1.0.0 gets a column, and 1.1.0's source takes it too
            const withLang = (source: string) => source.replace('len integer READONLY', 'len integer READONLY,\n    lang string NULL');
            await project.write(workPath('1.0.0', SCHEMA_SOURCE_FILE), withLang(COMMENTS_100));
            await project.write(workPath('1.1.0', SCHEMA_SOURCE_FILE), withLang(COMMENTS_110));
            const edited = snapshot();

            await expectThrows(() => releaseVersion(ctx, '1.0.0', unlock, { force: true }), '--yes', 'without a confirm, releases built on it need --yes');
            let preview: ReleasePreview | undefined;
            await expectThrows(() => releaseVersion(ctx, '1.0.0', unlock, { force: true, confirm: async (p) => { preview = p; return false; } }), 'aborted', 'no aborts');
            assertEquals(snapshot(), edited, 'no writes nothing');
            const shown = formatReleasePreview(preview!).join('\n');
            assertTrue(shown.startsWith(`Re-releasing 1.0.0 replaces ${r100}.\n`), `the preview names the release it replaces:\n${shown}`);
            assertTrue(shown.includes(`It also re-releases 1 release built on it:\n  1.1.0  replaces ${r110}  (changed since release)\n`), `and the one built on it:\n${shown}`);
            assertTrue(shown.includes('ADD COLUMN comments.pinned boolean NULL') && !shown.includes('COLUMN comments.lang'),
                `with the rules it has on the new 1.0.0:\n${shown}`);
            assertTrue(shown.includes('work/1.2.0/ is written against the old 1.1.0; its version.json will name the new one: check it.'), `and the unreleased folder on it:\n${shown}`);
            assertTrue(shown.includes(`Warning: copies of ${r100} and ${r110} that were published or imported are not replaced.`), `and warns about the copies:\n${shown}`);
            assertEquals(preview!.catalog, 'hhs/comments', 'the question can name the schema');
            assertEquals(preview!.rebuilt.length, 1, 'and how many are built on it');

            // Yes re-releases both. The first release is the schema's create, so this is a new schema.
            const done = await releaseVersion(ctx, '1.0.0', unlock, { force: true, confirm: async () => true });
            const n100 = done.produced.name;
            const n110 = done.rebuilt[0]!.name;
            assertTrue(n100 !== r100 && n110 !== r110, 'both releases are new');
            assertEquals((await project.list('releases')).sort().join(','), [`${n100}.rpack`, `${n110}.rpack`].sort().join(','), 'the old files are gone');
            for (const name of [n100, n110]) assertTrue((await verifyRelease(project.files.get(`releases/${name}.rpack`)!)).ok, `${name} verifies`);
            const object110 = parseSchemaReleaseFile(project.files.get(`releases/${n110}.rpack`)!).objects[0]!;
            assertEquals([object110.id, ...object110.entries.map((e) => e.hash)].join(','), [done.produced.hash, done.rebuilt[0]!.hash].join(','), '1.1.0 ships the new 1.0.0 and its own entry');
            const config = parseRpackConfig(project.files.get('rpack.json')!);
            assertEquals([config.released.get('1.0.0'), config.released.get('1.1.0')].join(','), [n100, n110].join(','), 'rpack.json names the new releases');
            assertEquals(baseOf('1.1.0'), n100, "1.1.0's version.json names the new 1.0.0");
            assertEquals(baseOf('1.2.0'), n110, "the unreleased folder's names the new 1.1.0");
            assertEquals(project.files.get(workPath('1.0.0', '.released/target-schema.sql')), withLang(COMMENTS_100), '.released/ holds the source as it is now');
            assertEquals((await statusOf(ctx, '1.0.0')).lines[4], `Released as ${n100}`, '1.0.0 is as released');
            assertEquals((await statusOf(ctx, '1.1.0')).lines[4], `Released as ${n110}`, 'and so is 1.1.0');
            assertEquals((await statusOf(ctx, '1.2.0')).lines[3], `Base: 1.1.0 (${n110.slice(n110.lastIndexOf('-') + 1)})`, 'the unreleased folder is on the new 1.1.0');
            const said = done.lines.join('\n');
            assertTrue(said.includes(`removed releases/${r100}.rpack, releases/${r110}.rpack`), `the result names the removed files:\n${said}`);
            assertTrue(said.includes(`Warning: copies of ${r100} and ${r110} that were published or imported are not replaced.`), `and warns about the copies:\n${said}`);

            // A re-release that makes the same entries replaces nothing: a signature is the same over the same content
            await project.write(workPath('1.1.0', 'version.json'), JSON.stringify({ base: [n100], note: 'pins' }));
            const noted = await releaseVersion(ctx, '1.1.0', unlock, { force: true, yes: true });
            assertTrue(noted.produced.name !== n110, 'a new note makes a new 1.1.0');
            await project.write(workPath('1.0.0', SCHEMA_SOURCE_FILE), `-- a comment\n${withLang(COMMENTS_100)}`);
            await project.write(workPath('1.0.0', '.released/update.sql'), '-- lost\n');
            const same = await releaseVersion(ctx, '1.0.0', unlock, { force: true, yes: true });
            assertEquals(same.produced.name, n100, 'the same content under the same key is the same release');
            assertTrue(same.lines.join('\n').includes('is unchanged: the re-release is the same release'), `and it says so:\n${same.lines.join('\n')}`);

            // 1.0.0 now holds all of 1.1.0, so 1.1.0 has nothing to release on it
            await project.write(workPath('1.0.0', SCHEMA_SOURCE_FILE), withLang(COMMENTS_110));
            const stable = snapshot();
            await expectRpackError(() => releaseVersion(ctx, '1.0.0', unlock, { force: true, yes: true }), (err) => {
                assertEquals(err.message, "1.1.0 doesn't build on the new 1.0.0; nothing was written", 'a release built on it that does not build fails it');
                assertTrue(err.lines.join('\n').includes('nothing to release'), `with the reason:\n${err.lines.join('\n')}`);
            }, 'a dependent that does not build');
            assertEquals(snapshot(), stable, 'and nothing is written');
        },
    },
    {
        name: '[RPACK30] after a schema re-release: publish and import refuse and name --force; with it publish replaces the registry\'s files and import the lock and the copy, and the re-released catalog is published over the old one',
        invoke: async () => {
            const dev = await devKeys();
            const unlock = unlockOf(dev);
            const registry = new MemoryProject();
            const alice = dev.keys.get('alice')!.keyId;
            const devKey = dev.keys.get('dev')!.keyId;
            const tagOf = (name: string) => name.slice(name.lastIndexOf('-') + 1);
            const listed = async (project: MemoryProject, dir: string) => (await project.list(dir)).filter((n) => n.endsWith('.rpack')).sort().join(',');
            const files = (...names: string[]) => names.map((n) => `${n}.rpack`).sort().join(',');
            const COMMENTS_120 = COMMENTS_110.replace('pinned boolean NULL', 'pinned boolean NULL,\n    tags string NULL');

            // hhs/comments 1.0.0, 1.1.0 and 1.2.0, published
            const comments = await schemaRepo(dev, 'hhs/comments');
            const { project: schemaProj, ctx: schemaCtx } = comments;
            const kept100 = (await comments.release('1.0.0', COMMENTS_100)).produced.name;
            const old110 = (await comments.release('1.1.0', COMMENTS_110)).produced.name;
            const old120 = (await comments.release('1.2.0', COMMENTS_120)).produced.name;
            const commentsDir = folderIn(alice, releaseOf(schemaProj, kept100));
            await publishRelease(schemaProj, registry);

            // blog 1.0.0 imports 1.1.0 and blog 1.1.0 imports 1.2.0, both released and published
            const { project: catProj, ctx: catCtx } = await catalogRepo(dev, 'blog');
            await newVersion(catCtx, '1.0.0');
            await importSchema(catProj, registry, '1.0.0', 'alice:hhs/comments', '1.1.0');
            await catProj.write(workPath('1.0.0', SOURCE_FILE), `IMPORT SCHEMA $alice:hhs/comments VERSION '1.1.0';

CREATE SCHEMA $me:blog/posts AS (
  TABLE articles (
    title string PUB
  )
);

CREATE CATALOG $dev:blog AS (
  TABLEGROUP posts USING SCHEMA $dev:blog/posts,
  TABLEGROUP post_comments USING SCHEMA $alice:hhs/comments
    BIND target => posts (items => articles)
);
`);
            const blog100 = (await releaseVersion(catCtx, '1.0.0', unlock)).produced.name;
            await newVersion(catCtx, '1.1.0');
            await importSchema(catProj, registry, '1.1.0', 'alice:hhs/comments', '1.2.0');
            const blog110 = (await releaseVersion(catCtx, '1.1.0', unlock)).produced.name;
            await publishRelease(catProj, registry);
            const blogDir = folderIn(devKey, releaseOf(catProj, blog100));
            assertEquals(await listed(registry, blogDir), inRegistry(blog100, blog110), 'the registry holds both blog releases');

            // The schema's 1.1.0 is re-released with a column, and 1.2.0 on it. The schema is the same one.
            const withLang = (source: string) => source.replace('len integer READONLY', 'len integer READONLY,\n    lang string NULL');
            await schemaProj.write(workPath('1.1.0', SCHEMA_SOURCE_FILE), withLang(COMMENTS_110));
            await schemaProj.write(workPath('1.2.0', SCHEMA_SOURCE_FILE), withLang(COMMENTS_120));
            const redone = await releaseVersion(schemaCtx, '1.1.0', unlock, { force: true, yes: true });
            const new110 = redone.produced.name;
            const new120 = redone.rebuilt[0]!.name;
            assertEquals(parseSchemaReleaseFile(schemaProj.files.get(`releases/${new110}.rpack`)!).manifest.schema, parseSchemaReleaseFile(schemaProj.files.get(`releases/${kept100}.rpack`)!).manifest.schema,
                'a re-release above the first is still of the same schema');
            const warned = redone.lines.join('\n');
            assertTrue(warned.includes(`Warning: copies of ${old110} and ${old120} that were published or imported are not replaced.`)
                && warned.includes('rpack publish --force replaces it there') && warned.includes('rpack import --force replaces its copy and its lock'),
                `the result warns about the copies and names the commands:\n${warned}`);

            // The registry holds the old ones: publish refuses, naming every file and the flag
            await expectThrows(() => publishRelease(schemaProj, registry),
                `'hhs/comments' 1.1.0 and 1.2.0 are already in the registry with a different hash `
                + `(${commentsDir}/${inRegistry(old110)}, ${commentsDir}/${inRegistry(old120)}): rpack publish --force replaces them`, 'publishing over the old releases');
            assertEquals(await listed(registry, commentsDir), inRegistry(kept100, old110, old120), 'the registry is as it was');
            const published = (await publishRelease(schemaProj, registry, undefined, { force: true })).join('\n');
            assertEquals(await listed(registry, commentsDir), inRegistry(kept100, new110, new120), '--force replaces both');
            assertTrue(published.includes(`removed ${commentsDir}/${inRegistry(old110)} from the registry`) && published.includes(`removed ${commentsDir}/${inRegistry(old120)} from the registry`),
                `and says what it removed:\n${published}`);
            assertTrue(published.includes('A catalog that imported one keeps it until rpack import --force.'), `and who still has them:\n${published}`);

            // The catalog locks the old ones: import refuses, and leaves imports/ as it was
            await expectThrows(() => importSchema(catProj, registry, '1.0.0', 'alice:hhs/comments', '1.1.0'),
                `rpack.json already locks $alice:hhs/comments 1.1.0 at #${tagOf(old110)}, not #${tagOf(new110)}: rpack import --force replaces the lock and imports/${inImports(old110)}`,
                'importing over the lock');
            assertEquals(await listed(catProj, 'imports'), inImports(old110, old120), 'a refused import leaves imports/ as it was');

            // --force replaces that one version, and warns about the other one, made on the old 1.1.0
            const imported = await importSchema(catProj, registry, '1.0.0', 'alice:hhs/comments', '1.1.0', { force: true });
            assertEquals(imported.file.manifest.release, redone.produced.hash, 'the new 1.1.0 is imported');
            assertEquals(await listed(catProj, 'imports'), inImports(new110, old120), 'its copy replaces the old one');
            assertEquals(parseRpackConfig(catProj.files.get('rpack.json')!).imports?.['$alice:hhs/comments']?.versions['1.1.0'], redone.produced.hash, 'and so does its lock');
            const said = imported.lines.join('\n');
            assertTrue(said.includes(`replaced the lock at #${tagOf(old110)} and removed imports/${inImports(old110)}`), `the import says what it replaced:\n${said}`);
            assertTrue(said.includes(`Warning: imports/${inImports(old120)} was made on another 1.1.0: rpack import --force '$alice:hhs/comments' 1.2.0 takes its new release.`),
                `and warns about the copy made on the old 1.1.0:\n${said}`);
            assertTrue(said.includes('Warning: a release of blog made on the old $alice:hhs/comments 1.1.0 has to be re-released'), `and about the catalog's releases:\n${said}`);

            const second = (await importSchema(catProj, registry, '1.1.0', 'alice:hhs/comments', '1.2.0', { force: true })).lines.join('\n');
            assertTrue(!second.includes('was made on another'), `with both replaced, no copy is of the old history:\n${second}`);
            assertEquals(await listed(catProj, 'imports'), inImports(new110, new120), 'imports/ holds the new releases');

            // The catalog is re-released on the new schema: a new catalog, which the registry holds beside the old one
            const again = await releaseVersion(catCtx, '1.0.0', unlock, { force: true, yes: true });
            const newBlog100 = again.produced.name;
            const newBlog110 = again.rebuilt[0]!.name;
            const newBlogDir = folderIn(devKey, releaseOf(catProj, newBlog100));
            assertTrue(newBlogDir !== blogDir, 'the re-released blog is another catalog, with a folder of its own');
            const beside = (await publishRelease(catProj, registry)).join('\n');
            assertEquals(await listed(registry, blogDir), inRegistry(blog100, blog110), 'the old catalog stays as it was');
            assertEquals(await listed(registry, newBlogDir), inRegistry(newBlog100, newBlog110), 'and the new one is published beside it, with no --force');
            assertTrue(beside.includes(`Warning: the registry now holds 2 catalogs named blog under the key #${devKey.slice(0, 8)}`), `the publish says the name is now of two catalogs:\n${beside}`);
            for (const name of [newBlog100, newBlog110]) assertTrue((await verifyRelease(registry.files.get(`${newBlogDir}/${inRegistry(name)}`)!)).ok, `${name} verifies`);

            // The name alone no longer says which catalog: the start of an id does
            const which = await expectThrows(() => resolveCatalogInRegistry(registry, named('dev:blog')), "'$dev:blog' names 2 catalogs in the registry", 'a name of two catalogs');
            assertTrue(which.includes('add the start of an id, as in $dev:blog#'), `the error says how to pick one: ${which}`);
            const picked = await resolveCatalogInRegistry(registry, named(`dev:blog#${again.produced.catalog.slice(0, 8)}`));
            assertEquals(picked?.file.manifest.catalog, again.produced.catalog, 'the start of its id picks the new catalog');
            assertEquals(picked?.file.manifest.version, '1.1.0', 'at its highest version');
            // A host that has the old catalog is found its own releases, by the catalog's id
            const old100 = parseReleaseFile(registry.files.get(`${blogDir}/${inRegistry(blog100)}`)!).manifest;
            const forHost = await resolveCatalogInRegistry(registry, named('dev:blog'), { catalogId: old100.catalog, afterRelease: old100.release, maxMajor: 1 });
            assertEquals(forHost?.fileName, inRegistry(blog110), 'and the update of a host stays in the catalog it has');
        },
    },
    {
        name: '[RPACK32] the registry index: publish writes it, it lists each release under its key, its path and its object, and strays are left out',
        invoke: async () => {
            const { registry, published, things100, things110, shop100, author, owner } = await shopRegistry();
            const dirOf = (path: string) => path.slice(0, path.lastIndexOf('/'));
            const baseName = (path: string) => path.slice(path.lastIndexOf('/') + 1);

            // Publishing writes the index, and says so
            assertEquals(published.filter((line) => line === 'updated index.json').length, 2, `each publish says it updated the index:\n${published.join('\n')}`);
            const text = registry.files.get('index.json')!;
            const index = parseRegistryIndex(text);
            assertEquals(index.format, 4, "the format that lists packages, and a catalog release's schemas, by key, path and object");
            assertEquals(index.packages.map((pkg) => pkg.name).sort().join(','), 'acme/deep/things,shop', 'both packages');
            assertEquals((await registry.list('')).join(','), [hexOf(author), hexOf(owner), 'index.json'].sort().join(','), "'' lists the registry's root: a folder for each key, by its id in hex");
            assertEquals((await registry.list(hexOf(author))).join(','), 'acme', "a key's folder holds its paths");

            // A schema: its releases by version, each under its key, its path and its id, with the tables it has there
            const things = index.packages.find((pkg) => pkg.name === 'acme/deep/things')!;
            const thingsFile = parseSchemaReleaseFile(registry.files.get(things100)!);
            assertEquals(things.kind, 'schema', 'a schema package');
            assertEquals(things.key, author, 'under the key that signs its releases');
            assertEquals(things.object, thingsFile.manifest.schema, 'with its schema\'s id');
            assertEquals(dirOf(things100), `${hexOf(author)}/acme/deep/things/${hexOf(thingsFile.manifest.schema)}`, 'its folder is the key, the path and the id, the ids in hex');
            assertEquals(baseName(things100), `things-1.0.0-${things100.slice(-14, -6)}.rpack`, 'and a file is named by the last segment of its path');
            assertEquals(things.releases.map((r) => r.version).join(','), '1.0.0,1.1.0', 'releases by version');
            assertEquals(things.releases.map((r) => r.file).join(','), `${things100},${things110}`, 'each at its place');
            assertEquals(things.releases[0]!.tables!.join(','), 'things', 'the tables of 1.0.0');
            assertEquals(things.releases[1]!.tables!.join(','), 'things,tags', 'the tables of 1.1.0, which adds one');
            assertEquals(things.releases[0]!.parents.length, 0, 'the first release has no parents');
            assertEquals(things.releases[1]!.parents.join(','), things.releases[0]!.release, '1.1.0 builds on 1.0.0');
            for (const r of things.releases) {
                assertEquals(parseAnyReleaseFile(registry.files.get(r.file)!).manifest.release, r.release, `the index has the hash of ${r.file}`);
            }

            // A catalog: under its author's key, with its id, its note, and the schemas it carries
            const shop = index.packages.find((pkg) => pkg.name === 'shop')!;
            const shopFile = parseReleaseFile(registry.files.get(shop100)!);
            assertEquals(shop.kind, 'catalog', 'a catalog package');
            assertEquals(shop.key, owner, 'under the key of its author');
            assertEquals(shop.object, shopFile.manifest.catalog, 'with its catalog id');
            assertEquals(shop.releases.length, 1, 'one release');
            assertEquals(shop.releases[0]!.file, shop100, 'at its place');
            assertEquals(shop.releases[0]!.note, 'the first shop', 'with its note');
            assertEquals(JSON.stringify(shop.releases[0]!.schemas), JSON.stringify([{ key: author, name: 'acme/deep/things', object: thingsFile.manifest.schema }]),
                'and the schemas it carries, each by its key, its path and its id');
            assertEquals(shop.releases[0]!.tables, undefined, 'a catalog release lists no tables');

            // The text is the same whatever made it, and reads back the same
            assertEquals(formatRegistryIndex(index), text, 'parsing and formatting gives the same bytes');
            assertEquals(formatRegistryIndex((await buildRegistryIndex(registry)).index), text, 'and so does building it again');
            assertEquals((await indexRegistry(registry)).join('\n'), 'index.json is up to date: 2 packages, 3 releases', 'rebuilding an unchanged registry writes nothing');

            // What isn't a release where its signer, its path and its object place it is left out
            const good = registry.files.get(things100)!;
            await registry.write('README.md', 'a registry');
            await registry.write('LICENSE', 'a file with a plain name');
            await registry.write('node_modules/pkg/pkg-1.0.0-00000000.rpack', good);
            await registry.write('elsewhere/copy-1.0.0-00000000.rpack', good);
            await registry.write(`${dirOf(things100)}/broken.rpack`, 'not json');
            // in the folder of another package, and under a key that did not sign it
            await registry.write(`${dirOf(shop100)}/${baseName(things100)}`, good);
            await registry.write(things100.replace(hexOf(author), hexOf(owner)), good);
            const strays = await buildRegistryIndex(registry);
            assertEquals(formatRegistryIndex(strays.index), text, 'strays change nothing in the index');
            const warned = strays.warnings.join('\n');
            assertEquals(strays.warnings.length, 4, `one warning per stray release file:\n${warned}`);
            assertTrue(warned.includes(`${dirOf(things100)}/broken.rpack is not a release file (not valid JSON`), `a file that does not parse:\n${warned}`);
            assertTrue(warned.includes(`elsewhere/copy-1.0.0-00000000.rpack holds acme/deep/things 1.0.0, which belongs at ${things100}`), `a misplaced file:\n${warned}`);
            assertTrue(warned.includes(`${dirOf(shop100)}/${baseName(things100)} holds acme/deep/things 1.0.0, which belongs at ${things100}`), `a release in another package's folder:\n${warned}`);
            assertTrue(warned.includes(`${things100.replace(hexOf(author), hexOf(owner))} holds acme/deep/things 1.0.0, which belongs at ${things100}`), `a release under a key that did not sign it:\n${warned}`);
            assertTrue(!warned.includes('node_modules'), `node_modules is never read:\n${warned}`);
            const lines = await indexRegistry(registry);
            assertEquals(lines[0], 'index.json is up to date: 2 packages, 3 releases', 'the command reports the count');
            assertEquals(lines.filter((line) => line.startsWith('Warning: ')).length, 4, 'and each warning');

            // A release that leaves the registry leaves the index
            await registry.remove(things100);
            const after = await writeRegistryIndex(registry);
            assertTrue(after.changed, 'a removed file changes the index');
            assertEquals(after.index.packages.find((pkg) => pkg.name === 'acme/deep/things')!.releases.map((r) => r.version).join(','), '1.1.0', 'only 1.1.0 is left');
            assertEquals(registry.files.get('index.json'), formatRegistryIndex(after.index), 'and the file is rewritten');

            // An index is refused when it is malformed, or names a file that isn't where its release belongs
            await expectThrows(async () => parseRegistryIndex('<html>'), 'not a registry index: not valid JSON', 'text that is not JSON');
            await expectThrows(async () => parseRegistryIndex('{"format": 2, "packages": {}}'), 'unsupported registry index format 2', 'the earlier format, by name alone');
            await expectThrows(async () => parseRegistryIndex('{"format": 3, "packages": []}'), 'unsupported registry index format 3', "the earlier format, which listed a catalog release's schemas by path");
            await expectThrows(async () => parseRegistryIndex('{"format": 5, "packages": []}'), 'unsupported registry index format 5', 'another format');
            await expectThrows(async () => parseRegistryIndex('{"format": 4}'), 'it has no packages', 'no packages');
            await expectThrows(async () => parseRegistryIndex('{"format": 4, "packages": {}}'), 'its packages are not a list', 'packages that are not a list');
            type Listed = { packages: { name: string; key?: string; object?: string; releases: { file: string }[] }[] };
            const pick = (listed: Listed, name: string) => listed.packages.find((pkg) => pkg.name === name)!;
            const unsigned = JSON.parse(text) as Listed;
            delete pick(unsigned, 'acme/deep/things').key;
            await expectThrows(async () => parseRegistryIndex(JSON.stringify(unsigned)), "package 'acme/deep/things' is malformed", 'a package with no key');
            const noObject = JSON.parse(text) as Listed;
            delete pick(noObject, 'shop').object;
            await expectThrows(async () => parseRegistryIndex(JSON.stringify(noObject)), "package 'shop' is malformed", 'a package with no object id');
            const moved = JSON.parse(text) as Listed;
            pick(moved, 'shop').releases[0]!.file = '../outside.rpack';
            await expectThrows(async () => parseRegistryIndex(JSON.stringify(moved)), `shop 1.0.0 names the file '../outside.rpack', not ${shop100}`, 'a file outside its place');
            const renamed = JSON.parse(text) as Listed;
            pick(renamed, 'shop').name = '../shop';
            await expectThrows(async () => parseRegistryIndex(JSON.stringify(renamed)), "package '../shop' is malformed", 'a package name that is not one');
            const byPath = JSON.parse(text) as Listed;
            (pick(byPath, 'shop').releases[0] as unknown as { schemas: unknown }).schemas = ['acme/deep/things'];
            await expectThrows(async () => parseRegistryIndex(JSON.stringify(byPath)), "a release of 'shop' is malformed", "a catalog release's schemas by path alone");

            // Two keys with a schema at one path: a catalog release that carries both lists each by its key, its path
            // and its id, in order, and rpack list shows them by name
            const dev = await devKeys(['dev', 'alice', 'bob']);
            const users = new MemoryProject();
            const USER = 'CREATE SCHEMA $me:hhs/user AS (\n  TABLE users (\n    name string PUB\n  )\n);\n';
            const carried: { key: string; name: string; object: string }[] = [];
            for (const label of ['alice', 'bob']) {
                const repo = await schemaRepo(dev, 'hhs/user', label);
                const released = await repo.release('1.0.0', USER);
                await publishRelease(repo.project, users);
                const schema = parseSchemaReleaseFile(repo.project.files.get(`releases/${released.produced.name}.rpack`)!).manifest.schema;
                carried.push({ key: dev.keys.get(label)!.keyId, name: 'hhs/user', object: schema });
            }
            const { project: app, ctx: appCtx } = await catalogRepo(dev, 'app');
            await newVersion(appCtx, '1.0.0');
            for (const label of ['alice', 'bob']) await importSchema(app, users, '1.0.0', `${label}:hhs/user`, '1.0.0');
            await app.write(workPath('1.0.0', SOURCE_FILE), "IMPORT SCHEMA $alice:hhs/user VERSION '1.0.0';\nIMPORT SCHEMA $bob:hhs/user VERSION '1.0.0';\n\n"
                + 'CREATE CATALOG $dev:app AS (\n  TABLEGROUP a USING SCHEMA $alice:hhs/user,\n  TABLEGROUP b USING SCHEMA $bob:hhs/user\n);\n');
            await releaseVersion(appCtx, '1.0.0', unlockOf(dev));
            await publishRelease(app, users);
            const appRelease = parseRegistryIndex(users.files.get('index.json')!).packages.find((pkg) => pkg.name === 'app')!.releases[0]!;
            assertEquals(JSON.stringify(appRelease.schemas), JSON.stringify(carried.sort((x, y) => (x.key < y.key ? -1 : x.key > y.key ? 1 : 0))),
                'both hhs/user, each by its key, its path and its id, by key');
            const listed = (await listRegistry(users, { name: named('$dev:app') }, cast.keys.labels())).join('\n');
            assertTrue(listed.includes('schemas: $alice:hhs/user, $bob:hhs/user'), `rpack list shows them by name:\n${listed}`);
        },
    },
    {
        name: '[RPACK33] HttpRegistry: reads the index and the releases over fetch, checks each file against the index, and lists from it',
        invoke: async () => {
            const { registry, things100, things110, shop100, author, owner } = await shopRegistry();
            const dirOf = (path: string) => path.slice(0, path.lastIndexOf('/'));
            const BASE = 'https://registry.test/blocks/';
            const calls: string[] = [];
            let failing: number | undefined;
            const fetchFrom: RegistryFetch = async (url) => {
                calls.push(url);
                if (failing !== undefined) return { ok: false, status: failing, statusText: 'Failing', text: async () => '' };
                const found = url.startsWith(BASE) ? registry.files.get(decodeURIComponent(url.slice(BASE.length))) : undefined;
                return found === undefined
                    ? { ok: false, status: 404, statusText: 'Not Found', text: async () => '' }
                    : { ok: true, status: 200, statusText: 'OK', text: async () => found };
            };
            // The base is given without its final '/'
            const http = new HttpRegistry('https://registry.test/blocks', { fetch: fetchFrom });
            assertEquals(http.baseUrl, BASE, 'the base URL ends with a slash');

            // A failed index is not kept
            failing = 503;
            await expectThrows(() => http.index(), `${BASE}index.json: 503 Failing`, 'a failing server');
            failing = undefined;
            const index = await http.index();
            assertEquals(formatRegistryIndex(index), registry.files.get('index.json')!, 'the index, as published');
            await http.index();
            assertEquals(calls.filter((url) => url === `${BASE}index.json`).length, 2, 'the index is fetched once after the failure');

            // read and list, as a directory registry gives them
            assertEquals(await http.read('nothing/here.rpack'), undefined, 'a 404 is a missing file');
            assertEquals(await http.read(shop100), registry.files.get(shop100)!, 'a file is its text');
            assertEquals((await http.list('')).join(','), (await registry.list('')).join(','), 'the root, from the index');
            assertEquals((await http.list(dirOf(things100))).join(','), (await registry.list(dirOf(things100))).join(','), 'a package folder, from the index');
            assertEquals((await http.list(hexOf(author))).join(','), 'acme', "a key's folder");
            assertEquals((await http.list(`${hexOf(author)}/acme`)).join(','), 'deep', 'a folder of folders');
            assertEquals((await http.list('nothing')).length, 0, 'a folder that is not there');
            const viaHttp = await resolveCatalogInRegistry(http, named('dev:shop'));
            assertEquals(viaHttp?.text, registry.files.get(shop100)!, 'the registry functions read through it');

            // A release by name, by version, and by version and tag
            const things = named('alice:acme/deep/things');
            const latest = await http.readRelease(things);
            assertEquals(latest.entry.version, '1.1.0', 'without a version, the highest');
            assertEquals(latest.kind, 'schema', 'its kind');
            assertEquals(latest.name, '$alice:acme/deep/things', 'its name, as it was asked for');
            assertEquals(latest.text, registry.files.get(things110)!, 'its text');
            assertEquals(latest.fileName, things110.slice(things110.lastIndexOf('/') + 1), 'its file name');
            const first = await http.readRelease(things, '1.0.0');
            assertEquals(first.text, registry.files.get(things100)!, 'a version');
            const tagged = await http.readRelease(things, `1.0.0-${first.fileName.slice(-14, -10)}`);
            assertEquals(tagged.entry.release, first.entry.release, 'a version and the start of its tag');
            const byObject = await http.readRelease(named(`alice:acme/deep/things#${parseSchemaReleaseFile(latest.text).manifest.schema.slice(0, 6)}`), '1.0.0');
            assertEquals(byObject.entry.release, first.entry.release, 'a name and the start of its schema\'s id');
            const byKeyId = await http.readRelease(named(`#${author.slice(0, 10)}:acme/deep/things`), '1.0.0');
            assertEquals(byKeyId.entry.release, first.entry.release, 'a name by the start of its key\'s id');
            const shop = await http.readRelease(named('dev:shop'));
            assertEquals(shop.kind, 'catalog', 'a catalog');
            assertEquals(shop.file.manifest.release, shop.entry.release, 'the parsed file is the release the index names');
            assertTrue(calls.includes(`${BASE}${shop100}`), 'fetched from under the base');
            await expectThrows(() => http.readRelease(named('alice:acme/missing')), "'$alice:acme/missing' is not in the registry", 'a name the index lacks');
            await expectThrows(() => http.readRelease(named('dev:acme/deep/things')), "'$dev:acme/deep/things' is not in the registry", 'a path under a key that has none');
            await expectThrows(() => http.readRelease(named('alice:acme/deep/things#zzzz')), "'$alice:acme/deep/things' is not in the registry", 'a name with the start of no id it has');
            await expectThrows(() => http.readRelease(named('dev:shop'), '2.0.0'), 'the registry has no $dev:shop 2.0.0', 'a version the index lacks');
            assertEquals(owner, named('dev:shop').key, 'sanity: the catalog is asked for under its author\'s key');

            // A file that isn't the release the index names is refused, and so is a listed file that is missing
            const real110 = registry.files.get(things110)!;
            await registry.write(things110, registry.files.get(things100)!);
            await expectThrows(() => http.readRelease(things, '1.1.0'), 'the file holds schema acme/deep/things 1.0.0', 'another release at the path');
            await registry.write(things110, 'not json');
            await expectThrows(() => http.readRelease(things, '1.1.0'), `${BASE}${things110}: not valid JSON`, 'a file that does not parse');
            await registry.remove(things110);
            await expectThrows(() => http.readRelease(things, '1.1.0'), 'but its file is missing', 'a listed file that is gone');
            await registry.write(things110, real110);
            assertEquals((await http.readRelease(things, '1.1.0')).text, real110, 'and read again once it is back');

            // No registry at the URL
            const none = new HttpRegistry('https://registry.test/empty/', { fetch: fetchFrom });
            await expectThrows(() => none.index(), 'https://registry.test/empty/index.json: there is no registry index here', 'a URL without an index');
            await registry.write('index.json', '<!doctype html><title>the app</title>');
            http.refresh();
            await expectThrows(() => http.index(), `${BASE}index.json: not a registry index`, 'a page served in place of the index');

            // An index of the earlier format, which listed a catalog release's schemas by path, is refused until
            // rpack index or rpack publish writes it again
            await registry.write('index.json', formatRegistryIndex(index).replace('"format": 4', '"format": 3'));
            http.refresh();
            await expectThrows(() => http.index(), `${BASE}index.json: unsupported registry index format 3`, 'an index of format 3');
        },
    },
    {
        name: '[RPACK34] rpack import and the catalog lookup of rhost read a registry over HTTP as they read its folder',
        invoke: async () => {
            const { registry, things100, things110, shop100, shop, owner } = await shopRegistry();
            const BASE = 'https://registry.test/blocks/';
            const baseName = (path: string) => path.slice(path.lastIndexOf('/') + 1);
            // The copy imports/ keeps of a release of the schema.
            const imported = (path: string) => {
                const m = parseSchemaReleaseFile(registry.files.get(path)!).manifest;
                return `imports/${importFileName('$alice:acme/deep/things', m.version, m.release)}`;
            };
            let down: Error | undefined;
            const fetchFrom: RegistryFetch = async (url) => {
                if (down !== undefined) throw Object.assign(new TypeError('fetch failed'), { cause: down });
                const found = url.startsWith(BASE) ? registry.files.get(decodeURIComponent(url.slice(BASE.length))) : undefined;
                return found === undefined
                    ? { ok: false, status: 404, statusText: 'Not Found', text: async () => '' }
                    : { ok: true, status: 200, statusText: 'OK', text: async () => found };
            };
            const http = new HttpRegistry(BASE, { fetch: fetchFrom });

            // rpack import: a new catalog repository, importing the schema from `from`
            const dev = cast;
            const importing = async (from: RegistryReader, version?: string) => {
                const project = new MemoryProject();
                await initProject(project, 'stall', 'dev');
                await newVersion({ project, vault: dev.vault }, '1.0.0');
                const res = await importSchema(project, from, '1.0.0', 'alice:acme/deep/things', version);
                return { project, res };
            };
            const overHttp = await importing(http);
            const fromFolder = await importing(registry);
            assertEquals(overHttp.res.file.manifest.version, '1.1.0', 'without a version, the highest');
            assertEquals(imported(things110), 'imports/alice_acme_deep_things-1.1.0-' + baseName(things110).slice(-14), 'a copy in imports/ is named by the label of its key and its path');
            assertEquals(overHttp.project.files.get(imported(things110)), registry.files.get(things110)!, "imports/ holds the registry's file");
            assertEquals(JSON.stringify([...overHttp.project.files]), JSON.stringify([...fromFolder.project.files]),
                'the repository is left as an import from the folder leaves it');
            assertEquals(overHttp.res.lines.join('\n'), fromFolder.res.lines.join('\n'), 'and the command says the same');
            const chosen = await importing(http, '1.0.0');
            assertEquals(chosen.project.files.get(imported(things100)), registry.files.get(things100)!, 'a chosen version');
            await expectThrows(() => importing(http, '3.0.0'), "no release of '$alice:acme/deep/things' matches '3.0.0'", 'a version the registry lacks');
            await expectThrows(() => importSchema(overHttp.project, http, '1.0.0', 'alice:acme/missing'), "schema '$alice:acme/missing' is not in the registry", 'a name the registry lacks');
            await expectThrows(() => importSchema(overHttp.project, http, '1.0.0', 'dev:shop'), "'$dev:shop' is a catalog, not a schema", 'a catalog in place of a schema');
            await expectThrows(() => importSchema(overHttp.project, http, '1.0.0', 'acme/deep/things'), "'acme/deep/things' is not a name: a name says whose it is, as in $label:acme/deep/things", 'a path with no key');
            await expectThrows(() => importSchema(overHttp.project, http, '1.0.0', 'nobody:acme/deep/things'), '$nobody names no key here', 'a label the keystore lacks');

            // The catalog lookup of rhost init --catalog
            const byName = await resolveCatalogInRegistry(http, named('dev:shop'));
            assertEquals(byName?.text, registry.files.get(shop100)!, 'a catalog by name');
            assertEquals(byName?.fileName, baseName(shop100), 'with its file name');
            await expectThrows(() => resolveCatalogInRegistry(http, named('alice:acme/deep/things')), "'$alice:acme/deep/things' is a schema, not a catalog", 'a schema in place of a catalog');
            await expectThrows(() => resolveCatalogInRegistry(http, named('dev:stall')), "catalog '$dev:stall' is not in the registry", 'a catalog the registry lacks');
            await expectThrows(() => resolveCatalogInRegistry(http, named('alice:shop')), "catalog '$alice:shop' is not in the registry", 'a catalog under a key that has none by the name');

            // The lookup of rhost update --pull: what descends from the release a host has
            const has = parseReleaseFile(registry.files.get(shop100)!).manifest;
            const after = { catalogId: has.catalog, afterRelease: has.release, maxMajor: 1 };
            assertEquals(await resolveCatalogInRegistry(http, named('dev:shop'), after), undefined, 'nothing newer than the only release');

            // shop 1.1.0, on the schema's 1.1.0 imported over HTTP, published into the folder
            await newVersion(shop.ctx, '1.1.0');
            await importSchema(shop.project, http, '1.1.0', 'alice:acme/deep/things');
            const c110 = await releaseVersion(shop.ctx, '1.1.0', shop.unlock);
            await publishRelease(shop.project, registry);
            const shop110 = placeIn(owner, releaseOf(shop.project, c110.produced.name));
            // One HttpRegistry fetches the index once: a command makes its own
            assertEquals(await resolveCatalogInRegistry(http, named('dev:shop'), after), undefined, 'the index fetched before the publish lacks the new release');
            http.refresh();
            const newer = await resolveCatalogInRegistry(http, named('dev:shop'), after);
            assertEquals(newer?.fileName, baseName(shop110), 'the release that descends from the one the host has');
            assertEquals(newer?.text, registry.files.get(shop110)!, 'as the registry holds it');
            assertEquals((await resolveCatalogInRegistry(http, named('dev:shop')))?.file.manifest.version, '1.1.0', 'by name, now the highest');
            assertEquals((await resolveCatalogInRegistry(http, named('dev:shop'), { version: '1.0.0' }))?.text, registry.files.get(shop100)!, 'and the first one by its version');
            assertEquals(await resolveCatalogInRegistry(http, named('dev:shop'), { ...after, afterRelease: newer!.file.manifest.release }), undefined, 'nothing newer than that one');

            // No answer from the server: the error names the URL and the reason
            down = new Error('getaddrinfo ENOTFOUND registry.test');
            const cold = new HttpRegistry(BASE, { fetch: fetchFrom });
            await expectThrows(() => resolveCatalogInRegistry(cold, named('dev:shop')), `${BASE}index.json: fetch failed (getaddrinfo ENOTFOUND registry.test)`, 'a lookup with the host unknown');
            down = Object.assign(new Error(''), { code: 'ECONNREFUSED' });
            await expectThrows(() => importSchema(overHttp.project, cold, '1.0.0', 'alice:acme/deep/things'), `${BASE}index.json: fetch failed (ECONNREFUSED)`, 'an import with the connection refused');
        },
    },
    {
        name: '[RPACK35] a name is a key and a path: a release signed by another key is published under that key, beside its author\'s, and a lock holds a name to its schema',
        invoke: async () => {
            const dev = await devKeys();
            const unlock = unlockOf(dev);
            const alice = dev.keys.get('alice')!.keyId;
            const devKey = dev.keys.get('dev')!.keyId;
            const registry = new MemoryProject();
            const tags = (extra = '') => `CREATE SCHEMA $me:hhs/tags AS (\n  TABLE tags (\n    label string PUB${extra}\n  )\n);\n`;
            const source = (version: string) => `IMPORT SCHEMA $alice:hhs/tags VERSION '${version}';\n\nCREATE CATALOG $dev:blog AS (\n  TABLEGROUP tags USING SCHEMA $alice:hhs/tags\n);\n`;
            const rpacks = async (dir: string) => (await registry.list(dir)).filter((n) => n.endsWith('.rpack'));

            // alice's hhs/tags, published and imported
            const repo = await schemaRepo(dev, 'hhs/tags');
            const first = await repo.release('1.0.0', tags());
            await publishRelease(repo.project, registry);
            const { project: blog, ctx: blogCtx } = await catalogRepo(dev, 'blog');
            await newVersion(blogCtx, '1.0.0');
            await importSchema(blog, registry, '1.0.0', 'alice:hhs/tags', '1.0.0');
            await blog.write(workPath('1.0.0', SOURCE_FILE), source('1.0.0'));
            await releaseVersion(blogCtx, '1.0.0', unlock);
            const configOf = () => parseRpackConfig(blog.files.get('rpack.json')!);
            const lockOf = () => configOf().imports!['$alice:hhs/tags']!;
            assertEquals(publishersOf(blog)['alice'], alice, 'the catalog records the key its import is under');
            assertEquals(Object.keys(lockOf()).sort().join(','), 'schema,versions', 'and the lock is the schema and its versions: the signer is in the name');

            // The repository moves to another key: its next release is a fork, the same schema under dev's name
            const config = parseRpackConfig(repo.project.files.get('rpack.json')!);
            await repo.project.write('rpack.json', repo.project.files.get('rpack.json')!.replace('"key": "alice"', '"key": "dev"'));
            assertEquals(config.key, 'alice', 'sanity: the repository was signed by alice');
            const moved = await repo.release('1.1.0', tags(',\n    color string NULL'));
            assertTrue(moved.lines.join('\n').includes("rpack.json's key 'dev' is not the author of the schema, so 1.1.0 is released as $dev:hhs/tags, a fork of it"),
                `the release says it is a fork, and names it:\n${moved.lines.join('\n')}`);
            const report = await verifyRelease(repo.project.files.get(`releases/${moved.produced.name}.rpack`)!);
            assertTrue(report.ok, `it verifies: ${report.problems.join('; ')}`);
            assertEquals(report.summary?.signer, devKey, 'signed by the new key');

            // The registry files it under dev's key, beside alice's: nothing is in the way, and nothing is replaced
            const aliceDir = folderIn(alice, releaseOf(repo.project, first.produced.name));
            const devDir = folderIn(devKey, releaseOf(repo.project, moved.produced.name));
            assertTrue(devDir !== aliceDir && devDir.endsWith(aliceDir.slice(aliceDir.lastIndexOf('/'))), 'the same schema, under another key');
            const beside = (await publishRelease(repo.project, registry)).join('\n');
            assertEquals((await rpacks(aliceDir)).length, 1, `alice's name holds what alice signed:\n${beside}`);
            assertEquals((await rpacks(devDir)).join(','), inRegistry(moved.produced.name), "and dev's the release dev signed");
            const packages = parseRegistryIndex(registry.files.get('index.json')!).packages.filter((pkg) => pkg.name === 'hhs/tags');
            assertEquals(packages.map((pkg) => `${pkg.key === alice ? 'alice' : 'dev'}:${pkg.releases.map((r) => r.version).join('+')}`).sort().join(','), 'alice:1.0.0,dev:1.1.0',
                'the index lists the two names, each with its releases');
            assertEquals(packages[0]!.object, packages[1]!.object, 'of one schema');

            // The catalog's import is alice's name, which has no 1.1.0
            await newVersion(blogCtx, '1.1.0');
            await expectThrows(() => importSchema(blog, registry, '1.1.0', 'alice:hhs/tags', '1.1.0'), "no release of '$alice:hhs/tags' matches '1.1.0'", "a version only dev's name has");
            assertEquals(Object.keys(lockOf().versions).join(','), '1.0.0', 'the lock is as it was');

            // Another schema under dev's name is another package, and the name is then of two
            const other = await schemaRepo(dev, 'hhs/tags', 'dev');
            await other.release('2.0.0', tags(',\n    weight integer NULL'));
            const second = (await publishRelease(other.project, registry)).join('\n');
            assertTrue(second.includes(`Warning: the registry now holds 2 schemas named hhs/tags under the key #${devKey.slice(0, 8)}`), `publishing another schema under the name says so:\n${second}`);
            const { project: late } = await catalogRepo(dev, 'late');
            await newVersion({ project: late, vault: dev.vault }, '1.0.0');
            await expectThrows(() => importSchema(late, registry, '1.0.0', 'dev:hhs/tags'), "'$dev:hhs/tags' names 2 schemas in the registry", 'importing a name of two schemas');
            const forkId = parseSchemaReleaseFile(repo.project.files.get(`releases/${moved.produced.name}.rpack`)!).manifest.schema;
            const took = await importSchema(late, registry, '1.0.0', `dev:hhs/tags#${forkId.slice(0, 8)}`);
            assertEquals(took.file.manifest.version, '1.1.0', 'the start of an id picks the schema');
            const lateLock = () => parseRpackConfig(late.files.get('rpack.json')!).imports!['$dev:hhs/tags']!;
            assertEquals(lateLock().schema, forkId, 'and the lock holds the name to it');

            // The lock holds the name to its schema: the other one is refused, and --force takes it
            const otherId = parseSchemaReleaseFile(other.project.files.get(`releases/${(await other.project.list('releases'))[0]!}`)!).manifest.schema;
            await expectThrows(() => importSchema(late, registry, '1.0.0', `dev:hhs/tags#${otherId.slice(0, 8)}`),
                `rpack.json holds $dev:hhs/tags to schema #${forkId.slice(0, 8)}, and 2.0.0 in the registry is another schema (#${otherId.slice(0, 8)}): rpack import --force takes it`,
                'importing another schema under a locked name');
            const forced = (await importSchema(late, registry, '1.0.0', `dev:hhs/tags#${otherId.slice(0, 8)}`, undefined, { force: true })).lines.join('\n');
            assertEquals(lateLock().schema, otherId, '--force takes the other schema');
            assertEquals(Object.keys(lateLock().versions).join(','), '2.0.0', 'and none of the versions of the one it replaces');
            assertTrue(forced.includes(`$dev:hhs/tags is now schema #${otherId.slice(0, 8)}`), `and says so:\n${forced}`);

            // A pack with an entry its signer did not sign is not imported
            const path = `${devDir}/${(await rpacks(devDir))[0]!}`;
            const forged = JSON.parse(registry.files.get(path)!);
            forged.objects[0].entries[0].payload.migration[0].def.nullable = false;
            await registry.write(path, JSON.stringify(forged));
            const { project: wary } = await catalogRepo(dev, 'wary');
            await newVersion({ project: wary, vault: dev.vault }, '1.0.0');
            await expectThrows(() => importSchema(wary, registry, '1.0.0', `dev:hhs/tags#${forkId.slice(0, 8)}`), 'in the registry failed verification', 'importing a tampered pack');
        },
    },
    {
        name: '[RPACK36] one catalog over five releases: adopting a schema as it is, forking it, following upstream while forked, merging back, and following again',
        invoke: async () => {
            const dev = await devKeys();
            const unlock = unlockOf(dev);
            const alice = dev.keys.get('alice')!.keyId;
            const devKey = dev.keys.get('dev')!.keyId;
            const registry = new MemoryProject();
            const chat = (extra = '') => `CREATE SCHEMA $me:mb/chat AS (
  TABLE threads (
    title string PUB
  ),
  TABLE messages (
    thread string READONLY REFERENCES threads,
    body string,
    kind string${extra}
  )
);
`;
            const upstream = await schemaRepo(dev, 'mb/chat');
            await upstream.release('1.1.0', chat());
            await upstream.release('1.2.2', chat(',\n    edited boolean NULL'));
            await upstream.release('1.3.0', chat(',\n    edited boolean NULL,\n    lang string NULL'));
            await publishRelease(upstream.project, registry);

            const FORK = `ALTER SCHEMA $alice:mb/chat FORK TO $dev:sb/chat AS (\n  ADD COLUMN messages.flagged boolean DEFAULT false\n);\n`;
            const source = (version: string, alter = '') => `IMPORT SCHEMA $alice:mb/chat VERSION '${version}';\n\n${alter}
CREATE CATALOG $dev:chat_server AS (
  TABLEGROUP chat USING SCHEMA ${alter === '' ? '$alice:mb/chat' : '$dev:sb/chat'}
);
`;
            const { project, ctx } = await catalogRepo(dev, 'chat_server');
            // Releases the catalog's `version` with `text` as its source, importing `imports` first.
            const release = async (version: string, imports: string | undefined, text: string) => {
                await newVersion(ctx, version);
                if (imports !== undefined) await importSchema(project, registry, version, 'alice:mb/chat', imports);
                await project.write(workPath(version, SOURCE_FILE), text);
                const built = await buildVersion(ctx, version);
                assertEquals(built.draft.refusals.length, 0, `${version} builds: ${JSON.stringify(built.draft.refusals)}`);
                const released = await releaseVersion(ctx, version, unlock);
                const file = parseReleaseFile(project.files.get(`releases/${released.produced.name}.rpack`)!);
                const object = file.objects.find((o) => o.create['name'] === 'mb/chat')!;
                return { draft: built.draft, lines: built.lines, object, line: (await shipped(project, released.produced.name, 'mb/chat')).line };
            };
            const signers = (object: { entries: { payload: unknown }[] }) => object.entries.map((e) => (e.payload as { author: string }).author);

            // 1.0.0 adopts mb/chat 1.1.0 as it is
            const r1 = await release('1.0.0', '1.1.0', source('1.1.0'));
            assertEquals(r1.draft.schemas.length, 0, '1.0.0 writes nothing on the schema');
            assertEquals(r1.line, '$alice:mb/chat 1.1.0', '1.0.0 is on mb/chat 1.1.0');
            assertEquals(r1.object.create['author'], alice, 'the schema is its author\'s');
            assertEquals(r1.draft.forks.length, 0, 'and there is no fork to report');

            // 1.1.0 forks it, in place: one entry on top of 1.1.0
            const r2 = await release('1.1.0', undefined, source('1.1.0', FORK));
            const f1 = r2.draft.schemas[0]!;
            assertTrue(f1.kind === 'update' && f1.schema === '$dev:sb/chat' && f1.imported?.of === '$alice:mb/chat' && f1.imported.fork === '$dev:sb/chat' && f1.imported.base === undefined && f1.version === '1.1.1',
                `F1 is sb/chat 1.1.1, on top of 1.1.0: ${JSON.stringify(f1)}`);
            assertEquals(r2.line, '$dev:sb/chat 1.1.1, on $alice:mb/chat 1.1.0', '1.1.0 is on the fork');
            assertEquals(signers(r2.object).join(','), devKey, 'the fork\'s entry is signed by the catalog\'s key');
            assertEquals(r2.object.id, r1.object.id, 'in the same schema object');

            // 1.2.0 follows upstream to 1.2.2, still forked: the fork is written again, on the new base
            const r3 = await release('1.2.0', '1.2.2', source('1.2.2', FORK));
            const f2 = r3.draft.schemas[0]!;
            assertTrue(f2.kind === 'update' && f2.imported?.fork === '$dev:sb/chat' && f2.imported.base?.length === 1 && f2.version === '1.2.3',
                `F2 is sb/chat 1.2.3, with 1.2.2 as its base: ${JSON.stringify(f2)}`);
            assertEquals(r3.line, '$dev:sb/chat 1.2.3, on $alice:mb/chat 1.2.2', '1.2.0 is on the fork, on the newer upstream');
            assertEquals(r3.draft.warnings.filter((w) => w.message.includes('mb/chat')).length, 0, `nothing is lost or written over: ${r3.draft.warnings.map((w) => w.message).join('; ')}`);
            assertTrue(r3.lines.join('\n').includes("fork $dev:sb/chat on $alice:mb/chat 1.2.2\n  mergeable: yes\n  a merge would hide\n    messages.flagged   the fork's own column"),
                `the build says where the fork stands:\n${r3.lines.join('\n')}`);

            // 1.3.0 drops the ALTER SCHEMA: the fork merges back, with an entry that has 1.2.2 as its base and no rules
            const r4 = await release('1.3.0', undefined, source('1.2.2'));
            const r = r4.draft.schemas[0]!;
            assertTrue(r.kind === 'update' && r.rules.length === 0 && r.imported?.fork === undefined && r.imported?.base?.length === 1,
                `R has a base and no rules: ${JSON.stringify(r)}`);
            assertEquals(r4.line, '$alice:mb/chat 1.2.2', '1.3.0 is on mb/chat 1.2.2 again');
            assertTrue(r4.draft.warnings.some((w) => w.message.includes('drops column messages.flagged')), `the draft says what the merge hides: ${r4.draft.warnings.map((w) => w.message).join('; ')}`);
            assertEquals(r4.draft.forks.length, 0, 'and no fork is left to report');

            // 1.4.0 follows upstream to 1.3.0, and needs no entry of its own
            const r5 = await release('1.4.0', '1.3.0', source('1.3.0'));
            assertEquals(r5.draft.schemas.length, 0, '1.4.0 writes nothing on the schema');
            const pin = r5.draft.pins.get('$alice:mb/chat');
            assertTrue(pin?.kind === 'entries' && pin.entries.length === 2, `its pin is R together with 1.3.0: ${JSON.stringify(pin)}`);
            assertEquals(r5.line, '$alice:mb/chat 1.3.0', '1.4.0 is on mb/chat 1.3.0, as a catalog that never forked');
            assertEquals(r5.object.id, r1.object.id, 'all five releases are of one schema object');
            assertEquals(new Set(signers(r5.object)).size, 2, 'whose entries are the author\'s and the catalog\'s');
        },
    },
    {
        name: '[RPACK37] a fork that dropped a required column: the merge and a silent return are refused, RESTORE with a BACKFILL brings it back, and then the merge is a release of its own',
        invoke: async () => {
            const dev = await devKeys();
            const unlock = unlockOf(dev);
            const registry = new MemoryProject();
            const upstream = await schemaRepo(dev, 'mb/chat');
            await upstream.release('1.2.2', `CREATE SCHEMA $me:mb/chat AS (
  TABLE threads (
    title string PUB
  ),
  TABLE messages (
    thread string READONLY REFERENCES threads,
    body string,
    kind string
  )
);
`);
            await publishRelease(upstream.project, registry);

            const source = (rules?: string) => `IMPORT SCHEMA $alice:mb/chat VERSION '1.2.2';\n\n${rules === undefined ? '' : `ALTER SCHEMA $alice:mb/chat FORK TO $dev:sb/chat AS (\n  ${rules}\n);\n`}
CREATE CATALOG $dev:chat_server AS (
  TABLEGROUP chat USING SCHEMA ${rules === undefined ? '$alice:mb/chat' : '$dev:sb/chat'}
);
`;
            const FLAGGED = 'ADD COLUMN messages.flagged boolean DEFAULT false';
            const { project, ctx } = await catalogRepo(dev, 'chat_server');
            const build = async (version: string, text: string) => {
                await project.write(workPath(version, SOURCE_FILE), text);
                return buildVersion(ctx, version);
            };
            const refusal = (built: Awaited<ReturnType<typeof build>>) => built.draft.refusals.map((r) => `${r.message}\n${r.hint ?? ''}`).join('\n');

            // The fork drops a column that upstream requires
            await newVersion(ctx, '1.0.0');
            await importSchema(project, registry, '1.0.0', 'alice:mb/chat', '1.2.2');
            const dropped = await build('1.0.0', source(`DROP COLUMN messages.kind,\n  ${FLAGGED}`));
            assertEquals(dropped.draft.refusals.length, 0, `the fork builds: ${refusal(dropped)}`);
            const unmergeable = [
                'fork $dev:sb/chat on $alice:mb/chat 1.2.2',
                '  mergeable: no',
                '    messages.kind      dropped. Upstream requires it: RESTORE COLUMN messages.kind BACKFILL <value>',
                '  a merge would hide',
                "    messages.flagged   the fork's own column",
            ].join('\n');
            assertTrue(dropped.lines.join('\n').includes(unmergeable), `the build reports the fork as not mergeable, and what it lacks:\n${dropped.lines.join('\n')}`);
            await releaseVersion(ctx, '1.0.0', unlock);

            // Dropping the ALTER SCHEMA would merge it, and it is not mergeable
            await newVersion(ctx, '1.1.0');
            const merge = await build('1.1.0', source());
            assertTrue(refusal(merge).includes('groups that ran its fork $dev:sb/chat run it as imported in target-catalog.sql, which merges the fork back into $alice:mb/chat 1.2.2, and the fork is not mergeable: it lacks messages.kind')
                && refusal(merge).includes('RESTORE COLUMN messages.kind BACKFILL <value> in ALTER SCHEMA $alice:mb/chat FORK TO $dev:sb/chat'),
                `a merge of a fork that is not mergeable is refused, naming what is missing:\n${refusal(merge)}`);
            assertTrue(merge.lines.join('\n').includes(unmergeable), `with the report:\n${merge.lines.join('\n')}`);

            // Just no longer dropping it would bring it back unasked
            const silent = await build('1.1.0', source(FLAGGED));
            assertTrue(refusal(silent).includes('messages.kind would come back, with what it held')
                && refusal(silent).includes('say RESTORE COLUMN messages.kind BACKFILL <value> in ALTER SCHEMA $alice:mb/chat FORK TO $dev:sb/chat'),
                `a source that stops dropping the column is refused, naming the RESTORE it needs:\n${refusal(silent)}`);

            // A column every row must have is not restored without a backfill
            const bare = await build('1.1.0', source(`RESTORE COLUMN messages.kind,\n  ${FLAGGED}`));
            assertTrue(refusal(bare).includes('without a backfill'), `a required column needs a backfill:\n${refusal(bare)}`);

            // The fork restores it, with a backfill for the rows written meanwhile
            const restored = await build('1.1.0', source(`RESTORE COLUMN messages.kind BACKFILL 'text',\n  ${FLAGGED}`));
            assertEquals(restored.draft.refusals.length, 0, `the restore builds: ${refusal(restored)}`);
            const written = project.files.get(workPath('1.1.0', 'build/update.sql'))!;
            assertTrue(written.includes("RESTORE COLUMN messages.kind BACKFILL 'text'") && written.includes(FLAGGED), `the release writes the restore:\n${written}`);
            assertTrue(restored.draft.warnings.some((w) => w.message.includes("column messages.kind comes back with the values it held; rows written meanwhile read 'text'")),
                `the draft says what comes back and what the rows written meanwhile read: ${restored.draft.warnings.map((w) => w.message).join('; ')}`);
            assertTrue(restored.lines.join('\n').includes('fork $dev:sb/chat on $alice:mb/chat 1.2.2\n  mergeable: yes'), `and the fork is mergeable now:\n${restored.lines.join('\n')}`);
            await releaseVersion(ctx, '1.1.0', unlock);

            // The RESTORE may stay in the source: it changes nothing once the column is back
            await newVersion(ctx, '1.2.0');
            const stays = await build('1.2.0', source(`RESTORE COLUMN messages.kind BACKFILL 'text',\n  ${FLAGGED}`));
            assertTrue(refusal(stays).includes('nothing to release'), `the same source makes no new release:\n${refusal(stays)}`);

            // The merge is a release of its own: the ALTER SCHEMA is gone
            const merged = await build('1.2.0', source());
            assertEquals(merged.draft.refusals.length, 0, `the merge builds: ${refusal(merged)}`);
            const entry = merged.draft.schemas[0]!;
            assertTrue(entry.kind === 'update' && entry.rules.length === 0 && entry.imported?.base?.length === 1, `it is an entry with a base and no rules: ${JSON.stringify(entry)}`);
            const done = await releaseVersion(ctx, '1.2.0', unlock);
            assertEquals((await shipped(project, done.produced.name, 'mb/chat')).line, '$alice:mb/chat 1.2.2', 'the catalog is on mb/chat 1.2.2 again');

            // The merged schema is upstream's, and the backfill is still read by the rows the fork left without a value
            const released = await Released.open([parseReleaseFile(project.files.get(`releases/${done.produced.name}.rpack`)!)], 'chat_server', dev.keys.labels());
            try {
                const view = (await released.base([done.produced.hash])).schemas.get('$alice:mb/chat')!.view;
                assertTrue(view.isOwnLine(), 'every entry in effect is upstream\'s');
                const kind = view.getTable('messages')!.columns['kind']!;
                assertEquals(kind.backfill, 'text', 'the backfill outlives the fork');
                assertTrue(kind.default === undefined && !(kind.nullable ?? false), 'and the column is as upstream has it: required, with no default');
                assertEquals(view.getTable('messages')!.columns['flagged'], undefined, 'the fork\'s own column is gone');
            } finally {
                await released.close();
            }

            // After the merge, the same source makes nothing new
            await newVersion(ctx, '1.3.0');
            assertTrue(refusal(await build('1.3.0', source())).includes('nothing to release'), 'later releases write no entry for the schema');
        },
    },
    {
        name: '[RPACK38] inspect lists what a release file holds: every entry of a schema with its version, its line and its signer, and which ones a base discards',
        invoke: async () => {
            const dev = await devKeys();
            const unlock = unlockOf(dev);
            const alice = dev.keys.get('alice')!.keyId;
            const devKey = dev.keys.get('dev')!.keyId;
            const registry = new MemoryProject();
            const chat = (extra = '') => `CREATE SCHEMA $me:mb/chat AS (\n  TABLE messages (\n    body string${extra}\n  )\n);\n`;
            const upstream = await schemaRepo(dev, 'mb/chat');
            await upstream.release('1.1.0', chat());
            const second = await upstream.release('1.2.2', chat(',\n    edited boolean NULL'));
            await publishRelease(upstream.project, registry);

            // A schema's own release: its two entries, on its own line
            const own = await inspectRelease(upstream.project.files.get(`releases/${second.produced.name}.rpack`)!);
            assertTrue(own.ok && own.kind === 'schema', `the schema's file inspects: ${own.problems.join('; ')}`);
            assertEquals(own.schemas[0]!.entries.map((e) => `${e.name} ${e.version} ${e.signer === alice}${e.head ? ' head' : ''}${e.discarded ? ' discarded' : ''}`).join(', '),
                'mb/chat 1.1.0 true, mb/chat 1.2.2 true head', 'both entries, signed by the author, the release last');
            assertEquals(own.schemas[0]!.entries[1]!.hash, second.produced.hash, 'each row has its entry\'s hash: this is the map from versions to hashes');

            // A catalog that forked on 1.1.0 and followed upstream to 1.2.2
            const FORK = `ALTER SCHEMA $alice:mb/chat FORK TO $dev:sb/chat AS (\n  ADD COLUMN messages.flagged boolean DEFAULT false\n);\n`;
            const source = (version: string) => `IMPORT SCHEMA $alice:mb/chat VERSION '${version}';\n\n${FORK}\nCREATE CATALOG $dev:chat_server AS (\n  TABLEGROUP chat USING SCHEMA $dev:sb/chat\n);\n`;
            const { project, ctx } = await catalogRepo(dev, 'chat_server');
            await newVersion(ctx, '1.0.0');
            await importSchema(project, registry, '1.0.0', 'alice:mb/chat', '1.1.0');
            await project.write(workPath('1.0.0', SOURCE_FILE), source('1.1.0'));
            await releaseVersion(ctx, '1.0.0', unlock);
            await newVersion(ctx, '1.1.0');
            await importSchema(project, registry, '1.1.0', 'alice:mb/chat', '1.2.2');
            await project.write(workPath('1.1.0', SOURCE_FILE), source('1.2.2'));
            const followed = await releaseVersion(ctx, '1.1.0', unlock);
            const text = project.files.get(`releases/${followed.produced.name}.rpack`)!;

            const labels = dev.keys.labels();
            const report = await inspectRelease(text, { labels });
            assertTrue(report.ok && report.kind === 'catalog', `the catalog's file inspects: ${report.problems.join('; ')}`);
            assertEquals(report.catalog!.releases.map((r) => `${r.version}${r.released ? ' released' : ''}`).join(', '), '1.0.0, 1.1.0 released', "the catalog's releases, this one marked");
            const schema = report.schemas[0]!;
            assertEquals(schema.name, 'mb/chat', 'the schema, by the name it was created with');
            assertEquals(schema.author, alice, 'and its author');
            assertEquals(schema.line, '$dev:sb/chat 1.2.3, on $alice:mb/chat 1.2.2', 'where the catalog has it, with each name under its key');
            assertEquals((await inspectRelease(text)).schemas[0]!.line, `#${devKey.slice(0, 8)}:sb/chat 1.2.3, on #${alice.slice(0, 8)}:mb/chat 1.2.2`, 'and with no labels, each key by the start of its id');
            const rows = schema.entries.map((e) => [
                e.name, e.version, e.signer === alice ? 'alice' : e.signer === devKey ? 'dev' : '?',
                ...(e.base !== undefined ? [`base ${e.base.join('+')}`] : []), ...(e.discarded ? ['discarded'] : []), ...(e.head ? ['head'] : []),
            ].join(' ')).sort();
            assertEquals(rows.join(', '), 'mb/chat 1.1.0 alice, mb/chat 1.2.2 alice, sb/chat 1.1.1 dev discarded, sb/chat 1.2.3 dev base 1.2.2 head',
                'both lines, each entry with its signer; the fork\'s earlier entry is discarded by the one written on the new base');

            const lines = formatInspectReport(report, { labels }).join('\n');
            assertTrue(/1\.1\.1\s+\$dev:sb\/chat\s+[0-9a-f]{8}\s+discarded/.test(lines) && /1\.2\.3\s+\$dev:sb\/chat\s+[0-9a-f]{8}\s+base 1\.2\.2, pinned/.test(lines) && /1\.2\.2\s+\$alice:mb\/chat\s+[0-9a-f]{8}/.test(lines),
                `the text has a row per entry:\n${lines}`);
            assertTrue(lines.startsWith('release  $dev:chat_server 1.1.0 #') && lines.includes('created as $alice:mb/chat\n') && lines.includes('at       $dev:sb/chat 1.2.3, on $alice:mb/chat 1.2.2') && lines.endsWith('\nok'), `with the line the schema is on, and the verdict last:\n${lines}`);

            // A file that does not verify is still listed, with the problem
            const tampered = JSON.parse(text);
            tampered.manifest.version = '9.9.9';
            const bad = await inspectRelease(JSON.stringify(tampered));
            assertTrue(!bad.ok && bad.schemas[0]!.entries.length === 4 && bad.schemas[0]!.entries[0]!.discarded === undefined,
                'its entries are listed as the file states them, with nothing said of what is in effect');
            assertTrue(formatInspectReport(bad).join('\n').includes('problem: manifest: version'), 'and the problem is reported');
            assertEquals(formatInspectReport(await inspectRelease('not json')).join('\n').startsWith('problem: not valid JSON'), true, 'text that is no release file');
        },
    },
    {
        name: '[RPACK39] a group names the schema it runs: forking an import moves only the groups that name the fork, each name follows upstream on its own, and a fork no group names is refused',
        invoke: async () => {
            const dev = await devKeys();
            const unlock = unlockOf(dev);
            const labels = dev.keys.labels();
            const registry = new MemoryProject();
            const chat = (extra = '') => `CREATE SCHEMA $me:mb/chat AS (\n  TABLE messages (\n    body string${extra}\n  )\n);\n`;
            const upstream = await schemaRepo(dev, 'mb/chat');
            await upstream.release('1.1.0', chat());
            await upstream.release('1.2.2', chat(',\n    edited boolean NULL'));
            await publishRelease(upstream.project, registry);

            const FORK = `ALTER SCHEMA $alice:mb/chat FORK TO $dev:sb/chat AS (\n  ADD COLUMN messages.flagged boolean DEFAULT false\n);\n`;
            // Two groups, each on the name given for it: the import as it is, or the catalog's fork of it.
            const source = (version: string, lobby: string, staff: string, alter = '') => `IMPORT SCHEMA $alice:mb/chat VERSION '${version}';\n\n${alter}
CREATE CATALOG $dev:chat_server AS (
  TABLEGROUP lobby USING SCHEMA ${lobby},
  TABLEGROUP staff USING SCHEMA ${staff}
);
`;
            const { project, ctx } = await catalogRepo(dev, 'chat_server');
            const build = async (version: string, text: string) => {
                await project.write(workPath(version, SOURCE_FILE), text);
                return buildVersion(ctx, version);
            };
            // Releases `version`, and reads back what each group runs there: its name, where tools show it, and its columns.
            const release = async (version: string, imports: string | undefined, text: string) => {
                await newVersion(ctx, version);
                if (imports !== undefined) await importSchema(project, registry, version, 'alice:mb/chat', imports);
                const built = await build(version, text);
                assertEquals(built.draft.refusals.length, 0, `${version} builds: ${JSON.stringify(built.draft.refusals)}`);
                const done = await releaseVersion(ctx, version, unlock);
                const files = [...project.files].filter(([path]) => path.startsWith('releases/')).map(([, file]) => parseReleaseFile(file));
                const released = await Released.open(files, 'chat_server', labels);
                try {
                    const base = await released.base([done.produced.hash]);
                    const group = (name: string) => {
                        const state = base.groups.get(name)!;
                        const schema = base.schemas.get(state.model.schema)!;
                        return `${state.model.schema} [${Object.keys(schema.tables.get('messages')!.columns).join(',')}]`;
                    };
                    return { draft: built.draft, lobby: group('lobby'), staff: group('staff'), names: [...base.schemas.keys()].join(',') };
                } finally {
                    await released.close();
                }
            };

            // 1.0.0: both groups run the import as it is
            const r1 = await release('1.0.0', '1.1.0', source('1.1.0', '$alice:mb/chat', '$alice:mb/chat'));
            assertEquals(`${r1.lobby} | ${r1.staff}`, '$alice:mb/chat [body] | $alice:mb/chat [body]', 'both groups are on the import');
            assertEquals(r1.names, '$alice:mb/chat', 'the catalog has the schema under one name');

            // A fork that no group names ships nothing, and is refused
            await newVersion(ctx, '1.1.0');
            const unused = await build('1.1.0', source('1.1.0', '$alice:mb/chat', '$alice:mb/chat', FORK));
            assertTrue(unused.draft.refusals.some((r) => r.message === 'schema $dev:sb/chat is used by no group, so no release can ship it'),
                `a fork that no group runs is refused: ${JSON.stringify(unused.draft.refusals)}`);
            // ...and a group cannot name a fork the source does not make
            await expectRpackError(
                () => build('1.1.0', source('1.1.0', '$alice:mb/chat', '$dev:sb/chat')),
                (err) => assertTrue(err.lines.join('\n').includes("Unknown schema '$dev:sb/chat'"), `a group on a fork that is not there: ${err.lines.join('\n')}`),
                'a group on a name the source lacks',
            );

            // 1.1.0: the fork is made, and only staff names it. lobby is not touched
            const forked = await build('1.1.0', source('1.1.0', '$alice:mb/chat', '$dev:sb/chat', FORK));
            assertEquals(forked.draft.refusals.length, 0, `the fork builds: ${JSON.stringify(forked.draft.refusals)}`);
            assertEquals(forked.draft.changes.map((c) => `${c.group} -> ${c.schema}`).join(', '), 'staff -> $dev:sb/chat', 'the release moves the group that names the fork, and no other');
            const pinOfImport = forked.draft.pins.get('$alice:mb/chat');
            assertTrue(pinOfImport?.kind === 'entries' && pinOfImport.entries.length === 1, `the import keeps its pin: ${JSON.stringify(pinOfImport)}`);
            assertEquals(forked.draft.pins.get('$dev:sb/chat')?.kind, 'update', 'and the fork is pinned at the entry the release writes');
            const done = await releaseVersion(ctx, '1.1.0', unlock);
            const text110 = project.files.get(`releases/${done.produced.name}.rpack`)!;
            const update110 = project.files.get(workPath('1.1.0', '.released/update.sql'))!;
            assertTrue(update110.includes('UPDATE SCHEMA $dev:sb/chat TO LATEST ON staff') && !update110.includes('ON lobby'), `update.sql moves staff alone:\n${update110}`);
            const opened = await Released.open([...project.files].filter(([path]) => path.startsWith('releases/')).map(([, file]) => parseReleaseFile(file)), 'chat_server', labels);
            try {
                const base = await opened.base([done.produced.hash]);
                assertEquals([...base.schemas.keys()].join(','), '$alice:mb/chat,$dev:sb/chat', 'the catalog now has the schema under two names');
                assertEquals(base.schemas.get('$dev:sb/chat')!.of, '$alice:mb/chat', 'the second a fork of the first');
                assertEquals(base.schemas.get('$dev:sb/chat')!.id, base.schemas.get('$alice:mb/chat')!.id, 'in one schema object');
                assertEquals(`${base.groups.get('lobby')!.model.schema} | ${base.groups.get('staff')!.model.schema}`, '$alice:mb/chat | $dev:sb/chat', 'each group on the name its source gives');
                assertEquals(Object.keys(base.schemas.get('$alice:mb/chat')!.tables.get('messages')!.columns).join(','), 'body', "lobby's schema has no column of the fork's");
                assertEquals(Object.keys(base.schemas.get('$dev:sb/chat')!.tables.get('messages')!.columns).join(','), 'body,flagged', "and staff's has it");
            } finally {
                await opened.close();
            }
            const verified = await verifyRelease(text110, { labels });
            assertTrue(verified.ok, `the release verifies: ${verified.problems.join('; ')}`);

            // A new folder is written from the release: the import, the fork, and each group on its name
            await newVersion(ctx, '1.2.0');
            const fresh = project.files.get(workPath('1.2.0', SOURCE_FILE))!;
            assertTrue(fresh.includes("IMPORT SCHEMA $alice:mb/chat VERSION '1.1.0';") && fresh.includes('ALTER SCHEMA $alice:mb/chat FORK TO $dev:sb/chat AS (')
                && fresh.includes('TABLEGROUP lobby USING SCHEMA $alice:mb/chat') && fresh.includes('TABLEGROUP staff USING SCHEMA $dev:sb/chat'),
                `the next folder's source states both names and who runs which:\n${fresh}`);
            assertTrue((await buildVersion(ctx, '1.2.0')).draft.refusals.some((r) => r.message.includes('nothing to release')), 'and as written, it describes the release it came from');

            // 1.2.0: upstream moves to 1.2.2, and each name follows: the import as it is, the fork written again on it
            await importSchema(project, registry, '1.2.0', 'alice:mb/chat', '1.2.2');
            const followed = await build('1.2.0', source('1.2.2', '$alice:mb/chat', '$dev:sb/chat', FORK));
            assertEquals(followed.draft.refusals.length, 0, `following upstream builds: ${JSON.stringify(followed.draft.refusals)}`);
            assertEquals(followed.draft.changes.map((c) => `${c.group} -> ${c.schema}`).sort().join(', '), 'lobby -> $alice:mb/chat, staff -> $dev:sb/chat', 'both groups move, each on its own name');
            const entry = followed.draft.schemas[0]!;
            assertTrue(followed.draft.schemas.length === 1 && entry.kind === 'update' && entry.schema === '$dev:sb/chat' && entry.version === '1.2.3' && entry.imported?.base?.length === 1,
                `one entry is written, the fork's, on the new import: ${JSON.stringify(followed.draft.schemas)}`);
            const followedPin = followed.draft.pins.get('$alice:mb/chat');
            assertTrue(followedPin?.kind === 'entries' && followedPin.entries.length === 1, `and the import is pinned at upstream's own entry: ${JSON.stringify(followedPin)}`);
            await releaseVersion(ctx, '1.2.0', unlock);

            // 1.3.0: staff goes back to the import, and the ALTER SCHEMA goes with it: the fork merges back
            await newVersion(ctx, '1.3.0');
            const kept = await build('1.3.0', source('1.2.2', '$alice:mb/chat', '$alice:mb/chat', FORK));
            assertTrue(kept.draft.refusals.some((r) => r.message === 'schema $dev:sb/chat is used by no group, so no release can ship it'),
                `with its last group gone, the fork has to go too: ${JSON.stringify(kept.draft.refusals)}`);
            const merged = await build('1.3.0', source('1.2.2', '$alice:mb/chat', '$alice:mb/chat'));
            assertEquals(merged.draft.refusals.length, 0, `the merge back builds: ${JSON.stringify(merged.draft.refusals)}`);
            const back = merged.draft.schemas[0]!;
            assertTrue(back.kind === 'update' && back.schema === '$alice:mb/chat' && back.rules.length === 0 && back.imported?.fork === undefined && back.imported?.base?.length === 1,
                `it writes an entry with the import as its base and no rules: ${JSON.stringify(back)}`);
            assertTrue(merged.draft.warnings.some((w) => w.message.includes('drops column messages.flagged')), `and says what staff loses: ${merged.draft.warnings.map((w) => w.message).join('; ')}`);
            const r4 = await releaseVersion(ctx, '1.3.0', unlock);
            const last = await Released.open([...project.files].filter(([path]) => path.startsWith('releases/')).map(([, file]) => parseReleaseFile(file)), 'chat_server', labels);
            try {
                const base = await last.base([r4.produced.hash]);
                assertEquals([...base.schemas.keys()].join(','), '$alice:mb/chat', 'the catalog has the schema under one name again');
                assertEquals(`${base.groups.get('lobby')!.model.schema} | ${base.groups.get('staff')!.model.schema}`, '$alice:mb/chat | $alice:mb/chat', 'which both groups run');
                assertEquals(Object.keys(base.schemas.get('$alice:mb/chat')!.tables.get('messages')!.columns).join(','), 'body,edited', 'as upstream has it at 1.2.2');
            } finally {
                await last.close();
            }
            assertEquals(r1.draft.schemas.length, 0, 'sanity: the first release wrote nothing on the schema');
        },
    },
    {
        name: '[RPACK40] rpack import finds the IMPORT SCHEMA of a name however the source writes its key: $me, a label, or the start of the key id',
        invoke: async () => {
            const dev = await devKeys();
            const devKey = dev.keys.get('dev')!.keyId;
            const registry = new MemoryProject();
            const tags = (extra = '') => `CREATE SCHEMA $me:hhs/tags AS (\n  TABLE tags (\n    label string PUB${extra}\n  )\n);\n`;
            const mine = await schemaRepo(dev, 'hhs/tags', 'dev');
            await mine.release('1.0.0', tags());
            await mine.release('1.1.0', tags(',\n    color string NULL'));
            await publishRelease(mine.project, registry);

            for (const written of ['$me', '$dev', `#${devKey.slice(0, 10)}`]) {
                const { project, ctx } = await catalogRepo(dev, 'blog');
                await newVersion(ctx, '1.0.0');
                await importSchema(project, registry, '1.0.0', 'dev:hhs/tags', '1.0.0');
                const source = `IMPORT SCHEMA ${written}:hhs/tags VERSION '1.0.0';\n\nCREATE CATALOG $me:blog AS (\n  TABLEGROUP tags USING SCHEMA ${written}:hhs/tags\n);\n`;
                await project.write(workPath('1.0.0', SOURCE_FILE), source);
                // by a label, and by the start of the key id, which needs none
                await importSchema(project, registry, '1.0.0', written === '$dev' ? `#${devKey.slice(0, 10)}:hhs/tags` : 'dev:hhs/tags', '1.1.0');
                assertEquals(project.files.get(workPath('1.0.0', SOURCE_FILE))!, source.replace("VERSION '1.0.0'", "VERSION '1.1.0'"),
                    `the statement written with ${written} takes the new version, as it is written, and no other is added`);
                assertEquals(Object.keys(parseRpackConfig(project.files.get('rpack.json')!).imports ?? {}).join(','), '$dev:hhs/tags', 'under one lock');
                const built = await buildVersion(ctx, '1.0.0');
                assertEquals(built.draft.refusals.length, 0, `and the source builds: ${JSON.stringify(built.draft.refusals)}`);
            }
        },
    },
    {
        name: "[RPACK47] a source may write the repository's own key by its id, whole or by its start: in a catalog's CREATE SCHEMA, CREATE CATALOG and USING SCHEMA, and in a schema repository's CREATE SCHEMA, the release is the one $me makes",
        invoke: async () => {
            const dev = await devKeys(['dev']);
            const devKey = dev.keys.get('dev')!.keyId;
            const failure = (run: () => Promise<unknown>) => run().then(() => 'no failure', (err: unknown) =>
                [err instanceof Error ? err.message : String(err), ...((err as { lines?: string[] }).lines ?? [])].join('\n'));
            const ids = [`#${devKey.slice(0, 8)}`, `#${devKey}`];

            // A catalog: the schema and the catalog are created under the key, and a group names the schema
            const catalogFolder = async (source: string) => {
                const { project, ctx } = await catalogRepo(dev, 'app');
                await newVersion(ctx, '1.0.0');
                await project.write(workPath('1.0.0', SOURCE_FILE), source);
                return { project, ctx };
            };
            const releasedCatalog = async (source: string) => {
                const { project, ctx } = await catalogFolder(source);
                const built = await buildVersion(ctx, '1.0.0');
                assertEquals(built.draft.refusals.length, 0, `the source builds:\n${source}\n${JSON.stringify(built.draft.refusals)}`);
                const released = await releaseVersion(ctx, '1.0.0', unlockOf(dev));
                return project.files.get(`releases/${released.produced.name}.rpack`)!;
            };
            const byMe = await releasedCatalog(docCatalog('$me'));
            for (const id of ids) {
                const whole = id === `#${devKey}` ? 'the whole id' : 'the start of the id';
                assertEquals(await releasedCatalog(docCatalog(id)), byMe, `a catalog source that writes its key by ${whole} releases the file $me does`);
                assertEquals(await releasedCatalog(docCatalog('$me', id)), byMe, `and so does one whose group names a schema created with $me by ${whole}`);
                assertEquals(await releasedCatalog(docCatalog('$me', '$me', id)), byMe, `and one whose CREATE CATALOG gives the key by ${whole}`);
            }

            // A schema repository
            const tags = (owner: string) => `CREATE SCHEMA ${owner}:hhs/tags AS (\n  TABLE tags (\n    label string PUB\n  )\n);\n`;
            const releasedSchema = async (owner: string) => {
                const repo = await schemaRepo(dev, 'hhs/tags', 'dev');
                const released = await repo.release('1.0.0', tags(owner));
                return repo.project.files.get(`releases/${released.produced.name}.rpack`)!;
            };
            const schemaByMe = await releasedSchema('$me');
            for (const id of ids) {
                assertEquals(await releasedSchema(id), schemaByMe, `a schema repository's CREATE SCHEMA ${id.length > 9 ? 'by the whole id' : 'by the start of the id'} releases the file $me does`);
            }

            // The start of no key the repository knows
            const unknown = `#${devKey.startsWith('Q') ? 'R' : 'Q'}zzzz`;
            const created = await failure(async () => buildVersion((await catalogFolder(docCatalog(unknown, '$me', '$me'))).ctx, '1.0.0'));
            assertTrue(created.includes(`${unknown} is the start of no key known here`), `a CREATE SCHEMA under the start of no known key:\n${created}`);
            const used = await failure(async () => buildVersion((await catalogFolder(docCatalog('$me', unknown, '$me'))).ctx, '1.0.0'));
            assertTrue(used.includes(`Unknown schema '${unknown}:hhs/doc' (there is $dev:hhs/doc)`), `a group that names a schema under it:\n${used}`);
        },
    },
    {
        name: "[RPACK50] rpack stage signs a first release with stand-ins, and a key with a stand-in means it by its id as by its name: a source that writes the repository's key by its id, whole or by its start, stages the release $dev does",
        invoke: async () => {
            const dev = await devKeys(['dev', 'alice']);
            const devKey = dev.keys.get('dev')!.keyId;
            const aliceKey = dev.keys.get('alice')!.keyId;
            // The keystore rpack stage makes for a first release: a stand-in under each label. Every run signs with
            // the same one, so that their releases can match.
            const standIns = await newDevKeys(['admin', 'alice', 'dev']);
            const standInOf = (label: string) => standIns.keys.get(label)!.keyId;

            const staged = async (source: string) => {
                const project = new MemoryProject();
                const ctx: RpackContext = { project, vault: dev.vault };
                // As rpack init does, the repository's publishers name its key
                await initProject(project, 'app', 'dev', { keyId: devKey });
                await newVersion(ctx, '1.0.0');
                await project.write(workPath('1.0.0', SOURCE_FILE), source);
                return (await produceVersion({ ...ctx, vault: standIns.vault, standIns: true }, '1.0.0', unlockOf(standIns))).produced.text;
            };
            const byName = await staged(docCatalog('$dev'));
            for (const id of [`#${devKey.slice(0, 8)}`, `#${devKey}`]) {
                const whole = id === `#${devKey}` ? 'the whole id' : 'the start of the id';
                assertEquals(await staged(docCatalog(id)), byName, `a source that writes the repository's key by ${whole} stages the release $dev does`);
                assertEquals(await staged(docCatalog('$dev', id)), byName, `and so does one whose group names the schema by ${whole}`);
                assertEquals(await staged(docCatalog('$dev', '$dev', id)), byName, `and one whose CREATE CATALOG gives the key by ${whole}`);
            }

            // Any key with a stand-in, by its id, is its stand-in
            const where: NameKeys = { keys: KeyDirectory.of({ vault: standIns.vault, setAside: { dev: devKey, alice: aliceKey } }) };
            assertEquals(resolveKey(`#${aliceKey.slice(0, 8)}`, where), standInOf('alice'), "alice's id, by its start, is her stand-in");
            assertEquals(resolveKey(`#${devKey}`, where), standInOf('dev'), "the repository's key, by its whole id, is its stand-in");
            const thrown = (run: () => unknown) => {
                try {
                    run();
                    return 'no failure';
                } catch (err) {
                    assertTrue(err instanceof NameError, `a NameError (${String(err)})`);
                    return (err as Error).message;
                }
            };
            const ids = [devKey, aliceKey, ...['admin', 'alice', 'dev'].map(standInOf)];
            const first = [...'ABCDEFGHIJKLMNOPQRSTUVWXYZ'].find((c) => !ids.some((id) => id.startsWith(c)))!;
            assertEquals(thrown(() => resolveKey(`#${first}zzzz`, where)), `#${first}zzzz is the start of no key known here`, 'the start of no key is still refused');
            assertEquals(thrown(() => resolveKey('#', where)), '# is the start of 3 keys: write more of it', 'a stand-in and the id it stands for are one key');
        },
    },
    {
        name: "[RPACK51] rpack stage's first release of a catalog that imports a schema its own key signed: a key with a stand-in is named as its stand-in, so the release describes the source, with the import as it is or forked, and whoever signs the catalog",
        invoke: async () => {
            const dev = await devKeys(['dev', 'other']);
            const unlock = unlockOf(dev);
            const registry = new MemoryProject();
            // dev's hhs/thing, released and published
            const thing = await schemaRepo(dev, 'hhs/thing', 'dev');
            const released = await thing.release('1.0.0', 'CREATE SCHEMA $me:hhs/thing AS (\n  TABLE items (\n    name string\n  )\n);\n');
            assertTrue(released.lines[0]!.startsWith('released '), `dev's hhs/thing is released: ${released.lines.join('\n')}`);
            await publishRelease(thing.project, registry);
            const schemaId = parseSchemaReleaseFile(thing.project.files.get(`releases/${released.produced.name}.rpack`)!).manifest.schema;

            const IMPORT = "IMPORT SCHEMA $dev:hhs/thing VERSION '1.0.0';\n\n";
            const FORK = 'ALTER SCHEMA $dev:hhs/thing FORK TO $dev:app/thing AS (\n  ADD COLUMN items.note string NULL\n);\n\n';
            const catalog = (owner: string, schema: string) => `CREATE CATALOG ${owner}:app AS (\n  TABLEGROUP main USING SCHEMA ${schema}\n);\n`;
            // A catalog under `key` that imports dev's hhs/thing, staged as rpack stage stages a first release:
            // signed by stand-ins for `standInLabels`.
            const staged = async (key: string, source: string, standInLabels: string[]) => {
                const project = new MemoryProject();
                const ctx: RpackContext = { project, vault: dev.vault };
                await initProject(project, 'app', key, { keyId: dev.keys.get(key)!.keyId });
                await newVersion(ctx, '1.0.0');
                await importSchema(project, registry, '1.0.0', 'dev:hhs/thing', '1.0.0');
                await project.write(workPath('1.0.0', SOURCE_FILE), source);
                const standIns = await newDevKeys(standInLabels);
                const text = (await produceVersion({ ...ctx, vault: standIns.vault, standIns: true }, '1.0.0', unlockOf(standIns))).produced.text;
                return { text, project, ctx };
            };

            // The catalog under dev, which signed the schema
            const own = await staged('dev', `${IMPORT}${catalog('$dev', '$dev:hhs/thing')}`, ['admin', 'dev']);
            assertTrue(own.text.includes(schemaId), 'the release carries the imported schema, which its group runs');
            // ...and forking it inline: the fork is the catalog's, on the import
            const forked = await staged('dev', `${IMPORT}${FORK}${catalog('$dev', '$dev:app/thing')}`, ['admin', 'dev']);
            assertTrue(forked.text.includes(schemaId), 'the release carries the imported schema, which its group runs forked');
            // ...which releases for real as well
            const real = await releaseVersion(forked.ctx, '1.0.0', unlock);
            assertTrue(real.lines[0]!.startsWith('released app-1.0.0-'), `the fork's catalog releases: ${real.lines.join('\n')}`);

            // A catalog under another key, whose samples sign as $dev: dev has a stand-in there too
            const samples = await staged('other', `${IMPORT}${catalog('$other', '$dev:hhs/thing')}`, ['admin', 'other', 'dev']);
            assertTrue(samples.text.includes(schemaId), 'with a stand-in for dev, the release carries the imported schema');
            // ...and without one, dev is the real key there
            const plain = await staged('other', `${IMPORT}${catalog('$other', '$dev:hhs/thing')}`, ['admin', 'other']);
            assertTrue(plain.text.includes(schemaId), 'without a stand-in for dev, the release carries the imported schema');
        },
    },
    {
        name: "[RPACK56] rpack import leaves a source that doesn't parse as it is: the lock and imports/ are written, a warning says what the source should list, and once the source parses it holds its one import",
        invoke: async () => {
            const dev = await devKeys(['dev', 'alice']);
            const registry = new MemoryProject();
            const thing = await schemaRepo(dev, 'hhs/thing');
            await thing.release('1.0.0', 'CREATE SCHEMA $me:hhs/thing AS (\n  TABLE items (\n    name string\n  )\n);\n');
            await publishRelease(thing.project, registry);

            const { project, ctx } = await catalogRepo(dev, 'blog');
            await newVersion(ctx, '1.0.0');
            // The import is there, and the catalog lacks its closing parenthesis
            const source = "IMPORT SCHEMA $alice:hhs/thing VERSION '1.0.0';\n\nCREATE CATALOG $dev:blog AS (\n  TABLEGROUP things USING SCHEMA $alice:hhs/thing\n";
            await project.write(workPath('1.0.0', SOURCE_FILE), source);
            const imported = await importSchema(project, registry, '1.0.0', 'alice:hhs/thing', '1.0.0');
            const said = imported.lines.join('\n');
            assertEquals(project.files.get(workPath('1.0.0', SOURCE_FILE)), source, `the source is as it was, byte for byte:\n${said}`);
            assertEquals(Object.keys(parseRpackConfig(project.files.get('rpack.json')!).imports ?? {}).join(','), '$alice:hhs/thing', 'the import is locked');
            assertEquals((await project.list('imports')).length, 1, 'and copied into imports/');
            assertTrue(imported.lines[0]!.startsWith('imported $alice:hhs/thing 1.0.0 (') && !imported.lines[0]!.includes(SOURCE_FILE),
                `the import names the files it wrote, and not the source:\n${said}`);
            assertTrue(said.includes("Warning: work/1.0.0/target-catalog.sql doesn't parse (")
                && said.includes("so it wasn't changed: its IMPORT SCHEMA $alice:hhs/thing should list VERSION '1.0.0'"), `and warns, saying what to list:\n${said}`);

            // With its closing parenthesis back, the source holds its one import
            await project.write(workPath('1.0.0', SOURCE_FILE), `${source});\n`);
            const status = await statusOf(ctx, '1.0.0');
            assertEquals(status.draft.refusals.length, 0, `status passes, with no schema defined twice:\n${status.lines.join('\n')}`);

            // A source that parses is updated in place, as before
            const again = await importSchema(project, registry, '1.0.0', 'alice:hhs/thing', '1.0.0');
            assertTrue(again.lines[0]!.endsWith(' and work/1.0.0/target-catalog.sql') && !again.lines.join('\n').includes("doesn't parse"), `it names the source again:\n${again.lines.join('\n')}`);
            assertEquals(project.files.get(workPath('1.0.0', SOURCE_FILE))!.split('IMPORT SCHEMA').length - 1, 1, 'with its one import');
        },
    },
    {
        name: "[RPACK57] a release asks before it signs, a schema's as a catalog's: the preview holds the draft, the imports with their tags and the key that signs, and a key the keystore doesn't hold is refused before the question",
        invoke: async () => {
            const dev = await devKeys(['dev', 'alice']);
            const unlock = unlockOf(dev);
            const alice = dev.keys.get('alice')!.keyId;
            const THING = (extra = '') => `CREATE SCHEMA $me:hhs/thing AS (\n  TABLE items (\n    name string${extra}\n  )\n);\n`;
            const asking = () => {
                const seen: ReleasePreview[] = [];
                return { seen, confirm: (answer: boolean) => async (preview: ReleasePreview) => { seen.push(preview); return answer; } };
            };

            // A schema's every release asks: 1.0.0 with its CREATE SCHEMA, and the key that signs
            const thing = await schemaRepo(dev, 'hhs/thing');
            await newVersion(thing.ctx, '1.0.0');
            await thing.project.write(workPath('1.0.0', SCHEMA_SOURCE_FILE), THING());
            const files = () => [...thing.project.files].map(([path, text]) => `${path}\n${text}`).sort().join('\n');
            const before = files();
            const no = asking();
            await expectThrows(() => releaseVersion(thing.ctx, '1.0.0', unlock, { confirm: no.confirm(false) }), 'aborted', 'no aborts');
            const shown = formatReleasePreview(no.seen[0]!).join('\n');
            assertTrue(shown.includes("CREATE SCHEMA $alice:hhs/thing VERSION '1.0.0' AS (") && shown.endsWith(`signed by $alice (#${alice.slice(0, 8)})`),
                `the preview is the draft, then the key that signs:\n${shown}`);
            assertEquals(files(), before, 'a no writes nothing');
            const yes = asking();
            const r100 = await releaseVersion(thing.ctx, '1.0.0', unlock, { yes: true, confirm: yes.confirm(true) });
            assertEquals(yes.seen.length, 0, 'yes: true asks nothing');
            // ...and 1.1.0, with its ALTER SCHEMA
            await newVersion(thing.ctx, '1.1.0');
            await thing.project.write(workPath('1.1.0', SCHEMA_SOURCE_FILE), THING(',\n    label string NULL'));
            const later = asking();
            const r110 = await releaseVersion(thing.ctx, '1.1.0', unlock, { confirm: later.confirm(true) });
            assertTrue(formatReleasePreview(later.seen[0]!).join('\n').includes("ALTER SCHEMA $alice:hhs/thing VERSION '1.1.0' AS ("), 'a later release is asked about with its ALTER SCHEMA');

            // A catalog's preview: the count, the imports with their versions and tags, and the key that signs
            const registry = new MemoryProject();
            await publishRelease(thing.project, registry);
            const { project, ctx } = await catalogRepo(dev, 'blog');
            await newVersion(ctx, '1.0.0');
            await importSchema(project, registry, '1.0.0', 'alice:hhs/thing', '1.0.0');
            await project.write(workPath('1.0.0', SOURCE_FILE), "IMPORT SCHEMA $alice:hhs/thing VERSION '1.0.0';\n\nCREATE CATALOG $dev:blog AS (\n  TABLEGROUP things USING SCHEMA $alice:hhs/thing\n);\n");
            const catalogAsked = asking();
            await releaseVersion(ctx, '1.0.0', unlock, { confirm: catalogAsked.confirm(true) });
            const signedByDev = `signed by $dev (#${dev.keys.get('dev')!.keyId.slice(0, 8)})`;
            const catalogPreview = formatReleasePreview(catalogAsked.seen[0]!);
            assertEquals(catalogPreview.slice(1).join('\n'), [`imports $alice:hhs/thing 1.0.0 (${r100.produced.name.slice(-8)})`, signedByDev].join('\n'),
                `after the count, the import with its version and tag, and the key:\n${catalogPreview.join('\n')}`);
            // An import of two versions lists each, with its tag
            const draft = catalogAsked.seen[0]!.draft;
            const packOf = (name: string) => parseSchemaReleaseFile(thing.project.files.get(`releases/${name}.rpack`)!);
            const imported = draft.desired.schemas.get('$alice:hhs/thing')!;
            const both = { ...draft, desired: { ...draft.desired, schemas: new Map([['$alice:hhs/thing', { ...imported, origin: { kind: 'imported' as const, versions: ['1.0.0', '1.1.0'], packs: [packOf(r100.produced.name), packOf(r110.produced.name)] } }]]) } };
            assertEquals(formatReleaseConfirm(both)[1], `imports $alice:hhs/thing 1.0.0 (${r100.produced.name.slice(-8)}) + 1.1.0 (${r110.produced.name.slice(-8)})`, 'an import of two versions lists both');

            // A key that publishers.json names and the keystore doesn't hold is refused before the question
            const other = await newDevKeys(['carol']);
            const carol = other.keys.get('carol')!.keyId;
            const notHeld = `rpack.json's key 'carol' is the key #${carol.slice(0, 8)}, which is not in your keystore`;
            const carols = new MemoryProject();
            const carolsCtx: RpackContext = { project: carols, vault: dev.vault };
            await initProject(carols, 'hhs/notes', 'carol', { kind: 'schema', keyId: carol });
            await newVersion(carolsCtx, '1.0.0');
            await carols.write(workPath('1.0.0', SCHEMA_SOURCE_FILE), 'CREATE SCHEMA $me:hhs/notes AS (\n  TABLE notes (\n    body string\n  )\n);\n');
            const schemaAsked = asking();
            await expectThrows(() => releaseVersion(carolsCtx, '1.0.0', unlock, { confirm: schemaAsked.confirm(true) }), notHeld, "a schema under a key that isn't held");
            assertEquals(schemaAsked.seen.length, 0, 'is refused before the question');
            // ...a catalog's too: one that imports a schema carol signed, which gives her public key
            const carolsThing = await schemaRepo(other, 'hhs/thing', 'carol');
            await carolsThing.release('1.0.0', THING());
            const carolsRegistry = new MemoryProject();
            await publishRelease(carolsThing.project, carolsRegistry);
            const app = new MemoryProject();
            const appCtx: RpackContext = { project: app, vault: dev.vault };
            await initProject(app, 'app', 'carol', { keyId: carol });
            await newVersion(appCtx, '1.0.0');
            await importSchema(app, carolsRegistry, '1.0.0', 'carol:hhs/thing', '1.0.0');
            await app.write(workPath('1.0.0', SOURCE_FILE), "IMPORT SCHEMA $carol:hhs/thing VERSION '1.0.0';\n\nCREATE CATALOG $carol:app AS (\n  TABLEGROUP things USING SCHEMA $carol:hhs/thing\n);\n");
            const appAsked = asking();
            await expectThrows(() => releaseVersion(appCtx, '1.0.0', unlock, { confirm: appAsked.confirm(true) }), notHeld, "a catalog under a key that isn't held");
            assertEquals(appAsked.seen.length, 0, 'is refused before the question too');
        },
    },
    {
        name: '[RPACK44] reading a registry by name: its keys and what each publishes, the packages of a key, the releases of a package, and one release by name and version, from a folder or over HTTP',
        invoke: async () => {
            const { registry, things100, things110, shop100, author, owner } = await shopRegistry();
            const labels = cast.keys.labels();
            const BASE = 'https://registry.test/blocks/';
            const http = new HttpRegistry(BASE, { fetch: async (url) => {
                const found = url.startsWith(BASE) ? registry.files.get(decodeURIComponent(url.slice(BASE.length))) : undefined;
                return found === undefined ? { ok: false, status: 404, statusText: 'Not Found', text: async () => '' } : { ok: true, status: 200, statusText: 'OK', text: async () => found };
            } });
            const thingsId = parseSchemaReleaseFile(registry.files.get(things100)!).manifest.schema;
            const shopId = parseReleaseFile(registry.files.get(shop100)!).manifest.catalog;
            const tag = (path: string) => path.slice(-14, -6);

            for (const [how, from] of [['a folder', registry], ['HTTP', http]] as const) {
                // its keys, each by the reader's name for it, with what it publishes
                assertEquals((await listRegistry(from, undefined, labels)).join('\n'),
                    [`$alice  #${author}  acme/deep/things (schema)`, `$dev    #${owner}  shop (catalog)`].join('\n'), `the keys of the registry, read from ${how}`);
                assertEquals((await listRegistry(from, undefined)).map((line) => line.split('  ')[0]).sort().join(','), [`#${author.slice(0, 8)}`, `#${owner.slice(0, 8)}`].sort().join(','),
                    'with no names, each key by the start of its id');
                // the packages of one key
                assertEquals((await listRegistry(from, { key: author }, labels)).join('\n'), '$alice:acme/deep/things  schema  1.0.0, 1.1.0', `the packages of a key, from ${how}`);
                assertEquals((await listRegistry(from, { key: thingsId }, labels)).join('\n'), `The registry holds nothing of #${thingsId.slice(0, 8)}`, 'a key with nothing there');
                // the releases of one package
                assertEquals((await listRegistry(from, { name: named('alice:acme/deep/things') }, labels)).join('\n'), [
                    `$alice:acme/deep/things  schema  #${thingsId}`,
                    `  1.0.0  ${tag(things100)}  tables: things`,
                    `  1.1.0  ${tag(things110)}  tables: things, tags`,
                ].join('\n'), `the releases of a schema, from ${how}`);
                assertEquals((await listRegistry(from, { name: named('dev:shop') }, labels)).join('\n'), [
                    `$dev:shop  catalog  #${shopId}`,
                    `  1.0.0  ${tag(shop100)}  "the first shop"  schemas: $alice:acme/deep/things`,
                ].join('\n'), `the releases of a catalog, from ${how}`);
                assertEquals((await listRegistry(from, { name: named('dev:acme/deep/things') }, labels)).join('\n'), 'The registry holds no $dev:acme/deep/things', 'a name the registry lacks');

                // one release, by name and version: what inspect and verify read in place of a file
                const latest = await readReleaseNamed(from, named('alice:acme/deep/things'));
                assertEquals(`${latest.kind} ${latest.path}`, `schema ${things110}`, `with no version, the highest, from ${how}`);
                assertEquals(latest.text, registry.files.get(things110)!, 'its text, as the registry holds it');
                assertEquals((await readReleaseNamed(from, named('alice:acme/deep/things'), '1.0.0')).path, things100, 'a version');
                assertEquals((await readReleaseNamed(from, named('alice:acme/deep/things'), `1.0.0-${tag(things100).slice(0, 4)}`)).path, things100, 'a version and the start of its tag');
                assertEquals((await readReleaseNamed(from, named(`#${owner.slice(0, 10)}:shop`))).kind, 'catalog', 'a catalog, by the start of its key id');
                await expectThrows(() => readReleaseNamed(from, named('alice:acme/deep/things'), '3.0.0'), 'the registry has no $alice:acme/deep/things 3.0.0: it has 1.0.0, 1.1.0', 'a version it lacks');
                await expectThrows(() => readReleaseNamed(from, named('alice:shop')), "'$alice:shop' is not in the registry", 'a name it lacks');
                assertTrue((await verifyRelease(latest.text, { labels })).ok, 'and what it gives verifies');
            }
        },
    },
];
