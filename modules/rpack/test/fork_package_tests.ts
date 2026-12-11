// Fork packages: a schema repository that releases a fork of a schema it
// imports, and the catalogs that take it.

import { assertEquals, assertTrue } from "@hhs3/util/dist/test.js";

import {
    buildVersion, importSchema, initProject, logReleases, newVersion, publishRelease, releaseVersion, statusOf,
    type RpackContext,
} from "../src/commands.js";
import { parseReleaseFile, parseSchemaReleaseFile } from "../src/format.js";
import { inspectRelease } from "../src/inspect.js";
import { KeyDirectory } from "../src/keys.js";
import { MemoryProject, parsePublishers, parseRpackConfig, SCHEMA_SOURCE_FILE, SOURCE_FILE, workPath } from "../src/project.js";
import { hexOf, parseRegistryIndex } from "../src/registry.js";
import { Released } from "../src/released.js";
import { verifyRelease } from "../src/verify.js";
import { devKeys, expectThrows, PASSPHRASE, type DevKeys } from "./fixtures.js";

const CHAT = (extra = '') => `CREATE SCHEMA $me:comms/chat AS (\n  TABLE messages (\n    body string,\n    kind string${extra}\n  )\n);\n`;
const FORK = `IMPORT SCHEMA $mb:comms/chat VERSION '1.2.2';\n\nALTER SCHEMA $mb:comms/chat FORK TO $sb:comms/chat AS (\n  ADD COLUMN messages.flagged boolean DEFAULT false\n);\n`;

// mb's comms/chat at 1.2.2 and 1.3.0 (which adds a column), published.
async function upstream(dev: DevKeys, registry: MemoryProject): Promise<string> {
    const mb = dev.keys.get('mb')!.keyId;
    const repo = new MemoryProject();
    const ctx: RpackContext = { project: repo, vault: dev.vault };
    await initProject(repo, 'comms/chat', 'mb', { kind: 'schema', keyId: mb });
    for (const [version, source] of [['1.2.2', CHAT()], ['1.3.0', CHAT(',\n    edited boolean NULL')]] as const) {
        await newVersion(ctx, version);
        await repo.write(workPath(version, SCHEMA_SOURCE_FILE), source);
        await releaseVersion(ctx, version, (label) => dev.vault.unlock(label, PASSPHRASE));
    }
    await publishRelease(repo, registry);
    return mb;
}

const errorLines = (err: unknown) => ((err as { lines?: string[] }).lines ?? [String(err)]).join('\n');

export const forkPackageTests = [
    {
        name: '[RPACK45] a fork package: a schema repository imports a schema and alters it, releases the fork under its own key, follows upstream, and a registry files it beside the schema it forks',
        invoke: async () => {
            const dev = await devKeys(['mb', 'sb']);
            const labels = dev.keys.labels();
            const unlock = (label: string) => dev.vault.unlock(label, PASSPHRASE);
            const registry = new MemoryProject();
            const mb = await upstream(dev, registry);
            const sb = dev.keys.get('sb')!.keyId;

            // sb's repository: named as a schema's is, and made a fork's by what it imports
            const repo = new MemoryProject();
            const ctx: RpackContext = { project: repo, vault: dev.vault };
            await initProject(repo, 'comms/chat', 'sb', { kind: 'schema', keyId: sb });
            await newVersion(ctx, '1.2.3');
            const imports = (version: string, folder: string) => importSchema(repo, registry, folder, 'mb:comms/chat', version, { keys: dev.keys, confirm: async () => true });
            const imported = await imports('1.2.2', '1.2.3');
            assertTrue(imported.lines.some((line) => line.includes("is now a fork's: edit its ALTER SCHEMA $mb:comms/chat FORK TO $sb:comms/chat")), `the import says the source is a fork's now:\n${imported.lines.join('\n')}`);
            const skeleton = repo.files.get(workPath('1.2.3', SCHEMA_SOURCE_FILE))!;
            assertTrue(skeleton.includes("IMPORT SCHEMA $mb:comms/chat VERSION '1.2.2';") && skeleton.includes('ALTER SCHEMA $mb:comms/chat FORK TO $sb:comms/chat AS (\n  ADD COLUMN messages.note string NULL\n);'),
                `and writes it with the import and an example rule on a table the schema has:\n${skeleton}`);
            assertEquals(JSON.stringify(parsePublishers(repo.files.get('publishers.json')!)), JSON.stringify({ mb, sb }), "the repository's publishers have the name of what it imports");
            assertEquals((await buildVersion(ctx, '1.2.3')).draft.refusals.length, 0, 'the skeleton builds as it is');

            // What a fork's source may hold
            const refused = async (text: string) => {
                await repo.write(workPath('1.2.3', SCHEMA_SOURCE_FILE), text);
                return buildVersion(ctx, '1.2.3').then((built) => built.draft.refusals.map((r) => r.message).join('\n'), errorLines);
            };
            const created = await refused(CHAT());
            assertTrue(created.includes('holds an IMPORT SCHEMA and the ALTER SCHEMA ... FORK TO statements that make the fork of it, and nothing else') && created.includes('a fork states the schema it is of with IMPORT SCHEMA'),
                `a CREATE SCHEMA in a repository that imports: ${created}`);
            assertTrue((await refused(FORK.replace('FORK TO $sb:comms/chat', 'FORK TO $sb:other/chat'))).includes('FORK TO $sb:other/chat: this repository releases $sb:comms/chat'), "a fork under another name than the repository's");
            assertTrue((await refused(FORK.replace(' FORK TO $sb:comms/chat', ''))).includes('add FORK TO $sb:comms/chat, the name this repository releases'), 'an ALTER SCHEMA with no FORK TO');
            assertTrue((await refused(FORK.replace("AS (\n", "VERSION '9.0.0' AS (\n"))).includes('remove VERSION'), 'a VERSION on the fork');
            assertTrue((await refused("IMPORT SCHEMA $mb:comms/chat VERSION '1.2.2';\n")).includes('imports $mb:comms/chat and changes nothing: a fork states what it changes in ALTER SCHEMA $mb:comms/chat FORK TO $sb:comms/chat'),
                'an import with nothing altered');
            assertTrue((await refused(`${FORK}\n${CHAT()}`)).includes("holds an IMPORT SCHEMA and the ALTER SCHEMA ... FORK TO statements that make the fork of it, and nothing else"), 'anything else in the source');

            // The first release: one entry on mb's 1.2.2, under sb's name, at the folder's version
            await repo.write(workPath('1.2.3', SCHEMA_SOURCE_FILE), FORK);
            const built = await buildVersion(ctx, '1.2.3');
            assertEquals(built.draft.refusals.length, 0, `the fork builds: ${JSON.stringify(built.draft.refusals)}`);
            const update = repo.files.get(workPath('1.2.3', 'build/update.sql'))!;
            assertTrue(/IMPORT SCHEMA \$mb:comms\/chat VERSION '1\.2\.2'; {3}-- #[0-9a-f]{8}\n/.test(update)
                && update.includes("ALTER SCHEMA $mb:comms/chat FORK TO $sb:comms/chat VERSION '1.2.3' AS (   -- on: $mb:comms/chat 1.2.2\n  ADD COLUMN messages.flagged boolean DEFAULT false"),
                `update.sql is the import and the fork's entry on it:\n${update}`);
            assertTrue(built.lines.join('\n').includes('fork $sb:comms/chat on $mb:comms/chat 1.2.2\n  mergeable: yes'), `and the build says where the fork stands:\n${built.lines.join('\n')}`);
            const first = await releaseVersion(ctx, '1.2.3', unlock);
            assertTrue(!first.lines.join('\n').includes('Warning'), `a fork's repository releasing a fork is nothing to warn about:\n${first.lines.join('\n')}`);
            const text123 = repo.files.get(`releases/${first.produced.name}.rpack`)!;
            const file123 = parseSchemaReleaseFile(text123);
            const upstreamId = parseSchemaReleaseFile(repo.files.get((await repo.list('imports')).map((n) => `imports/${n}`)[0]!)!).manifest.schema;
            assertEquals(`${file123.manifest.name} ${file123.manifest.version} ${file123.manifest.schema === upstreamId}`, 'comms/chat 1.2.3 true', "the release is of mb's schema object, under the fork's path and version");
            assertEquals(file123.objects[0]!.create['author'], mb, "the file ships the schema's create, as mb signed it");
            assertEquals(file123.objects[0]!.entries.map((e) => (e.payload as { author: string }).author).join(','), sb, "and the fork's entry, signed by sb");
            const verified = await verifyRelease(text123, { labels });
            assertTrue(verified.ok, `it verifies: ${verified.problems.join('; ')}`);
            assertEquals(`${verified.summary!.signer === sb} ${verified.summary!.schemas[0]!.line}`, 'true $sb:comms/chat 1.2.3, on $mb:comms/chat 1.2.2', 'verify shows the fork on its base');
            const inspected = await inspectRelease(text123, { labels });
            assertEquals(inspected.schemas[0]!.line, '$sb:comms/chat 1.2.3, on $mb:comms/chat 1.2.2', 'and so does inspect');

            // The repository's releases are the fork's: the schema's own entries are not
            const log = await logReleases(ctx);
            assertTrue(log.length === 1 && log[0]!.startsWith('1.2.3'), `the log has the fork's release alone:\n${log.join('\n')}`);
            const status = await statusOf(ctx, '1.2.3');
            assertTrue(status.lines.includes(`Released as ${first.produced.name}`) && status.draft.refusals.length === 0, `the released folder still makes its release:\n${status.lines.join('\n')}`);

            // In a registry: one more package, under sb's key, with the id of the schema it forks
            const published = await publishRelease(repo, registry);
            const forkDir = `${hexOf(sb)}/comms/chat/${hexOf(upstreamId)}`;
            assertTrue(published.some((line) => line.startsWith(`published #${sb.slice(0, 8)}:comms/chat 1.2.3 to ${forkDir}/chat-1.2.3-`)), `it is published under sb's key, with the schema's id:\n${published.join('\n')}`);
            const packages = parseRegistryIndex(registry.files.get('index.json')!).packages.filter((pkg) => pkg.name === 'comms/chat');
            assertEquals(packages.map((pkg) => `${pkg.key === mb ? 'mb' : 'sb'} ${pkg.releases.map((r) => r.version).join('+')} ${pkg.object === upstreamId}`).sort().join(', '),
                'mb 1.2.2+1.3.0 true, sb 1.2.3 true', 'the index has the schema and its fork as two packages of one object');

            // Following upstream: the next version starts from the fork's source, and a newer import puts the same rules on it
            await newVersion(ctx, '1.3.1');
            assertEquals(repo.files.get(workPath('1.3.1', SCHEMA_SOURCE_FILE)), FORK, "the next folder starts from the source the fork was released with");
            assertTrue((await buildVersion(ctx, '1.3.1')).draft.refusals.some((r) => r.message.includes('nothing to release')), 'which, as it is, releases nothing new');
            await imports('1.3.0', '1.3.1');
            const followed = repo.files.get(workPath('1.3.1', SCHEMA_SOURCE_FILE))!;
            assertEquals(followed, FORK.replace("'1.2.2'", "'1.3.0'"), 'importing the newer version changes the IMPORT SCHEMA, and leaves the rules');
            const next = await buildVersion(ctx, '1.3.1');
            assertEquals(next.draft.refusals.length, 0, `following upstream builds: ${JSON.stringify(next.draft.refusals)}`);
            assertTrue(/ALTER SCHEMA \$mb:comms\/chat FORK TO \$sb:comms\/chat VERSION '1\.3\.1' BASE \{#[^}]+\} AS \( {3}-- base: \$mb:comms\/chat 1\.3\.0/.test(repo.files.get(workPath('1.3.1', 'build/update.sql'))!),
                `the fork is written again, with the new import as its base:\n${repo.files.get(workPath('1.3.1', 'build/update.sql'))}`);
            const second = await releaseVersion(ctx, '1.3.1', unlock);
            const text131 = repo.files.get(`releases/${second.produced.name}.rpack`)!;
            const report131 = await inspectRelease(text131, { labels });
            assertEquals(report131.schemas[0]!.line, '$sb:comms/chat 1.3.1, on $mb:comms/chat 1.3.0', 'the release is the fork on the newer upstream');
            const rows = report131.schemas[0]!.entries.map((e) => `${e.signer === mb ? 'mb' : 'sb'} ${e.version}${e.discarded ? ' discarded' : ''}`).sort().join(', ');
            assertEquals(rows, 'mb 1.2.2, mb 1.3.0, sb 1.2.3 discarded, sb 1.3.1', "it holds both lines, and the fork's earlier entry is discarded by the one on the new base");
            const log2 = await logReleases(ctx);
            assertTrue(log2.length === 2 && log2.some((line) => line.startsWith('1.3.1') && line.includes('1.2.3')), `the log has both, the second on the first:\n${log2.join('\n')}`);
            await publishRelease(repo, registry);
            assertEquals((await registry.list(forkDir)).length, 2, "and the registry has both under the fork's package");

            // A version that is not above what it imports is refused by the schema
            await newVersion(ctx, '2.0.0');
            assertTrue((await buildVersion(ctx, '2.0.0')).draft.refusals.some((r) => r.message.includes('nothing to release')), 'sanity: a new folder has nothing to release');
            assertEquals(Object.keys(parseRpackConfig(repo.files.get('rpack.json')!).imports ?? {}).join(','), '$mb:comms/chat', 'the repository imports one schema');
            await expectThrows(() => importSchema(repo, registry, '2.0.0', 'sb:comms/chat', undefined, { keys: dev.keys, confirm: async () => true }),
                'this repository releases a fork of $mb:comms/chat, and a fork is of one schema', 'a second import in a fork repository');
        },
    },
    {
        name: '[RPACK46] catalogs and fork packages: a group moves from a schema to a published fork of it, a catalog has a group on each, forks the fork again, and merges back to it',
        invoke: async () => {
            const dev = await devKeys(['mb', 'sb', 'dev']);
            const labels = dev.keys.labels();
            const unlock = (label: string) => dev.vault.unlock(label, PASSPHRASE);
            const registry = new MemoryProject();
            await upstream(dev, registry);
            const sb = dev.keys.get('sb')!.keyId;

            // sb's fork of comms/chat, released at 1.2.3 on mb's 1.2.2 and published
            const forkRepo = new MemoryProject();
            const forkCtx: RpackContext = { project: forkRepo, vault: dev.vault };
            await initProject(forkRepo, 'comms/chat', 'sb', { kind: 'schema', keyId: sb });
            await newVersion(forkCtx, '1.2.3');
            await importSchema(forkRepo, registry, '1.2.3', 'mb:comms/chat', '1.2.2', { keys: dev.keys, confirm: async () => true });
            await forkRepo.write(workPath('1.2.3', SCHEMA_SOURCE_FILE), FORK);
            await releaseVersion(forkCtx, '1.2.3', unlock);
            await publishRelease(forkRepo, registry);

            // dev's catalog: two groups, each on the name given for it
            const app = new MemoryProject();
            const ctx: RpackContext = { project: app, vault: dev.vault };
            await initProject(app, 'app', 'dev', { keyId: dev.keys.get('dev')!.keyId });
            const source = (statements: string, feed: string, mod: string) => `${statements}\nCREATE CATALOG $dev:app AS (\n  TABLEGROUP feed USING SCHEMA ${feed},\n  TABLEGROUP mod USING SCHEMA ${mod}\n);\n`;
            const MB = "IMPORT SCHEMA $mb:comms/chat VERSION '1.2.2';\n";
            const SB = "IMPORT SCHEMA $sb:comms/chat VERSION '1.2.3';\n";
            const taking = (version: string, name: string, at: string) => importSchema(app, registry, version, name, at, { keys: KeyDirectory.of({ vault: dev.vault }), confirm: async () => true });
            // Releases `version`, and reads back what each group runs: its name and its columns
            const release = async (version: string, text: string) => {
                await app.write(workPath(version, SOURCE_FILE), text);
                const built = await buildVersion(ctx, version);
                assertEquals(built.draft.refusals.length, 0, `${version} builds: ${JSON.stringify(built.draft.refusals)}`);
                const done = await releaseVersion(ctx, version, unlock);
                const file = app.files.get(`releases/${done.produced.name}.rpack`)!;
                const released = await Released.open([...app.files].filter(([path]) => path.startsWith('releases/')).map(([, f]) => parseReleaseFile(f)), 'app', labels);
                try {
                    const base = await released.base([done.produced.hash]);
                    const group = (name: string) => {
                        const state = base.groups.get(name)!;
                        return `${state.model.schema} [${Object.keys(base.schemas.get(state.model.schema)!.tables.get('messages')!.columns).join(',')}]`;
                    };
                    return { draft: built.draft, feed: group('feed'), mod: group('mod'), line: (await verifyRelease(file, { labels })).summary!.schemas[0]!.line, verified: (await verifyRelease(file)).ok };
                } finally {
                    await released.close();
                }
            };

            // 1.0.0: both groups on mb's schema
            await newVersion(ctx, '1.0.0');
            await taking('1.0.0', 'mb:comms/chat', '1.2.2');
            const r1 = await release('1.0.0', source(MB, '$mb:comms/chat', '$mb:comms/chat'));
            assertEquals(`${r1.feed} | ${r1.mod}`, '$mb:comms/chat [body,kind] | $mb:comms/chat [body,kind]', 'both groups start on the schema');

            // 1.1.0: the catalog imports sb's fork too, and mod moves to it. Nothing is written on the schema:
            // the fork is taken as sb released it, and the group keeps its rows, since it is the same schema object
            await newVersion(ctx, '1.1.0');
            await taking('1.1.0', 'sb:comms/chat', '1.2.3');
            assertEquals(Object.keys(parseRpackConfig(app.files.get('rpack.json')!).imports ?? {}).sort().join(','), '$mb:comms/chat,$sb:comms/chat', 'the catalog locks the schema and the fork, each under its name');
            const r2 = await release('1.1.0', source(MB + SB, '$mb:comms/chat', '$sb:comms/chat'));
            assertEquals(r2.draft.schemas.length, 0, `the release writes no entry on the schema: ${JSON.stringify(r2.draft.schemas)}`);
            assertEquals(r2.draft.changes.map((c) => `${c.group} -> ${c.schema}`).join(', '), 'mod -> $sb:comms/chat', 'and moves the group that names the fork');
            assertEquals(`${r2.feed} | ${r2.mod}`, '$mb:comms/chat [body,kind] | $sb:comms/chat [body,kind,flagged]', 'a group on the schema, and one on the published fork of it');
            assertTrue(r2.verified, 'the release verifies');

            // 1.2.0: the catalog alters the fork further: a fork of a fork, under the catalog's key
            await newVersion(ctx, '1.2.0');
            const AGAIN = "ALTER SCHEMA $sb:comms/chat FORK TO $dev:app/chat AS (\n  ADD COLUMN messages.pinned boolean NULL\n);\n";
            const r3 = await release('1.2.0', source(MB + SB + AGAIN, '$mb:comms/chat', '$dev:app/chat'));
            const entry = r3.draft.schemas[0]!;
            assertTrue(r3.draft.schemas.length === 1 && entry.kind === 'update' && entry.schema === '$dev:app/chat' && entry.imported?.of === '$sb:comms/chat',
                `one entry, the catalog's fork of sb's: ${JSON.stringify(r3.draft.schemas)}`);
            assertEquals(`${r3.feed} | ${r3.mod}`, '$mb:comms/chat [body,kind] | $dev:app/chat [body,kind,flagged,pinned]', "mod runs the catalog's fork, which has sb's column and its own");
            assertEquals(r3.line, '$dev:app/chat 1.2.4, on $sb:comms/chat 1.2.3, on $mb:comms/chat 1.2.2', 'the schema is shown through both forks');

            // 1.3.0: the ALTER SCHEMA goes, and mod names sb's fork again: the catalog's fork merges back to it
            await newVersion(ctx, '1.3.0');
            const r4 = await release('1.3.0', source(MB + SB, '$mb:comms/chat', '$sb:comms/chat'));
            const back = r4.draft.schemas[0]!;
            assertTrue(back.kind === 'update' && back.schema === '$sb:comms/chat' && back.rules.length === 0 && back.imported?.base?.length === 1,
                `an entry with sb's release as its base and no rules: ${JSON.stringify(r4.draft.schemas)}`);
            assertTrue(r4.draft.warnings.some((w) => w.includes('drops column messages.pinned')), `the draft says what the merge hides: ${r4.draft.warnings.join('; ')}`);
            assertEquals(`${r4.feed} | ${r4.mod}`, '$mb:comms/chat [body,kind] | $sb:comms/chat [body,kind,flagged]', "mod is on sb's fork again, as sb released it");
            assertTrue(r4.verified, 'and the release verifies');
        },
    },
];
