import { assertEquals, assertTrue } from "@hhs3/util/dist/test.js";

import type { KeyDirectory } from "../src/keys.js";
import { applyMigrationRules, type TableDef } from "@hhs3/rdb";

import { modelDifferences, tableDifferences, type CatalogModel, type SchemaModel } from "../src/model.js";
import { readSource } from "../src/source.js";
import { forkRules, renderSource, synthesizeFork, writeSource } from "../src/write_source.js";
import { EDITOR_SOURCE, devKeys, expectThrows } from "./fixtures.js";

const COMMENTS = ['-- The editor app.', '-- the pages of a document', '-- :admin becomes the first manager.'];

async function modelOf(keys: KeyDirectory, source: string): Promise<CatalogModel> {
    return (await readSource(source, keys, 'dev')).model;
}

// Writes `from` towards `target`'s model; the result must read back to it.
async function rewrite(keys: KeyDirectory, from: string, target: string): Promise<string> {
    const wanted = await modelOf(keys, target);
    const written = await writeSource(from, wanted, keys, 'dev');
    assertEquals(modelDifferences(await modelOf(keys, written), wanted).join('; '), '', 'the written source reads back to the target');
    return written;
}

const TAGS = 'CREATE SCHEMA $dev:hhs/tags AS (\n  TABLE tags (label string PUB)\n);';

export const writeSourceTests = [
    {
        name: '[RPACK09] writing source: verbatim where unchanged, each edit kind, params, removals with comments, a full render',
        invoke: async () => {
            const { keys } = await devKeys();

            assertEquals(await writeSource(EDITOR_SOURCE, await modelOf(keys, EDITOR_SOURCE), keys, 'dev'), EDITOR_SOURCE, 'an unchanged model keeps the text byte for byte');

            const edited = (what: string, source: string) => ({ what, source });
            const cases = [
                edited('a new column', EDITOR_SOURCE.replace('deleted boolean', 'deleted boolean,\n    tag string NULL PUB')),
                edited('a dropped table', EDITOR_SOURCE.replace(/,\n\n  TABLE blocks \([\s\S]*?\$author\)\n/, '\n')),
                edited('a redefined column', EDITOR_SOURCE.replace('    title string,', "    title string(200) DEFAULT '',")),
                edited('a column without its FK', EDITOR_SOURCE.replace('pageId string READONLY REFERENCES pages', 'pageId string READONLY')),
                edited('changed options', EDITOR_SOURCE.replace('ALLOW delete IF false', 'ALLOW delete IF true').replace(') CONCURRENT DELETES', ') NO CONCURRENT DELETES')),
                edited('options on a table without them', EDITOR_SOURCE.replace(/\n  \) IDENTITY PROVIDER,/, '\n  ) IDENTITY PROVIDER NO CONCURRENT DELETES,')),
                edited('a new table', EDITOR_SOURCE.replace(/\$author\)\n\);\n\n-- :admin/, "$author),\n\n  TABLE comments (\n    blockId string REFERENCES blocks,\n    text string\n  )\n);\n\n-- :admin")),
                edited('a new schema and group', EDITOR_SOURCE.replace('-- :admin', `${TAGS}\n\n-- :admin`)
                    .replace(/\n\);\n$/, ',\n  TABLEGROUP tags USING SCHEMA $dev:hhs/tags BIND doc => doc\n);\n')),
                edited('a new param', EDITOR_SOURCE.replace('PARAMS (:admin identity)', 'PARAMS (:admin identity, :moderator identity)')),
            ];
            for (const { what, source } of cases) {
                const written = await rewrite(keys, EDITOR_SOURCE, source);
                for (const comment of COMMENTS) assertTrue(written.includes(comment), `${what}: the comment '${comment}' survives`);
            }

            const column = await rewrite(keys, EDITOR_SOURCE, cases[0]!.source);
            assertTrue(column.includes('    deleted boolean,\n    tag string NULL PUB\n  )'), `a new column goes after the last one, indented like it:\n${column}`);
            const param = await rewrite(keys, EDITOR_SOURCE, cases[8]!.source);
            assertTrue(param.includes('PARAMS (:admin identity, :moderator identity)'), 'a new param joins PARAMS');
            const schema = await rewrite(keys, EDITOR_SOURCE, cases[7]!.source);
            assertTrue(schema.indexOf('CREATE SCHEMA $dev:hhs/tags') < schema.indexOf('-- :admin becomes the first manager.'), 'a new schema goes before the catalog and its comments');
            assertTrue(schema.includes('    USING IDENTITIES user.identities,\n  TABLEGROUP tags USING SCHEMA $dev:hhs/tags\n    BIND doc => doc\n);'), `a new group goes last:\n${schema}`);

            const bare = 'CREATE SCHEMA $dev:s AS (\n  TABLE t (v string)\n);\n\nCREATE CATALOG $dev:editor AS (\n  TABLEGROUP g USING SCHEMA $dev:s\n);\n';
            const withParam = await rewrite(keys, bare, bare.replace('AS (\n  TABLEGROUP', 'PARAMS (:admin identity) AS (\n  TABLEGROUP'));
            assertTrue(withParam.includes('CREATE CATALOG $dev:editor PARAMS (:admin identity) AS ('), `a new PARAMS clause:\n${withParam}`);

            const drafts = EDITOR_SOURCE.replace('  TABLE blocks (', '  -- drafts, soon gone\n  TABLE drafts (body string),\n\n  TABLE blocks (');
            const removed = await rewrite(keys, drafts, EDITOR_SOURCE);
            assertTrue(!removed.includes('drafts') && !removed.includes('soon gone'), 'a removed table takes the comment above it');
            assertEquals(removed, EDITOR_SOURCE, 'and leaves the rest as it was');
            const lastColumn = await rewrite(keys, cases[0]!.source, EDITOR_SOURCE);
            assertEquals(lastColumn, EDITOR_SOURCE, 'removing a last column takes the comma before it');

            const all = EDITOR_SOURCE.replace('deleted boolean', 'deleted boolean,\n    tag string NULL PUB')
                .replace('ALLOW delete IF false', 'ALLOW delete IF true')
                .replace('-- :admin', `${TAGS}\n\n-- :admin`)
                .replace('PARAMS (:admin identity)', 'PARAMS (:admin identity, :moderator identity)')
                .replace(/\n\);\n$/, ',\n  TABLEGROUP tags USING SCHEMA $dev:hhs/tags BIND doc => doc\n);\n');
            const merged = await rewrite(keys, EDITOR_SOURCE, all);
            for (const comment of COMMENTS) assertTrue(merged.includes(comment), `several edits at once keep '${comment}'`);

            const full = await writeSource('', await modelOf(keys, all), keys, 'dev');
            assertTrue(full.includes('CREATE SCHEMA $dev:hhs/tags AS (') && full.includes('CREATE CATALOG $dev:editor PARAMS (:admin identity, :moderator identity) AS ('),
                `from empty text, the whole target is rendered:\n${full}`);
        },
    },
    {
        name: '[RPACK15] writing source: FILES items are kept, added, replaced and removed in the catalog body',
        invoke: async () => {
            const { keys } = await devKeys();
            const withFiles = (source: string, item: string) => source.replace(/\n\);\n$/, `,\n  ${item}\n);\n`);
            const media = withFiles(EDITOR_SOURCE, '-- uploads\n  FILES media\n    USING IDENTITIES user.identities\n    ALLOW WRITE IF true');

            assertEquals(await writeSource(media, await modelOf(keys, media), keys, 'dev'), media, 'an unchanged FILES is kept verbatim');
            const added = await rewrite(keys, EDITOR_SOURCE, media);
            assertTrue(added.includes('    USING IDENTITIES user.identities,\n  FILES media\n    USING IDENTITIES user.identities\n    ALLOW WRITE IF true\n);'),
                `a new FILES goes last:\n${added}`);
            const replaced = await rewrite(keys, media, media.replace('ALLOW WRITE IF true', 'ALLOW WRITE IF false'));
            assertTrue(replaced.includes('-- uploads\n  FILES media\n    USING IDENTITIES user.identities\n    ALLOW WRITE IF false'), `a changed FILES is replaced in place:\n${replaced}`);
            const removed = await rewrite(keys, media, EDITOR_SOURCE);
            assertEquals(removed, EDITOR_SOURCE, 'a removed FILES takes its comment and the comma before it');
            const group = await rewrite(keys, media, withFiles(media, 'TABLEGROUP more USING SCHEMA $dev:hhs/doc BIND user => user USING IDENTITIES user.identities'));
            assertTrue(group.indexOf('TABLEGROUP more') > group.indexOf('FILES media'), `a new group goes after the last item, a FILES here:\n${group}`);
            const full = await writeSource('', await modelOf(keys, media), keys, 'dev');
            assertTrue(full.includes('  FILES media\n    USING IDENTITIES user.identities\n    ALLOW WRITE IF true\n);'), `a full render includes the FILES:\n${full}`);
        },
    },
    {
        name: '[RPACK24] renderSource appends ALTER SCHEMA ... FORK TO when the catalog has an imported schema on a fork',
        invoke: async () => {
            const upstreamNotes: TableDef = { name: 'notes', columns: { body: { type: 'string' } } };
            const patchedNotes: TableDef = { name: 'notes', columns: { body: { type: 'string' }, extra: { type: 'string', nullable: true } } };
            // The import, and the catalog's fork of it: two names of one schema.
            const notes: SchemaModel = {
                name: '$alice:hhs/notes',
                tables: new Map<string, TableDef>([['notes', upstreamNotes]]),
                origin: { kind: 'imported', versions: ['1.0.0'], packs: [] },
            };
            const fork: SchemaModel = {
                name: '$dev:blog/notes',
                of: notes.name,
                tables: new Map<string, TableDef>([['notes', patchedNotes]]),
                origin: {
                    kind: 'fork',
                    versions: ['1.0.0'],
                    packs: [],
                    rules: [],
                    upstream: {
                        tables: new Map<string, TableDef>([['notes', upstreamNotes]]),
                        params: new Map(),
                    },
                },
            };
            const model: CatalogModel = {
                name: 'blog',
                author: 'a-key-id',
                params: new Map(),
                schemas: new Map([[fork.name, fork], [notes.name, notes]]),
                groups: new Map(),
                files: new Map(),
            };
            const text = renderSource(model);
            assertTrue(text.includes("IMPORT SCHEMA $alice:hhs/notes VERSION '1.0.0';"), `renders the import:\n${text}`);
            assertTrue(text.includes('ALTER SCHEMA $alice:hhs/notes FORK TO $dev:blog/notes AS (') && text.includes('ADD COLUMN notes.extra'), `renders the fork, by its name:\n${text}`);
            assertTrue(text.indexOf('IMPORT SCHEMA') < text.indexOf('ALTER SCHEMA'), `a fork is stated after the import it is of:\n${text}`);
            fork.tables = new Map<string, TableDef>([['notes', upstreamNotes]]);
            await expectThrows(async () => renderSource(model), 'is a fork of $alice:hhs/notes that no longer differs from it', 'a fork that is its import again');
            model.schemas.delete(notes.name);
            await expectThrows(async () => renderSource(model), 'is a fork of $alice:hhs/notes, which the target does not have', 'a fork with no import');
        },
    },
    {
        name: '[RPACK67] the fork written for columns a parent release reset: its rules clear first what names them, pass the rule check on the upstream tables and reach the target; a fork no rules reach is refused',
        invoke: async () => {
            const tables = (...defs: TableDef[]) => new Map(defs.map((def) => [def.name, def]));
            const b: TableDef = { name: 'b', columns: { k: { type: 'string' } } };
            const c: TableDef = { name: 'c', columns: { n: { type: 'string' } }, restrictions: [{ on: 'insert', rule: { p: 'exists', table: 'a', where: { owner: 'z' } } as never }] };
            const a = (owner: TableDef['columns'][string]): TableDef => ({ name: 'a', columns: { x: { type: 'string' }, owner }, fks: { owner: 'b' } });
            const reaches = (upstream: Map<string, TableDef>, target: Map<string, TableDef>, what: string) => {
                const rules = forkRules('$alice:s', upstream, target);
                const working = new Map(upstream);
                const applied = applyMigrationRules(working, rules.map((r) => r.rule));
                assertTrue(applied.ok, `${what}: the rules apply on the upstream tables (${applied.ok ? '' : applied.reason})`);
                assertEquals(tableDifferences('s', working, target).join('; '), '', `${what}: and reach the target`);
                return rules;
            };

            // a column with a foreign key, which another table's EXISTS reads
            const upstream = tables(b, a({ type: 'string', nullable: true, pub: true }), c);
            const target = tables(b, a({ type: 'string', nullable: true, pub: true, default: 'none' }), c);
            const rules = reaches(upstream, target, 'a reset column with a foreign key');
            assertEquals(rules.map((r) => `${r.rule.rule} ${'table' in r.rule ? r.rule.table : r.rule.def.name}`).join(', '),
                'set-fks a, set-restrictions c, drop-column a, add-column a, set-fks a, set-restrictions c',
                'what names the column is cleared before its drop, and put back after its add');
            const block = synthesizeFork('$alice:s', '$dev:s', upstream, target);
            assertTrue(block.includes('DROP COLUMN a.owner, -- column a.owner was reset in a parent release'), `the drop says why:\n${block}`);

            // two columns of one table with a foreign key each: one clearing rule
            const p = (nullable: boolean): TableDef => ({ name: 'p', columns: { u: { type: 'string', nullable }, w: { type: 'string', nullable }, z: { type: 'string', nullable: true } }, fks: { u: 'b', w: 'b' } });
            const both = reaches(tables(b, p(false)), tables(b, p(true)), 'two reset columns with a foreign key each');
            assertEquals(both.filter((r) => r.rule.rule === 'set-fks').length, 2, 'one rule clears both keys, and one puts both back');

            // a column that can't be reset on its own
            const solo = (def: TableDef['columns'][string]): TableDef => ({ name: 'solo', columns: { v: def } });
            await expectThrows(async () => forkRules('$alice:s', tables(solo({ type: 'string' })), tables(solo({ type: 'integer', nullable: true }))),
                "column solo.v was reset, and it is its table's only column", "a table's only column");

            // a target that no rules reach: an EXISTS compares a column that is no longer PUB
            const caps = (pub: boolean): TableDef => ({ name: 'caps', columns: { grantee: { type: 'string', pub: true }, label: { type: 'string', ...(pub ? { pub: true } : { nullable: true }) } } });
            const pages: TableDef = { name: 'pages', columns: { body: { type: 'string' } }, restrictions: [{ on: 'insert', rule: { p: 'exists', table: 'caps', where: { label: 'x' } } as never }] };
            await expectThrows(async () => forkRules('$alice:s', tables(caps(true), pages), tables(caps(false), pages)),
                "EXISTS field 'caps.label' is not a pub column", 'a merge that no fork can state');
        },
    },
];
