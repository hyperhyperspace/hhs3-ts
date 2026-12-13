import { applyMigrationRules, validateSchemaParams, type MigrationRule, type SchemaParamDecl, type TableDef } from "@hhs3/rdb";
import { parseScript, type SourceKeyLabels } from "@hhs3/rdb_lang";
import { assertEquals, assertTrue } from "@hhs3/util/dist/test.js";

import { draftRelease, type ReleaseDraft } from "../src/draft.js";
import { formatDraft, formatDraftSql, formatStatus, statusSummary } from "../src/format_draft.js";
import type { KeyDirectory } from "../src/keys.js";
import { modelDifferences, tableDifferences, tablesOf as tablesOfView, type CatalogModel, type FilesModel } from "../src/model.js";
import { describeItem } from "../src/draft_hints.js";
import { Released } from "../src/released.js";
import { readSchemaSource } from "../src/schema_pack.js";
import { diffSchema, previewSchemaUpdate, type SchemaDiff, type SchemaItem } from "../src/schema_diff.js";
import { readSource } from "../src/source.js";
import { subjectKey, type DiffRefusal, type DiffWarning, type Subject } from "../src/subject.js";
import { DOC_SCHEMA, EDITOR_SOURCE, USER_SCHEMA, devKeys, draftFor, releaseFor, scratchSchema } from "./fixtures.js";

function assertParses(draft: ReleaseDraft, labels?: SourceKeyLabels): void {
    const text = formatDraftSql(draft, labels).join('\n');
    const parsed = parseScript(text);
    assertTrue(parsed.ok, `the draft is valid C-SQL: ${parsed.ok ? '' : parsed.diagnostics.map((d) => d.message).join('; ')}\n${text}`);
}

// The tables of schema `s` as C-SQL describes them.
async function tablesOf(keys: KeyDirectory, body: string, schema = 's'): Promise<Map<string, TableDef>> {
    const source = `CREATE SCHEMA $dev:${schema} AS (\n${body}\n);\nCREATE CATALOG $dev:c AS (TABLEGROUP g USING SCHEMA $dev:${schema});`;
    return (await readSource(source, keys, 'dev')).model.schemas.get(`$dev:${schema}`)!.tables;
}

async function schemaTables(keys: KeyDirectory, sql: string, name: string, extra = ''): Promise<Map<string, TableDef>> {
    const users = name === '$dev:hhs/doc' ? `${USER_SCHEMA}\n` : '';
    const groups = name === '$dev:hhs/doc'
        ? 'TABLEGROUP user USING SCHEMA $dev:hhs/user USING IDENTITIES identities, TABLEGROUP doc USING SCHEMA $dev:hhs/doc BIND user => user USING IDENTITIES user.identities'
        : 'TABLEGROUP user USING SCHEMA $dev:hhs/user USING IDENTITIES identities';
    const source = `${users}${sql}\n${extra}\nCREATE CATALOG $dev:c AS (${groups});`;
    return (await readSource(source, keys, 'dev')).model.schemas.get(name)!.tables;
}

// Diffs, then applies the update's rules with rdb's applier: they must apply,
// and reach the desired tables.
function reach(working: Map<string, TableDef>, desired: Map<string, TableDef>, what: string): MigrationRule[] {
    const diff = diffSchema('s', { tables: working }, { tables: desired });
    assertEquals(diff.refusals.map((r) => r.message).join('; '), '', `${what}: no refusals`);
    const rules = diff.update!.rules.map((r) => r.rule);
    const tables = new Map(working);
    const applied = applyMigrationRules(tables, rules);
    assertTrue(applied.ok, `${what}: the rules apply (${applied.ok ? '' : `rule ${applied.index}: ${applied.reason}`})`);
    assertEquals(tableDifferences('s', tables, desired).join('; '), '', `${what}: the rules reach the desired tables`);
    return rules;
}

const kinds = (rules: MigrationRule[]) => rules.map((r) => `${r.rule} ${'table' in r ? r.table : r.def.name}${'column' in r ? `.${r.column}` : ''}`).join(', ');

const itemOf = (diff: SchemaDiff, subject: Subject): SchemaItem | undefined => diff.items.find((i) => subjectKey(i.subject) === subjectKey(subject));
const rulesOf = (item: SchemaItem | undefined) => kinds((item?.rules ?? []).map((r) => r.rule));
const sameValue = (a: unknown, b: unknown) => JSON.stringify(a) === JSON.stringify(b);
// Every refusal has a code and a subject, and its message names no file.
function modelWords(diff: SchemaDiff, what: string): void {
    for (const r of diff.refusals) {
        assertTrue(r.code !== undefined && r.subject !== undefined, `${what}: ${r.message} has a code and a subject`);
        assertTrue(!r.message.includes('.sql') && !r.message.includes('rpack.json'), `${what}: ${r.message} names no file`);
    }
}

export const diffTests = [
    {
        name: '[RPACK06] the schema diff: rule kinds and phases, cycles, drop chains, effective equality, refusals',
        invoke: async () => {
            const { keys } = await devKeys();

            const before = await tablesOf(keys, `
  TABLE a (x string, y string NULL),
  TABLE gone (z string)`);
            const after = await tablesOf(keys, `
  TABLE a (x string, w string NULL) NO CONCURRENT DELETES ALLOW insert IF EXISTS (b WHERE b.k = 'x'),
  TABLE b (k string PUB)`);
            assertEquals(kinds(reach(before, after, 'every kind')),
                'add-column a.w, add-table b, set-restrictions a, set-concurrent-deletes a, drop-table gone, drop-column a.y',
                'the five phases, in order');

            const cycle = await tablesOf(keys, `
  TABLE k (v string),
  TABLE p (qId string NULL REFERENCES q),
  TABLE q (pId string NULL REFERENCES p),
  TABLE r (pId string REFERENCES p)`);
            const plain = await tablesOf(keys, 'TABLE k (v string)');
            assertEquals(kinds(reach(plain, cycle, 'an FK cycle among new tables')),
                'add-table p, add-table q, add-table r, set-fks p, set-fks q',
                'tables on a cycle are added bare and get their FKs after; the others after what they reference');
            assertTrue(reach(plain, cycle, 'again')[0]!.rule === 'add-table' && (reach(plain, cycle, 'again')[0] as { def: TableDef }).def.fks === undefined,
                'the bare table has no FKs');

            const chain = await tablesOf(keys, `
  TABLE k (v string),
  TABLE a (v string),
  TABLE b (aId string REFERENCES a),
  TABLE c (bId string REFERENCES b),
  TABLE x (yId string NULL REFERENCES y),
  TABLE y (xId string NULL REFERENCES x)`);
            assertEquals(kinds(reach(chain, plain, 'drop chains and a dropped cycle')),
                'set-fks x, set-fks y, drop-table c, drop-table b, drop-table a, drop-table x, drop-table y',
                'referencing tables go first; a dropped cycle is cleared first');

            const exists = await tablesOf(keys, `
  TABLE caps (label string PUB, grantee string PUB),
  TABLE docs (body string) ALLOW insert IF EXISTS (caps WHERE caps.label = 'writer')`);
            const narrowed = await tablesOf(keys, `
  TABLE caps (grantee string PUB),
  TABLE docs (body string) ALLOW insert IF EXISTS (caps WHERE caps.grantee = 'alice')`);
            assertEquals(kinds(reach(exists, narrowed, "a column another table's EXISTS uses")),
                'set-restrictions docs, drop-column caps.label', 'the restriction moves off the column before it goes');

            const explicit = await tablesOf(keys, `
  TABLE t (v string READONLY) CONCURRENT DELETES ALLOW all IF t.v = 'a'`);
            const spelled = await tablesOf(keys, `
  TABLE t (v string READONLY) ALLOW insert IF t.v = 'a' ALLOW update IF t.v = 'a' ALLOW delete IF t.v = 'a'`);
            assertEquals(reach(explicit, spelled, 'effective equality').length, 0, 'the same effective settings give no rules');

            const same = (a: unknown, b: unknown) => JSON.stringify(a) === JSON.stringify(b);
            const retyped = diffSchema('s', { tables: await tablesOf(keys, 'TABLE t (v string, n integer NULL)') }, { tables: await tablesOf(keys, 'TABLE t (v string, n string NULL, m integer)') });
            assertEquals(retyped.update, undefined, 'a refused diff offers no update');
            assertTrue(retyped.refusals.some((r) => r.code === 'column-redefined' && same(r.subject, { kind: 'column', schema: 's', table: 't', column: 'n' })
                && r.message.includes('t.n: its definition changes')), 'a redefined column is refused, on its column');
            assertTrue(retyped.refusals.some((r) => r.code === 'column-needs-default' && same(r.subject, { kind: 'column', schema: 's', table: 't', column: 'm' })
                && r.message.includes('t.m: a new NOT NULL column needs a DEFAULT')), 'a NOT NULL column without a default is refused, on its column');
            const provider = diffSchema('s',
                { tables: await tablesOf(keys, 'TABLE ids (keyId string PUB READONLY, publicKey string PUB READONLY)') },
                { tables: await tablesOf(keys, 'TABLE ids (keyId string PUB READONLY, publicKey string PUB READONLY) IDENTITY PROVIDER') });
            assertTrue(provider.refusals.some((r) => r.code === 'table-id-provider-changed' && same(r.subject, { kind: 'table-setting', schema: 's', table: 'ids', setting: 'id-provider' })),
                'an identity-provider change is refused, on the setting');

            const doc = await schemaTables(keys, DOC_SCHEMA, '$dev:hhs/doc');
            const user = await schemaTables(keys, USER_SCHEMA, '$dev:hhs/user');
            const edits: [string, string, Map<string, TableDef>][] = [];
            const docEdit = async (what: string, sql: string) => edits.push([what, '$dev:hhs/doc', await schemaTables(keys, sql, '$dev:hhs/doc')]);
            const userEdit = async (what: string, sql: string) => edits.push([what, '$dev:hhs/user', await schemaTables(keys, sql, '$dev:hhs/user')]);
            await docEdit('a tag column', DOC_SCHEMA.replace('deleted boolean', 'deleted boolean,\n    tag string NULL PUB'));
            await docEdit('no blocks', DOC_SCHEMA.replace(/,\n\n  TABLE blocks[\s\S]*\$author\)\n/, '\n'));
            await docEdit('comments on blocks', DOC_SCHEMA.replace(/\n\);$/, ",\n\n  TABLE comments (\n    blockId string REFERENCES blocks,\n    text string\n  ) ALLOW all IF EXISTS (user.caps WHERE user.caps.label = 'writer' AND user.caps.grantee = $author)\n);"));
            await docEdit('pages deletable', DOC_SCHEMA.replace('ALLOW delete IF false', 'ALLOW delete IF true'));
            await docEdit('blocks without the FK', DOC_SCHEMA.replace('pageId string READONLY REFERENCES pages', 'pageId string READONLY'));
            await userEdit('no concurrent deletes', USER_SCHEMA.replace(') CONCURRENT DELETES', ') NO CONCURRENT DELETES'));
            await userEdit('a profiles table', USER_SCHEMA.replace(/\n\);$/, ',\n\n  TABLE profiles (\n    ownerId string PUB READONLY REFERENCES identities,\n    bio string NULL\n  )\n);'));
            for (const [what, schema, edited] of edits) {
                const original = schema === '$dev:hhs/doc' ? doc : user;
                reach(original, edited, `${what}, forwards`);
                reach(edited, original, `${what}, backwards`);
            }
        },
    },
    {
        name: '[RPACK07] the catalog diff: new groups after what they bind, pins and merges, params, refusals',
        invoke: async () => {
            const dev = await devKeys();
            const released = await Released.open([], undefined, dev.keys.labels());
            try {
                const first = await releaseFor(dev, released, EDITOR_SOURCE, '1.0.0', []);
                assertTrue(first.draft.first, 'no parents: the first release');
                assertEquals(first.draft.add.map((g) => g.name).join(','), 'user,doc', 'the first release adds every group');
                const firstText = formatDraft(first.draft, dev.keys.labels()).join('\n');
                assertTrue(firstText.includes("CREATE CATALOG $dev:editor VERSION '1.0.0' PARAMS (:admin identity) AS ("), `the genesis: ${firstText}`);
                assertTrue(firstText.includes("TABLEGROUP user USING SCHEMA $dev:hhs/user AT LATEST"), 'groups pin the new schemas');
                assertParses(first.draft, dev.keys.labels());
                const r100 = released.resolve('1.0.0');

                const tags = 'CREATE SCHEMA $dev:hhs/tags AS (\n  TABLE tags (label string PUB)\n);';
                const v110 = EDITOR_SOURCE
                    .replace('deleted boolean', 'deleted boolean,\n    summary string NULL')
                    .replace('-- :admin', `${tags}\n\n-- :admin`)
                    .replace('PARAMS (:admin identity)', 'PARAMS (:admin identity, :moderator identity)')
                    .replace(/\n\);\n$/, ',\n  TABLEGROUP tags USING SCHEMA $dev:hhs/tags BIND doc => doc,\n  TABLEGROUP notes USING SCHEMA $dev:hhs/tags BIND tags => tags\n);\n');
                const second = await releaseFor(dev, released, v110, '1.1.0', [r100]);
                assertEquals(second.draft.add.map((g) => g.name).join(','), 'tags,notes', 'a new group comes after the new group it binds');
                assertEquals(second.draft.changes.map((c) => c.group).join(','), 'doc', "the group whose schema moved gets a change");
                assertEquals(second.draft.params.map((p) => p.name).join(','), 'moderator', 'the new param is declared');
                assertTrue(second.draft.warnings.some((w) => w.message.startsWith(':moderator is new')), 'with a warning');
                const secondText = formatDraft(second.draft, dev.keys.labels()).join('\n');
                for (const line of [
                    "ALTER SCHEMA $dev:hhs/doc VERSION '1.1.0' AS (",
                    'ADD COLUMN pages.summary string NULL',
                    "CREATE SCHEMA $dev:hhs/tags VERSION '1.1.0' AS (",
                    "ALTER CATALOG $dev:editor VERSION '1.1.0' PARAMS (:moderator identity) AS (",
                    "UPDATE SCHEMA $dev:hhs/doc TO LATEST ON doc",
                    "ADD TABLEGROUP tags USING SCHEMA $dev:hhs/tags AT LATEST",
                ]) assertTrue(secondText.includes(line), `the draft shows '${line}':\n${secondText}`);
                assertParses(second.draft, dev.keys.labels());
                const r110 = released.resolve('1.1.0');

                await releaseFor(dev, released, EDITOR_SOURCE.replace('deleted boolean', 'deleted boolean,\n    tag string NULL'), '1.0.1', [r100]);
                const r101 = released.resolve('1.0.1');
                const v120 = v110.replace('summary string NULL', 'summary string NULL,\n    tag string NULL');
                const merge = await releaseFor(dev, released, v120, '1.2.0', [r110, r101]);
                assertEquals(merge.draft.schemas.length, 0, "the parents' merge already has both columns");
                assertEquals(merge.draft.changes.map((c) => c.group).join(','), 'doc', 'the group the parents disagree on is set');
                const mergeLine = formatDraft(merge.draft, dev.keys.labels()).find((l) => l.includes('UPDATE SCHEMA $dev:hhs/doc'))!;
                assertEquals(mergeLine.trim(), 'UPDATE SCHEMA $dev:hhs/doc TO LATEST ON doc', 'the merge sets the group at LATEST');
                const mergePin = merge.draft.pins.get('$dev:hhs/doc');
                assertTrue(mergePin?.kind === 'entries' && mergePin.entries.length === 2, 'pinned at both parents\' versions');
                assertParses(merge.draft, dev.keys.labels());
                const r120 = released.resolve('1.2.0');

                const refusals = async (source: string, version = '1.3.0', parents = [r120]) => (await draftFor(dev, released, source, version, parents)).refusals.map((r) => r.message).join('\n');
                assertTrue((await refusals(v120.replace(',\n  TABLEGROUP notes USING SCHEMA $dev:hhs/tags BIND tags => tags', ''))).includes('group notes is removed'), 'a removed group is refused');
                assertTrue((await refusals(v120.replace("name = 'Admin'", "name = 'Root'"))).includes('group user: its rows change'), 'a changed group is refused, naming the field');
                assertTrue((await refusals(v120.replace(', :moderator identity', ''))).includes('param :moderator is removed'), 'a removed param is refused');
                assertTrue((await refusals(v120.replace(':moderator identity', ':moderator string'))).includes('param :moderator changes type'), 'a retyped param is refused');
                // only the catalog's author releases it: another key's repository is refused
                const byAlice = await readSource(v120.replace(/\$dev:/g, '$alice:'), dev.keys, 'alice');
                const otherKey = await draftRelease({ catalog: 'editor', version: '1.3.0', parents: [r120], released, source: byAlice, nextText: '', signer: dev.keys.get('alice')! });
                assertTrue(otherKey.refusals.some((r) => r.message.includes('only its author releases a catalog')), "a release of the catalog by another key is refused");
                assertTrue((await refusals(v120, '1.1.5')).includes('1.1.5 is not above its parent 1.2.0'), 'a version below a parent is refused');
                assertTrue((await refusals(v120, '1.0.1', [r100])).includes('release 1.0.1 already exists'), 'an existing version is refused');
                assertTrue((await refusals(v120, '1.2.1')).includes('nothing to release'), 'an unchanged release is refused');

                const partial = await draftFor(dev, released, v110.replace('summary string NULL', 'summary string NULL,\n    more string NULL'), '1.3.0', [r110]);
                assertTrue(partial.warnings.some((w) => w.message.startsWith('1.0.1') && w.message.includes('not in its past')), `lower releases left out are warned about: ${partial.warnings.map((w) => w.message).join('; ')}`);
            } finally {
                await released.close();
            }
        },
    },
    {
        name: '[RPACK11] a stated schema VERSION is the version the release gives it, on its own numbering',
        invoke: async () => {
            const dev = await devKeys();
            const released = await Released.open([], undefined, dev.keys.labels());
            const docAt = (source: string, v: string) => source.replace('CREATE SCHEMA $dev:hhs/doc', `CREATE SCHEMA $dev:hhs/doc VERSION '${v}'`);
            const versionsAt = async (hash: string, schema: string) => (await released.base([hash])).schemas.get(schema)!.view.getVersions().join(',');
            const refusalsOf = async (source: string, version: string, parents: Parameters<typeof draftFor>[4]) =>
                (await draftFor(dev, released, source, version, parents)).refusals.map((r) => `${r.where?.line ?? ''}:${r.message}`).join('\n');
            try {
                const first = await releaseFor(dev, released, docAt(EDITOR_SOURCE, '3.0.0'), '1.0.0', []);
                const firstText = formatDraft(first.draft, dev.keys.labels()).join('\n');
                assertTrue(firstText.includes("CREATE SCHEMA $dev:hhs/doc VERSION '3.0.0' AS ("), `a stated version is created at: ${firstText}`);
                assertTrue(firstText.includes("CREATE SCHEMA $dev:hhs/user VERSION '1.0.0' AS ("), 'an omitted one takes the release version');
                assertTrue(firstText.includes("TABLEGROUP doc USING SCHEMA $dev:hhs/doc AT LATEST"), `the group pins it: ${firstText}`);
                assertParses(first.draft, dev.keys.labels());
                assertEquals(await versionsAt(first.produced.hash, '$dev:hhs/doc'), '3.0.0', 'the signed schema is at its stated version');
                assertEquals(await versionsAt(first.produced.hash, '$dev:hhs/user'), '1.0.0', 'and the other at the release version');
                const r100 = released.resolve('1.0.0');

                const summary = (source: string) => source.replace('deleted boolean', 'deleted boolean,\n    summary string NULL');
                const stale = await refusalsOf(summary(docAt(EDITOR_SOURCE, '3.0.0')), '1.1.0', [r100]);
                assertTrue(stale.includes("schema $dev:hhs/doc: VERSION '3.0.0' is not above 3.0.0; raise it"), `a changed schema must raise its stated version: ${stale}`);
                assertTrue(/^\d+:schema \$dev:hhs\/doc/m.test(stale), `the refusal has a location: ${stale}`);
                const lower = await refusalsOf(summary(docAt(EDITOR_SOURCE, '1.1.0')), '1.1.0', [r100]);
                assertTrue(lower.includes("VERSION '1.1.0' is not above 3.0.0"), `a stated version below the schema's is refused, whatever the release version: ${lower}`);

                const v110 = summary(docAt(EDITOR_SOURCE, '7.0.0'));
                const second = await releaseFor(dev, released, v110, '1.1.0', [r100]);
                const secondText = formatDraft(second.draft, dev.keys.labels()).join('\n');
                assertTrue(secondText.includes("ALTER SCHEMA $dev:hhs/doc VERSION '7.0.0' AS ("), `the update is at the stated version: ${secondText}`);
                assertTrue(secondText.includes("UPDATE SCHEMA $dev:hhs/doc TO LATEST ON doc"), `and the group moves to it: ${secondText}`);
                assertParses(second.draft, dev.keys.labels());
                assertEquals(await versionsAt(second.produced.hash, '$dev:hhs/doc'), '7.0.0', 'the signed update is at 7.0.0');
                const r110 = released.resolve('1.1.0');

                const userChange = (source: string) => source.replace('grantee identity PUB READONLY', 'grantee identity PUB READONLY,\n    memo string NULL');
                const unchanged = await draftFor(dev, released, userChange(v110), '1.2.0', [r110]);
                assertEquals(unchanged.refusals.length, 0, `an unchanged schema may state the version it has: ${unchanged.refusals.map((r) => r.message).join('; ')}`);
                assertTrue(formatDraft(unchanged, dev.keys.labels()).join('\n').includes("ALTER SCHEMA $dev:hhs/user VERSION '1.2.0' AS ("), 'a changed schema with no VERSION takes the release version');
                const bumped = await refusalsOf(userChange(v110.replace("VERSION '7.0.0'", "VERSION '8.0.0'")), '1.2.0', [r110]);
                assertTrue(bumped.includes("schema $dev:hhs/doc: VERSION '8.0.0' but nothing in it changes (it is at 7.0.0); a version needs a change"), `a bump without a change is refused: ${bumped}`);
            } finally {
                await released.close();
            }
        },
    },
    {
        name: '[RPACK14] FILES: shipped with the catalog, ADD FILES for a new one, refused when changed or removed',
        invoke: async () => {
            const dev = await devKeys();
            const labels = dev.keys.labels();
            const released = await Released.open([], undefined, dev.keys.labels());
            const withFiles = (source: string, item: string) => source.replace(/\n\);\n$/, `,\n  ${item}\n);\n`);
            const media = withFiles(EDITOR_SOURCE,
                "FILES media\n    USING IDENTITIES user.identities\n    ALLOW WRITE IF EXISTS (user.caps WHERE user.caps.label = 'writer' AND user.caps.grantee = $author)");
            try {
                const first = await releaseFor(dev, released, media, '1.0.0', []);
                assertEquals(first.draft.addFiles.map((f) => f.name).join(','), 'media', 'the first release adds every FILES');
                const firstText = formatDraft(first.draft, labels).join('\n');
                assertTrue(firstText.includes('  FILES media\n    USING IDENTITIES user.identities\n    ALLOW WRITE IF EXISTS (user.caps'), `the genesis lists it: ${firstText}`);
                assertParses(first.draft, labels);
                assertTrue((await released.base([first.produced.hash])).files.has('media'), 'the signed release holds the FILES');
                const r100 = released.resolve('1.0.0');

                const v110 = withFiles(media, 'FILES attachments USING IDENTITIES user.identities ALLOW WRITE IF true');
                const second = await releaseFor(dev, released, v110, '1.1.0', [r100]);
                assertEquals(second.draft.addFiles.map((f) => f.name).join(','), 'attachments', 'a new FILES is added');
                assertEquals(second.draft.add.length + second.draft.changes.length + second.draft.schemas.length, 0, 'and nothing else');
                const secondText = formatDraft(second.draft, labels).join('\n');
                assertTrue(secondText.includes("ALTER CATALOG $dev:editor VERSION '1.1.0' AS (\n  ADD FILES attachments\n    USING IDENTITIES user.identities\n    ALLOW WRITE IF true\n);"),
                    `the draft adds it: ${secondText}`);
                assertParses(second.draft, labels);
                assertEquals(statusSummary(second.draft), 'added 1 FILES', 'the summary counts it');
                const r110 = released.resolve('1.1.0');

                const refusals = async (source: string) => (await draftFor(dev, released, source, '1.2.0', [r110])).refusals.map((r) => r.message).join('\n');
                const changed = await refusals(v110.replace("ALLOW WRITE IF EXISTS (user.caps WHERE user.caps.label = 'writer'", "ALLOW WRITE IF EXISTS (user.caps WHERE user.caps.label = 'editor'"));
                assertTrue(changed.includes('FILES media: its ALLOW WRITE change, and FILES definitions are immutable, use a new name'), `a changed FILES is refused: ${changed}`);
                const rebound = await refusals(v110.replace('FILES attachments USING IDENTITIES user.identities', 'FILES attachments BIND u => user USING IDENTITIES u.identities'));
                assertTrue(rebound.includes('FILES attachments: its BIND alias, identity table change'), `a new alias is a change: ${rebound}`);
                const removed = await refusals(media);
                assertTrue(removed.includes('FILES attachments is removed'), `a removed FILES is refused: ${removed}`);
            } finally {
                await released.close();
            }
        },
    },
    {
        name: '[RPACK16] a FILES left out once its group drops what it reads becomes read-only: a warning, once; listed again unchanged, it is writable',
        invoke: async () => {
            const dev = await devKeys();
            const labels = dev.keys.labels();
            const released = await Released.open([], undefined, dev.keys.labels());
            const withFiles = (source: string, item: string) => source.replace(/\n\);\n$/, `,\n  ${item}\n);\n`);
            const withUploaders = (source: string) => source.replace('  TABLE caps (', '  TABLE uploaders (\n    grantee identity PUB READONLY\n  ),\n\n  TABLE caps (');
            const withMemo = (source: string) => source.replace('grantee identity PUB READONLY\n  ) CONCURRENT DELETES', 'grantee identity PUB READONLY,\n    memo string NULL\n  ) CONCURRENT DELETES');
            const media = withUploaders(withFiles(EDITOR_SOURCE,
                'FILES media\n    USING IDENTITIES user.identities\n    ALLOW WRITE IF EXISTS (user.uploaders WHERE user.uploaders.grantee = $author)'));
            const readOnly = 'FILES media becomes read-only in 1.1.0: ALLOW WRITE IF reads user.uploaders: '
                + 'schema $dev:hhs/user has no table uploaders; it stays in the catalog, and a new FILES can take its place';
            const filesWarnings = (draft: ReleaseDraft) => draft.warnings.map((w) => w.message).filter((w) => w.startsWith('FILES '));
            const refusalsOf = (draft: ReleaseDraft) => draft.refusals.map((r) => r.message).join('\n');
            try {
                await releaseFor(dev, released, media, '1.0.0', []);
                const r100 = released.resolve('1.0.0');

                const kept = await draftFor(dev, released, withMemo(media), '1.1.0', [r100]);
                assertEquals(kept.changes.map((c) => c.group).join(','), 'user', 'the user group changes');
                assertEquals(filesWarnings(kept).join('; '), '', 'a change that keeps what the FILES reads warns nothing');
                const removed = refusalsOf(await draftFor(dev, released, withMemo(withUploaders(EDITOR_SOURCE)), '1.1.0', [r100]));
                assertTrue(removed.includes("FILES media is removed, and FILES can't be removed"), `a FILES that still fits can't be left out: ${removed}`);

                const second = await releaseFor(dev, released, EDITOR_SOURCE, '1.1.0', [r100]);
                assertEquals(filesWarnings(second.draft).join('; '), readOnly, 'leaving out the FILES whose table is dropped warns');
                assertTrue(formatDraft(second.draft, labels).join('\n').includes(readOnly), 'the draft shows the warning');
                const after = await released.base([second.produced.hash]);
                assertTrue(after.files.get('media')?.readOnly !== undefined, 'the catalog accepts the release, and keeps the FILES, read-only');
                assertTrue(!after.model.files.has('media'), 'the model target-catalog.sql is compared to leaves it out');
                const r110 = released.resolve('1.1.0');

                const later = await draftFor(dev, released, withMemo(EDITOR_SOURCE), '1.2.0', [r110]);
                assertEquals(refusalsOf(later), '', 'a later change is not refused');
                assertEquals(filesWarnings(later).join('; '), '', 'a FILES already read-only in the parents is not warned about again');

                const reused = refusalsOf(await draftFor(dev, released, withFiles(EDITOR_SOURCE, 'FILES media USING IDENTITIES user.identities ALLOW WRITE IF true'), '1.2.0', [r110]));
                assertTrue(reused.includes("FILES media is read-only in the parents, and its definition can't change"), `a read-only FILES keeps its name: ${reused}`);

                const restored = await releaseFor(dev, released, media, '1.2.0', [r110]);
                assertEquals(restored.draft.addFiles.length, 0, 'a read-only FILES listed again unchanged is not added again');
                assertTrue((await released.base([restored.produced.hash])).model.files.has('media'), 'with its table back, it is writable again');
            } finally {
                await released.close();
            }
        },
    },
    {
        name: '[RPACK53] the differences between two models say what a group or a FILES differs in',
        invoke: async () => {
            const model = (schema: string, params: { [name: string]: string }, group: string): CatalogModel => ({
                name: 'app',
                author: 'k',
                params: new Map(),
                schemas: new Map(),
                groups: new Map([['main', { name: 'main', schema, params }]]),
                files: new Map([['media', { name: 'media', alias: 'media', group, idProvider: 'user.identities', canWrite: { all: [] } } as unknown as FilesModel]]),
            });
            const differences = (a: CatalogModel, b: CatalogModel) => modelDifferences(a, b).join('; ');
            assertEquals(differences(model('$dev:a', {}, 'main'), model('$dev:a', {}, 'main')), '', 'equal models have no differences');
            assertEquals(differences(model('$dev:a', {}, 'main'), model('$dev:b', {}, 'main')), 'group main differs in its schema', 'a group that runs another schema');
            assertEquals(differences(model('$dev:a', {}, 'main'), model('$dev:a', {}, 'other')), 'FILES media differs in its group', 'a FILES bound to another group');
        },
    },
    {
        name: '[RPACK58] a subject names an item: its key is equal for equal subjects and no others, and a locator finds a table\'s setting at its table',
        invoke: async () => {
            const column = (table: string, name: string): Subject => ({ kind: 'column', schema: 's', table, column: name });
            assertEquals(subjectKey(column('t', 'c')), subjectKey({ column: 'c', table: 't', schema: 's', kind: 'column' }), 'equal subjects have equal keys, whatever the order of their fields');
            assertTrue(subjectKey(column('a b', 'c')) !== subjectKey(column('a', 'b c')), 'names that differ in where a space falls have different keys');
            assertTrue(subjectKey(column('', 'x')) !== subjectKey(column('x', '')), 'so do empty names');
            assertTrue(subjectKey({ kind: 'table', schema: 's', table: 't' }) !== subjectKey({ kind: 'schema', schema: 't' }), 'and subjects of two kinds');

            // a catalog's source
            const { keys } = await devKeys();
            const read = await readSource(EDITOR_SOURCE, keys, 'dev');
            const pages = read.locate({ kind: 'table', schema: '$dev:hhs/doc', table: 'pages' });
            assertTrue(pages !== undefined, "the catalog's locator finds a table");
            assertEquals(JSON.stringify(read.locate({ kind: 'table-setting', schema: '$dev:hhs/doc', table: 'pages', setting: 'fks' })), JSON.stringify(pages),
                "and a table's setting at its table");
            assertEquals(JSON.stringify(read.locate({ kind: 'group-param', group: 'user', param: 'x' })), JSON.stringify(read.locate({ kind: 'group', group: 'user' })),
                "and a group's param at its group");
            assertEquals(read.locate({ kind: 'table', schema: '$dev:hhs/doc', table: 'nope' }), undefined, 'a table the source lacks has no place');

            // a schema repository's source
            const schema = readSchemaSource("CREATE SCHEMA $dev:thing AS (\n  TABLE t (a string),\n  TABLE u (b string)\n);\n", 'thing', 'dev');
            const u = schema.locate({ kind: 'table', schema: 'thing', table: 'u' });
            assertEquals(u?.line, 3, "the schema repository's locator finds a table");
            assertEquals(JSON.stringify(schema.locate({ kind: 'table-setting', schema: 'thing', table: 'u', setting: 'id-provider' })), JSON.stringify(u),
                "and a table's setting at its table");
        },
    },
    {
        name: '[RPACK59] the catalog diff speaks of the model: each refusal and warning has a code and a subject, no message names a file, and the command line adds the hints that do',
        invoke: async () => {
            const dev = await devKeys();
            const released = await Released.open([], undefined, dev.keys.labels());
            const withFiles = (source: string, item: string) => source.replace(/\n\);\n$/, `,\n  ${item}\n);\n`);
            const withUploaders = (source: string) => source.replace('  TABLE caps (', '  TABLE uploaders (\n    grantee identity PUB READONLY\n  ),\n\n  TABLE caps (');
            const media = withUploaders(withFiles(EDITOR_SOURCE,
                'FILES media\n    USING IDENTITIES user.identities\n    ALLOW WRITE IF EXISTS (user.uploaders WHERE user.uploaders.grantee = $author)'));
            const same = (a: unknown, b: unknown) => JSON.stringify(a) === JSON.stringify(b);
            try {
                await releaseFor(dev, released, media, '1.0.0', []);
                const r100 = released.resolve('1.0.0');

                // the group doc and the FILES media are left out, and the schema doc then runs in no group
                const noDoc = withUploaders(EDITOR_SOURCE).replace(',\n  TABLEGROUP doc USING SCHEMA $dev:hhs/doc\n    BIND user => user\n    USING IDENTITIES user.identities', '');
                assertTrue(noDoc !== withUploaders(EDITOR_SOURCE), 'the source leaves the group out');
                const refused = await draftFor(dev, released, noDoc, '1.1.0', [r100]);
                const coded = refused.refusals as DiffRefusal[];
                assertEquals(coded.map((r) => r.code).sort().join(','), 'files-removed,group-removed,schema-unused',
                    `every refusal at once, each with its code: ${coded.map((r) => r.message).join('; ')}`);
                for (const r of coded) {
                    assertTrue(r.subject !== undefined, `${r.message}: has a subject`);
                    assertTrue(!r.message.includes('.sql') && !r.message.includes('rpack.json'), `${r.message}: names no file`);
                }
                const group = coded.find((r) => r.code === 'group-removed')!;
                assertTrue(same(group.subject, { kind: 'group', group: 'doc' }), 'the group is its subject');
                assertEquals(group.message, "group doc is removed, and groups can't be removed", 'its message speaks of the model');
                assertEquals(group.hint, 'put its TABLEGROUP back in target-catalog.sql', 'the command line adds the hint that names the file');
                const files = coded.find((r) => r.code === 'files-removed')!;
                assertTrue(same(files.subject, { kind: 'files', files: 'media' }), 'the FILES is its subject');
                assertEquals(files.message, "FILES media is removed, and FILES can't be removed", 'its message speaks of the model');
                assertEquals(files.hint, 'put its FILES back in target-catalog.sql', 'and the command line names the file');
                assertTrue(same(coded.find((r) => r.code === 'schema-unused')!.subject, { kind: 'schema', schema: '$dev:hhs/doc' }), 'the unused schema is its subject');
                for (const lines of [formatStatus(refused), formatDraft(refused, dev.keys.labels())]) {
                    const text = lines.join('\n');
                    assertTrue(text.includes('\n    put its TABLEGROUP back in target-catalog.sql') && text.includes('\n    put its FILES back in target-catalog.sql'),
                        `status and build print both hints:\n${text}`);
                }

                // another key's repository: the hint says which file holds the key
                const byAlice = await readSource(media.replace(/\$dev:/g, '$alice:'), dev.keys, 'alice');
                const otherKey = await draftRelease({ catalog: 'editor', version: '1.1.0', parents: [r100], released, source: byAlice, nextText: '', signer: dev.keys.get('alice')! });
                const author = (otherKey.refusals as DiffRefusal[]).find((r) => r.code === 'catalog-author-changed');
                assertTrue(author !== undefined && author.message.endsWith('only its author releases a catalog') && author.hint === "rpack.json's key is another one",
                    `a release by another key: ${JSON.stringify(otherKey.refusals)}`);

                // a warning is a value too
                const second = await draftFor(dev, released, EDITOR_SOURCE, '1.1.0', [r100]);
                const readOnly = second.warnings.find((w) => (w as DiffWarning).code === 'files-becomes-read-only') as DiffWarning | undefined;
                assertTrue(readOnly !== undefined && same(readOnly.subject, { kind: 'files', files: 'media' }) && readOnly.message.startsWith('FILES media becomes read-only in 1.1.0'),
                    `the read-only warning has its FILES as subject: ${JSON.stringify(second.warnings)}`);
            } finally {
                await released.close();
            }
        },
    },
    {
        name: '[RPACK60] the schema diff answers for every item: its status, its rules, whether it is breaking, and its refusal; a refused diff offers no update',
        invoke: async () => {
            const { keys } = await devKeys();
            const table = (schema: string, name: string): Subject => ({ kind: 'table', schema, table: name });
            const column = (schema: string, name: string, col: string): Subject => ({ kind: 'column', schema, table: name, column: col });

            // the example of HIP-39: one refusal, and every other item with its rules
            const base = await tablesOf(keys, `
  TABLE tasks (title string, done boolean),
  TABLE tags (name string),
  TABLE drafts (body string)`, 'todo');
            const desired = await tablesOf(keys, `
  TABLE tasks (title string, done boolean, owner string),
  TABLE tags (name string, color string NULL),
  TABLE comments (task string REFERENCES tasks, body string)`, 'todo');
            const todo = diffSchema('todo', { tables: base }, { tables: desired });
            const owner = itemOf(todo, column('todo', 'tasks', 'owner'))!;
            assertTrue(owner.status === 'added' && owner.refusal?.code === 'column-needs-default' && owner.rules.length === 0 && !owner.breaking,
                `the required new column is refused, with no rule: ${JSON.stringify(owner)}`);
            const color = itemOf(todo, column('todo', 'tags', 'color'))!;
            assertTrue(color.status === 'added' && rulesOf(color) === 'add-column tags.color' && !color.breaking, `the nullable new column is added: ${JSON.stringify(color)}`);
            const comments = itemOf(todo, table('todo', 'comments'))!;
            assertTrue(comments.status === 'added' && rulesOf(comments) === 'add-table comments' && !comments.breaking, `the new table is added: ${JSON.stringify(comments)}`);
            const drafts = itemOf(todo, table('todo', 'drafts'))!;
            assertTrue(drafts.status === 'dropped' && rulesOf(drafts) === 'drop-table drafts' && drafts.breaking, `the dropped table is dropped, and breaking: ${JSON.stringify(drafts)}`);
            assertEquals(todo.items.filter((i) => i.status !== 'unchanged').map((i) => subjectKey(i.subject)).length, 4, 'every other item is unchanged');
            assertTrue(itemOf(todo, { kind: 'table-setting', schema: 'todo', table: 'tasks', setting: 'fks' })?.status === 'unchanged', 'a kept table has its settings as items');
            assertEquals(todo.refusals.map((r) => r.code).join(','), 'column-needs-default', 'one refusal');
            assertEquals(todo.update, undefined, 'and no update');
            modelWords(todo, 'the example');

            // a refused param beside a refused column: both
            const params = diffSchema('todo',
                { tables: base, params: new Map([['limit', { name: 'limit', type: 'integer', default: 10 }]]) },
                { tables: desired, params: new Map([['limit', { name: 'limit', type: 'integer', default: 20 }]]) });
            assertEquals(params.refusals.map((r) => r.code).join(','), 'schema-param-redefined,column-needs-default', 'a refused param no longer hides the tables');
            assertTrue(itemOf(params, { kind: 'schema-param', schema: 'todo', param: 'limit' })?.status === 'changed', 'the param has its item');
            modelWords(params, 'a param and a column');

            // two new tables that reference each other: added, and nothing breaks
            const k = await tablesOf(keys, 'TABLE k (v string)');
            const cycle = diffSchema('s', { tables: k }, { tables: await tablesOf(keys, `
  TABLE k (v string),
  TABLE p (qId string NULL REFERENCES q),
  TABLE q (pId string NULL REFERENCES p)`) });
            assertTrue(rulesOf(itemOf(cycle, table('s', 'p'))) === 'add-table p, set-fks p' && rulesOf(itemOf(cycle, table('s', 'q'))) === 'add-table q, set-fks q',
                `each new table has its foreign keys under its own item: ${JSON.stringify(cycle.items.filter((i) => i.rules.length > 0))}`);
            assertTrue(cycle.items.every((i) => !i.breaking) && cycle.update !== undefined, 'nothing is breaking, and the update is offered');

            // a refused new column with a foreign key: its key's rule is shown, and there is no update
            const fk = diffSchema('s', { tables: await tablesOf(keys, 'TABLE a (x string),\n  TABLE b (y string)') },
                { tables: await tablesOf(keys, 'TABLE a (x string, owner string REFERENCES b),\n  TABLE b (y string)') });
            assertEquals(fk.refusals.map((r) => r.code).join(','), 'column-needs-default', 'the column is refused');
            const fks = itemOf(fk, { kind: 'table-setting', schema: 's', table: 'a', setting: 'fks' })!;
            assertTrue(fks.status === 'changed' && rulesOf(fks) === 'set-fks a', `the foreign key's rule is under its setting, for showing: ${JSON.stringify(fks)}`);
            assertEquals(fk.update, undefined, 'and there is no update');

            // a hand DROP of a column that doesn't change: the column is reset
            const two = await tablesOf(keys, 'TABLE t (a string, b string NULL)');
            const handWhere = { file: 'upgrade-manual.sql', line: 2, column: 3 };
            const dropped = diffSchema('s', { tables: two }, { tables: two }, { handRules: [{ rule: { rule: 'drop-column', table: 't', column: 'b' }, where: handWhere }] });
            const b = itemOf(dropped, column('s', 't', 'b'))!;
            assertTrue(b.status === 'reset' && rulesOf(b) === 'drop-column t.b, add-column t.b' && b.breaking, `the hand-dropped column is reset: ${JSON.stringify(b)}`);
            assertTrue(sameValue(dropped.update!.rules[0]!.where, handWhere), 'the hand rule keeps its place in the update');

            // a column only a hand rule makes: unchanged, with both rules, and breaking through the drop
            const one = await tablesOf(keys, 'TABLE t (a string)');
            const scratch = diffSchema('s', { tables: one }, { tables: one }, { handRules: [{ rule: { rule: 'add-column', table: 't', column: 'tmp', def: { type: 'string', nullable: true } } }] });
            const tmp = itemOf(scratch, column('s', 't', 'tmp'))!;
            assertTrue(tmp.status === 'unchanged' && rulesOf(tmp) === 'add-column t.tmp, drop-column t.tmp' && tmp.breaking, `the scratch column: ${JSON.stringify(tmp)}`);
            assertEquals(describeItem(tmp), 'drops column t.tmp', 'and the warning says what its rules do');
        },
    },
    {
        name: "[RPACK61] rdb's rule check runs over the update: a rule it refuses is a refusal on its item; hand rules and restores are judged as before, and a refusal may have no item",
        invoke: async () => {
            const dev = await devKeys();
            const table = (schema: string, name: string): Subject => ({ kind: 'table', schema, table: name });

            // a model whose new restriction reads a column that is not PUB: the table diff refuses nothing, and rdb's check does
            const caps: TableDef = { name: 'caps', columns: { label: { type: 'string' } } };
            const docs: TableDef = { name: 'docs', columns: { body: { type: 'string' } } };
            const gated: TableDef = { ...docs, restrictions: [{ on: 'insert', rule: { p: 'exists', table: 'caps', where: { label: 'x' } } as never }] };
            const checked = diffSchema('s', { tables: new Map([['caps', caps], ['docs', docs]]) }, { tables: new Map([['caps', caps], ['docs', gated]]) });
            const restrictions = itemOf(checked, { kind: 'table-setting', schema: 's', table: 'docs', setting: 'restrictions' })!;
            assertTrue(restrictions.refusal?.code === 'rule-refused' && restrictions.refusal.message.includes("EXISTS field 'caps.label' is not a pub column"),
                `rdb's refusal is on the rule's item: ${JSON.stringify(checked.refusals)}`);
            assertEquals(checked.refusals.length, 1, 'and in the refusals');
            assertEquals(checked.update, undefined, 'and there is no update');

            // a hand rule rdb refuses: its place, the params' items, and no table items
            const handWhere = { file: 'upgrade-manual.sql', line: 1, column: 1 };
            const limit = new Map([['limit', { name: 'limit', type: 'integer' as const, default: 1 }]]);
            const hand = diffSchema('s', { tables: new Map([['caps', caps]]), params: limit }, { tables: new Map([['caps', caps]]), params: limit },
                { handRules: [{ rule: { rule: 'drop-column', table: 'caps', column: 'nope' }, where: handWhere }] });
            assertTrue(hand.refusals.length === 1 && hand.refusals[0]!.code === 'hand-rule-refused' && sameValue(hand.refusals[0]!.where, handWhere),
                `the hand rule is refused at its place: ${JSON.stringify(hand.refusals)}`);
            assertTrue(hand.items.length === 1 && hand.items[0]!.subject.kind === 'schema-param', 'only the params have items');

            // restores, on a schema whose line dropped a column and a table
            const r = await scratchSchema(dev.vault, 'CREATE SCHEMA $dev:r AS (TABLE keep (a string, b string NULL), TABLE old (x string));\nALTER SCHEMA $dev:r AS (DROP COLUMN keep.b, DROP TABLE old);', 'r');
            try {
                const restorable = await r.object.getRestorable(r.at);
                const keep = r.tables.get('keep')!;
                const back = new Map(r.tables).set('keep', { ...keep, columns: { ...keep.columns, b: restorable.column('keep', 'b')! } });
                const restored = diffSchema('r', { tables: r.tables }, { tables: back }, { handRules: [{ rule: { rule: 'restore-column', table: 'keep', column: 'b' } }], restorable });
                assertEquals(restored.refusals.map((x) => x.message).join('; '), '', 'a RESTORE COLUMN among the hand rules brings its column back');
                assertTrue(rulesOf(itemOf(restored, { kind: 'column', schema: 'r', table: 'keep', column: 'b' })) === 'restore-column keep.b' && restored.update?.rules.length === 1,
                    `the restore is under its column, and the update is offered: ${JSON.stringify(restored.items.filter((i) => i.rules.length > 0))}`);

                // RESTORE TABLE old, which the desired model then changes: a refusal with no item
                const redefined = new Map(r.tables).set('old', { name: 'old', columns: { x: { type: 'integer', nullable: true } } });
                const loose = diffSchema('r', { tables: r.tables }, { tables: redefined }, { handRules: [{ rule: { rule: 'restore-table', table: 'old' } }], restorable });
                assertEquals(loose.refusals.map((x) => x.code).join(','), 'column-redefined', `the redefinition is refused: ${JSON.stringify(loose.refusals)}`);
                assertTrue(loose.items.every((i) => i.refusal === undefined), 'on no item: the restored table has no column items');
                const old = itemOf(loose, table('r', 'old'))!;
                assertTrue(old.status === 'added' && rulesOf(old) === 'restore-table old', `the table's item has the restore: ${JSON.stringify(old)}`);
                assertEquals(loose.update, undefined, 'and there is no update');

                // RESTORE TABLE keep, which is live: its rule is under its table's item, and the schema refuses it
                const live = diffSchema('r', { tables: r.tables }, { tables: r.tables }, { handRules: [{ rule: { rule: 'restore-table', table: 'keep' } }], restorable });
                assertEquals(rulesOf(itemOf(live, table('r', 'keep'))), 'restore-table keep', 'a restore of a live table is under its table');
                const step = await previewSchemaUpdate(live, { object: r.object, at: r.at, version: '1.0.0' });
                assertTrue(step.kind === 'refused' && step.refusals[0]!.code === 'update-refused' && step.refusals[0]!.message.includes('which is not dropped'),
                    `the schema refuses it: ${JSON.stringify(step)}`);
            } finally {
                await r.close();
            }
        },
    },
    {
        name: '[RPACK62] previewSchemaUpdate asks the schema object: refused, unchanged, or ready with the schema the update leaves; a version it refuses is a refusal, not a throw',
        invoke: async () => {
            const dev = await devKeys();
            const s = await scratchSchema(dev.vault, 'CREATE SCHEMA $dev:p AS (TABLE t (a string));', 'p');
            try {
                const target = (version: string) => ({ object: s.object, at: s.at, version });
                const retyped = diffSchema('p', { tables: s.tables }, { tables: new Map([['t', { name: 't', columns: { a: { type: 'integer' } } }]]) });
                const refused = await previewSchemaUpdate(retyped, target('1.0.0'));
                assertTrue(refused.kind === 'refused' && sameValue(refused.refusals, retyped.refusals), 'a refused diff is refused, with its refusals');
                assertEquals((await previewSchemaUpdate(diffSchema('p', { tables: s.tables }, { tables: s.tables }), target('1.0.0'))).kind, 'unchanged',
                    'an update with no rules and no params has nothing to sign');
                const t = s.tables.get('t')!;
                const wider = new Map(s.tables).set('t', { ...t, columns: { ...t.columns, n: { type: 'string', nullable: true } } });
                const accepted = diffSchema('p', { tables: s.tables }, { tables: wider });
                const ready = await previewSchemaUpdate(accepted, target('1.0.0'));
                assertTrue(ready.kind === 'ready' && ready.version === '1.0.0' && tableDifferences('p', tablesOfView(ready.view), wider).length === 0,
                    'an accepted update is ready, with the schema it leaves');
                for (const [version, words] of [['0.0.1', "schema-update version '0.0.1' is not above '0.0.1'"], ['1.0', "schema-update version '1.0' is not a semver"]] as const) {
                    let step;
                    try {
                        step = await previewSchemaUpdate(accepted, target(version));
                    } catch (err) {
                        throw new Error(`version ${version}: the preview throws: ${err instanceof Error ? err.message : String(err)}`);
                    }
                    assertTrue(step.kind === 'refused' && step.refusals.length === 1 && step.refusals[0]!.code === 'update-refused'
                        && sameValue(step.refusals[0]!.subject, { kind: 'schema', schema: 'p' }) && step.refusals[0]!.message === `ALTER SCHEMA p: ${words}`,
                        `version ${version} is refused in rdb's words: ${JSON.stringify(step)}`);
                }
            } finally {
                await s.close();
            }
        },
    },
    {
        name: "[RPACK69] a new param is checked as the write checks it: a refusal on the param's item, in rdb's words, and no update",
        invoke: async () => {
            const { keys } = await devKeys();
            const tables = await tablesOf(keys, 'TABLE t (a string)', 'todo');
            const param = (name: string): Subject => ({ kind: 'schema-param', schema: 'todo', param: name });
            const decls: SchemaParamDecl[] = [
                { name: 'limit', type: 'integer', default: 'abc' },
                { name: 'prefix', type: 'string', default: '$x' },
                { name: 'ratio', type: 'decimal', default: '1' },
                { name: 'bad name', type: 'string', default: 'x' },
                { name: 'need', type: 'integer' },
                { name: 'ok', type: 'integer', default: 10 },
            ];
            const diff = diffSchema('todo', { tables }, { tables, params: new Map(decls.map((d) => [d.name, d])) });
            assertEquals(diff.refusals.map((r) => `${r.subject.kind === 'schema-param' ? r.subject.param : '?'}:${r.code}`).join(', '),
                'bad name:schema-param-refused, limit:schema-param-refused, need:schema-param-needs-default, prefix:schema-param-refused, ratio:schema-param-refused',
                "each new param that rdb refuses is refused on its own item, and a missing default keeps its code");
            for (const decl of decls.filter((d) => d.default !== undefined && d.name !== 'ok')) {
                const refusal = itemOf(diff, param(decl.name))?.refusal;
                assertEquals(refusal?.message, `ALTER SCHEMA todo: ${validateSchemaParams([decl], true)}`, `:${decl.name} is refused in rdb's words`);
                assertTrue(itemOf(diff, param(decl.name))?.status === 'added', `:${decl.name} is still an added param`);
            }
            assertEquals(itemOf(diff, param('limit'))?.refusal?.message, "ALTER SCHEMA todo: default value for parameter ':limit' does not match type 'integer'", 'the words');
            assertEquals(itemOf(diff, param('ok'))?.refusal, undefined, 'a valid new param is not refused');
            assertEquals(diff.update, undefined, 'and the update is withheld');
            modelWords(diff, 'new params');

            // alone, the param's refusal is what withholds the update
            const alone = (decl: SchemaParamDecl) => diffSchema('todo', { tables }, { tables, params: new Map([[decl.name, decl]]) });
            assertEquals(alone({ name: 'limit', type: 'integer', default: 'abc' }).update, undefined, 'a param rdb refuses gets no update');
            assertEquals(JSON.stringify(alone({ name: 'limit', type: 'integer', default: 10 }).update?.params), JSON.stringify([{ name: 'limit', type: 'integer', default: 10 }]),
                'with a default of its type, the update carries the param');
        },
    },
];
