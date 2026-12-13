import { assertEquals, assertTrue } from "@hhs3/util/dist/test.js";

import { namerOf, readNext, readSource, SourceError } from "../src/source.js";
import { DOC_SCHEMA, EDITOR_CATALOG, EDITOR_SOURCE, USER_SCHEMA, devKeys, expectThrows, modelText, schemaView } from "./fixtures.js";

async function issuesOf(fn: () => Promise<unknown>): Promise<string> {
    try {
        await fn();
    } catch (err) {
        if (err instanceof SourceError) return err.message;
        throw err;
    }
    throw new Error('expected a SourceError');
}

export const sourceTests = [
    {
        name: '[RPACK08] reading the source: the model, real keys, clause agreement with positions, upgrade-manual',
        invoke: async () => {
            const { vault, keys } = await devKeys();
            const dev = keys.get('dev')!;
            const alice = keys.get('alice')!;

            const read = await readSource(EDITOR_SOURCE, keys, 'dev');
            const model = read.model;
            assertEquals([...model.schemas.keys()].join(','), '$dev:hhs/user,$dev:hhs/doc', 'schemas by name, in source order');
            assertEquals([...model.schemas.get('$dev:hhs/doc')!.tables.keys()].join(','), 'pages,blocks', 'tables by name');
            assertEquals([...model.groups.keys()].join(','), 'user,doc', 'groups by name');
            assertEquals(JSON.stringify(model.groups.get('doc')!.bindings), '{"user":"user"}', 'bindings by group name');
            assertEquals(model.groups.get('doc')!.schema, '$dev:hhs/doc', "a group's schema by name");
            assertEquals([...model.params.keys()].join(','), 'admin', 'params');
            assertEquals(model.author, dev.keyId, "the catalog's author is the real key");
            assertEquals(model.schemas.get('$dev:hhs/user')!.author, dev.keyId, "a schema's author is the real key");
            const text = modelText(model);
            assertTrue(read.standIns.length > 0 && read.standIns.every((s) => !text.includes(s)), 'no stand-in key is left in the model');
            assertEquals(read.locate({ kind: 'table', schema: '$dev:hhs/doc', table: 'pages' })?.line, 20, 'units are located in target-catalog.sql');

            const rows = EDITOR_SOURCE.replace("caps (label = 'manager', grantee = :admin)",
                "caps (label = 'manager', grantee = :admin),\n      caps (label = 'writer', grantee = $alice)");
            const withRows = modelText((await readSource(rows, keys, 'dev')).model);
            assertTrue(withRows.includes(alice.keyId), "a $label in a row is the label's real key");

            const schemaVersion = EDITOR_SOURCE.replace('CREATE SCHEMA $dev:hhs/doc', "CREATE SCHEMA $dev:hhs/doc VERSION '9.9.9'");
            const catalogAgreed = schemaVersion
                .replace('CREATE CATALOG $dev:editor', "CREATE CATALOG $dev:editor VERSION '1.0.0'")
                .replace(/;\s*$/, " NOTE 'initial release';\n");
            const agreed = await readSource(catalogAgreed, keys, 'dev', 'target-catalog.sql', { version: '1.0.0', note: 'initial release' });
            assertEquals(agreed.model.name, 'editor', 'a schema VERSION is kept, and a matching catalog VERSION and NOTE pass');
            assertEquals(JSON.stringify([...agreed.schemaVersions]), '[["$dev:hhs/doc","9.9.9"]]', 'schemaVersions holds only the stated schema versions');
            assertEquals(read.schemaVersions.size, 0, 'a source that states none has none');
            const byDev = `${USER_SCHEMA}\n${DOC_SCHEMA}\n${EDITOR_CATALOG.replace(/;$/, ' BY $dev;')}`;
            assertEquals((await readSource(byDev, keys, 'dev')).model.name, 'editor', 'BY $dev matches the signer');
            const byPrefix = `${USER_SCHEMA}\n${DOC_SCHEMA}\n${EDITOR_CATALOG.replace(/;$/, ` BY #${dev.keyId};`)}`;
            assertEquals((await readSource(byPrefix, keys, 'dev')).model.name, 'editor', 'BY #keyId matches the signer');

            const catalogVersion = await issuesOf(() => readSource(
                EDITOR_SOURCE.replace('CREATE CATALOG $dev:editor', "CREATE CATALOG $dev:editor VERSION '1.2.0'"),
                keys, 'dev', 'target-catalog.sql', { version: '1.0.0' },
            ));
            assertTrue(catalogVersion.includes("CREATE CATALOG: VERSION '1.2.0' does not match the release version '1.0.0'"), `a catalog VERSION mismatch names both: ${catalogVersion}`);
            const noted = EDITOR_SOURCE.replace(/;\s*$/, " NOTE 'initial release';\n");
            const note = await issuesOf(() => readSource(noted, keys, 'dev', 'target-catalog.sql', { note: 'other' }));
            assertTrue(note.includes("NOTE 'initial release' does not match version.json's note 'other'"), `a NOTE mismatch names both: ${note}`);
            assertEquals((await readSource(noted, keys, 'dev')).model.name, 'editor', 'a NOTE is allowed when version.json has no note');
            const atLatest = EDITOR_SOURCE.replace('TABLEGROUP doc USING SCHEMA $dev:hhs/doc', 'TABLEGROUP doc USING SCHEMA $dev:hhs/doc AT LATEST');
            assertEquals((await readSource(atLatest, keys, 'dev')).model.groups.get('doc')!.schema, '$dev:hhs/doc', 'AT LATEST is the frontier the fresh instance already pins');
            const atSet = await issuesOf(() => readSource(EDITOR_SOURCE.replace('TABLEGROUP doc USING SCHEMA $dev:hhs/doc', 'TABLEGROUP doc USING SCHEMA $dev:hhs/doc AT {v1}'), keys, 'dev'));
            assertTrue(atSet.includes('TABLEGROUP doc: remove AT {v1}'), `AT names a version set: ${atSet}`);
            const atHash = await issuesOf(() => readSource(EDITOR_SOURCE.replace('TABLEGROUP user USING SCHEMA $dev:hhs/user', 'TABLEGROUP user USING SCHEMA $dev:hhs/user AT #abc'), keys, 'dev'));
            assertTrue(atHash.includes('TABLEGROUP user: remove AT #abc'), `AT names a hash: ${atHash}`);
            const by = await issuesOf(() => readSource(`${USER_SCHEMA}\n${DOC_SCHEMA}\n${EDITOR_CATALOG.replace(/;$/, ' BY $alice;')}`, keys, 'dev'));
            assertTrue(by.includes("BY $alice does not match rpack.json's key 'dev'"), `BY names the signer: ${by}`);
            const schemaBy = await issuesOf(() => readSource(EDITOR_SOURCE.replace('CREATE SCHEMA $dev:hhs/doc', 'CREATE SCHEMA $dev:hhs/doc BY $alice'), keys, 'dev'));
            assertTrue(schemaBy.includes("target-catalog.sql:18:1: BY $alice does not match rpack.json's key 'dev'"), `and so does a schema's BY: ${schemaBy}`);
            assertEquals((await readSource(EDITOR_SOURCE.replace('CREATE SCHEMA $dev:hhs/doc', 'CREATE SCHEMA $me:hhs/doc BY $dev'), keys, 'dev')).model.schemas.has('$dev:hhs/doc'), true,
                "$me is rpack.json's key, and a BY that names it is allowed");
            // every name says whose it is, and what the release makes is under rpack.json's key
            const bareSchema = await issuesOf(() => readSource(EDITOR_SOURCE.replace('CREATE SCHEMA $dev:hhs/doc', 'CREATE SCHEMA hhs/doc'), keys, 'dev'));
            assertTrue(bareSchema.includes("The schema name 'hhs/doc' has no key: a name says whose it is"), `a schema with no key is refused: ${bareSchema}`);
            const bareGroup = await issuesOf(() => readSource(EDITOR_SOURCE.replace('TABLEGROUP doc USING SCHEMA $dev:hhs/doc', 'TABLEGROUP doc USING SCHEMA hhs/doc'), keys, 'dev'));
            assertTrue(bareGroup.includes("Unknown schema 'hhs/doc': a schema's name says whose it is, as in $me:hhs/doc (there is $dev:hhs/doc)"), `a group's schema with no key is refused, naming the one there is by its label: ${bareGroup}`);
            const othersSchema = await issuesOf(() => readSource(EDITOR_SOURCE.split('$dev:hhs/doc').join('$alice:hhs/doc'), keys, 'dev'));
            assertTrue(othersSchema.includes("CREATE SCHEMA $alice:hhs/doc: the release creates the schema with rpack.json's key, so its name is under $dev"), `a schema created under another key is refused: ${othersSchema}`);
            const othersCatalog = await issuesOf(() => readSource(EDITOR_SOURCE.replace('CREATE CATALOG $dev:editor', 'CREATE CATALOG $alice:editor'), keys, 'dev'));
            assertTrue(othersCatalog.includes("CREATE CATALOG $alice:editor: the catalog is released with rpack.json's key, so its name is under $dev"), `a catalog under another key is refused: ${othersCatalog}`);
            const nobody = await issuesOf(() => readSource(`${USER_SCHEMA}\n${DOC_SCHEMA}\n${EDITOR_CATALOG.replace(/;$/, ' BY NOBODY;')}`, keys, 'dev'));
            assertTrue(nobody.includes("BY NOBODY does not match rpack.json's key 'dev'"), `BY NOBODY mismatches: ${nobody}`);
            const alter = await issuesOf(() => readSource(`${EDITOR_SOURCE}\nALTER SCHEMA $dev:hhs/doc AS (DROP COLUMN pages.title);`, keys, 'dev'));
            assertTrue(alter.includes('schema $dev:hhs/doc is defined inline in target-catalog.sql'), `ALTER on an inline schema is named: ${alter}`);
            const database = await issuesOf(() => readSource(`${EDITOR_SOURCE}\nCREATE DATABASE app USING CATALOG $dev:editor BY $dev;`, keys, 'dev'));
            assertTrue(database.includes('CREATE DATABASE app does not belong in target-catalog.sql'), `CREATE DATABASE is named: ${database}`);
            const unknown = await issuesOf(() => readSource(EDITOR_SOURCE.replace('CREATE SCHEMA $dev:hhs/doc', 'CREATE SCHEMA $bob:hhs/doc'), keys, 'dev'));
            assertTrue(unknown.includes("$bob names no key here: it is not one of the project's publishers, nor one of yours, nor a key in your keystore"), `an unknown name is refused: ${unknown}`);
            await expectThrows(() => readSource(EDITOR_SOURCE, keys, 'carol'), "rpack.json's key 'carol' is not a key in your keystore, and publishers.json does not say which key it is", 'an unknown release key');
            const notAuthor = await issuesOf(() => readSource(EDITOR_SOURCE, keys, 'alice'));
            assertTrue(notAuthor.includes("CREATE CATALOG $dev:editor: the catalog is released with rpack.json's key, so its name is under $alice"), `the release key is the catalog's author: ${notAuthor}`);

            const { view, close } = await schemaView(vault, DOC_SCHEMA, '$dev:hhs/doc');
            try {
                const views = (name: string) => (name === '$dev:hhs/doc' ? { view } : undefined);
                const named = namerOf({ keys, me: dev.keyId }, 'upgrade-manual.sql');
                const next = readNext('-- reset the title\nALTER SCHEMA $dev:hhs/doc AS (\n  DROP COLUMN pages.title,\n  ADD COLUMN pages.title integer DEFAULT 0\n);\n', views, named);
                const rules = next.rules.get('$dev:hhs/doc')!;
                assertEquals(rules.map((r) => r.rule.rule).join(','), 'drop-column,add-column', 'upgrade-manual rules, in order');
                assertEquals(rules[1]!.where.line, 4, 'each rule knows its line');
                assertEquals(readNext('-- nothing yet\n', views, named).rules.size, 0, 'a blank file has no rules');
                assertEquals(readNext('ALTER SCHEMA $me:hhs/doc AS (DROP COLUMN pages.title);', views, named).rules.get('$dev:hhs/doc')!.length, 1, "$me is the repository's key");

                const wrong = await issuesOf(async () => readNext("ALTER SCHEMA $me:hhs/doc VERSION '2.0.0' AS (DROP COLUMN pages.title);\nALTER SCHEMA $dev:hhs/tags AS (DROP TABLE t);\nINSERT INTO doc.pages (title) VALUES ('x');", views, named));
                assertTrue(wrong.includes('upgrade-manual.sql:1:1: remove VERSION'), `VERSION is refused: ${wrong}`);
                assertTrue(wrong.includes('schema $dev:hhs/tags is not in the release\'s parents'), `an unknown schema is refused: ${wrong}`);
                const bare = await issuesOf(async () => readNext('ALTER SCHEMA hhs/doc AS (DROP COLUMN pages.title);', views, named));
                assertTrue(bare.includes("'hhs/doc' has no key: a name says whose it is, as in $me:hhs/doc"), `a name with no key is refused: ${bare}`);
                assertTrue(wrong.includes('holds only ALTER SCHEMA statements'), `other statements are refused: ${wrong}`);
            } finally {
                await close();
            }
        },
    },
];
