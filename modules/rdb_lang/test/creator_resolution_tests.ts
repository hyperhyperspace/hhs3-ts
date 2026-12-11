import { assertEquals, assertTrue } from "@hhs3/util/dist/test.js";
import { createBasicCrypto, createIdentity, HASH_SHA256, SIGNING_ED25519 } from "@hhs3/crypto";
import { serializePublicKeyToBase64 } from "@hhs3/mvt";

import { createMockRContext } from "../../rdb/test/mock_rcontext.js";

import { bind } from "../src/bind/bind.js";
import { compileCreate } from "../src/compile/create.js";
import { parseStatement } from "../src/syntax/parser.js";
import { createTestBindContext } from "./mock_bind_context.js";
import { createLangEnv } from "./lang_env.js";

const crypto = createBasicCrypto();
const hashSuite = crypto.hash(HASH_SHA256);

const schemaBody = `
  TABLE t (
    name string
  ) ALLOW all IF true
`;

async function bindCreateSchema(sql: string, context: ReturnType<typeof createTestBindContext>) {
    const parsed = parseStatement(sql);
    assertTrue(parsed.ok, `parse should succeed: ${sql}`);
    if (!parsed.ok) throw new Error(parsed.diagnostics[0].message);
    const bound = await bind(parsed.value, context);
    assertTrue(bound.ok, `bind should succeed: ${sql}`);
    if (!bound.ok) throw new Error(bound.diagnostics[0].message);
    assertEquals(bound.value.kind, 'create-schema', 'statement kind');
    if (bound.value.kind !== 'create-schema') throw new Error('expected create-schema');
    return bound.value;
}

async function bindCreateDatabase(sql: string, context: ReturnType<typeof createTestBindContext>) {
    const parsed = parseStatement(sql);
    assertTrue(parsed.ok, `parse should succeed: ${sql}`);
    if (!parsed.ok) throw new Error(parsed.diagnostics[0].message);
    const bound = await bind(parsed.value, context);
    assertTrue(bound.ok, `bind should succeed: ${sql}`);
    if (!bound.ok) throw new Error(bound.diagnostics[0].message);
    assertEquals(bound.value.kind, 'create-database', 'statement kind');
    if (bound.value.kind !== 'create-database') throw new Error('expected create-database');
    return bound.value;
}

// CREATE DATABASE is the statement that takes CREATORS: a schema and a catalog
// are signed by their one author.
function databaseWith(creators: string): string {
    return `CREATE DATABASE app USING CATALOG $me:c CREATORS (${creators});`;
}

// An environment with a catalog `c` for a database to be created from.
async function catalogEnv(vars: NonNullable<Parameters<typeof createLangEnv>[0]>['vars']) {
    const env = await createLangEnv({ vars });
    await env.run(`CREATE SCHEMA $me:s AS (${schemaBody});
        CREATE CATALOG $me:c VERSION '1.0.0' AS (TABLEGROUP g USING SCHEMA $me:s);`);
    return env;
}

export const creatorResolutionTests = {
    title: '[RDB_LANG:CREATORS] Keystore creator resolution',
    tests: [
        {
            name: '[CREATORS01] CREATE SCHEMA BY $admin is signed by that identity, who is the schema\'s author',
            invoke: async () => {
                const ctx = createMockRContext();
                const admin = await createIdentity(SIGNING_ED25519, hashSuite);
                const lang = createTestBindContext(ctx, { admin, me: admin });
                for (const sql of [`CREATE SCHEMA $admin:s AS (${schemaBody});`, `CREATE SCHEMA $admin:s AS (${schemaBody});`]) {
                    const plan = await compileCreate(await bindCreateSchema(sql, lang));
                    assertEquals(plan.kind, 'create-schema', 'create plan kind');
                    if (plan.kind !== 'create-schema') return;
                    assertEquals(plan.payload.author, admin.keyId, 'the signer is the author');
                    assertEquals(plan.payload.authorKey, serializePublicKeyToBase64(admin.publicKey), 'the create carries the author\'s key');
                    assertTrue(plan.payload.signature.length > 0, 'the create is signed');
                }

                const parsed = parseStatement(`CREATE SCHEMA $me:s CREATORS ($admin) AS (${schemaBody});`);
                assertTrue(!parsed.ok && parsed.diagnostics[0].message.includes('takes no CREATORS'), 'CREATORS on CREATE SCHEMA is a parse error');
            },
        },
        {
            name: '[CREATORS02] CREATORS (#prefix) binds via keystore lookup',
            invoke: async () => {
                const admin = await createIdentity(SIGNING_ED25519, hashSuite);
                const env = await catalogEnv({ admin, me: admin });
                const bound = await bindCreateDatabase(databaseWith(`#${admin.keyId.slice(0, 8)}`), env.lang);
                assertEquals(bound.creators[0].keyId, admin.keyId, 'creator keyId');
            },
        },
        {
            name: '[CREATORS03] CREATORS key-id literal binds via keystore lookup',
            invoke: async () => {
                const admin = await createIdentity(SIGNING_ED25519, hashSuite);
                const env = await catalogEnv({ admin, me: admin });
                const bound = await bindCreateDatabase(databaseWith(`'${admin.keyId}'`), env.lang);
                assertEquals(bound.creators[0].keyId, admin.keyId, 'creator keyId');
            },
        },
        {
            name: '[CREATORS04] unknown creator hash prefix fails binding',
            invoke: async () => {
                const admin = await createIdentity(SIGNING_ED25519, hashSuite);
                const env = await catalogEnv({ admin, me: admin });
                const parsed = parseStatement(databaseWith('#deadbeef'));
                assertTrue(parsed.ok, 'parse should succeed');
                if (!parsed.ok) return;
                const bound = await bind(parsed.value, env.lang);
                assertTrue(!bound.ok, 'bind should fail for unknown creator key');
                if (!bound.ok) {
                    assertTrue(bound.diagnostics[0].message.includes('Unknown key'), 'bind diagnostic mentions unknown key');
                }
            },
        },
        {
            name: '[CREATORS05] hash/literal require resolvePublicKey host hook',
            invoke: async () => {
                const admin = await createIdentity(SIGNING_ED25519, hashSuite);
                const env = await catalogEnv({ admin, me: admin });
                const lang = { ...env.lang };
                delete (lang as { resolvePublicKey?: unknown }).resolvePublicKey;

                for (const sql of [databaseWith(`#${admin.keyId.slice(0, 8)}`), databaseWith(`'${admin.keyId}'`)]) {
                    const parsed = parseStatement(sql);
                    assertTrue(parsed.ok, `parse should succeed: ${sql}`);
                    if (!parsed.ok) continue;
                    const bound = await bind(parsed.value, lang);
                    assertTrue(!bound.ok, `bind should fail without resolvePublicKey: ${sql}`);
                    if (!bound.ok) {
                        assertTrue(
                            bound.diagnostics[0].message.includes('requires a keystore host'),
                            'bind diagnostic mentions keystore host requirement',
                        );
                    }
                }
            },
        },
        {
            name: '[CREATORS06] CREATE DATABASE CREATORS ($admin) binds with identity variable',
            invoke: async () => {
                const admin = await createIdentity(SIGNING_ED25519, hashSuite);
                const env = await createLangEnv({ vars: { admin, me: admin } });
                await env.run(`CREATE SCHEMA $admin:s AS (${schemaBody});
                    CREATE CATALOG $me:c VERSION '1.0.0' AS (TABLEGROUP g USING SCHEMA $me:s);`);
                const bound = await bindCreateDatabase('CREATE DATABASE app USING CATALOG $me:c CREATORS ($admin);', env.lang);
                const plan = await compileCreate(bound);
                assertEquals(plan.kind, 'create-database', 'create plan kind');
                if (plan.kind !== 'create-database') return;
                assertEquals(plan.payload.creators![0].keyId, admin.keyId, 'creator keyId');
                assertEquals(plan.payload.creators![0].publicKey, serializePublicKeyToBase64(admin.publicKey), 'creator publicKey');
                assertEquals(plan.payload.catalog, (await env.catalog('c')).getId(), 'the database names its catalog');
            },
        },
        {
            name: '[CREATORS08] CREATE CATALOG is signed by its one author, who alone alters it; it takes no CREATORS',
            invoke: async () => {
                const dev = await createIdentity(SIGNING_ED25519, hashSuite);
                const other = await createIdentity(SIGNING_ED25519, hashSuite);
                const env = await createLangEnv({ vars: { dev, other, me: dev } });
                await env.run(`CREATE SCHEMA $dev:s AS (${schemaBody});
                    CREATE CATALOG $me:c VERSION '1.0.0' AS (TABLEGROUP g USING SCHEMA $me:s);`);
                assertEquals((await env.catalog('c')).getAuthor(), dev.keyId, 'without BY, the selected author signs the catalog');

                await env.run(`CREATE CATALOG $other:c2 VERSION '1.0.0' AS (TABLEGROUP g USING SCHEMA $dev:s);`);
                assertEquals((await env.catalog('c2')).getAuthor(), other.keyId, 'BY before AS names the author');
                await env.run(`CREATE CATALOG $other:c3 VERSION '1.0.0' AS (TABLEGROUP g USING SCHEMA $dev:s);`);
                assertEquals((await env.catalog('c3')).getAuthor(), other.keyId, 'and so does the key in the name');
                const twice = await env.fail(`CREATE CATALOG $other:c6 VERSION '1.0.0' AS (TABLEGROUP g USING SCHEMA $dev:s) BY $dev;`);
                assertTrue(twice.includes('write the key once'), twice);
                await env.run(`CREATE CATALOG $other:c6 VERSION '1.0.0' AS (TABLEGROUP g USING SCHEMA $dev:s) BY $other;`);

                // a key by the start of its id, which needs no label in a keystore
                await env.run(`CREATE CATALOG $other:c7 VERSION '1.0.0' AS (TABLEGROUP g USING SCHEMA #${dev.keyId.slice(0, 10)}:s);`);
                assertEquals((await env.catalog('c7')).getAuthor(), other.keyId, 'a schema named by the id of its key');
                const wrongKey = await env.fail(`CREATE CATALOG $other:c8 VERSION '1.0.0' AS (TABLEGROUP g USING SCHEMA #${other.keyId.slice(0, 10)}:s);`);
                assertTrue(wrongKey.includes(`Unknown schema '#${other.keyId.slice(0, 10)}:s'`) && wrongKey.includes('there is'), wrongKey);

                const parsed = parseStatement(`CREATE CATALOG $me:c4 CREATORS ($dev) VERSION '1.0.0' AS (TABLEGROUP g USING SCHEMA $me:s);`);
                assertTrue(!parsed.ok && parsed.diagnostics[0].message.includes('takes no CREATORS'), 'CREATORS on CREATE CATALOG is a parse error');

                const notMine = await env.fail(`ALTER CATALOG $dev:c2 VERSION '1.1.0' AS (UPDATE SCHEMA $dev:s TO LATEST ON g) BY $dev;`);
                assertTrue(notMine.includes("Unknown catalog '$dev:c2'") && notMine.includes('there is'), notMine);
                const foreign = await env.fail(`ALTER CATALOG $other:c2 VERSION '1.1.0' AS (UPDATE SCHEMA $dev:s TO LATEST ON g) BY $dev;`);
                assertTrue(foreign.includes('the key in the name and the key after BY differ'), foreign);
                // by its id there is no key in the name to sign with, and only the author releases
                const byId = await env.fail(`ALTER CATALOG #${(await env.catalog('c2')).getId()} VERSION '1.1.0' AS (UPDATE SCHEMA $dev:s TO LATEST ON g) BY $dev;`);
                assertTrue(byId.includes("has to be signed by the catalog's author"), byId);
                const unsigned = await env.fail(`CREATE CATALOG $me:c5 VERSION '1.0.0' AS (TABLEGROUP g USING SCHEMA $me:s) BY NOBODY;`);
                assertTrue(unsigned.includes('it cannot be BY NOBODY'), unsigned);
            },
        },
        {
            name: "[CREATORS07] CREATORS (publicKey('<base64>')) binds without a keystore",
            invoke: async () => {
                const admin = await createIdentity(SIGNING_ED25519, hashSuite);
                const other = await createIdentity(SIGNING_ED25519, hashSuite);
                const env = await catalogEnv({ admin, me: admin });
                const lang = { ...env.lang };
                delete (lang as { resolvePublicKey?: unknown }).resolvePublicKey;
                const b64 = serializePublicKeyToBase64(other.publicKey);

                const bound = await bindCreateDatabase(databaseWith(`$admin, publicKey('${b64}')`), lang);
                const fromKey = bound.creators.find((c) => c.keyId === other.keyId);
                assertTrue(fromKey !== undefined, 'keyId derived from the public key');
                assertEquals(serializePublicKeyToBase64(fromKey!.publicKey), b64, 'public key kept verbatim');

                const parsed = parseStatement(databaseWith("$admin, publicKey('not a key')"));
                if (!parsed.ok) throw new Error('parse should succeed');
                const bad = await bind(parsed.value, lang);
                assertTrue(!bad.ok && bad.diagnostics[0].message.includes('not a valid public key'), 'an invalid key is a bind error');
            },
        },
        {
            name: '[CREATORS09] CREATE SCHEMA without BY is signed by the selected author, and fails without one',
            invoke: async () => {
                const ctx = createMockRContext();
                const dev = await createIdentity(SIGNING_ED25519, hashSuite);
                const lang = createTestBindContext(ctx, { dev, me: dev });
                const bound = await bindCreateSchema(`CREATE SCHEMA $me:s AS (${schemaBody});`, lang);
                const plan = await compileCreate(bound);
                if (plan.kind !== 'create-schema') throw new Error('expected create-schema');
                assertEquals(plan.payload.author, dev.keyId, 'the author defaults to the current author');

                const noAuthorLang = createTestBindContext(ctx, {});
                const parsed = parseStatement(`CREATE SCHEMA $me:s AS (${schemaBody});`);
                if (!parsed.ok) throw new Error('parse should succeed');
                const failed = await bind(parsed.value, noAuthorLang);
                assertTrue(!failed.ok && failed.diagnostics[0].message.includes('is signed by the key in its name, and that key cannot sign here'),
                    'CREATE SCHEMA without a selected author fails bind');
            },
        },
    ],
};
