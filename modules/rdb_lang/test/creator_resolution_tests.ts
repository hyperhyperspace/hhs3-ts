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

// A catalog with no groups: the shortest statement that takes CREATORS.
function catalogWith(creators: string): string {
    return `CREATE CATALOG c CREATORS (${creators}) VERSION '1.0.0' AS () BY $admin;`;
}

async function bindCreateCatalog(sql: string, context: ReturnType<typeof createTestBindContext>) {
    const parsed = parseStatement(sql);
    assertTrue(parsed.ok, `parse should succeed: ${sql}`);
    if (!parsed.ok) throw new Error(parsed.diagnostics[0].message);
    const bound = await bind(parsed.value, context);
    assertTrue(bound.ok, `bind should succeed: ${sql}`);
    if (!bound.ok) throw new Error(bound.diagnostics[0].message);
    if (bound.value.kind !== 'create-catalog') throw new Error('expected create-catalog');
    return bound.value;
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
                for (const sql of [`CREATE SCHEMA s BY $admin AS (${schemaBody});`, `CREATE SCHEMA s AS (${schemaBody}) BY $admin;`]) {
                    const plan = await compileCreate(await bindCreateSchema(sql, lang));
                    assertEquals(plan.kind, 'create-schema', 'create plan kind');
                    if (plan.kind !== 'create-schema') return;
                    assertEquals(plan.payload.author, admin.keyId, 'the signer is the author');
                    assertEquals(plan.payload.authorKey, serializePublicKeyToBase64(admin.publicKey), 'the create carries the author\'s key');
                    assertTrue(plan.payload.signature.length > 0, 'the create is signed');
                }

                const parsed = parseStatement(`CREATE SCHEMA s CREATORS ($admin) AS (${schemaBody});`);
                assertTrue(!parsed.ok && parsed.diagnostics[0].message.includes('takes no CREATORS'), 'CREATORS on CREATE SCHEMA is a parse error');
            },
        },
        {
            name: '[CREATORS02] CREATORS (#prefix) binds via keystore lookup',
            invoke: async () => {
                const ctx = createMockRContext();
                const admin = await createIdentity(SIGNING_ED25519, hashSuite);
                const lang = createTestBindContext(ctx, { admin, me: admin });
                const bound = await bindCreateCatalog(catalogWith(`#${admin.keyId.slice(0, 8)}`), lang);
                assertEquals(bound.creators[0].keyId, admin.keyId, 'creator keyId');
            },
        },
        {
            name: '[CREATORS03] CREATORS key-id literal binds via keystore lookup',
            invoke: async () => {
                const ctx = createMockRContext();
                const admin = await createIdentity(SIGNING_ED25519, hashSuite);
                const lang = createTestBindContext(ctx, { admin, me: admin });
                const bound = await bindCreateCatalog(catalogWith(`'${admin.keyId}'`), lang);
                assertEquals(bound.creators[0].keyId, admin.keyId, 'creator keyId');
            },
        },
        {
            name: '[CREATORS04] unknown creator hash prefix fails binding',
            invoke: async () => {
                const ctx = createMockRContext();
                const admin = await createIdentity(SIGNING_ED25519, hashSuite);
                const lang = createTestBindContext(ctx, { admin, me: admin });
                const parsed = parseStatement(catalogWith('#deadbeef'));
                assertTrue(parsed.ok, 'parse should succeed');
                if (!parsed.ok) return;
                const bound = await bind(parsed.value, lang);
                assertTrue(!bound.ok, 'bind should fail for unknown creator key');
                if (!bound.ok) {
                    assertTrue(bound.diagnostics[0].message.includes('Unknown key'), 'bind diagnostic mentions unknown key');
                }
            },
        },
        {
            name: '[CREATORS05] hash/literal require resolvePublicKey host hook',
            invoke: async () => {
                const ctx = createMockRContext();
                const admin = await createIdentity(SIGNING_ED25519, hashSuite);
                const lang = createTestBindContext(ctx, { admin, me: admin });
                delete (lang as { resolvePublicKey?: unknown }).resolvePublicKey;

                for (const sql of [catalogWith(`#${admin.keyId.slice(0, 8)}`), catalogWith(`'${admin.keyId}'`)]) {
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
                await env.run(`CREATE SCHEMA s BY $admin AS (${schemaBody});
                    CREATE CATALOG c VERSION '1.0.0' AS (TABLEGROUP g USING SCHEMA s);`);
                const bound = await bindCreateDatabase('CREATE DATABASE app USING CATALOG c CREATORS ($admin);', env.lang);
                const plan = await compileCreate(bound);
                assertEquals(plan.kind, 'create-database', 'create plan kind');
                if (plan.kind !== 'create-database') return;
                assertEquals(plan.payload.creators![0].keyId, admin.keyId, 'creator keyId');
                assertEquals(plan.payload.creators![0].publicKey, serializePublicKeyToBase64(admin.publicKey), 'creator publicKey');
                assertEquals(plan.payload.catalog, (await env.catalog('c')).getId(), 'the database names its catalog');
            },
        },
        {
            name: '[CREATORS08] CREATE CATALOG defaults CREATORS to its author, who must be one of them',
            invoke: async () => {
                const dev = await createIdentity(SIGNING_ED25519, hashSuite);
                const other = await createIdentity(SIGNING_ED25519, hashSuite);
                const env = await createLangEnv({ vars: { dev, other, me: dev } });
                await env.run(`CREATE SCHEMA s BY $dev AS (${schemaBody});
                    CREATE CATALOG c VERSION '1.0.0' AS (TABLEGROUP g USING SCHEMA s);`);
                assertEquals(JSON.stringify((await env.catalog('c')).getCreators().map((c) => c.keyId)), JSON.stringify([dev.keyId]),
                    'the author is the default creator');

                const b64 = serializePublicKeyToBase64(other.publicKey);
                const message = await env.fail(`CREATE CATALOG c2 CREATORS (publicKey('${b64}')) VERSION '1.0.0' AS (TABLEGROUP g USING SCHEMA s) BY $dev;`);
                assertTrue(message.includes('must be one of its CREATORS'), message);
                const unsigned = await env.fail(`CREATE CATALOG c3 VERSION '1.0.0' AS (TABLEGROUP g USING SCHEMA s) BY NOBODY;`);
                assertTrue(unsigned.includes('requires an author'), unsigned);
            },
        },
        {
            name: "[CREATORS07] CREATORS (publicKey('<base64>')) binds without a keystore",
            invoke: async () => {
                const ctx = createMockRContext();
                const admin = await createIdentity(SIGNING_ED25519, hashSuite);
                const other = await createIdentity(SIGNING_ED25519, hashSuite);
                const lang = createTestBindContext(ctx, { admin, me: admin });
                delete (lang as { resolvePublicKey?: unknown }).resolvePublicKey;
                const b64 = serializePublicKeyToBase64(other.publicKey);

                const bound = await bindCreateCatalog(catalogWith(`$admin, publicKey('${b64}')`), lang);
                const fromKey = bound.creators.find((c) => c.keyId === other.keyId);
                assertTrue(fromKey !== undefined, 'keyId derived from the public key');
                assertEquals(serializePublicKeyToBase64(fromKey!.publicKey), b64, 'public key kept verbatim');

                const parsed = parseStatement(catalogWith("$admin, publicKey('not a key')"));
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
                const bound = await bindCreateSchema(`CREATE SCHEMA s AS (${schemaBody});`, lang);
                const plan = await compileCreate(bound);
                if (plan.kind !== 'create-schema') throw new Error('expected create-schema');
                assertEquals(plan.payload.author, dev.keyId, 'the author defaults to the current author');

                const noAuthorLang = createTestBindContext(ctx, {});
                const parsed = parseStatement(`CREATE SCHEMA s AS (${schemaBody});`);
                if (!parsed.ok) throw new Error('parse should succeed');
                const failed = await bind(parsed.value, noAuthorLang);
                assertTrue(!failed.ok && failed.diagnostics[0].message.includes('CREATE SCHEMA requires an author identity'),
                    'CREATE SCHEMA without a selected author fails bind');
            },
        },
    ],
};
