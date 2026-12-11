import { assertEquals, assertTrue } from "@hhs3/util/dist/test.js";
import { createBasicCrypto, createIdentity, HASH_SHA256, SIGNING_ED25519, type OwnIdentity } from "@hhs3/crypto";
import { json } from "@hhs3/json";
import { serializePublicKeyToBase64 } from "@hhs3/mvt";
import {
    RCatalogImpl, RDbImpl, RSchemaImpl, catalogGroupHash, normalizeDecimal, usersSchemaTables, validateRSchemaPayloadFormat,
    type CatalogGroupDef, type CmpOp, type ColumnDef, type ColumnType, type MigrationRule, type Operand, type OpTag, type Predicate,
    type SchemaUpdatePayload, type TableDef, type Where, type WhereLeaf,
} from "@hhs3/rdb";

import { createMockRContext } from "../../rdb/test/mock_rcontext.js";

import { bind } from "../src/bind/bind.js";
import { compileCreate } from "../src/compile/create.js";
import { compileMigrationRules } from "../src/compile/ddl.js";
import { columnSetFromTableDef, type ColumnsOf } from "../src/compile/rule_scope.js";
import { renderOp, type RenderOptions } from "../src/reverse/render.js";
import { parseStatement } from "../src/syntax/parser.js";
import type { AstStatement } from "../src/syntax/ast.js";
import { createTestBindContext, type TestBindContext } from "./mock_bind_context.js";
import { createLangEnv } from "./lang_env.js";

// Lossless rendering: for every valid payload p, compile(parse(render(p))) == p.
// Text is replayed with no keystore, as a full-profile dump must be.

const hashSuite = createBasicCrypto().hash(HASH_SHA256);

function keystorelessContext(context?: TestBindContext) {
    const lang = context ?? createTestBindContext(createMockRContext(), {});
    delete (lang as { resolvePublicKey?: unknown }).resolvePublicKey;
    return lang;
}

function parseOrThrow(text: string): AstStatement {
    const parsed = parseStatement(text);
    if (!parsed.ok) throw new Error(`parse failed: ${parsed.diagnostics.map((d) => d.message).join('; ')}`);
    return parsed.value;
}

async function recompileCreate(text: string, context?: TestBindContext): Promise<json.Literal> {
    const bound = await bind(parseOrThrow(text), keystorelessContext(context));
    if (!bound.ok) throw new Error(`bind failed: ${bound.diagnostics.map((d) => d.message).join('; ')}`);
    const kind = bound.value.kind;
    if (kind !== 'create-database' && kind !== 'create-schema' && kind !== 'create-catalog') {
        throw new Error(`expected a CREATE statement, got ${kind}`);
    }
    return (await compileCreate(bound.value)).payload as unknown as json.Literal;
}

function sameOrExplain(what: string, text: string, original: unknown, back: unknown): void {
    const a = json.toStringNormalized(original as json.Literal);
    const b = json.toStringNormalized(back as json.Literal);
    if (a !== b) {
        throw new Error(`${what}: round trip changed the payload\n--- rendered ---\n${text}\n--- original ---\n${a}\n--- recompiled ---\n${b}`);
    }
}

async function assertCreateRoundTrip(payload: unknown, what: string, context?: TestBindContext, options?: RenderOptions): Promise<string> {
    const text = renderOp(payload as json.Literal, options);
    let back: json.Literal;
    try {
        back = await recompileCreate(text, context);
    } catch (e) {
        throw new Error(`${what}: ${e instanceof Error ? e.message : String(e)}\n--- rendered ---\n${text}`);
    }
    sameOrExplain(what, text, payload, back);
    return text;
}

function columnsOfDefs(defs: TableDef[]): ColumnsOf {
    const map = new Map(defs.map((d) => [d.name, columnSetFromTableDef(d)]));
    return (ref) => (ref.includes('.') ? undefined : map.get(ref));
}

async function newIdentity(): Promise<OwnIdentity> {
    return createIdentity(SIGNING_ED25519, hashSuite);
}

// A context that holds `signer`, to recompile a statement it signed.
function contextOf(signer: OwnIdentity): TestBindContext {
    return createTestBindContext(createMockRContext(), { signer });
}

// ---- fixtures ----

const eq = (left: Operand, right: Operand): Predicate => ({ p: 'cmp', cmp: 'eq', left, right });
const col = (c: string): Operand => ({ col: c });
const lit = (v: json.Literal): Operand => ({ lit: v });

function kitchenSinkTables(): TableDef[] {
    return [
        {
            name: 'table',
            columns: {
                identity: { type: 'identity', pub: true, readonly: true },
                length: { type: 'integer', pub: true, readonly: true, constraints: { min: '-10', max: '100' }, default: -3 },
                escape: { type: 'string', pub: true, readonly: true, constraints: { maxLength: 16 } },
                price: { type: 'decimal', readonly: true, constraints: { scale: 2 } },
                amount: { type: 'decimal', nullable: true, constraints: { precision: 10, scale: 3, min: '-1.500', max: '99.000' } },
                ratio: { type: 'float', default: -1.5e-7 },
                big: { type: 'bigint', readonly: true, default: '-123456789012345678901' },
                blob: { type: 'bytes', constraints: { maxLength: 8 }, default: 'AAEC' },
                doc: { type: 'json', default: { tags: ["it's", 'a\nb'], seq: [0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11], nested: [1, [-2.5, true]] } },
                flag: { type: 'boolean', pub: true, readonly: true, default: false },
                owner: { type: 'string', readonly: true, default: "it's $5 -- /* ok */" },
            },
            fks: { owner: 'items', escape: 'users.identities' },
            concurrentDeletes: false,
            restrictions: [
                {
                    on: 'insert',
                    rule: {
                        p: 'and',
                        args: [
                            { p: 'or', args: [eq(col('identity'), lit('$author')), eq(col('rowAuthor'), lit('$author'))] },
                            { p: 'and', args: [
                                { p: 'cmp', cmp: 'le', left: { fn: 'add', args: [col('length'), { fn: 'mul', args: [lit(2), lit(-3)] }] }, right: lit(-1) },
                                { p: 'cmp', cmp: 'lt', left: { fn: 'len', args: [col('escape')] }, right: { fn: 'sub', args: [col('length'), { fn: 'sub', args: [lit(1), lit(2)] }] } },
                            ] },
                            { p: 'like', value: col('escape'), pattern: lit("100\\% it's_\\\\") },
                            { p: 'exists', table: 'table', where: { identity: '$row.identity', flag: true } },
                        ],
                    },
                },
                {
                    on: 'update',
                    rule: {
                        p: 'or',
                        args: [
                            { p: 'cmp', cmp: 'ge', left: { fn: 'mul', args: [{ fn: 'add', args: [col('price'), lit('1.50')] }, lit('2.00')] }, right: lit('0.00') },
                            { p: 'or', args: [
                                { p: 'cmp', cmp: 'gt', left: col('big'), right: lit('99999999999999999999') },
                                { p: 'like', value: col('owner'), pattern: col('escape') },
                            ] },
                            { p: 'exists', table: 'users.identities', where: { keyId: '$author' } },
                            { p: 'false' },
                        ],
                    },
                },
                { on: 'delete', rule: { p: 'true' } },
            ],
        },
        {
            name: 'items',
            columns: {
                keyId: { type: 'string', pub: true, readonly: true },
                publicKey: { type: 'string', pub: true, readonly: true },
                note: { type: 'string', nullable: true, pub: true },
            },
            idProvider: { keyIdColumn: 'publicKey', publicKeyColumn: 'keyId' },
            concurrentDeletes: true,
            restrictions: [{ on: 'all', rule: { p: 'exists', table: 'table', where: { escape: '$row.keyId', identity: '$author', length: -3 } } }],
        },
        {
            name: 'identities',
            columns: { keyId: { type: 'string', pub: true, readonly: true } },
            restrictions: [
                // same bare name as the cross-group target: the renderer must alias it
                { on: 'insert', rule: { p: 'exists', table: 'users.identities', where: { keyId: '$row.keyId' } } },
            ],
        },
    ];
}

// ---- random generator of valid-leaning schemas (invalid ones are skipped) ----

function mulberry32(seed: number): () => number {
    let s = seed;
    return () => {
        s = (s + 0x6D2B79F5) | 0;
        let t = Math.imul(s ^ (s >>> 15), 1 | s);
        t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
        return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
    };
}

type Rng = () => number;
const pick = <T>(r: Rng, xs: readonly T[]): T => xs[Math.floor(r() * xs.length)];
const shuffle = <T>(r: Rng, xs: readonly T[]): T[] => {
    const out = [...xs];
    for (let i = out.length - 1; i > 0; i--) {
        const j = Math.floor(r() * (i + 1));
        [out[i], out[j]] = [out[j], out[i]];
    }
    return out;
};

// Names include C-SQL keywords and contextual words, so quoting is exercised.
const TABLE_NAMES = ['items', 'caps', 'table', 'identity', 't', 'order', 'users', 'identities'];
const COLUMN_NAMES = ['name', 'qty', 'price', 'amount', 'flag', 'identity', 'length', 'escape', 'label', 'note',
    'limit', 'string', 'json', 'all', 'hash', 'algorithm', 'value', 'true', 'null'];
const TYPES: ColumnType[] = ['string', 'integer', 'float', 'boolean', 'bigint', 'decimal', 'bytes', 'identity', 'json'];
const STRINGS = ['abc', "it's", 'a--b', '/* x */', 'line\nbreak', 'back\\slash', 'dir\\new', '', 'Ünïcode ✓', 'x"y', '50%'];
const LIKE_PATTERNS = ['a%', '_b%', '100\\%', 'x\\\\y', "it's%", '%', '', '_', '%\\_%'];
const ORDERED: ColumnType[] = ['integer', 'float', 'string', 'bigint', 'decimal'];
const COMPARABLE: ColumnType[] = ['string', 'integer', 'float', 'boolean', 'bigint', 'decimal', 'bytes', 'identity'];
const CMP_OPS: CmpOp[] = ['eq', 'ne', 'lt', 'le', 'gt', 'ge'];

function randomLiteral(r: Rng, type: ColumnType, scale = 2): json.Literal {
    switch (type) {
        case 'string': return pick(r, STRINGS);
        case 'integer': return Math.floor(r() * 101) - 50;
        case 'float': return pick(r, [0.5, -2.25, 1.5e-7, 3.75, -1e-9, 1234.5]);
        case 'boolean': return r() < 0.5;
        case 'bigint': return pick(r, ['0', '-5', '123456789012345678901', '42']);
        case 'decimal': return normalizeDecimal(((Math.floor(r() * 2000) - 1000) / 10 ** scale).toFixed(scale), scale)!;
        case 'bytes': return pick(r, ['AAEC', 'AQID', 'SGk=']);
        case 'identity': return pick(r, ['keyhash1', 'abcDEF123']);
        case 'json': return pick<json.Literal>(r, [
            [1, 2, 3], 7, true, [[1], [-2.5]], [], -0.5, 'top-level string', {},
            { tags: ["it's", 'a"b', 'back\\slash', 'line\nbreak\ttab'], nested: { n: -1.5e-7, ok: false } },
            [0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11], [{ k: 'v' }, 'x', 1],
        ]);
    }
}

function randomColumn(r: Rng): ColumnDef {
    const type = pick(r, TYPES);
    const def: ColumnDef = { type };
    let scale = 2;
    if (type === 'decimal') {
        scale = pick(r, [0, 2, 3]);
        const precision = pick(r, [undefined, 6, 10]);
        def.constraints = precision === undefined ? { scale } : { precision, scale };
    } else if ((type === 'string' || type === 'bytes') && r() < 0.3) {
        def.constraints = { maxLength: 16 };
    } else if (type === 'integer' && r() < 0.3) {
        def.constraints = { min: '-100', max: '100' };
    }
    if (r() < 0.3) def.nullable = true;
    if (r() < 0.6) def.pub = true;
    if (r() < 0.7) def.readonly = true;
    if (r() < 0.3) def.default = randomLiteral(r, type, scale);
    return def;
}

type GenScope = { table: TableDef; tables: TableDef[] };

function readonlyCols(scope: GenScope, type: ColumnType): string[] {
    const cols = Object.entries(scope.table.columns).filter(([, d]) => d.readonly && d.type === type).map(([n]) => n);
    return type === 'string' ? [...cols, 'rowAuthor'] : cols;
}

function scaleOf(def: ColumnDef | undefined): number {
    return def?.constraints?.scale ?? 2;
}

function randomOperand(r: Rng, scope: GenScope, type: ColumnType, depth: number): Operand {
    if ((type === 'integer' || type === 'bigint' || type === 'decimal') && depth < 2 && r() < 0.25) {
        return { fn: pick(r, ['add', 'sub', 'mul'] as const), args: [randomOperand(r, scope, type, depth + 1), randomOperand(r, scope, type, depth + 1)] };
    }
    if (type === 'integer' && depth < 2 && r() < 0.15) return { fn: 'len', args: [randomOperand(r, scope, 'string', depth + 1)] };
    const cols = readonlyCols(scope, type);
    if (cols.length > 0 && r() < 0.6) return { col: pick(r, cols) };
    if ((type === 'identity' || type === 'string') && r() < 0.3) return { lit: '$author' };
    return { lit: randomLiteral(r, type) };
}

// A value a field of `target` can take in a where leaf: $author, a column of
// the gated row of the same type, or a literal.
function randomWhereValue(r: Rng, scope: GenScope, def: ColumnDef): json.Literal {
    const rowCols = readonlyCols(scope, def.type).filter((c) => c !== 'rowAuthor');
    const roll = r();
    if ((def.type === 'string' || def.type === 'identity') && roll < 0.3) return '$author';
    if (rowCols.length > 0 && roll < 0.6) return `$row.${pick(r, rowCols)}`;
    return randomLiteral(r, def.type, scaleOf(def));
}

function randomLeaf(r: Rng, scope: GenScope, target: TableDef): WhereLeaf {
    const pubCols = Object.entries(target.columns).filter(([, d]) => d.pub).map(([n]) => n);
    const fields = shuffle(r, pubCols).slice(0, 1 + Math.floor(r() * 2));
    if (fields.length === 0) return { rowAuthor: '$author' };
    const leaf: WhereLeaf = {};
    for (const field of fields) leaf[field] = randomWhereValue(r, scope, target.columns[field]);
    return leaf;
}

// A group of a where tree: an `$or` (sometimes the one-column list IN stands
// for), or an `$and`, which holds at most one leaf.
function randomWhereGroup(r: Rng, scope: GenScope, target: TableDef, depth: number): Where {
    const member = (): Where => depth < 2 && r() < 0.3 ? randomWhereGroup(r, scope, target, depth + 1) : randomLeaf(r, scope, target);
    if (r() < 0.6) {
        const pubCols = Object.entries(target.columns).filter(([, d]) => d.pub).map(([n]) => n);
        if (pubCols.length > 0 && r() < 0.5) {
            const column = pick(r, pubCols);
            return { $or: Array.from({ length: 2 + Math.floor(r() * 2) }, () => ({ [column]: randomWhereValue(r, scope, target.columns[column]) })) };
        }
        return { $or: Array.from({ length: 2 + Math.floor(r() * 2) }, member) };
    }
    const groups = Array.from({ length: 1 + Math.floor(r() * 2) }, () => randomWhereGroup(r, scope, target, depth + 1));
    if (groups.length > 1 && r() < 0.3) return { $and: groups };
    const members: Where[] = [...groups];
    members.splice(Math.floor(r() * (members.length + 1)), 0, randomLeaf(r, scope, target));
    return { $and: members };
}

function randomExists(r: Rng, scope: GenScope): Predicate {
    if (r() < 0.15) return { p: 'exists', table: 'users.identities', where: { keyId: '$author' } };
    const target = pick(r, scope.tables);
    const where = r() < 0.35 ? randomWhereGroup(r, scope, target, 0) : randomLeaf(r, scope, target);
    return { p: 'exists', table: target.name, where };
}

function randomPredicate(r: Rng, scope: GenScope, depth: number): Predicate {
    const roll = r();
    if (depth < 3 && roll < 0.3) {
        const n = 2 + Math.floor(r() * 2);
        return { p: r() < 0.5 ? 'and' : 'or', args: Array.from({ length: n }, () => randomPredicate(r, scope, depth + 1)) };
    }
    if (roll < 0.55) {
        const type = pick(r, COMPARABLE);
        const cmp = pick(r, ORDERED.includes(type) ? CMP_OPS : ['eq', 'ne'] as CmpOp[]);
        return { p: 'cmp', cmp, left: randomOperand(r, scope, type, 0), right: randomOperand(r, scope, type, 0) };
    }
    if (roll < 0.7) {
        const strCols = readonlyCols(scope, 'string');
        return {
            p: 'like',
            value: r() < 0.7 ? { col: pick(r, strCols) } : { lit: pick(r, STRINGS) },
            pattern: r() < 0.2 ? { col: pick(r, strCols) } : { lit: pick(r, LIKE_PATTERNS) },
        };
    }
    if (roll < 0.9) return randomExists(r, scope);
    return { p: r() < 0.5 ? 'true' : 'false' };
}

function randomTables(r: Rng): TableDef[] {
    const names = shuffle(r, TABLE_NAMES).slice(0, 1 + Math.floor(r() * 3));
    const tables: TableDef[] = names.map((name) => {
        const columns: { [c: string]: ColumnDef } = {};
        for (const c of shuffle(r, COLUMN_NAMES).slice(0, 1 + Math.floor(r() * 5))) columns[c] = randomColumn(r);
        return { name, columns };
    });
    for (const table of tables) {
        const cols = Object.keys(table.columns);
        if (r() < 0.3) table.fks = { [pick(r, cols)]: r() < 0.7 ? pick(r, tables).name : 'users.identities' };
        if (r() < 0.3) table.concurrentDeletes = r() < 0.5;
        const ops: OpTag[] = r() < 0.2 ? ['all'] : (['insert', 'update', 'delete'] as OpTag[]).filter(() => r() < 0.5);
        if (ops.length > 0) table.restrictions = ops.map((on) => ({ on, rule: randomPredicate(r, { table, tables }, 0) }));
    }
    return tables;
}

export const roundTripTests = {
    title: '[RDB_LANG:ROUNDTRIP] Lossless render / parse / compile',
    tests: [
        {
            name: '[RT01] kitchen-sink CREATE SCHEMA $me:round-trips (keywords, arithmetic, LIKE escapes, EXISTS aliasing, decimal(*, s))',
            invoke: async () => {
                const admin = await newIdentity();
                const payload = await RSchemaImpl.create({
                    name: 'table', author: admin, tables: kitchenSinkTables(), hashAlgorithm: 'sha256',
                });
                const valid = validateRSchemaPayloadFormat(payload as unknown as json.Literal);
                assertTrue(valid.valid, `fixture must be valid: ${JSON.stringify(valid)}`);
                const text = await assertCreateRoundTrip(payload, 'kitchen sink', contextOf(admin));
                assertTrue(text.includes('decimal(*, 2)'), 'precision-less decimal renders with *');
                assertTrue(text.includes(`CREATE SCHEMA #${admin.keyId}:`) && !text.includes(' BY '), 'the author renders as the key of the name, and there is no BY');
                assertTrue(text.includes("HASH ALGORITHM 'sha256'"), 'hash algorithm renders');
                assertTrue(text.includes('EXISTS (users.identities AS i WHERE i.keyId = identities.keyId)'), 'same-named cross-group EXISTS is aliased');
            },
        },
        {
            name: '[RT02] the Users schema round-trips',
            invoke: async () => {
                const admin = await newIdentity();
                const payload = await RSchemaImpl.create({ name: 'users_schema', author: admin, tables: usersSchemaTables() });
                const text = await assertCreateRoundTrip(payload, 'users schema', contextOf(admin));
                assertTrue(text.includes('"identity" string'), 'endpoints.identity is quoted');
            },
        },
        {
            name: '[RT03] generated CREATE SCHEMA payloads round-trip',
            invoke: async () => {
                const admin = await newIdentity();
                // Each construct must show up in some valid case, or the generator has drifted.
                const constructs: { [name: string]: RegExp } = {
                    'ALLOW rule': /\bALLOW (insert|update|delete|all) IF /, 'nested group': /\(\(|AND \(|OR \(/,
                    'arithmetic': / [+*-] /, 'length()': /length\(/, 'LIKE': / LIKE /, 'EXISTS': /EXISTS \(/,
                    'EXISTS alias': /EXISTS \(\S+ AS /, 'cross-group EXISTS': /EXISTS \(users\.identities/,
                    'IN list': /WHERE [^;]* IN \(/, 'OR in a filter': /EXISTS \([^;()]* OR /,
                    'group in a filter': /EXISTS \([^;()]* (AND|OR) \(/,
                    '$row correlation': /WHERE [^;]*= "?[a-z]+"?\."?[a-z]+"?/, 'quoted identifier': /"[a-z]+"/,
                    'decimal(*, s)': /decimal\(\*, /, 'decimal(p, s)': /decimal\(\d+, /, 'negative literal': /[=<>] -\d/,
                    'FK': /REFERENCES/, 'CONCURRENT DELETES': /CONCURRENT DELETES/,
                    'JSON literal': /DEFAULT JSON '/, 'JSON where-value': /= JSON '/,
                };
                const seen = new Set<string>();
                let checked = 0;
                const iterations = 300;
                for (let seed = 1; seed <= iterations; seed++) {
                    const payload = await RSchemaImpl.create({ name: 's', author: admin, tables: randomTables(mulberry32(seed)) });
                    if (!validateRSchemaPayloadFormat(payload as unknown as json.Literal).valid) continue;
                    const text = await assertCreateRoundTrip(payload, `seed ${seed}`, contextOf(admin));
                    for (const [name, re] of Object.entries(constructs)) if (re.test(text)) seen.add(name);
                    checked += 1;
                }
                assertTrue(checked >= iterations / 2, `most generated schemas should be valid (checked ${checked} of ${iterations})`);
                const missing = Object.keys(constructs).filter((name) => !seen.has(name));
                assertEquals(missing.join(', '), '', 'every construct is exercised by some generated case');
            },
        },
        {
            name: '[RT04] CREATE DATABASE round-trips (keyword name, seed, public-key creators, params, hash algorithm)',
            invoke: async () => {
                const admin = await newIdentity();
                const env = await createLangEnv({ vars: { admin, me: admin } });
                await env.run(`
                    CREATE SCHEMA $admin:s AS (TABLE t (who identity, n integer) ALLOW all IF true);
                    CREATE CATALOG $me:c VERSION '1.0.0' PARAMS (:owner identity, :limit integer) AS (
                      TABLEGROUP g USING SCHEMA $me:s WITH ROWS (t (who = :owner, n = :limit))
                    );
                `);
                const catalog = await env.catalog('c');
                const payload = await RDbImpl.create({
                    seed: "seed 'x'", name: 'order', creators: [admin], hashAlgorithm: 'sha256',
                    catalog: catalog.getId(), release: catalog.getId(),
                    params: {
                        owner: { identity: { keyId: admin.keyId, publicKey: serializePublicKeyToBase64(admin.publicKey) } },
                        limit: { value: 7 },
                    },
                });
                const text = await assertCreateRoundTrip(payload, 'database', env.lang);
                assertTrue(text.startsWith(`CREATE DATABASE "order" USING CATALOG #${catalog.getId()} AT {#${catalog.getId()}}`),
                    'keyword database name is quoted; catalog and release render by hash');
                assertTrue(text.includes('WITH PARAMS (:limit = 7, :owner = publicKey('), 'params render sorted, identities as public keys');
            },
        },
        {
            name: '[RT05] ALTER SCHEMA $me:round-trips its rules and NOTE',
            invoke: async () => {
                const base = kitchenSinkTables();
                const added: TableDef = {
                    name: 'limit',
                    columns: { value: { type: 'decimal', readonly: true, constraints: { scale: 4 } } },
                    restrictions: [{ on: 'all', rule: { p: 'cmp', cmp: 'gt', left: col('value'), right: lit('0.0000') } }],
                };
                const migration: MigrationRule[] = [
                    { rule: 'add-table', def: added },
                    { rule: 'add-column', table: 'items', column: 'json', def: { type: 'json', nullable: true, default: [-1] } },
                    { rule: 'drop-column', table: 'table', column: 'identity' },
                    { rule: 'set-concurrent-deletes', table: 'table', value: true },
                    { rule: 'set-fks', table: 'table', fks: { owner: 'limit' } },
                    { rule: 'set-restrictions', table: 'items', restrictions: [
                        { on: 'insert', rule: { p: 'or', args: [{ p: 'and', args: [eq(col('keyId'), lit('$author')), { p: 'true' }] }, { p: 'like', value: col('note'), pattern: lit('a\\_b%') }] } },
                    ] },
                    { rule: 'drop-table', table: 'identities' },
                ];
                const payload: SchemaUpdatePayload = {
                    action: 'schema-update', version: '2.0.0', migration, note: "v2: it's -- fine", author: 'AUTHORKEY', authorKey: 'KEY', signature: 'SIG',
                };
                const text = renderOp(payload as unknown as json.Literal, { schemaRef: 'SCHEMAREF' });
                const ast = parseOrThrow(text);
                if (ast.kind !== 'alter-schema') throw new Error(`expected alter-schema, got ${ast.kind}`);
                assertEquals(ast.note, payload.note, 'NOTE round-trips');
                assertEquals(ast.version, payload.version, 'VERSION round-trips');
                const rules = compileMigrationRules(ast.rules, columnsOfDefs([...base, added]));
                sameOrExplain('alter schema', text, migration, rules);
            },
        },
        {
            name: '[RT06] CREATE CATALOG $me:round-trips (gates, identity provider, bindings, param rows, keyword names, seed)',
            invoke: async () => {
                const dev = await newIdentity();
                const env = await createLangEnv({ vars: { dev, me: dev } });
                await env.run(`
                    CREATE SCHEMA $dev:users_schema AS (
                      TABLE identities (keyId string PUB READONLY, publicKey string PUB READONLY) IDENTITY PROVIDER ALLOW insert IF true,
                      TABLE caps (label string PUB READONLY, grantee identity PUB READONLY) ALLOW all IF true
                    );
                    CREATE SCHEMA $dev:app_schema AS (
                      TABLE items (keyId identity PUB READONLY, flag boolean PUB READONLY, memo string NULL) ALLOW all IF true
                    );
                `);
                const users = await env.schema('users_schema');
                const app = await env.schema('app_schema');
                const usersDef: CatalogGroupDef = {
                    name: 'users', seedSource: 'rdb', schemaRef: users.getId(), schemaVersion: json.toSet([users.getId()]),
                    idProvider: 'identities',
                    initialRows: {
                        identities: [{ values: {}, params: { keyId: { param: 'owner' }, publicKey: { param: 'owner', fn: 'publicKey' } } }],
                        caps: [{ values: { label: "it's" }, params: { grantee: { param: 'owner' } } }],
                    },
                };
                const canDeploy: Predicate = {
                    p: 'or',
                    args: [
                        { p: 'exists', table: 'items', where: { keyId: '$author', flag: true } },
                        { p: 'exists', table: 'users.caps', where: { label: "it's", grantee: '$author' } },
                    ],
                };
                const canObserve: { [binding: string]: Predicate } = {
                    users: { p: 'and', args: [{ p: 'and', args: [{ p: 'exists', table: 'users.caps', where: { grantee: '$author' } }, { p: 'true' }] }, { p: 'false' }] },
                };
                const identityDef: CatalogGroupDef = {
                    name: 'identity', seedSource: 'rdb', schemaRef: app.getId(), schemaVersion: json.toSet([app.getId()]),
                    bindings: { users: catalogGroupHash(usersDef) }, idProvider: 'users.identities', canDeploy, canObserve,
                };
                const payload = await RCatalogImpl.create({
                    name: 'order', author: dev, version: '1.0.0', note: "first -- it's",
                    add: [usersDef, identityDef], params: [{ name: 'owner', type: 'identity' }], seed: 'catalog seed',
                });
                const text = await assertCreateRoundTrip(payload, 'catalog', env.lang, {
                    resolveSchemaName: (id) => (id === users.getId() ? 'users_schema' : id === app.getId() ? 'app_schema' : undefined),
                });
                assertTrue(text.startsWith(`CREATE CATALOG #${dev.keyId}:order `), 'a keyword is a plain path after a key');
                assertTrue(text.includes('TABLEGROUP "identity" USING SCHEMA'), 'keyword group name is quoted');
                assertTrue(text.includes('BIND users => users'), 'the binding names the definition');
                assertTrue(text.includes('ALLOW DEPLOY IF'), 'the deploy gate renders');
                assertTrue(text.includes('publicKey=publicKey(:owner)'), 'param rows render as :param slots');
            },
        },
        {
            name: '[RT07] CREATE CATALOG with FILES round-trips; BIND renders only when the alias is not the group name',
            invoke: async () => {
                const dev = await newIdentity();
                const env = await createLangEnv({ vars: { dev, me: dev } });
                await env.run(`
                    CREATE SCHEMA $dev:users_schema AS (
                      TABLE identities (keyId string PUB READONLY, publicKey string PUB READONLY) IDENTITY PROVIDER ALLOW insert IF true,
                      TABLE caps (label string PUB READONLY, grantee identity PUB READONLY) ALLOW all IF true
                    );
                `);
                const users = await env.schema('users_schema');
                const usersDef: CatalogGroupDef = {
                    name: 'users', seedSource: 'rdb', schemaRef: users.getId(), schemaVersion: json.toSet([users.getId()]),
                    idProvider: 'identities',
                };
                const usersHash = catalogGroupHash(usersDef);
                const writers: Predicate = {
                    p: 'or',
                    args: [
                        { p: 'exists', table: 'users.caps', where: { label: "it's", grantee: '$author' } },
                        { p: 'false' },
                    ],
                };
                const payload = await RCatalogImpl.create({
                    name: 'app', author: dev, version: '1.0.0',
                    add: [usersDef],
                    files: [
                        { name: 'media', bindings: { users: usersHash }, idProvider: 'users.identities', canWrite: writers },
                        { name: 'files', bindings: { u: usersHash }, idProvider: 'u.identities', canWrite: { p: 'exists', table: 'u.caps', where: { grantee: '$author' } } },
                        { name: 'open', bindings: { users: usersHash }, idProvider: 'users.identities', canWrite: { p: 'true' } },
                    ],
                });
                const text = await assertCreateRoundTrip(payload, 'catalog with FILES', env.lang, {
                    resolveSchemaName: (id) => (id === users.getId() ? 'users_schema' : undefined),
                });
                assertTrue(text.includes('FILES media\n    USING IDENTITIES users.identities'), 'no BIND when the alias is the group name');
                assertTrue(text.includes('FILES files\n    BIND u => users\n    USING IDENTITIES u.identities'), 'BIND for another alias; files stays a name');
                assertTrue(text.includes('ALLOW WRITE IF true'), 'a trivial predicate renders');
            },
        },
    ],
};
