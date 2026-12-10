import { assertTrue, assertFalse } from "@hhs3/util/dist/test.js";
import { json } from "@hhs3/json";
import { formatValidationFailure } from "@hhs3/mvt";

import { validateRSchemaPayloadFormat as validateRSchemaPayloadFormatResult } from "../src/rschema/validate.js";
import { CreateRSchemaPayload, SchemaUpdatePayload, RSCHEMA_TYPE_ID } from "../src/rschema/payload.js";
import { TableDef } from "../src/rschema/payload.js";

import { validateRowOpFormat as validateRowOpFormatResult } from "../src/rtable/validate.js";
import { InsertRowPayload, UpdateRowPayload, DeleteRowPayload, rowWriteParts } from "../src/rtable/payload.js";
import { deriveRowId } from "../src/rtable/hash.js";

import { validateTableGroupPayloadFormat as validateTableGroupPayloadFormatResult } from "../src/rtable_group/validate.js";
import { CreateTableGroupPayload, RowEnvelopePayload, BundlePayload, RTABLE_GROUP_TYPE_ID } from "../src/rtable_group/payload.js";

import { validateRDbPayloadFormat as validateRDbPayloadFormatResult } from "../src/rdb/validate.js";
import { RDB_TYPE_ID } from "../src/rdb/payload.js";

const validateRSchemaPayloadFormat = (payload: json.Literal): boolean =>
    validateRSchemaPayloadFormatResult(payload).valid;
const validateRowOpFormat = (payload: json.Literal): boolean =>
    validateRowOpFormatResult(payload).valid;
const validateTableGroupPayloadFormat = (payload: json.Literal): boolean =>
    validateTableGroupPayloadFormatResult(payload).valid;
const validateRDbPayloadFormat = (payload: json.Literal): boolean =>
    validateRDbPayloadFormatResult(payload).valid;

function ordersTable(): TableDef {
    return {
        name: 'orders',
        columns: { customer: { type: 'string' }, total: { type: 'float' } },
    };
}

function linesTable(): TableDef {
    return {
        name: 'lines',
        columns: { order: { type: 'string' }, qty: { type: 'integer' } },
        fks: { order: 'orders' },
    };
}

function validInsert(): InsertRowPayload {
    const uuid = 'uuid-1';
    const author = 'alice';
    return {
        action: 'insert',
        rowId: deriveRowId(uuid, author),
        uuid,
        author,
        values: { customer: 'c#7', total: 90 },
    };
}

// RSchema payloads

async function testRSchemaCreate() {
    const create: CreateRSchemaPayload = {
        action: 'create',
        type: RSCHEMA_TYPE_ID,
        name: 'shop',
        version: '1.0.0',
        tables: [ordersTable(), linesTable()],
        author: 'alice',
        authorKey: 'pem...',
        signature: 'sig...',
    };
    assertTrue(validateRSchemaPayloadFormat(create), 'well-formed schema create should validate');

    const { version: _createVersion, ...unversionedCreate } = create;
    assertFalse(validateRSchemaPayloadFormat(unversionedCreate as json.Literal),
        'schema create without a version should not validate');
    assertFalse(validateRSchemaPayloadFormat({ ...create, version: '1.0' }),
        'schema create with a non-semver version should not validate');

    assertFalse(validateRSchemaPayloadFormat({ ...create, type: 'wrong/type' }),
        'schema create with wrong type should not validate');
    assertFalse(validateRSchemaPayloadFormat({ action: 'create', name: 'shop', author: 'alice', authorKey: 'pem...', signature: 'sig...', tables: [ordersTable()] } as json.Literal),
        'schema create without type should not validate');
    assertFalse(validateRSchemaPayloadFormat({ action: 'create', type: RSCHEMA_TYPE_ID, author: 'alice', authorKey: 'pem...', signature: 'sig...', tables: [ordersTable()] } as json.Literal),
        'schema create without name should not validate');
    assertFalse(validateRSchemaPayloadFormat({ ...create, action: 'nope' }), 'unknown action should not validate');
    assertFalse(validateRSchemaPayloadFormat({ ...create, extra: 1 } as json.Literal), 'extra keys should not validate (strict format)');
    const { signature: _createSignature, ...unsignedCreate } = create;
    assertFalse(validateRSchemaPayloadFormat(unsignedCreate as json.Literal),
        'schema create without a signature should not validate');
    assertFalse(validateRSchemaPayloadFormat({ ...create, creators: [{ keyId: 'alice', publicKey: 'pem...' }] } as json.Literal),
        'schema create with creators should not validate (a schema has an author, and grants no authority)');
    assertFalse(validateRSchemaPayloadFormat({
        ...create,
        gates: { deploy: { p: 'exists', table: 'users.caps', where: { label: 'deploy', grantee: '$author' } } },
    } as json.Literal), 'schema create with gates should not validate (deploy gating moved to the group)');
    assertFalse(
        validateRSchemaPayloadFormat({ ...create, tables: [linesTable()] }),
        'schema whose local FK target is missing should not validate');
    assertFalse(
        validateRSchemaPayloadFormat({ ...create, tables: [ordersTable(), ordersTable()] }),
        'duplicate table names should not validate');

    const colonTable: TableDef = { name: 'my:table', columns: { x: { type: 'string' } } };
    const colonResult = validateRSchemaPayloadFormatResult({ ...create, tables: [colonTable] });
    assertTrue(
        !colonResult.valid && formatValidationFailure(colonResult.why).includes("invalid table name 'my:table'"),
        'colon in table name should produce a specific validation message');
}

async function testRSchemaUpdate() {
    const update: SchemaUpdatePayload = {
        action: 'schema-update',
        version: '1.0.1',
        migration: [{ rule: 'add-column', table: 'orders', column: 'status', def: { type: 'string', default: 'new' } }],
        note: 'add order status',
        author: 'alice',
        authorKey: 'pem...',
        signature: 'sig...',
    };
    assertTrue(validateRSchemaPayloadFormat(update), 'well-formed rules-only schema update should validate');

    const { version: _updateVersion, ...unversionedUpdate } = update;
    assertFalse(validateRSchemaPayloadFormat(unversionedUpdate as json.Literal),
        'schema update without a version should not validate');
    assertFalse(validateRSchemaPayloadFormat({ ...update, version: 'v1.0.1' }),
        'schema update with a non-semver version should not validate');

    const { author: _author, signature: _signature, ...unsigned } = update;
    assertFalse(validateRSchemaPayloadFormat(unsigned as json.Literal),
        'unsigned schema update should not validate');

    assertFalse(validateRSchemaPayloadFormat({
        ...update,
        tables: [ordersTable()],
    } as json.Literal), 'schema update carrying table defs should not validate (rules-only)');

    assertFalse(
        validateRSchemaPayloadFormat({ ...update, migration: [] }),
        'schema update without migration rules should not validate');
    assertFalse(
        validateRSchemaPayloadFormat({
            ...update,
            migration: [{ rule: 'add-column', table: 'orders', column: 'status', def: { type: 'string' } }],
        }),
        'migration adding a non-nullable column without default should not validate');
}

// RTable row ops

async function testInsertRowOp() {
    const insert = validInsert();
    assertTrue(validateRowOpFormat(insert), 'well-formed insert should validate');

    const anonymous: InsertRowPayload = {
        action: 'insert',
        rowId: deriveRowId('uuid-2'),
        uuid: 'uuid-2',
        values: { customer: 'c#9', total: 10 },
    };
    assertTrue(validateRowOpFormat(anonymous), 'anonymous insert should validate');

    assertFalse(validateRowOpFormat({ ...insert, rowId: deriveRowId('other-uuid', insert.author) }),
        'rowId not matching (uuid, author) should not validate');
    assertFalse(validateRowOpFormat({ ...insert, owner: 'bob' } as unknown as json.Literal),
        'settable owner field should not validate');
    assertFalse(validateRowOpFormat({ ...insert, values: { '2bad': 1 } }),
        'invalid column name should not validate');
}

async function testUpdateAndDeleteRowOps() {
    const rowId = deriveRowId('uuid-1', 'alice');

    const update: UpdateRowPayload = { action: 'update', rowId, values: { total: 95 } };
    assertTrue(validateRowOpFormat(update), 'well-formed update should validate');

    assertFalse(validateRowOpFormat({ action: 'update', rowId, values: {} }),
        'update with no values should not validate');

    const del: DeleteRowPayload = { action: 'delete', rowId };
    assertTrue(validateRowOpFormat(del), 'well-formed delete should validate');

    assertFalse(validateRowOpFormat({ action: 'delete' } as json.Literal), 'delete without rowId should not validate');
}

// `nulls`: the columns an insert or an update sets to NULL. One spelling only.

async function testRowOpNulls() {
    const rowId = deriveRowId('uuid-1', 'alice');
    const insert = (extra: { [key: string]: json.Literal }): json.Literal => ({ ...validInsert(), ...extra } as json.Literal);

    assertTrue(validateRowOpFormat(insert({ nulls: ['memo'] })), 'an insert that nulls a column validates');
    assertTrue(validateRowOpFormat({ action: 'update', rowId, values: { total: 95 }, nulls: ['memo', 'note'] }),
        'an update that sets one column and nulls two validates');
    assertTrue(validateRowOpFormat({ action: 'update', rowId, values: {}, nulls: ['memo'] }),
        'an update that only nulls a column validates');

    assertFalse(validateRowOpFormat(insert({ nulls: [] })), 'empty nulls must be left out');
    assertFalse(validateRowOpFormat({ action: 'update', rowId, values: { total: 95 }, nulls: [] }), 'empty nulls must be left out of an update');
    assertFalse(validateRowOpFormat({ action: 'update', rowId, values: {}, nulls: [] }), 'an update that writes nothing does not validate');
    assertFalse(validateRowOpFormat(insert({ nulls: ['note', 'memo'] })), 'unsorted nulls do not validate');
    assertFalse(validateRowOpFormat(insert({ nulls: ['memo', 'memo'] })), 'a repeated null does not validate');
    assertFalse(validateRowOpFormat(insert({ nulls: ['total'] })), 'a column cannot be both set and nulled');
    assertFalse(validateRowOpFormat(insert({ nulls: ['bad name'] })), 'a null must be a valid column name');
    assertFalse(validateRowOpFormat(insert({ nulls: 'memo' })), 'nulls must be a list');
    assertFalse(validateRowOpFormat(insert({ nulls: [7] })), 'nulls must be a list of names');

    // The order is by UTF-16 code unit: upper case, then '_', then lower case.
    // A locale-aware order would put 'a' before 'B'.
    assertTrue(validateRowOpFormat(insert({ nulls: ['B', '_x', 'a'] })), 'code-unit order validates');
    assertFalse(validateRowOpFormat(insert({ nulls: ['a', 'B'] })), 'locale order does not validate');

    const parts = rowWriteParts({ a: null, total: 90, B: null, _x: null });
    assertTrue(JSON.stringify(parts.nulls) === JSON.stringify(['B', '_x', 'a']), 'rowWriteParts sorts nulls by code unit');
    assertTrue(JSON.stringify(parts.values) === JSON.stringify({ total: 90 }), 'rowWriteParts keeps the values');
    assertTrue(!('nulls' in rowWriteParts({ total: 90 })), 'rowWriteParts leaves nulls out when there are none');
    assertTrue(validateRowOpFormat(insert({ ...rowWriteParts({ customer: 'c#7', a: null, B: null }) })),
        'what rowWriteParts produces validates');
}

// RTableGroup payloads

async function testGroupCreate() {
    const initialAdminCap: InsertRowPayload = {
        action: 'insert',
        rowId: deriveRowId('seed-admin'),
        uuid: 'seed-admin',
        values: { label: 'admin', grantee: 'alice' },
    };

    const create: CreateTableGroupPayload = {
        action: 'create',
        type: RTABLE_GROUP_TYPE_ID,
        name: 'shop',
        seed: 'seed-1',
        schemaRef: 'schemaObjectId',
        schemaVersion: json.toSet(['hash1', 'hash2']),
        initialRows: { caps: [initialAdminCap] },
        bindings: { users: 'usersGroupObjectId' },
    };
    assertTrue(validateTableGroupPayloadFormat(create), 'well-formed group create should validate');

    const { schemaRef: _schemaRef, ...noSchemaRef } = create;
    assertFalse(validateTableGroupPayloadFormat(noSchemaRef as json.Literal), 'group create without schemaRef should not validate');

    const { name: _name, ...noName } = create;
    assertFalse(validateTableGroupPayloadFormat(noName as json.Literal), 'group create without name should not validate');

    assertFalse(validateTableGroupPayloadFormat({
        ...create,
        initialRows: { caps: [{ ...initialAdminCap, author: 'alice', signature: 'sig...' }] },
    } as json.Literal), 'initial row carrying authoring should not validate (fiat data)');

    assertFalse(validateTableGroupPayloadFormat({
        ...create,
        initialRows: { caps: [{ action: 'delete', rowId: 'x' }] },
    } as json.Literal), 'initial row that is not an insert should not validate');

    assertFalse(validateTableGroupPayloadFormat({
        ...create,
        bindings: { '2bad': 'someGroupId' },
    } as json.Literal), 'binding with invalid name should not validate');

    assertTrue(validateTableGroupPayloadFormat({
        ...create,
        bindings: { users: 'sharedGroupId', accounts: 'sharedGroupId' },
    } as json.Literal), 'multiple aliases bound to the same group id should validate');

    assertTrue(validateTableGroupPayloadFormat({
        ...create,
        bindings: { users: 'usersGroupId', accounts: 'accountsGroupId' },
        tableMaps: { users: { subject: 'posts', perms: 'caps' } },
    } as json.Literal), 'bindings with valid tableMaps should validate');

    assertFalse(validateTableGroupPayloadFormat({
        ...create,
        bindings: { users: 'usersGroupId' },
        tableMaps: {},
    } as json.Literal), 'empty tableMaps should not validate');

    assertFalse(validateTableGroupPayloadFormat({
        ...create,
        bindings: { users: 'usersGroupId' },
        tableMaps: { other: { subject: 'posts' } },
    } as json.Literal), 'tableMaps for an unbound alias should not validate');

    assertFalse(validateTableGroupPayloadFormat({
        ...create,
        bindings: { users: 'usersGroupId' },
        tableMaps: { users: {} },
    } as json.Literal), 'empty inner tableMaps should not validate');

    assertFalse(validateTableGroupPayloadFormat({
        ...create,
        bindings: { users: 'usersGroupId' },
        tableMaps: { users: { posts: 'posts' } },
    } as json.Literal), 'identity mapping in tableMaps should not validate');

    assertFalse(validateTableGroupPayloadFormat({
        ...create,
        bindings: { users: 'usersGroupId' },
        tableMaps: { users: { '2bad': 'posts' } },
    } as json.Literal), 'invalid schemaTable in tableMaps should not validate');

    assertFalse(validateTableGroupPayloadFormat({
        ...create,
        bindings: { users: 'usersGroupId' },
        tableMaps: { users: { subject: '2bad' } },
    } as json.Literal), 'invalid foreignTable in tableMaps should not validate');

    const withDeploy: CreateTableGroupPayload = {
        ...create,
        canDeploy: { p: 'exists', table: 'users.caps', where: { label: 'deploy', grantee: '$author' } },
    };
    assertTrue(validateTableGroupPayloadFormat(withDeploy), 'group create with canDeploy should validate');

    assertFalse(validateTableGroupPayloadFormat({
        ...create,
        canDeploy: { p: 'owner', is: '$author' },
    } as json.Literal), 'canDeploy with an owner atom should not validate');

    assertFalse(validateTableGroupPayloadFormat({
        ...create,
        canDeploy: { p: 'exists', table: 'users.caps', where: { grantee: '$rowOwner' } },
    } as json.Literal), 'canDeploy using $rowOwner should not validate');
}

async function testRowEnvelope() {
    const envelope: RowEnvelopePayload = {
        action: 'row',
        table: 'orders',
        op: validInsert(),
    };
    assertTrue(validateTableGroupPayloadFormat(envelope), 'well-formed row envelope should validate');

    assertFalse(validateTableGroupPayloadFormat({ ...envelope, table: '2bad' }), 'invalid table name should not validate');
    assertFalse(validateTableGroupPayloadFormat({ ...envelope, op: { action: 'nope' } }), 'invalid inner op should not validate');
}

async function testBundle() {
    const lineInsert: InsertRowPayload = {
        action: 'insert',
        rowId: deriveRowId('uuid-3', 'alice'),
        uuid: 'uuid-3',
        author: 'alice',
        values: { order: 'someRowId', qty: 2 },
    };

    const bundle: BundlePayload = {
        action: 'bundle',
        writes: [
            { table: 'orders', op: validInsert() },
            { table: 'lines', op: lineInsert },
        ],
        author: 'alice',
        signature: 'sig',
    };
    assertTrue(validateTableGroupPayloadFormat(bundle), 'well-formed bundle should validate');

    const anonymousInsert: InsertRowPayload = {
        action: 'insert', rowId: deriveRowId('uuid-4', undefined), uuid: 'uuid-4', values: { customer: 'c#8', total: 1 },
    };
    assertTrue(validateTableGroupPayloadFormat({ action: 'bundle', writes: [{ table: 'orders', op: anonymousInsert }] }),
        'anonymous bundle of unauthored ops should validate');

    const { signature: _signature, ...unsigned } = bundle;
    assertFalse(validateTableGroupPayloadFormat(unsigned),
        'authored bundle without a signature should not validate');
    const { author: _author, ...authorless } = bundle;
    assertFalse(validateTableGroupPayloadFormat({ ...authorless, writes: [{ table: 'orders', op: anonymousInsert }] }),
        'bundle signature without an author should not validate');
    assertFalse(validateTableGroupPayloadFormat({ action: 'bundle', writes: bundle.writes }),
        'author claims in an anonymous bundle should not validate');
    assertFalse(validateTableGroupPayloadFormat({
        ...bundle,
        writes: [{ table: 'orders', op: { ...validInsert(), signature: 'op-sig' } }, bundle.writes[1]],
    }), 'bundle op carrying its own signature should not validate');
    const bobInsert: InsertRowPayload = {
        action: 'insert', rowId: deriveRowId('uuid-5', 'bob'), uuid: 'uuid-5', author: 'bob', values: { customer: 'c#9', total: 2 },
    };
    assertFalse(validateTableGroupPayloadFormat({ ...bundle, writes: [bundle.writes[0], { table: 'orders', op: bobInsert }] }),
        'bundle op with a mismatched author should not validate');

    assertFalse(validateTableGroupPayloadFormat({ action: 'bundle', writes: [] }), 'empty bundle should not validate');
    assertFalse(validateTableGroupPayloadFormat({ action: 'bundle', writes: [{ table: '2bad', op: validInsert() }] }),
        'bundle with invalid table name should not validate');
    assertFalse(validateTableGroupPayloadFormat({ action: 'bundle', writes: [{ table: 'orders', op: { action: 'nope' } }] }),
        'bundle with invalid inner op should not validate');
}

async function testGroupRefAdvance() {
    const refAdvance = {
        action: 'ref-advance',
        refId: 'schemaObjectId',
        refVersion: json.toSet(['hash3']),
    };
    assertTrue(validateTableGroupPayloadFormat(refAdvance), 'canonical ref-advance should validate');

    assertFalse(validateTableGroupPayloadFormat({ action: 'ref-advance', refId: 'x' } as json.Literal),
        'ref-advance without refVersion should not validate');
}

// RDb payloads

async function testRDbPayloads() {
    const create = { action: 'create', type: RDB_TYPE_ID, seed: 'seed-1', name: 'mydb', catalog: 'catalogId', release: 'releaseId' };
    assertTrue(validateRDbPayloadFormat(create), 'well-formed rdb create should validate');
    assertTrue(validateRDbPayloadFormat({
        ...create,
        creators: [{ keyId: 'alice', publicKey: 'pem...' }],
        params: { admin: { identity: { keyId: 'alice', publicKey: 'pem...' } }, limit: { value: 3 } },
    }), 'rdb create with creators and params should validate');
    assertFalse(validateRDbPayloadFormat({ action: 'create', seed: 'seed-1', catalog: 'c', release: 'r' }),
        'rdb create without type should not validate');
    assertFalse(validateRDbPayloadFormat({ action: 'create', type: RDB_TYPE_ID, seed: 'seed-1' }),
        'rdb create without a catalog should not validate');
    assertFalse(validateRDbPayloadFormat({ ...create, params: { 'not a name': { value: 1 } } }),
        'a param name must be an identifier');
    assertFalse(validateRDbPayloadFormat({ ...create, params: { admin: { keyId: 'alice' } } } as json.Literal),
        'a param value is an identity or a literal');

    const update = { action: 'update-catalog', catalog: 'catalogId', release: 'releaseId' };
    assertTrue(validateRDbPayloadFormat(update), 'well-formed update-catalog should validate');
    assertTrue(validateRDbPayloadFormat({ ...update, note: 'free-form! text', author: 'alice', signature: 'sig' }),
        'update-catalog with note and signature should validate');
    assertFalse(validateRDbPayloadFormat({ action: 'update-catalog', catalog: 'catalogId' } as json.Literal),
        'update-catalog without a release should not validate');
    assertFalse(validateRDbPayloadFormat({ ...update, note: 7 } as json.Literal),
        'update-catalog with a non-string note should not validate');

    assertFalse(validateRDbPayloadFormat({ action: 'add-schema', schemaId: 'schemaObjectId' }),
        'removed membership actions should not validate');
    assertFalse(validateRDbPayloadFormat({ action: 'add-group', groupId: 'groupObjectId' }),
        'removed membership actions should not validate');
    assertFalse(validateRDbPayloadFormat({ action: 'nope' }), 'unknown action should not validate');
}

export const payloadFormatTests = {
    title: '[FORMAT] Payload format tests',
    tests: [
        { name: '[FORMAT01] RSchema create', invoke: testRSchemaCreate },
        { name: '[FORMAT02] RSchema update', invoke: testRSchemaUpdate },
        { name: '[FORMAT03] RTable insert', invoke: testInsertRowOp },
        { name: '[FORMAT04] RTable update and delete', invoke: testUpdateAndDeleteRowOps },
        { name: '[FORMAT05] RTableGroup create', invoke: testGroupCreate },
        { name: '[FORMAT06] RTableGroup row envelope', invoke: testRowEnvelope },
        { name: '[FORMAT07] RTableGroup bundle', invoke: testBundle },
        { name: '[FORMAT08] RTableGroup ref-advance', invoke: testGroupRefAdvance },
        { name: '[FORMAT09] RDb catalog payloads', invoke: testRDbPayloads },
        { name: '[FORMAT10] RTable nulls: one spelling, in code-unit order', invoke: testRowOpNulls },
    ],
};
