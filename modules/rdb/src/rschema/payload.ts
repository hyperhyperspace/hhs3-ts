// Payloads for RSchema operations, and their format validators.
//
// An RSchema is a standalone RObject in its own DAG: the spec for one table
// group. It evolves independently of any group instance; multiple RTableGroup
// instances may share one RSchema. A schema-update op carries ONLY migration
// rules (the slot writes); deploying it is a separate act (each group's
// barrier ref-advance to the new RSchema version).
//
// Authority: a schema grants none. Every entry is signed by whoever wrote it,
// and anyone may add one. What a table group runs is decided by that group
// alone, through its own canDeploy predicate (fixed at group creation; see
// ../rtable_group/payload.ts): an entry binds nobody until a group's authority
// deploys a version that includes it.
//
// Sub-types shared across RSchema payloads (TableDef, MigrationRule, etc.),
// their json.Format validators, and related model defaults. Semantic
// validation beyond format structure is in validate.ts.

import { json } from "@hhs3/json";
import { KeyId } from "@hhs3/crypto";
import { createPayloadTypeFormat } from "@hhs3/mvt";

import { MAX_SEMVER_LENGTH } from "../semver.js";

// Size limits (payload formats)

export const MAX_NAME_LENGTH = 256;
export const MAX_QUALIFIED_NAME_LENGTH = 2 * MAX_NAME_LENGTH + 1;
export const MAX_SEED_LENGTH = 1024;
export const MAX_HASH_ALGORITHM_LENGTH = 256;
export const MAX_KEY_ID_LENGTH = 256;
export const MAX_SIGNATURE_LENGTH = 8192;
export const MAX_PUBLIC_KEY_LENGTH = 8192;
export const MAX_TABLES = 1024;
export const MAX_COLUMNS = 1024;
export const MAX_FKS = 256;
export const MAX_RESTRICTIONS = 64;
export const MAX_MIGRATION_RULES = 1024;

export const MAX_NOTE_LENGTH = 4096;
export const MAX_CREATORS = 64;
export const MAX_HASH_LENGTH = 128;
export const MAX_SCHEMA_PARAMS = 64;
export const MAX_BASE_WIDTH = 64;           // heads of the version an update names as its base

// Upper bound on the length of a canonical numeric-string constraint bound
// (constraints.min / constraints.max). Generous enough for very large bigint /
// decimal bounds while keeping the payload format bounded.
export const MAX_NUMSTR_LENGTH = 4096;

// Column types
//
// The scalar carriers are:
//   string   -> JS string
//   integer  -> JS number, Number.isSafeInteger
//   float    -> JS number, Number.isFinite
//   boolean  -> JS boolean
//   json     -> any non-null json.Literal
//   bigint   -> canonical decimal STRING (arbitrary-precision signed integer)
//   decimal  -> canonical fixed-scale decimal STRING (exact fixed-point)
//   bytes    -> canonical base64 STRING (opaque bytes)
//
// bigint / decimal / bytes are carried as canonical strings so they hash stably
// via json.toStringNormalized and round-trip losslessly across target databases
// (see ./canonical.ts for the canonical forms and range/compare helpers).

export type ColumnType = 'string' | 'integer' | 'float' | 'boolean' | 'json' | 'bigint' | 'decimal' | 'bytes' | 'identity';

export const COLUMN_TYPES: ColumnType[] = ['string', 'integer', 'float', 'boolean', 'json', 'bigint', 'decimal', 'bytes', 'identity'];

// Optional, type-scoped refinements on a column. Each key is only applicable to
// a subset of column types; inapplicable keys MUST be absent (enforced in
// validate.ts validateColumnDef to prevent silent fungibility). min / max are
// canonical numeric STRINGS so bigint / decimal bounds stay exact.
//
//   maxLength  string (chars), bytes (decoded byte length)
//   min / max  integer, bigint, decimal (inclusive bound, canonical string)
//   scale      decimal only (REQUIRED): fractional digits
//   precision  decimal only (optional): total significant digits
export type ColumnConstraints = {
    maxLength?: number;
    min?: string;
    max?: string;
    scale?: number;
    precision?: number;
};

export type ColumnDef = {
    type: ColumnType;
    nullable?: boolean;        // default false; a nullable column may be left unwritten or set to
                               // NULL, and is then absent from a row
    default?: json.Literal;    // read while no write gives the column a value or sets it to NULL
    backfill?: json.Literal;   // RESOLVED definitions only, never a payload: read like a default by a row
                               // with no value, when the column has none. It comes from the restore that
                               // brought the column back (see restore-column), and no insert relies on it.
    pub?: boolean;             // default false; meta-exported (insert + update), filterable
    readonly?: boolean;        // default false; fixed at insert: updates rejected.
                               // Independent of pub; permission-witness columns
                               // (caps labels) should be pub + readonly.
    constraints?: ColumnConstraints;   // type-scoped refinements (see above)
};

// What a row reads from a column it has no value in: the column's default,
// or else its backfill.
export function missingValue(def: ColumnDef | undefined): json.Literal | undefined {
    return def?.default ?? def?.backfill;
}

export const columnConstraintsFormat: json.Format = {
    maxLength: [json.Type.Option, json.Type.Int32],
    min: [json.Type.Option, [json.Type.BoundedString, MAX_NUMSTR_LENGTH]],
    max: [json.Type.Option, [json.Type.BoundedString, MAX_NUMSTR_LENGTH]],
    scale: [json.Type.Option, json.Type.Int32],
    precision: [json.Type.Option, json.Type.Int32],
};

export const columnDefFormat: json.Format = {
    type: [json.Type.Union, COLUMN_TYPES.map((t) => [json.Type.Constant, t] as json.Format)],
    nullable: [json.Type.Option, json.Type.Boolean],
    default: [json.Type.Option, json.Type.Something],
    pub: [json.Type.Option, json.Type.Boolean],
    readonly: [json.Type.Option, json.Type.Boolean],
    constraints: [json.Type.Option, columnConstraintsFormat],
};

// Deletes are permanent (a rowId is a write-once identity; no re-insertion).
// concurrentDeletes governs the delete's reach across concurrency: when true
// (the default) a delete is a barrier that also hides the row at view
// positions concurrent with it (and voids concurrent restriction uses
// witnessing the row); when false the delete acts only causally.

export const DEFAULT_CONCURRENT_DELETES = true;

// Foreign keys: column -> 'table' | 'group.table', AT-USE semantics.
//
// ENFORCEMENT NOTE. Checking the FK when the dependent row is written is the
// easy half; the hard half is the referenced row being deleted later, since
// the referenced row is completely oblivious to who points at it (there is
// no reverse index in the data, and coordination-free there cannot be one:
// the deleter may not have even received the ops that reference the row).
// So we never PREVENT the delete. Referential integrity is folded into AT-USE
// op-voiding, on the same view-time path used to recheck restrictions after
// they pass hard validation (see isEntryVoided in ../rtable_group/group.ts
// and explainRowOpFKReach in ../rtable_group/predicates.ts):
//
//   - a write op that makes a reference to a target that is not live at
//     the OP's own position (observed from the view's `from`) is VOID — a
//     voided insert never lives; a voided FK-update contributes no value, so
//     LWW reverts to the prior write. The FK SET itself is read from the
//     schema at the op's position, so a causally-later add-fk / drop-fk does
//     not revise an old write.
//   - an op answers for the references it makes, and for no others. An
//     insert: each FK column it sets, and the default of each one it leaves
//     out. An update: only the FK columns it sets, never a default, and never
//     the reference its row already holds. A column set to NULL makes no
//     reference, and drops the one a default would make.
//   - what an op carries for a column counts only while the column is the one
//     it wrote to. After a concurrent drop and re-add of the column, an insert
//     answers for the new column's default, which is what its row reads, and
//     an update for nothing there.
//   - this is anchored at the op, not the view horizon, so a target deleted
//     CONCURRENTLY with the write voids it at the merge (merge stability),
//     while a causally-LATER delete is inert (use-before-revoke): the
//     dependent becomes live-but-dangling rather than cascade-hidden. A
//     reference cycle that nothing outside it supports is void (the group's
//     verdict evaluation).
//
// Insert-time-only checking is unsound on its own (a delete concurrent with
// the dependent insert leaves a dangling reference both authors validly
// produced); at-use op-voiding resolves that case deterministically at the
// merge.
//
// ADOPTION: a deploy that adds or retargets an FK is never rejected for the
// data it finds. It deletes the rows live at its parents that do not honor
// the FK (a value that is not the rowId of a live target), as if it carried
// a delete of each: from the deploy on they are dead, permanently within the
// table incarnation, and a branch concurrent to the deploy sees the deletion
// at the merge when the table's concurrentDeletes flag is on, like any
// delete. The deletion closes over the FKs the same deploy adopts (a row
// pointing at a deleted row through one goes too); dependents through FKs
// that already held stay live-but-dangling. Tables the deploy creates or
// resets, and columns it re-creates, hold no old values and lose nothing. A
// target deleted on a branch concurrent to the deploy is not seen, so its
// dependents dangle at the merge. See RTableGroupImpl.deriveDeployMeta.
//
// The deleted rows are tagged in the deploy entry's meta, derived by every
// replica when it applies the entry and never rewritten: changing the
// adoption rule, or the liveness and verdict rules it reads at the deploy's
// parents, needs a store migration that re-applies entries.
//
// Cost lands on reads: voiding resolves the referenced row id at the op
// position (positional cover queries on the shared DAG for local FKs; the
// ref-advance-resolved foreign version for 'group.table' FKs), memoized per
// (entry, from) within one verdict evaluation.

export type FKs = { [column: string]: string };

export const fksFormat: json.Format =
    [json.Type.BoundedMap, [json.Type.BoundedString, MAX_NAME_LENGTH], [json.Type.BoundedString, MAX_QUALIFIED_NAME_LENGTH], MAX_FKS];

// Restrictions: at-use predicates gating row ops.

export type IdTerm = '$author';

export const ID_TERMS: IdTerm[] = ['$author'];

// A `$row.<column>` term references a readonly column of the subject row (the
// row being inserted / updated / deleted). Restricted to readonly columns so
// the value is fixed at insert (merge stability) and reading it never re-enters
// the current op's own value resolution. Row-context only (no subject row in
// 'object' context). Validated structurally (shape) in validate.ts and
// semantically (existing readonly column) in the table-aware checks.
export const ROW_FIELD_PREFIX = '$row.';

export type RowFieldTerm = string;   // matches /^\$row\.[a-zA-Z_][a-zA-Z0-9_]*$/

// Returns the column name of a `$row.<col>` term, or undefined if `s` is not a
// well-formed row-field term.
export function parseRowFieldTerm(s: string): string | undefined {
    if (!s.startsWith(ROW_FIELD_PREFIX)) return undefined;
    const column = s.substring(ROW_FIELD_PREFIX.length);
    return /^[a-zA-Z_][a-zA-Z0-9_]*$/.test(column) ? column : undefined;
}

export const PARAM_TERM_PREFIX = '$param.';

export type ParamTerm = string;   // matches /^\$param\.[a-zA-Z_][a-zA-Z0-9_]*$/

export function parseParamTerm(s: string): string | undefined {
    if (!s.startsWith(PARAM_TERM_PREFIX)) return undefined;
    const name = s.substring(PARAM_TERM_PREFIX.length);
    return /^[a-zA-Z_][a-zA-Z0-9_]*$/.test(name) ? name : undefined;
}

// A `where` value is a literal, an identity term ($author), a subject-row
// field term ($row.<col>), or a schema parameter term ($param.<name>).
export type WhereValue = json.Literal | IdTerm | RowFieldTerm | ParamTerm;

// The `where` of an exists atom. A leaf maps columns of the target table to
// the values they must equal: every field holds. A group combines leaves and
// groups. A field name never starts with '$', so a group, whose only key is
// `$and` or `$or`, cannot be mistaken for a leaf.
export type WhereLeaf = { [field: string]: WhereValue };
export type Where = WhereLeaf | { $and: Where[] } | { $or: Where[] };

export type WhereGroup = { op: '$and' | '$or'; members: Where[] };

// The group a `where` node is, or undefined for a leaf.
export function whereGroup(where: Where): WhereGroup | undefined {
    const node = where as { [key: string]: unknown };
    if (Array.isArray(node['$and'])) return { op: '$and', members: node['$and'] as Where[] };
    if (Array.isArray(node['$or'])) return { op: '$or', members: node['$or'] as Where[] };
    return undefined;
}

// Every leaf of a `where` tree, in order.
export function whereLeaves(where: Where, out: WhereLeaf[] = []): WhereLeaf[] {
    const group = whereGroup(where);
    if (group === undefined) {
        out.push(where as WhereLeaf);
    } else {
        for (const member of group.members) whereLeaves(member, out);
    }
    return out;
}

// Every [field, value] of a `where` tree: each equality the atom states.
export function whereEqualities(where: Where | undefined): [string, WhereValue][] {
    if (where === undefined) return [];
    return whereLeaves(where).flatMap((leaf) => Object.entries(leaf));
}

export type PredicateContext = 'row' | 'object';

// Operand of a query value expression (cmp / like atoms). `col` resolves to the
// row's column value; arithmetic (add/sub/mul) operates on integer, bigint, or
// decimal operands of the same type family, `len` takes a string and yields an
// integer.
export type Operand =
    | { lit: json.Literal }
    | { col: string }
    | { fn: 'add' | 'sub' | 'mul'; args: [Operand, Operand] }
    | { fn: 'len'; args: [Operand] };

// Operand of a schema restriction rule: extends `Operand` with `{ param }`,
// which resolves to a schema parameter's value on the group. Kept separate from
// `Operand` so runtime table queries (`RTableView.query`) never accept `:param`.
export type RuleOperand =
    | { lit: json.Literal }
    | { col: string }
    | { param: string }
    | { fn: 'add' | 'sub' | 'mul'; args: [RuleOperand, RuleOperand] }
    | { fn: 'len'; args: [RuleOperand] };

export const CMP_OPS = ['eq', 'ne', 'lt', 'le', 'gt', 'ge'] as const;
export type CmpOp = typeof CMP_OPS[number];

export const ARITH_FNS = ['add', 'sub', 'mul'] as const;

// `like` is SQL LIKE over strings (see likeMatch in expr.ts): `%` any run,
// `_` one code point, `\` escapes the next code point, case-sensitive.
export type Predicate =
    | { p: 'true' }
    | { p: 'false' }
    | { p: 'exists'; table: string; where: Where }
    | { p: 'cmp'; cmp: CmpOp; left: RuleOperand; right: RuleOperand }
    | { p: 'like'; value: RuleOperand; pattern: RuleOperand }
    | { p: 'and'; args: Predicate[] }
    | { p: 'or'; args: Predicate[] };

export type OpTag = 'insert' | 'update' | 'delete' | 'all';

export const OP_TAGS: OpTag[] = ['insert', 'update', 'delete', 'all'];

export type Restriction = {
    on: OpTag;
    rule: Predicate;
};

// json.Format cannot express recursive structures; predicates are checked with
// validatePredicate in validate.ts. Format fields holding predicates use
// json.Type.Something as a placeholder.
export const restrictionFormat: json.Format = {
    on: [json.Type.Union, OP_TAGS.map((t) => [json.Type.Constant, t] as json.Format)],
    rule: json.Type.Something,
};

// The rule for an op the table declares no restriction for. Insert is open.
// Update and delete are owner-only in a group that authenticates authors
// (`authenticated`: it has an idProvider); a group without one admits only
// anonymous ops, where an owner rule could never pass, so they are open too.
export function defaultRestrictionRule(op: 'insert' | 'update' | 'delete', authenticated: boolean): Predicate {
    return op === 'insert' || !authenticated
        ? { p: 'true' }
        : { p: 'cmp', cmp: 'eq', left: { col: 'rowAuthor' }, right: { lit: '$author' } };
}

// Identity provider: a table whose rows map a keyId to a publicKey, used to
// verify op signatures (authentication). The designation is STRUCTURAL: it is
// carried on the TableDef itself (written only by add-table; no set-* rule
// changes it). Both columns must be string-typed, pub AND readonly, and
// distinct (validated in validate.ts). A provider row is self-certifying:
// keyId == keyIdFromPublicKey(publicKey) is enforced at insert.

export type IdProvider = {
    keyIdColumn: string;
    publicKeyColumn: string;
};

export const idProviderFormat: json.Format = {
    keyIdColumn: [json.Type.BoundedString, MAX_NAME_LENGTH],
    publicKeyColumn: [json.Type.BoundedString, MAX_NAME_LENGTH],
};

// Returns [groupName, tableName]; groupName is undefined for local references.
export function splitTableRef(ref: string): [string | undefined, string] {
    const idx = ref.indexOf('.');
    if (idx < 0) return [undefined, ref];
    return [ref.substring(0, idx), ref.substring(idx + 1)];
}

// Table definitions

export type TableDef = {
    name: string;
    columns: { [column: string]: ColumnDef };
    concurrentDeletes?: boolean;
    fks?: FKs;
    restrictions?: Restriction[];
    idProvider?: IdProvider;       // this table maps keyId -> publicKey (structural)
};

export const tableDefFormat: json.Format = {
    name: [json.Type.BoundedString, MAX_NAME_LENGTH],
    columns: [json.Type.BoundedMap, [json.Type.BoundedString, MAX_NAME_LENGTH], columnDefFormat, MAX_COLUMNS],
    concurrentDeletes: [json.Type.Option, json.Type.Boolean],
    fks: [json.Type.Option, fksFormat],
    restrictions: [json.Type.Option, [json.Type.BoundedArray, restrictionFormat, MAX_RESTRICTIONS]],
    idProvider: [json.Type.Option, idProviderFormat],
};

// Migration rules: the slot writes of schema evolution (rules-only schema-updates).

export type MigrationRule =
    | { rule: 'add-table'; def: TableDef }
    | { rule: 'drop-table'; table: string }
    | { rule: 'add-column'; table: string; column: string; def: ColumnDef }
    | { rule: 'drop-column'; table: string; column: string }
    | { rule: 'restore-table'; table: string }
    | { rule: 'restore-column'; table: string; column: string; backfill?: json.Literal }
    | { rule: 'set-concurrent-deletes'; table: string; value: boolean }
    | { rule: 'set-fks'; table: string; fks: FKs }
    | { rule: 'set-restrictions'; table: string; restrictions: Restriction[] };

// A restore is the opposite of a drop: the table or column comes back as it
// was, under the incarnation it had, so its rows and values are visible again.
// (An add after a drop makes a new, empty one.) A dropped column's rows may
// have been written without it, so restoring a column that is not nullable
// and has no default takes a `backfill`: the value those rows read. A
// backfill is not a default: an insert must still supply the column.

export const migrationRuleFormat: json.Format = [json.Type.Union, [
    {
        rule: [json.Type.Constant, 'add-table'],
        def: tableDefFormat,
    },
    {
        rule: [json.Type.Constant, 'drop-table'],
        table: [json.Type.BoundedString, MAX_NAME_LENGTH],
    },
    {
        rule: [json.Type.Constant, 'add-column'],
        table: [json.Type.BoundedString, MAX_NAME_LENGTH],
        column: [json.Type.BoundedString, MAX_NAME_LENGTH],
        def: columnDefFormat,
    },
    {
        rule: [json.Type.Constant, 'drop-column'],
        table: [json.Type.BoundedString, MAX_NAME_LENGTH],
        column: [json.Type.BoundedString, MAX_NAME_LENGTH],
    },
    {
        rule: [json.Type.Constant, 'restore-table'],
        table: [json.Type.BoundedString, MAX_NAME_LENGTH],
    },
    {
        rule: [json.Type.Constant, 'restore-column'],
        table: [json.Type.BoundedString, MAX_NAME_LENGTH],
        column: [json.Type.BoundedString, MAX_NAME_LENGTH],
        backfill: [json.Type.Option, json.Type.Something],
    },
    {
        rule: [json.Type.Constant, 'set-concurrent-deletes'],
        table: [json.Type.BoundedString, MAX_NAME_LENGTH],
        value: json.Type.Boolean,
    },
    {
        rule: [json.Type.Constant, 'set-fks'],
        table: [json.Type.BoundedString, MAX_NAME_LENGTH],
        fks: fksFormat,
    },
    {
        rule: [json.Type.Constant, 'set-restrictions'],
        table: [json.Type.BoundedString, MAX_NAME_LENGTH],
        restrictions: [json.Type.BoundedArray, restrictionFormat, MAX_RESTRICTIONS],
    },
]];

// RSchema operation payloads

export type RSchemaPayload = CreateRSchemaPayload | SchemaUpdatePayload;

export type SchemaCreator = {
    keyId: KeyId;
    publicKey: string;
};

export const schemaCreatorFormat: json.Format = {
    keyId: [json.Type.BoundedString, MAX_KEY_ID_LENGTH],
    publicKey: [json.Type.BoundedString, MAX_PUBLIC_KEY_LENGTH],
};

export const RSCHEMA_TYPE_ID = 'hhs/rschema_v1';

// Every schema entry carries the schema's own version (strict semver). The
// create's version is the first; each update's must be above every version in
// its causal past. Among concurrent writes to one slot, the higher version
// wins (see resolve.ts).
//
// Every entry is signed by whoever wrote it, and carries that key
// (`authorKey`, whose id is `author`), so it verifies on its own. The create's
// signer is the schema's AUTHOR. Anyone may add an update: an entry binds
// nobody until a table group deploys a version that includes it.

export type SchemaParamDecl = {
    name: string;
    type: ColumnType;
    default?: json.Literal;
};

export const schemaParamDeclFormat: json.Format = {
    name: [json.Type.BoundedString, MAX_NAME_LENGTH],
    type: [json.Type.Union, COLUMN_TYPES.map((t) => [json.Type.Constant, t] as json.Format)],
    default: [json.Type.Option, json.Type.Something],
};

export const DEFAULT_SCHEMA_VERSION = '0.0.1';

export type CreateRSchemaPayload = {
    action: 'create';
    type: string;
    name: string;
    version: string;
    params?: SchemaParamDecl[];
    tables: TableDef[];
    hashAlgorithm?: string;
    note?: string;
    author: KeyId;                         // the schema's author
    authorKey: string;                     // the author's public key
    signature: string;                     // over the create, at the empty position
};

export const createRSchemaFormat: json.Format = {
    action: [json.Type.Constant, 'create'],
    type: createPayloadTypeFormat(RSCHEMA_TYPE_ID),
    name: [json.Type.BoundedString, MAX_NAME_LENGTH],
    version: [json.Type.BoundedString, MAX_SEMVER_LENGTH],
    params: [json.Type.Option, [json.Type.BoundedArray, schemaParamDeclFormat, MAX_SCHEMA_PARAMS]],
    tables: [json.Type.BoundedArray, tableDefFormat, MAX_TABLES],
    hashAlgorithm: [json.Type.Option, [json.Type.BoundedString, MAX_HASH_ALGORITHM_LENGTH]],
    note: [json.Type.Option, [json.Type.BoundedString, MAX_NOTE_LENGTH]],
    author: [json.Type.BoundedString, MAX_KEY_ID_LENGTH],
    authorKey: [json.Type.BoundedString, MAX_PUBLIC_KEY_LENGTH],
    signature: [json.Type.BoundedString, MAX_SIGNATURE_LENGTH],
};

// Rules-only: the effective schema is derived by the per-slot LWW resolution
// and never serialized.
//
// An entry's NAME is a key and a path: the key that signs it, and `name`, or
// the schema's own path when it has none. The schema's OWN NAME is its
// author's key with the path in its create, and every other name is a fork.
// A fork usually keeps the path, so only the key tells it apart. Nothing in a
// database resolves by a name: references are by hash.
//
// `base` is a version of this schema at or below the entry. With one, the
// schema from this entry on is the state at the base plus the entry's rules:
// every other entry below is discarded (see resolve.ts). A fork is written on
// a base, and an entry with a base and no rules is a merge back.

export type SchemaUpdatePayload = {
    action: 'schema-update';
    version: string;
    params?: SchemaParamDecl[];
    migration: MigrationRule[];            // the slot writes
    note?: string;
    name?: string;                         // the fork's path, when it is not the schema's
    base?: json.Set;                       // the version this entry builds on
    author: KeyId;
    authorKey: string;                     // the author's public key
    signature: string;
};

export const schemaUpdateFormat: json.Format = {
    action: [json.Type.Constant, 'schema-update'],
    version: [json.Type.BoundedString, MAX_SEMVER_LENGTH],
    params: [json.Type.Option, [json.Type.BoundedArray, schemaParamDeclFormat, MAX_SCHEMA_PARAMS]],
    migration: [json.Type.BoundedArray, migrationRuleFormat, MAX_MIGRATION_RULES],
    note: [json.Type.Option, [json.Type.BoundedString, MAX_NOTE_LENGTH]],
    name: [json.Type.Option, [json.Type.BoundedString, MAX_NAME_LENGTH]],
    base: [json.Type.Option, [json.Type.BoundedMap, [json.Type.BoundedString, MAX_HASH_LENGTH], [json.Type.Constant, ''], MAX_BASE_WIDTH]],
    author: [json.Type.BoundedString, MAX_KEY_ID_LENGTH],
    authorKey: [json.Type.BoundedString, MAX_PUBLIC_KEY_LENGTH],
    signature: [json.Type.BoundedString, MAX_SIGNATURE_LENGTH],
};
