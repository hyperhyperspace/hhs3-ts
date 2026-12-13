// Semantic (position-dependent) validation for RSchema payloads, layered on
// top of the format checks in validate.ts.
//
//   create        - format + the author's signature, at the empty position
//   schema-update - format + the author's signature + a version above every
//                   version at `at` (so versions increase along every causal
//                   path) + a well-placed base, if it has one + per-rule
//                   applicability against the state the rules apply to: the
//                   one at the base, or else the one at the entry's parent
//                   frontier `at`. Rules within one update apply sequentially:
//                   later rules see the effect of earlier ones.
//
// Anyone may sign an update: no rule depends on who the signer is. An entry
// binds nobody until a table group's authority deploys it.
//
// An update with a base discards the entries below it that its base leaves
// out (see resolve.ts), and two rules keep that from touching data unasked:
//
//   - it BRINGS BACK ONLY WHAT IT RESTORES: a table or column that its base
//     has, and the state it is written on lacks, is in the state it results in
//     only when a restore rule names it. Such a table or column returns
//     holding its old rows and values.
//   - a MERGE BACK (a base and no rules) also adopts no foreign key: adopting
//     one deletes the rows that break it. A fork that changed a foreign key
//     sets it back in an entry of its own.
//
// So a merge is valid only over a fork that already has every table, column
// and foreign key its base has, and it changes no data: what a fork dropped
// or reset, it restores first, in an entry of its own.
//
// Restores (restore-table, restore-column) bring back what was dropped, as it
// was. They work with a base, where they name what may come back, and without
// one, where they undo a drop in the entry's own past. The rows written while
// a column was gone have no value for it, so restoring a column that is not
// nullable and has no default takes a backfill. That keeps the rule ADD
// COLUMN already has: a column that rows may lack has something for them to
// read.
//
// Applicability is checked at one state only: slot conflicts across forks
// (e.g. concurrent add-table of the same name on two branches) are NOT
// validity errors — they merge by per-slot LWW at resolution time.

import { json } from "@hhs3/json";
import { HashSuite, KeyId, PublicKey } from "@hhs3/crypto";
import { Entry, Position } from "@hhs3/dag";
import {
    RContext, Version, version,
    validationFailure, validationOk, ValidationResult,
} from "@hhs3/mvt";
import { verifyPayloadSignature, deserializePublicKeyFromBase64, computeKeyId, validateKey } from "@hhs3/mvt";

import { CreateRSchemaPayload, SchemaUpdatePayload } from "./payload.js";
import { validateMigrationRule, validateRSchemaPayloadFormat, columnValueValid, type ValidateReason } from "./validate.js";
import { ColumnType, TableDef, MigrationRule } from "./payload.js";
import { collectExistsAtoms, collectRowFieldRefs, checkPredicateColumns, isValidSchemaName } from "./validate.js";
import { splitTableRef, whereEqualities } from "./payload.js";
import type { RSchema, RSchemaView, Restorable, Returning } from "./interfaces.js";
import { baseProblem, resolveWithUpdate } from "./resolve.js";
import { RSchemaViewImpl } from "./view.js";
import { compareSemver } from "../semver.js";

// What validating an op reads from its schema beyond its views: every entry
// of its DAG, to place a base and to resolve the state an update results in.
export type RSchemaOpHost = RSchema & {
    getContext(): RContext;
    loadEntries(): Promise<Entry[]>;
};

export type RSchemaValidationContext =
    | { mode: 'create'; ctx: RContext }
    | { mode: 'op'; schema: RSchemaOpHost; at: Version };

export async function validateRSchemaPayload(payload: json.Literal, context: RSchemaValidationContext): Promise<ValidationResult> {
    const formatResult = validateRSchemaPayloadFormat(payload);
    if (!formatResult.valid) return formatResult;

    if (context.mode === 'create') {
        return validateCreate(payload as CreateRSchemaPayload, context.ctx);
    }

    return validateUpdate(payload as SchemaUpdatePayload, context.schema, context.at);
}

// An entry carries the key it was signed with. That key has to be the one
// `author` names, and the signature has to verify with it at `at`.
async function signedByItsAuthor(
    payload: { author: KeyId; authorKey: string }, at: Version, hashSuite: HashSuite,
): Promise<boolean> {
    if (!validateKey(payload.authorKey).valid) return false;
    const key: PublicKey = deserializePublicKeyFromBase64(payload.authorKey);
    if (computeKeyId(key, hashSuite) !== payload.author) return false;
    return verifyPayloadSignature(payload as unknown as json.LiteralMap, at, async () => key);
}

async function validateCreate(create: CreateRSchemaPayload, ctx: RContext): Promise<ValidationResult> {
    if (create.action !== 'create') return validationFailure("RSchema creation action must be 'create'");
    if (!isValidSchemaName(create.name)) return validationFailure(`invalid schema name '${create.name}'`);

    if (!await signedByItsAuthor(create, version(), ctx.getHashSuite())) {
        return validationFailure(`schema create signature from '${create.author}' could not be verified`);
    }

    return validationOk();
}

async function validateUpdate(update: SchemaUpdatePayload, schema: RSchemaOpHost, at: Version): Promise<ValidationResult> {
    if (update.action !== 'schema-update') return validationFailure("RSchema op action must be 'schema-update'");

    if (!await signedByItsAuthor(update, at, schema.getContext().getHashSuite())) {
        return validationFailure(`schema-update signature from '${update.author}' could not be verified`);
    }

    const problem = await updateProblem(update, schema, at);
    return problem === undefined ? validationOk() : validationFailure(problem);
}

// What an update says, its signature aside.
export type UpdateContent = Pick<SchemaUpdatePayload, 'version' | 'migration' | 'params' | 'base'>;

// Why an update is not valid at `at`, its signature aside. Undefined when it is.
export async function updateProblem(update: UpdateContent, schema: RSchemaOpHost, at: Version): Promise<string | undefined> {
    // The state the update is written on.
    const current = await schema.getView(at, at);

    // The entries at `at` are the position's maxima, and versions increase
    // along every causal path, so checking them covers the whole past.
    for (const currentVersion of current.getVersions()) {
        if (compareSemver(update.version, currentVersion) <= 0) {
            return `schema-update version '${update.version}' is not above '${currentVersion}'`;
        }
    }

    // The state the update's rules apply to: the one at its base, if it has one.
    const restores = update.migration.filter(isRestore);
    const judgedByResult = update.base !== undefined || restores.length > 0;
    const entries = judgedByResult ? await schema.loadEntries() : undefined;
    let start = current;
    if (update.base !== undefined) {
        const base: Position = new Set(json.fromSet(update.base));
        const problem = baseProblem(entries!, at, base);
        if (problem !== undefined) return `schema-update base is invalid: ${problem}`;
        start = await schema.getView(base, base);
    }

    const effectiveParams = new Map<string, ColumnType>();
    for (const decl of start.getParams()) effectiveParams.set(decl.name, decl.type);
    for (const decl of update.params ?? []) {
        if (effectiveParams.has(decl.name)) {
            return `schema-update parameter ':${decl.name}' is already declared`;
        }
        effectiveParams.set(decl.name, decl.type);
    }

    const restorable = judgedByResult ? restorableAt(entries!, at, update.base) : undefined;
    if (!rulesApplicableAt(update.migration, start, (name) => effectiveParams.get(name), restorable)) {
        return "schema-update migration is not applicable at this version";
    }

    if (judgedByResult) {
        const result = new RSchemaViewImpl(schema, resolveWithUpdate(entries!, at, update), at, at);

        for (const restore of restores) {
            const reason = restoreProblem(restore, result, current);
            if (reason !== undefined) return `schema-update ${reason}`;
        }

        if (update.base !== undefined) {
            const restored = new Set(restores.map(nameOfRestored));
            const unasked = broughtBack(start, result, current).map(nameOfReturning).filter((what) => !restored.has(what));
            if (unasked.length > 0) {
                return `schema-update brings back ${unasked.join(', ')}, dropped or reset by the entries it discards: restore them by name`;
            }
        }

        if (isMergeBack(update)) {
            const adopted = adoptedForeignKeys(result, current);
            if (adopted.length > 0) {
                return `a merge back cannot adopt the foreign keys of ${adopted.join(', ')}: set them back in the fork first`;
            }
        }
    }

    return undefined;
}

// The tables and columns an update with a base would bring back at `at`. Each
// needs a restore rule in it.
export async function returningWith(update: UpdateContent, schema: RSchemaOpHost, at: Version): Promise<Returning[]> {
    if (update.base === undefined) return [];
    const base: Position = new Set(json.fromSet(update.base));
    const result = new RSchemaViewImpl(schema, resolveWithUpdate(await schema.loadEntries(), at, update), at, at);
    return broughtBack(await schema.getView(base, base), result, await schema.getView(at, at));
}

type RestoreRule = Extract<MigrationRule, { rule: 'restore-table' | 'restore-column' }>;

function isRestore(rule: MigrationRule): rule is RestoreRule {
    return rule.rule === 'restore-table' || rule.rule === 'restore-column';
}

// How a restore and broughtBack name a table or a column.
function nameOfTable(table: string): string { return `table '${table}'`; }
function nameOfColumn(table: string, column: string): string { return `column '${table}.${column}'`; }
function nameOfRestored(rule: RestoreRule): string {
    return rule.rule === 'restore-table' ? nameOfTable(rule.table) : nameOfColumn(rule.table, rule.column);
}
function nameOfReturning(what: Returning): string {
    return what.column === undefined ? nameOfTable(what.table) : nameOfColumn(what.table, what.column);
}

// What a restore rule would bring back in an update at `at` with this base:
// the table or column as it is in the state right after an entry that does
// nothing but restore it.
export function restorableAt(entries: Entry[], at: Version, base: json.Set | undefined): Restorable {
    const after = (rule: RestoreRule) =>
        resolveWithUpdate(entries, at, { version: '0.0.0', migration: [rule], ...(base !== undefined ? { base } : {}) });
    return {
        table: (name) => after({ rule: 'restore-table', table: name }).tables.get(name),
        column: (table, column) => after({ rule: 'restore-column', table, column }).tables.get(table)?.columns[column],
    };
}

// Why a restore rule is not valid in an update that results in `result`,
// written on `current`. What it names has to come back: live in the result,
// and not live, under that incarnation, in the state the update is written on.
// A column that comes back and is not nullable and has no default takes a
// backfill, and no other column does.
function restoreProblem(rule: RestoreRule, result: RSchemaView, current: RSchemaView): string | undefined {
    const what = nameOfRestored(rule);

    if (rule.rule === 'restore-table') {
        const incarnation = result.getTableIncarnation(rule.table);
        if (incarnation === undefined || incarnation === current.getTableIncarnation(rule.table)) {
            return `restores ${what}, which is not dropped`;
        }
        return undefined;
    }

    const incarnation = result.getColumnIncarnation(rule.table, rule.column);
    if (incarnation === undefined || incarnation === current.getColumnIncarnation(rule.table, rule.column)) {
        return `restores ${what}, which is not dropped`;
    }

    const def = result.getTable(rule.table)!.columns[rule.column];
    const required = !(def.nullable ?? false) && def.default === undefined;
    if (required && rule.backfill === undefined) {
        return `restores ${what} without a backfill: the column is not nullable and has no default, and the rows written while it was dropped have no value for it`;
    }
    if (!required && rule.backfill !== undefined) {
        return `gives a backfill for ${what}, which takes none: the column is nullable or has a default`;
    }
    if (rule.backfill !== undefined && !columnValueValid(rule.backfill, def)) {
        return `gives a backfill for ${what} that does not satisfy its type '${def.type}'`;
    }
    return undefined;
}

// An update with a base and nothing of its own: from it on, the schema is the
// state at its base.
export function isMergeBack(update: UpdateContent): boolean {
    return update.base !== undefined && update.migration.length === 0 && update.params === undefined;
}

// The tables and columns that an update with a base brings back: live in the
// state it results in under the incarnation its base has, and not live under
// that incarnation in the state it is written on. What the update's own rules
// add is not in its base, so it never counts.
function broughtBack(base: RSchemaView, result: RSchemaView, current: RSchemaView): Returning[] {
    const back: Returning[] = [];

    for (const table of result.getTableNames()) {
        const tableIncarnation = result.getTableIncarnation(table);
        if (base.getTableIncarnation(table) !== tableIncarnation) continue;      // the update's own table
        if (current.getTableIncarnation(table) !== tableIncarnation) {
            back.push({ table });
            continue;
        }
        for (const column of Object.keys(result.getTable(table)!.columns)) {
            const columnIncarnation = result.getColumnIncarnation(table, column);
            if (base.getColumnIncarnation(table, column) !== columnIncarnation) continue;
            if (current.getColumnIncarnation(table, column) !== columnIncarnation) back.push({ table, column });
        }
    }

    return back;
}

// The tables whose foreign keys a merge back would change. Nothing comes
// back, so every table of the result is in the state it is written on.
function adoptedForeignKeys(result: RSchemaView, current: RSchemaView): string[] {
    return result.getTableNames().filter((table) =>
        json.toStringNormalized(result.getFKs(table)) !== json.toStringNormalized(current.getFKs(table)));
}

// Per-rule applicability, applied sequentially over a working copy of the
// resolved tables at `at`. Exported for the schema-update author path.

export function rulesApplicableAt(
    rules: MigrationRule[],
    view: RSchemaView,
    resolveParam: (name: string) => ColumnType | undefined = (name) => view.getParam(name)?.type,
    restorable?: Restorable,
): boolean {
    const tables = new Map<string, TableDef>();
    for (const name of view.getTableNames()) {
        tables.set(name, view.getTable(name)!);
    }

    for (const rule of rules) {
        if (applyRule(tables, rule, resolveParam, restorable) !== undefined) return false;
    }

    return true;
}

export type MigrationCheck = { ok: true } | { ok: false; index: number; reason: string };

// Each rule's format check, then its applicability, in order over `tables`,
// which ends as the migrated table set (up to the first failing rule). For
// tools that plan updates: the same checks a schema-update gets, with the
// reason the first failing rule is refused.
export function applyMigrationRules(
    tables: Map<string, TableDef>,
    rules: MigrationRule[],
    resolveParam?: (name: string) => ColumnType | undefined,
    restorable?: Restorable,
): MigrationCheck {
    for (let index = 0; index < rules.length; index++) {
        const reason = validateMigrationRule(rules[index]) ?? applyRule(tables, rules[index], resolveParam, restorable);
        if (reason !== undefined) return { ok: false, index, reason };
    }
    return { ok: true };
}

// `where` fields of local exists atoms must be pub columns of the target
// (foreign targets are checked at group binding time, as for create).
function checkLocalPredicateTargets(
    def: TableDef,
    tables: Map<string, TableDef>,
    resolveParam?: (name: string) => ColumnType | undefined,
): ValidateReason {
    for (const target of Object.values(def.fks ?? {})) {
        const [group, table] = splitTableRef(target);
        if (group === undefined && !tables.has(table)) return `table '${def.name}': FK target '${table}' does not exist`;
    }

    for (const restriction of def.restrictions ?? []) {
        for (const atom of collectExistsAtoms(restriction.rule)) {
            const [group, table] = splitTableRef(atom.table);
            if (group !== undefined) continue;

            const target = tables.get(table);
            if (target === undefined) return `table '${def.name}': EXISTS target '${table}' does not exist`;

            for (const [field] of whereEqualities(atom.where)) {
                if (field === 'rowAuthor') continue;
                const column = target.columns[field];
                if (column === undefined || !(column.pub ?? false)) {
                    return `table '${def.name}': EXISTS field '${table}.${field}' is not a pub column`;
                }
            }
        }
        const reason = checkPredicateColumns(def, restriction.rule, (t) => tables.get(t), resolveParam);
        if (reason !== undefined) return `table '${def.name}': ${reason}`;
    }

    return undefined;
}

// A local FK or exists atom of another table that still names `table`.
function referenceTo(tables: Map<string, TableDef>, table: string): string | undefined {
    for (const [name, def] of tables) {
        if (name === table) continue;
        for (const [column, target] of Object.entries(def.fks ?? {})) {
            const [group, t] = splitTableRef(target);
            if (group === undefined && t === table) return `the FK ${name}.${column}`;
        }
        for (const restriction of def.restrictions ?? []) {
            for (const atom of collectExistsAtoms(restriction.rule)) {
                const [group, t] = splitTableRef(atom.table);
                if (group === undefined && t === table) return `an EXISTS in ${name}'s ${restriction.on} restriction`;
            }
        }
    }
    return undefined;
}

// Checks one rule against the working table set and applies it. Returns the
// reason the rule is not applicable, if it isn't.
function applyRule(
    tables: Map<string, TableDef>,
    rule: MigrationRule,
    resolveParam?: (name: string) => ColumnType | undefined,
    restorable?: Restorable,
): ValidateReason {
    switch (rule.rule) {
        // A restore puts back what `restorable` says it would bring. What is
        // already in the working set is left as it is: with a base, the
        // tables the rules apply to are the base's, which has it. Whether
        // the rule really brings something back is judged on the update's
        // result (restoreProblem).
        case 'restore-table': {
            if (tables.has(rule.table)) return undefined;
            const def = restorable?.table(rule.table);
            if (def === undefined) return `table '${rule.table}' has nothing to restore`;
            const withRestored = new Map(tables);
            withRestored.set(rule.table, def);
            const reason = checkLocalPredicateTargets(def, withRestored, resolveParam);
            if (reason !== undefined) return reason;
            tables.set(rule.table, def);
            return undefined;
        }
        case 'restore-column': {
            const def = tables.get(rule.table);
            if (def === undefined) return `table '${rule.table}' does not exist`;
            if (def.columns[rule.column] !== undefined) return undefined;
            const column = restorable?.column(rule.table, rule.column);
            if (column === undefined) return `column '${rule.table}.${rule.column}' has nothing to restore`;
            tables.set(rule.table, { ...def, columns: { ...def.columns, [rule.column]: column } });
            return undefined;
        }
        case 'add-table': {
            if (tables.has(rule.def.name)) return `table '${rule.def.name}' already exists`;
            const withNew = new Map(tables);
            withNew.set(rule.def.name, rule.def);
            const reason = checkLocalPredicateTargets(rule.def, withNew, resolveParam);
            if (reason !== undefined) return reason;
            tables.set(rule.def.name, rule.def);
            return undefined;
        }
        case 'drop-table': {
            if (!tables.has(rule.table)) return `table '${rule.table}' does not exist`;
            // best-effort durability: refuse to drop a table still referenced
            // by another table's local FK or exists atom. This is an `at`-only
            // check (per-slot LWW merges can still produce a dangling local
            // target on another branch — a later FK write against it is then
            // voided at-use, an exists over it is false).
            const reference = referenceTo(tables, rule.table);
            if (reference !== undefined) return `table '${rule.table}' is still referenced by ${reference}`;
            tables.delete(rule.table);
            return undefined;
        }
        case 'add-column': {
            const def = tables.get(rule.table);
            if (def === undefined) return `table '${rule.table}' does not exist`;
            if (def.columns[rule.column] !== undefined) return `column '${rule.table}.${rule.column}' already exists`;
            tables.set(rule.table, { ...def, columns: { ...def.columns, [rule.column]: rule.def } });
            return undefined;
        }
        case 'drop-column': {
            const def = tables.get(rule.table);
            if (def === undefined) return `table '${rule.table}' does not exist`;
            if (def.columns[rule.column] === undefined) return `column '${rule.table}.${rule.column}' does not exist`;
            const columns = { ...def.columns };
            delete columns[rule.column];
            if (Object.keys(columns).length === 0) return `column '${rule.table}.${rule.column}' is the table's last column`;
            // A table's identity provider is fixed for as long as the table
            // lives (resolve.ts takes it from the table's add), so a column it
            // names stays: the provider would name a column that may not hold
            // a key. Changing such a column is a reset of the table.
            if (def.idProvider !== undefined && (def.idProvider.keyIdColumn === rule.column || def.idProvider.publicKeyColumn === rule.column)) {
                return `column '${rule.table}.${rule.column}' is named by the table's identity provider`;
            }
            if ((def.fks ?? {})[rule.column] !== undefined) {
                return `column '${rule.table}.${rule.column}' still has an FK (drop it first with set-fks)`;
            }
            // best-effort durability: refuse if any exists atom (local target
            // = this table) still references the column as a where-field
            for (const [name, other] of tables) {
                for (const restriction of other.restrictions ?? []) {
                    for (const atom of collectExistsAtoms(restriction.rule)) {
                        const [group, t] = splitTableRef(atom.table);
                        if (group === undefined && t === rule.table
                            && whereEqualities(atom.where).some(([field]) => field === rule.column)) {
                            return `column '${rule.table}.${rule.column}' is still used by an EXISTS in ${name}'s ${restriction.on} restriction`;
                        }
                    }
                }
            }
            // refuse if THIS table's own restrictions still reference the column
            // as a subject-row field ($row.<col>, in cmp/like operands or as an
            // exists where-value)
            for (const restriction of def.restrictions ?? []) {
                if (collectRowFieldRefs(restriction.rule).has(rule.column)) {
                    return `column '${rule.table}.${rule.column}' is still used by the table's ${restriction.on} restriction`;
                }
            }
            tables.set(rule.table, { ...def, columns });
            return undefined;
        }
        case 'set-concurrent-deletes': {
            const def = tables.get(rule.table);
            if (def === undefined) return `table '${rule.table}' does not exist`;
            tables.set(rule.table, { ...def, concurrentDeletes: rule.value });
            return undefined;
        }
        case 'set-fks': {
            const def = tables.get(rule.table);
            if (def === undefined) return `table '${rule.table}' does not exist`;
            for (const [column, target] of Object.entries(rule.fks)) {
                if (def.columns[column] === undefined) return `FK column '${rule.table}.${column}' does not exist`;
                const [group, table] = splitTableRef(target);
                if (group === undefined && !tables.has(table)) return `FK target '${table}' of '${rule.table}.${column}' does not exist`;
            }
            tables.set(rule.table, { ...def, fks: rule.fks });
            return undefined;
        }
        case 'set-restrictions': {
            const def = tables.get(rule.table);
            if (def === undefined) return `table '${rule.table}' does not exist`;
            const updated = { ...def, restrictions: rule.restrictions };
            const reason = checkLocalPredicateTargets(updated, tables, resolveParam);
            if (reason !== undefined) return reason;
            tables.set(rule.table, updated);
            return undefined;
        }
    }
}
