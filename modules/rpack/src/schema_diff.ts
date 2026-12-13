// The schema diff: the update that takes a schema from its base, the state
// its releases leave it in, to the desired model, item by item.
//
// The hand rules run first, on the base's tables. The table diff then writes
// the rules from the result to the desired tables, in five phases, each
// sorted by table and then column:
//
//   1. add-column
//   2. add-table, a new table after the new tables it references (by a local
//      FK or EXISTS); a table on a reference cycle is added without its FKs
//      and restrictions, which phase 3 sets
//   3. set-fks, set-restrictions, set-concurrent-deletes where the effective
//      value differs, plus what phase 2 deferred; dropped tables that
//      reference each other in a cycle have those references cleared
//   4. drop-table, referencing tables first
//   5. drop-column
//
// Everything is added before anything refers to it, and after phase 3 nothing
// that stays refers to what phases 4 and 5 remove.
//
// A column whose definition changed, or a kept table whose identity provider
// changed, can't change in place, and is refused: what changes it is a reset,
// which drops it and adds it again, empty. Every item of the schema gets an
// answer: a table, a column, one of a table's four settings, or a param. It
// has a status, the rules the update has for it, whether it is breaking, and
// its refusal, if it has one. A refusal stops nothing that follows. The update
// is offered only when nothing is refused, and after rdb's rule check has
// applied every one of its rules to the base's tables.

import {
    applyMigrationRules, collectExistsAtoms, splitTableRef, validateSchemaParams,
    type ColumnDef, type ColumnType, type FKs, type IdProvider, type MigrationRule, type Restorable, type Restriction,
    type RSchema, type RSchemaView, type SchemaParamDecl, type TableDef,
} from "@hhs3/rdb";
import type { Version } from "@hhs3/mvt";

import {
    effectiveConcurrentDeletes, effectiveFks, sameColumn, sameConcurrentDeletes, sameFks, sameIdProvider, sameParamDecl, sameRestrictions,
    tableDifferences, tablesOf, type SourceRule,
} from "./model.js";
import type { Locator, Where } from "./source.js";
import { columnKey, decideResets, isRequired, resetRules } from "./schema_reset.js";
import { subjectKey, type DiffRefusal, type Subject, type TableSetting } from "./subject.js";

// A side of a diff: a schema's tables and its params.
export type SchemaSide = { tables: Map<string, TableDef>; params?: Map<string, SchemaParamDecl> };

// What an item is in the desired model against the base. `reset` is an item
// both have that the update drops: it comes back empty, with the desired
// definition.
export type ItemStatus = 'unchanged' | 'added' | 'changed' | 'dropped' | 'reset';

// An item's definition on one side: a param's declaration, a table's or a
// column's definition, or a setting's effective value. A table with no
// identity provider has null for it.
export type ItemDef = SchemaParamDecl | TableDef | ColumnDef | FKs | Restriction[] | boolean | IdProvider | null;

// One item of the schema. `rules` are what the update does for it, in the
// update's order. When anything is refused they are for showing: they are
// no update of their own.
export type SchemaItem = {
    subject: Subject;
    status: ItemStatus;
    base?: ItemDef;
    desired?: ItemDef;
    rules: SourceRule[];
    breaking: boolean;
    refusal?: DiffRefusal;
};

// The rules of an update, and the params it declares.
export type SchemaUpdate = { rules: SourceRule[]; params: SchemaParamDecl[] };

// What `diffSchema` finds. `schema` is the name it was given, and `desired`
// the desired tables, which the update has to reach. `update` is there only
// when `refusals` is empty.
export type SchemaDiff = {
    schema: string;
    desired: Map<string, TableDef>;
    items: SchemaItem[];
    refusals: DiffRefusal[];
    update?: SchemaUpdate;
};

// `handRules` run first, each with its place in a source file, if it has one.
// `mayReset` allows a reset of the items it names (see schema_reset.ts).
// `restorable` is what a restore among the hand rules may bring back, and
// `locate` places each refusal in a source file.
export type DiffSchemaOptions = {
    handRules?: SourceRule[];
    mayReset?: Subject[];
    restorable?: Restorable;
    locate?: Locator;
};

// What `previewSchemaUpdate` finds: the update is refused, has nothing to
// sign, or is ready, with the schema as it would leave it.
export type SchemaUpdateStep =
    | { kind: 'refused'; refusals: DiffRefusal[] }
    | { kind: 'unchanged' }
    | { kind: 'ready'; update: SchemaUpdate; version: string; view: RSchemaView };

const byName = (a: string, b: string) => (a < b ? -1 : a > b ? 1 : 0);

// The local tables a table's FKs and EXISTS atoms name.
export function localReferences(def: TableDef): Set<string> {
    const out = new Set<string>();
    for (const target of Object.values(def.fks ?? {})) {
        const [group, table] = splitTableRef(target);
        if (group === undefined) out.add(table);
    }
    for (const restriction of def.restrictions ?? []) {
        for (const atom of collectExistsAtoms(restriction.rule)) {
            const [group, table] = splitTableRef(atom.table);
            if (group === undefined) out.add(table);
        }
    }
    return out;
}

// The tables among `names` that lie on a reference cycle (self references
// don't count: a table may name itself).
function onCycles(names: string[], refs: (name: string) => Set<string>): Set<string> {
    const within = new Set(names);
    const edges = new Map(names.map((n) => [n, [...refs(n)].filter((r) => r !== n && within.has(r)).sort(byName)]));
    const out = new Set<string>();
    // Tarjan's strongly connected components.
    let counter = 0;
    const index = new Map<string, number>();
    const low = new Map<string, number>();
    const stack: string[] = [];
    const onStack = new Set<string>();
    const visit = (v: string) => {
        index.set(v, counter);
        low.set(v, counter);
        counter += 1;
        stack.push(v);
        onStack.add(v);
        for (const w of edges.get(v)!) {
            if (!index.has(w)) {
                visit(w);
                low.set(v, Math.min(low.get(v)!, low.get(w)!));
            } else if (onStack.has(w)) {
                low.set(v, Math.min(low.get(v)!, index.get(w)!));
            }
        }
        if (low.get(v) === index.get(v)) {
            const component: string[] = [];
            let w: string;
            do {
                w = stack.pop()!;
                onStack.delete(w);
                component.push(w);
            } while (w !== v);
            if (component.length > 1) for (const c of component) out.add(c);
        }
    };
    for (const name of [...names].sort(byName)) if (!index.has(name)) visit(name);
    return out;
}

// `names` ordered so a name comes after the ones it `needs` (among `names`),
// ties by name. The graph must be acyclic.
function orderAfter(names: string[], needs: (name: string) => Set<string>): string[] {
    const pending = [...names].sort(byName);
    const placed = new Set<string>();
    const out: string[] = [];
    while (pending.length > 0) {
        const i = pending.findIndex((n) => [...needs(n)].every((m) => m === n || placed.has(m) || !pending.includes(m)));
        const [next] = pending.splice(i === -1 ? 0 : i, 1);
        placed.add(next);
        out.push(next);
    }
    return out;
}

function withoutReferences(def: TableDef): TableDef {
    const { fks: _fks, restrictions: _restrictions, ...rest } = def;
    return rest;
}

// The rules that take `working` to `desired`, and what can't change in place.
// A refusal stops nothing: every other change still gets its rules, and a
// refused new column gets none.
export function diffTables(
    schema: string,
    working: Map<string, TableDef>,
    desired: Map<string, TableDef>,
    locate?: Locator,
): { rules: MigrationRule[]; refusals: DiffRefusal[] } {
    const kept = [...desired.keys()].filter((t) => working.has(t)).sort(byName);
    const added = [...desired.keys()].filter((t) => !working.has(t)).sort(byName);
    const dropped = [...working.keys()].filter((t) => !desired.has(t)).sort(byName);

    const refusals: DiffRefusal[] = [];
    const refusedNew = new Set<string>();
    for (const table of kept) {
        const w = working.get(table)!;
        const d = desired.get(table)!;
        if (!sameIdProvider(w, d)) {
            const subject: Subject = { kind: 'table-setting', schema, table, setting: 'id-provider' };
            refusals.push({
                code: 'table-id-provider-changed',
                subject,
                message: `${schema} ${table}: its identity provider changes, which a table can't do in place`,
                ...where(locate?.(subject)),
            });
        }
        for (const column of Object.keys(d.columns).sort(byName)) {
            const before = w.columns[column];
            const after = d.columns[column];
            const subject: Subject = { kind: 'column', schema, table, column };
            if (before !== undefined && !sameColumn(before, after)) {
                refusals.push({
                    code: 'column-redefined',
                    subject,
                    message: `${schema} ${table}.${column}: its definition changes, and a column can't be redefined in place`,
                    ...where(locate?.(subject)),
                });
            }
            if (before === undefined && isRequired(after)) {
                refusedNew.add(columnKey(table, column));
                refusals.push({
                    code: 'column-needs-default',
                    subject,
                    message: `${schema} ${table}.${column}: a new NOT NULL column needs a DEFAULT for the rows already there`,
                    hint: 'give it a DEFAULT, or make it NULL',
                    ...where(locate?.(subject)),
                });
            }
        }
    }

    const rules: MigrationRule[] = [];

    // 1. add-column
    for (const table of kept) {
        const w = working.get(table)!;
        const d = desired.get(table)!;
        for (const column of Object.keys(d.columns).sort(byName)) {
            if (w.columns[column] === undefined && !refusedNew.has(columnKey(table, column))) rules.push({ rule: 'add-column', table, column, def: d.columns[column] });
        }
    }

    // 2. add-table
    const newRefs = (t: string) => localReferences(desired.get(t)!);
    const cyclic = onCycles(added, newRefs);
    for (const table of [...cyclic].sort(byName)) rules.push({ rule: 'add-table', def: withoutReferences(desired.get(table)!) });
    const acyclic = added.filter((t) => !cyclic.has(t));
    for (const table of orderAfter(acyclic, newRefs)) rules.push({ rule: 'add-table', def: desired.get(table)! });

    // 3. settings
    const setAll = (table: string, def: TableDef, from: TableDef) => {
        if (!sameFks(from, def)) rules.push({ rule: 'set-fks', table, fks: effectiveFks(def) });
        if (!sameRestrictions(from, def)) rules.push({ rule: 'set-restrictions', table, restrictions: def.restrictions ?? [] });
        if (!sameConcurrentDeletes(from, def)) rules.push({ rule: 'set-concurrent-deletes', table, value: effectiveConcurrentDeletes(def) });
    };
    const settingsOf = new Map<string, () => void>();
    for (const table of kept) settingsOf.set(table, () => setAll(table, desired.get(table)!, working.get(table)!));
    for (const table of cyclic) settingsOf.set(table, () => setAll(table, desired.get(table)!, withoutReferences(desired.get(table)!)));
    const droppedRefs = (t: string) => localReferences(working.get(t)!);
    const droppedCycles = onCycles(dropped, droppedRefs);
    for (const table of droppedCycles) {
        settingsOf.set(table, () => {
            const def = working.get(table)!;
            if (Object.keys(effectiveFks(def)).length > 0) rules.push({ rule: 'set-fks', table, fks: {} });
            if ((def.restrictions ?? []).length > 0) rules.push({ rule: 'set-restrictions', table, restrictions: [] });
        });
    }
    for (const table of [...settingsOf.keys()].sort(byName)) settingsOf.get(table)!();

    // 4. drop-table: a table goes once no remaining dropped table names it
    const remaining = new Set(dropped);
    const namedBy = (t: string) => new Set(dropped.filter((o) => o !== t && remaining.has(o) && !droppedCycles.has(o) && droppedRefs(o).has(t)));
    while (remaining.size > 0) {
        const next = [...remaining].sort(byName).find((t) => namedBy(t).size === 0) ?? [...remaining].sort(byName)[0];
        remaining.delete(next);
        rules.push({ rule: 'drop-table', table: next });
    }

    // 5. drop-column
    for (const table of kept) {
        const w = working.get(table)!;
        const d = desired.get(table)!;
        for (const column of Object.keys(w.columns).sort(byName)) {
            if (d.columns[column] === undefined) rules.push({ rule: 'drop-column', table, column });
        }
    }

    return { rules, refusals };
}

function where(w: Where | undefined): { where?: Where } {
    return w === undefined ? {} : { where: w };
}

// Rules that can remove data or change who may write, for the major-bump
// warning.
export function isBreaking(rule: MigrationRule): boolean {
    return rule.rule === 'drop-table' || rule.rule === 'drop-column' || rule.rule.startsWith('set-');
}

// The params' items, and the params an update declares. A param can't be
// removed or change, and a new one needs a default for the groups that
// already run the schema.
export function diffSchemaParams(
    schema: string,
    current: Map<string, SchemaParamDecl> | undefined,
    desired: Map<string, SchemaParamDecl> | undefined,
    locate?: Locator,
): { added: SchemaParamDecl[]; items: SchemaItem[]; refusals: DiffRefusal[] } {
    const cur = current ?? new Map<string, SchemaParamDecl>();
    const des = desired ?? new Map<string, SchemaParamDecl>();
    const added: SchemaParamDecl[] = [];
    const items: SchemaItem[] = [];
    // a removed param is not in the source: it is placed at its schema
    const placed = (subject: Subject) => where(locate?.(subject) ?? locate?.({ kind: 'schema', schema }));
    const item = (subject: Subject, status: ItemStatus, base: SchemaParamDecl | undefined, wanted: SchemaParamDecl | undefined, refusal?: DiffRefusal): SchemaItem => ({
        subject, status, ...(base !== undefined ? { base } : {}), ...(wanted !== undefined ? { desired: wanted } : {}), rules: [], breaking: false,
        ...(refusal !== undefined ? { refusal } : {}),
    });

    for (const [name, decl] of [...cur].sort(([a], [b]) => byName(a, b))) {
        const subject: Subject = { kind: 'schema-param', schema, param: name };
        const wanted = des.get(name);
        if (wanted === undefined) {
            items.push(item(subject, 'dropped', decl, undefined, {
                code: 'schema-param-removed', subject, message: `schema ${schema}: param :${name} is missing; schema params can't be removed`, ...placed(subject),
            }));
        } else if (!sameParamDecl(decl, wanted)) {
            items.push(item(subject, 'changed', decl, wanted, {
                code: 'schema-param-redefined', subject, message: `schema ${schema}: param :${name} changes definition, and a schema param can't change`, ...placed(subject),
            }));
        } else {
            items.push(item(subject, 'unchanged', decl, wanted));
        }
    }

    for (const [name, decl] of [...des].sort(([a], [b]) => byName(a, b))) {
        if (cur.has(name)) continue;
        const subject: Subject = { kind: 'schema-param', schema, param: name };
        if (decl.default === undefined) {
            items.push(item(subject, 'added', undefined, decl, {
                code: 'schema-param-needs-default', subject, message: `schema ${schema}: new param :${name} needs a DEFAULT value`, ...placed(subject),
            }));
            continue;
        }
        // the rest of the write's check of the update's params, one param at a time so that its refusal is on its item
        const reason = validateSchemaParams([decl], true);
        if (reason !== undefined) {
            items.push(item(subject, 'added', undefined, decl, {
                code: 'schema-param-refused', subject, message: `ALTER SCHEMA ${schema}: ${reason}`, ...placed(subject),
            }));
            continue;
        }
        added.push(decl);
        items.push(item(subject, 'added', undefined, decl));
    }

    return { added, items, refusals: items.flatMap((i) => (i.refusal !== undefined ? [i.refusal] : [])) };
}

// The diff of a schema, `name`, from `base` to `desired`. It reads nothing
// but its arguments. Both models are taken as valid schemas: what is wrong
// in a way a rule shows ends as `rule-refused` on its item.
export function diffSchema(name: string, base: SchemaSide, desired: SchemaSide, options: DiffSchemaOptions = {}): SchemaDiff {
    const handRules = options.handRules ?? [];
    const { locate, restorable } = options;
    const placed = (subject: Subject) => where(locate?.(subject));
    const params = diffSchemaParams(name, base.params, desired.params, locate);
    const typeOf = paramTypes(base, desired);
    const result = (items: SchemaItem[], refusals: DiffRefusal[], update?: SchemaUpdate): SchemaDiff => ({
        schema: name, desired: desired.tables, items, refusals, ...(update !== undefined ? { update } : {}),
    });

    // The hand rules, on the base's tables. When rdb refuses one, the tables
    // the diff would start from are not known: there are no table items.
    const tables = new Map(base.tables);
    const hand = applyMigrationRules(tables, handRules.map((h) => h.rule), typeOf, restorable);
    if (!hand.ok) {
        const refusal: DiffRefusal = {
            code: 'hand-rule-refused', subject: { kind: 'schema', schema: name }, message: `ALTER SCHEMA ${name}: ${hand.reason}`, ...where(handRules[hand.index]?.where),
        };
        return result(params.items, [...params.refusals, refusal]);
    }

    // The resets, decided before any rule is written, then their rules,
    // checked as the hand rules are. When rdb refuses one, the tables the diff
    // would start from are not known either.
    const drops = handDrops(handRules, base.tables);
    const kept = (table: string) => base.tables.has(table) && desired.tables.has(table) && !drops.tables.has(table);
    const plan = decideResets(name, kept, tables, desired.tables, options.mayReset ?? [], locate);
    const resets = resetRules(name, tables, desired.tables, plan);
    const reset = applyMigrationRules(tables, resets.map((r) => r.rule), typeOf, restorable);
    if (!reset.ok) {
        const item = resets[reset.index]!.item;
        const refusal: DiffRefusal = { code: 'reset-refused', subject: item, message: `ALTER SCHEMA ${name}: ${reset.reason}`, ...placed(item) };
        return result(params.items, [...params.refusals, refusal]);
    }
    for (const table of plan.tables) drops.tables.add(table);
    for (const { table, column } of plan.columns) drops.columns.add(columnKey(table, column));

    const diff = diffTables(name, tables, desired.tables, locate);

    // The items, and every rule under one of them. A reset's own rules go
    // under the reset item, also those on a table that is itself reset. So
    // does the table diff's set-... that puts a setting a reset cleared back
    // as the base has it, on a table that keeps its items: a setting that did
    // not change doesn't read as a breaking change of its own.
    const index = indexItems(name, base.tables, desired.tables, drops, [...handRules.map((h) => h.rule), ...resets.map((r) => r.rule), ...diff.rules]);
    for (const h of handRules) index.fileRule(h.rule).rules.push(sourceRule(h));
    const cleared = new Map<string, Subject>();
    for (const r of resets) {
        const item = index.byKey.get(subjectKey(r.item));
        if (item === undefined) throw new Error(`a reset of ${subjectKey(r.item)}, which has no item (a bug in rpack)`);
        item.rules.push({ rule: r.rule });
        if (r.role === 'clear') cleared.set(JSON.stringify([tableOf(r.rule), settingOf(r.rule)]), r.item);
    }
    const diffItems = diff.rules.map((rule) => {
        const table = tableOf(rule);
        const setting = settingOf(rule);
        const owner = setting === undefined ? undefined : cleared.get(JSON.stringify([table, setting]));
        const putBack = owner !== undefined && index.inner(table) && sameSetting(base.tables.get(table)!, desired.tables.get(table)!, setting!);
        const item = putBack ? index.byKey.get(subjectKey(owner))! : index.fileRule(rule);
        item.rules.push({ rule });
        return item;
    });

    // Each refusal on its item. A refusal can have no item only through the
    // hand rules: a table they restore, or drop and add again, that the
    // desired model then changes in a way that can't be done in place. It
    // stays in the list, on no item.
    const loose: DiffRefusal[] = [];
    for (const refusal of [...plan.refusals, ...diff.refusals]) {
        const item = index.byKey.get(subjectKey(refusal.subject));
        if (item === undefined) { loose.push(refusal); continue; }
        if (item.refusal !== undefined) {
            // a column whose reset is refused is also redefined: the reset's refusal says more
            if (refusal.code === 'column-redefined' && RESET_REFUSALS.has(item.refusal.code)) continue;
            throw new Error(`two refusals of ${subjectKey(refusal.subject)} (a bug in rpack)`);
        }
        item.refusal = refusal;
    }
    const items = [...params.items, ...index.items];
    const refusals = [...items.flatMap((i) => (i.refusal !== undefined ? [i.refusal] : [])), ...loose];

    // rdb's rule check over the table diff's rules, which then follow the
    // hand rules. With a refusal beside them they may not apply, and that is
    // already known.
    if (refusals.length === 0) {
        const check = applyMigrationRules(tables, diff.rules, typeOf, restorable);
        if (!check.ok) {
            const item = diffItems[check.index]!;
            const refusal: DiffRefusal = { code: 'rule-refused', subject: item.subject, message: `ALTER SCHEMA ${name}: ${check.reason}`, ...placed(item.subject) };
            item.refusal = refusal;
            refusals.push(refusal);
        }
    }

    for (const item of index.items) item.breaking = isBreakingItem(item, base.tables);
    if (refusals.length > 0) return result(items, refusals);
    return result(items, refusals, {
        rules: [...handRules.map(sourceRule), ...resets.map((r) => ({ rule: r.rule })), ...diff.rules.map((rule) => ({ rule }))],
        params: params.added,
    });
}

// The update as the schema object would take it, at `at` and at `version`:
// what only the object knows, such as its versions, is asked of it. A diff
// with refusals is refused, and one with no rules and no params has nothing
// to sign.
export async function previewSchemaUpdate(diff: SchemaDiff, target: { object: RSchema; at: Version; version: string }): Promise<SchemaUpdateStep> {
    if (diff.refusals.length > 0) return { kind: 'refused', refusals: diff.refusals };
    const update = diff.update!;
    if (update.rules.length === 0 && update.params.length === 0) return { kind: 'unchanged' };
    const preview = await target.object.previewUpdate(update.rules.map((r) => r.rule), {
        version: target.version, at: target.at, ...(update.params.length > 0 ? { params: update.params } : {}),
    });
    if (preview.refused !== undefined) {
        return {
            kind: 'refused',
            refusals: [{ code: 'update-refused', subject: { kind: 'schema', schema: diff.schema }, message: `ALTER SCHEMA ${diff.schema}: ${preview.refused}` }],
        };
    }
    const left = tableDifferences(diff.schema, tablesOf(preview.view), diff.desired);
    if (left.length > 0) throw new Error(`the update of ${diff.schema} doesn't reach the desired tables (a bug in rpack): ${left.join('; ')}`);
    return { kind: 'ready', update, version: target.version, view: preview.view };
}

const RESET_REFUSALS = new Set(['reset-only-column', 'reset-id-provider-column', 'column-needs-default']);

// A param's type in the base, else in the desired model: a new param refused
// for its default still has a type its rules can read.
function paramTypes(base: SchemaSide, desired: SchemaSide): (param: string) => ColumnType | undefined {
    return (param) => (base.params?.get(param) ?? desired.params?.get(param))?.type;
}

// The tables as the hand rules leave them, which a reset's hint is written
// from. Undefined when rdb refuses a hand rule.
export function tablesAfterHandRules(base: SchemaSide, desired: SchemaSide, handRules: SourceRule[], restorable?: Restorable): Map<string, TableDef> | undefined {
    const tables = new Map(base.tables);
    return applyMigrationRules(tables, handRules.map((h) => h.rule), paramTypes(base, desired), restorable).ok ? tables : undefined;
}

function sourceRule(h: SourceRule): SourceRule {
    return { rule: h.rule, ...(h.where !== undefined ? { where: h.where } : {}) };
}

// What the update drops of the base, by name: tables, and columns of the
// tables it doesn't drop.
export type Drops = { tables: Set<string>; columns: Set<string> };

function handDrops(rules: SourceRule[], base: Map<string, TableDef>): Drops {
    const drops: Drops = { tables: new Set(), columns: new Set() };
    for (const { rule } of rules) {
        if (rule.rule === 'drop-table' && base.has(rule.table)) drops.tables.add(rule.table);
        if (rule.rule === 'drop-column' && base.get(rule.table)?.columns[rule.column] !== undefined) drops.columns.add(columnKey(rule.table, rule.column));
    }
    return drops;
}

const SETTINGS: TableSetting[] = ['fks', 'restrictions', 'concurrent-deletes', 'id-provider'];

function settingValue(def: TableDef, setting: TableSetting): ItemDef {
    switch (setting) {
        case 'fks': return effectiveFks(def);
        case 'restrictions': return def.restrictions ?? [];
        case 'concurrent-deletes': return effectiveConcurrentDeletes(def);
        case 'id-provider': return def.idProvider ?? null;
    }
}

export function sameSetting(a: TableDef, b: TableDef, setting: TableSetting): boolean {
    switch (setting) {
        case 'fks': return sameFks(a, b);
        case 'restrictions': return sameRestrictions(a, b);
        case 'concurrent-deletes': return sameConcurrentDeletes(a, b);
        case 'id-provider': return sameIdProvider(a, b);
    }
}

export function settingOf(rule: MigrationRule): TableSetting | undefined {
    if (rule.rule === 'set-fks') return 'fks';
    if (rule.rule === 'set-restrictions') return 'restrictions';
    if (rule.rule === 'set-concurrent-deletes') return 'concurrent-deletes';
    return undefined;
}

export function tableOf(rule: MigrationRule): string {
    return rule.rule === 'add-table' ? rule.def.name : rule.table;
}

type ItemIndex = {
    // the table items by name, each followed by its settings and its columns
    items: SchemaItem[];
    byKey: Map<string, SchemaItem>;
    // Whether a table has items of its columns and settings: both models
    // have it, and the update doesn't drop it.
    inner(table: string): boolean;
    // The item a rule goes under: a rule that adds, drops or restores a
    // table, and any rule on a table without inner items, under the table's;
    // a rule that names a column under the column's; any other set-... under
    // its setting's.
    fileRule(rule: MigrationRule): SchemaItem;
};

// The items of the tables of `base` and `desired`, and of the tables and
// columns that only `rules` name. An item's status comes from the two models
// and from what the update drops, never from the tables as rules leave them.
function indexItems(schema: string, base: Map<string, TableDef>, desired: Map<string, TableDef>, drops: Drops, rules: MigrationRule[]): ItemIndex {
    const inner = (table: string) => base.has(table) && desired.has(table) && !drops.tables.has(table);
    const tableNames = new Set([...base.keys(), ...desired.keys()]);
    const ruleColumns = new Map<string, Set<string>>();
    for (const rule of rules) {
        const table = tableOf(rule);
        tableNames.add(table);
        if (inner(table) && (rule.rule === 'add-column' || rule.rule === 'drop-column' || rule.rule === 'restore-column')) {
            let columns = ruleColumns.get(table);
            if (columns === undefined) ruleColumns.set(table, columns = new Set());
            columns.add(rule.column);
        }
    }

    const items: SchemaItem[] = [];
    const byKey = new Map<string, SchemaItem>();
    const push = (subject: Subject, status: ItemStatus, b: ItemDef | undefined, d: ItemDef | undefined) => {
        const item: SchemaItem = { subject, status, ...(b !== undefined ? { base: b } : {}), ...(d !== undefined ? { desired: d } : {}), rules: [], breaking: false };
        items.push(item);
        byKey.set(subjectKey(subject), item);
    };
    for (const table of [...tableNames].sort(byName)) {
        const b = base.get(table);
        const d = desired.get(table);
        const status: ItemStatus = b !== undefined && d !== undefined ? (drops.tables.has(table) ? 'reset' : 'unchanged')
            : d !== undefined ? 'added' : b !== undefined ? 'dropped' : 'unchanged';
        push({ kind: 'table', schema, table }, status, b, d);
        if (!inner(table)) continue;
        for (const setting of SETTINGS) {
            push({ kind: 'table-setting', schema, table, setting }, sameSetting(b!, d!, setting) ? 'unchanged' : 'changed', settingValue(b!, setting), settingValue(d!, setting));
        }
        const columns = new Set([...Object.keys(b!.columns), ...Object.keys(d!.columns), ...(ruleColumns.get(table) ?? [])]);
        for (const column of [...columns].sort(byName)) {
            const bc = b!.columns[column];
            const dc = d!.columns[column];
            const columnStatus: ItemStatus = bc !== undefined && dc !== undefined
                ? (drops.columns.has(columnKey(table, column)) ? 'reset' : sameColumn(bc, dc) ? 'unchanged' : 'changed')
                : dc !== undefined ? 'added' : bc !== undefined ? 'dropped' : 'unchanged';
            push({ kind: 'column', schema, table, column }, columnStatus, bc, dc);
        }
    }

    const fileRule = (rule: MigrationRule): SchemaItem => {
        const table = tableOf(rule);
        const tableItem = byKey.get(subjectKey({ kind: 'table', schema, table }))!;
        if (rule.rule === 'add-table' || rule.rule === 'drop-table' || rule.rule === 'restore-table' || !inner(table)) return tableItem;
        if (rule.rule === 'add-column' || rule.rule === 'drop-column' || rule.rule === 'restore-column') {
            return byKey.get(subjectKey({ kind: 'column', schema, table, column: rule.column }))!;
        }
        return byKey.get(subjectKey({ kind: 'table-setting', schema, table, setting: settingOf(rule)! }))!;
    };
    return { items, byKey, inner, fileRule };
}

// An item is breaking when one of its rules drops something, or sets a
// setting, of a table the base has, or when it is a setting that changes:
// a reset's clearing rule can have made the change already, and then no
// rule of the setting's is there.
function isBreakingItem(item: SchemaItem, base: Map<string, TableDef>): boolean {
    if (item.subject.kind === 'table-setting' && item.status === 'changed') return true;
    return item.rules.some(({ rule }) => isBreaking(rule) && rule.rule !== 'add-table' && base.has(rule.table));
}
