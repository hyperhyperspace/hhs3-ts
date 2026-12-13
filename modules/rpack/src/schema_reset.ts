// Resets: dropping a column or a table and adding it again in one update. It
// comes back empty, with its new definition. A caller allows a reset by
// naming the item (`mayReset`); rpack writes the reset only for an item it
// would otherwise refuse, so allowing one is not ordering it, and writes its
// rules here.
//
// Which resets run is decided before any rule is written, from the tables as
// the hand rules leave them and the desired tables:
//
//   1. A listed column is reset when both have it, with two definitions.
//      Three cases are refused where they stand, with no rule written: the
//      column is its table's only column (rdb refuses to drop it), its
//      table's identity provider names it (rdb refuses that drop too), or its
//      new definition is required and has no default (the rows that stay
//      would have no value). The first two say to reset the table.
//   2. A listed table is reset when both have it and something in it is
//      still refused: its identity provider changes, a column is redefined
//      and not reset, or a new column is required and has no default.
//   3. A table's reset takes the place of what is inside it: the resets and
//      refusals of its columns go.
//
// The rules are, in order: what has to be cleared first, at most one rule per
// table and setting; then each column's drop with its add right after, so a
// table is never left with no column; then each table's drop, which the table
// diff adds again. What is cleared is what rdb's check of the drop looks for.
// The table diff then sets every setting that differs from the desired one,
// which puts back what was cleared and is still wanted.

import {
    collectExistsAtoms, collectRowFieldRefs, splitTableRef, whereEqualities,
    type ColumnDef, type FKs, type MigrationRule, type Restriction, type TableDef,
} from "@hhs3/rdb";

import { effectiveFks, sameColumn, sameIdProvider } from "./model.js";
import type { Locator, Where } from "./source.js";
import type { DiffRefusal, Subject } from "./subject.js";

// The resets to write: columns, by table and column, and tables.
export type Resets = { columns: { table: string; column: string }[]; tables: string[] };

// A rule of a reset, the reset item it is for, and its part: a rule that
// clears a setting first, a drop, or a column's add right after its drop.
export type ResetRule = { rule: MigrationRule; item: Subject; role: 'clear' | 'drop' | 'add' };

const byName = (a: string, b: string) => (a < b ? -1 : a > b ? 1 : 0);

// A column every row must have, which a new column can't be: the rows
// already there would have no value.
export function isRequired(def: ColumnDef): boolean {
    return !(def.nullable ?? false) && def.default === undefined;
}

// A table and a column as one key.
export function columnKey(table: string, column: string): string {
    return JSON.stringify([table, column]);
}

// Why a column can't be reset on its own, if it can't: it is its table's only
// column, or its table's identity provider names it. Both need the table's
// reset. A new definition that is required and has no default can't be
// reset into either, since the rows that stay would have no value.
export function columnResetBlocker(working: TableDef, desired: TableDef, column: string): 'reset-only-column' | 'reset-id-provider-column' | 'column-needs-default' | undefined {
    if (Object.keys(working.columns).length === 1) return 'reset-only-column';
    const provider = working.idProvider;
    if (provider !== undefined && (provider.keyIdColumn === column || provider.publicKeyColumn === column)) return 'reset-id-provider-column';
    if (isRequired(desired.columns[column]!)) return 'column-needs-default';
    return undefined;
}

// The resets to run, and the refusals of the ones that can't. `inner` tables
// are those both models have and the hand rules don't drop: `mayReset` is
// matched to them alone, by table, and by table and column. The schema a
// subject names is not read, and the subjects and refusals built here carry
// the diff's own name.
export function decideResets(
    schema: string,
    inner: (table: string) => boolean,
    working: Map<string, TableDef>,
    desired: Map<string, TableDef>,
    mayReset: Subject[],
    locate?: Locator,
): Resets & { refusals: DiffRefusal[] } {
    const listedTables = new Set<string>();
    const listedColumns = new Set<string>();
    for (const subject of mayReset) {
        if (subject.kind === 'table' && inner(subject.table)) listedTables.add(subject.table);
        if (subject.kind === 'column' && inner(subject.table)) listedColumns.add(columnKey(subject.table, subject.column));
    }
    const tableNames = [...new Set([...listedTables, ...[...listedColumns].map((key) => (JSON.parse(key) as [string, string])[0])])].sort(byName);

    const columns = new Map<string, string[]>();
    const refusals = new Map<string, DiffRefusal[]>();
    for (const table of tableNames) {
        const w = working.get(table)!;
        const d = desired.get(table)!;
        for (const column of Object.keys(d.columns).sort(byName)) {
            if (!listedColumns.has(columnKey(table, column))) continue;
            const before = w.columns[column];
            // nothing to reset: a column that is new, or that does not change
            if (before === undefined || sameColumn(before, d.columns[column]!)) continue;
            const blocker = columnResetBlocker(w, d, column);
            if (blocker !== undefined) {
                const subject: Subject = { kind: 'column', schema, table, column };
                const list = refusals.get(table) ?? [];
                list.push({ code: blocker, subject, ...blockerWords(schema, table, column, blocker), ...where(locate?.(subject)) });
                refusals.set(table, list);
                continue;
            }
            columns.set(table, [...(columns.get(table) ?? []), column]);
        }
    }

    // a table's reset takes the place of its columns', when something in it is still refused
    const tables: string[] = [];
    for (const table of [...listedTables].sort(byName)) {
        const w = working.get(table)!;
        const d = desired.get(table)!;
        const reset = new Set(columns.get(table) ?? []);
        const stillRefused = !sameIdProvider(w, d) || Object.keys(d.columns).some((column) => {
            const before = w.columns[column];
            if (before === undefined) return isRequired(d.columns[column]!);
            return !sameColumn(before, d.columns[column]!) && !reset.has(column);
        });
        if (!stillRefused) continue;
        tables.push(table);
        columns.delete(table);
        refusals.delete(table);
    }

    return {
        columns: [...columns].sort(([a], [b]) => byName(a, b)).flatMap(([table, names]) => names.map((column) => ({ table, column }))),
        tables,
        refusals: [...refusals].sort(([a], [b]) => byName(a, b)).flatMap(([, list]) => list),
    };
}

function blockerWords(schema: string, table: string, column: string, blocker: 'reset-only-column' | 'reset-id-provider-column' | 'column-needs-default'): { message: string; hint: string } {
    const name = `${schema} ${table}.${column}`;
    switch (blocker) {
        case 'reset-only-column': return { message: `${name}: its definition changes, and it is the table's only column`, hint: 'reset the table' };
        case 'reset-id-provider-column': return { message: `${name}: its definition changes, and the table's identity provider names it`, hint: 'reset the table' };
        case 'column-needs-default': return { message: `${name}: a new NOT NULL column needs a DEFAULT for the rows already there`, hint: 'give it a DEFAULT, or make it NULL' };
    }
}

function where(w: Where | undefined): { where?: Where } {
    return w === undefined ? {} : { where: w };
}

// Whether a table reference names `table` of the schema itself: an EXISTS or
// a foreign key over a bound name is over another group's table.
function namesLocal(ref: string, table: string): boolean {
    const [group, name] = splitTableRef(ref);
    return group === undefined && name === table;
}

// Whether a restriction of `owner` reads `column` of `table`, as rdb's check
// of the column's drop looks for it: as a field of its own table's row, or in
// an EXISTS over `table` that compares it.
function readsColumn(owner: string, restriction: Restriction, table: string, column: string): boolean {
    if (owner === table && collectRowFieldRefs(restriction.rule).has(column)) return true;
    return collectExistsAtoms(restriction.rule).some((atom) => namesLocal(atom.table, table) && whereEqualities(atom.where).some(([field]) => field === column));
}

// The rules that reset `resets` on `tables`, as `desired` has them. `schema`
// names the items the rules are for. An item listed twice is reset once, and
// a column of a table that is reset is left to its table's reset.
export function resetRules(schema: string, tables: Map<string, TableDef>, desired: Map<string, TableDef>, resets: Resets): ResetRule[] {
    // a list from another program may name an item twice, or a column of a table it also resets
    const resetTables = [...new Set(resets.tables)].sort(byName);
    const reset = new Set(resetTables);
    const columns = [...new Map(resets.columns.filter(({ table }) => !reset.has(table)).map((c) => [columnKey(c.table, c.column), c] as const)).values()]
        .sort((a, b) => byName(a.table, b.table) || byName(a.column, b.column));
    const order: { subject: Subject; table: string; column?: string }[] = [
        ...columns.map(({ table, column }) => ({ subject: { kind: 'column', schema, table, column } as Subject, table, column })),
        ...resetTables.map((table) => ({ subject: { kind: 'table', schema, table } as Subject, table })),
    ];

    // what each table keeps of a setting, and the first reset that clears it
    const fks = new Map<string, { value: FKs; item: Subject }>();
    const restrictions = new Map<string, { value: Restriction[]; item: Subject }>();
    const clearFks = (owner: string, keep: (column: string, target: string) => boolean, item: Subject) => {
        const current = fks.get(owner)?.value ?? effectiveFks(tables.get(owner)!);
        const kept = Object.fromEntries(Object.entries(current).filter(([column, target]) => keep(column, target)));
        if (Object.keys(kept).length === Object.keys(current).length) return;
        fks.set(owner, { value: kept, item: fks.get(owner)?.item ?? item });
    };
    const clearRestrictions = (owner: string, keep: (restriction: Restriction) => boolean, item: Subject) => {
        const current = restrictions.get(owner)?.value ?? (tables.get(owner)!.restrictions ?? []);
        const kept = current.filter(keep);
        if (kept.length === current.length) return;
        restrictions.set(owner, { value: kept, item: restrictions.get(owner)?.item ?? item });
    };
    for (const { subject, table, column } of order) {
        if (column !== undefined) {
            clearFks(table, (c) => c !== column, subject);
            for (const owner of tables.keys()) clearRestrictions(owner, (r) => !readsColumn(owner, r, table, column), subject);
            continue;
        }
        for (const owner of tables.keys()) {
            if (owner === table) continue;
            clearFks(owner, (_column, target) => !namesLocal(target, table), subject);
            clearRestrictions(owner, (r) => !collectExistsAtoms(r.rule).some((atom) => namesLocal(atom.table, table)), subject);
        }
    }

    const out: ResetRule[] = [];
    for (const owner of [...new Set([...fks.keys(), ...restrictions.keys()])].sort(byName)) {
        const f = fks.get(owner);
        if (f !== undefined) out.push({ rule: { rule: 'set-fks', table: owner, fks: f.value }, item: f.item, role: 'clear' });
        const r = restrictions.get(owner);
        if (r !== undefined) out.push({ rule: { rule: 'set-restrictions', table: owner, restrictions: r.value }, item: r.item, role: 'clear' });
    }
    for (const { subject, table, column } of order) {
        if (column !== undefined) {
            out.push({ rule: { rule: 'drop-column', table, column }, item: subject, role: 'drop' });
            out.push({ rule: { rule: 'add-column', table, column, def: desired.get(table)!.columns[column]! }, item: subject, role: 'add' });
        } else {
            out.push({ rule: { rule: 'drop-table', table }, item: subject, role: 'drop' });
        }
    }
    return out;
}
