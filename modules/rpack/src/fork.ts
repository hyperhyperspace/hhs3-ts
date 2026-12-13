// An imported schema in a release: where the release pins it, and the entry
// the release writes on it, if any.
//
// The schema's entries are its author's, installed as they are. A catalog
// never extends that name. What it changes is a fork: another name in the same
// schema object, under the release's key. A group runs one or the other, and
// each is planned here on its own: the import as it came, and the fork, which
// is one entry that carries the rules of the source's ALTER SCHEMA, with the
// imported versions as its base. Written again on newer imported versions, it
// replaces the fork's earlier entry.
//
//   - The pin never moves back, so the release starts from the parents' pin
//     together with the imported versions: its position.
//   - The import is the imported versions alone. The position is kept when
//     nothing of a fork is live there. Otherwise groups that ran the fork now
//     run the import, and the fork merges back: an entry on the position with
//     the imported versions as its base and no rules.
//   - With rules, the release writes the fork's entry on the position. It
//     writes nothing when the parents are already there: nothing new is
//     imported, and their pin has that schema under that name.
//   - Nothing the fork had dropped or reset comes back unless the source says
//     RESTORE. The restore is written in the release that brings the thing
//     back. The line may stay in the source, where it then changes nothing.

import type { B64Hash } from "@hhs3/crypto";
import { json } from "@hhs3/json";
import { version as versionOf, type Version } from "@hhs3/mvt";
import {
    slotsTouchedByRule, slotsWrittenBetween,
    type ColumnDef, type MigrationRule, type RSchemaImpl, type RSchemaView, type Returning, type SchemaContribution,
} from "@hhs3/rdb";
import { renderLiteral, type SourceKeyLabels } from "@hhs3/rdb_lang";

import { holdsEntry } from "./format.js";
import { paramsOf, tablesOf, type SchemaModel, type SourceRule } from "./model.js";
import { pathOf, shownName } from "./names.js";
import { SOURCE_FILE } from "./project.js";
import type { Refusal, Warning } from "./subject.js";
import { describeSchemaAt } from "./schema_line.js";
import { isRestore } from "./source.js";

// A table, or a column of one, and what is to be said of it.
export type ForkItem = { what: string; note: string };

// Where a fork stands against the versions it is on: what it would take to
// merge it back, and what a merge would hide.
export type ForkReport = {
    schema: string;
    fork: string;
    // What it is on: `mb/chat 1.2.2`.
    on: string;
    // What the imported versions have and the fork lacks or has changed. Each
    // says what puts it back. Empty when the fork is mergeable.
    missing: ForkItem[];
    // The fork's own tables and columns.
    own: ForkItem[];
};

// The entry a release writes on an imported schema.
export type ForkEntry = {
    rules: SourceRule[];
    version: string;
    // The fork's name, as the sources write it. A merge back has none.
    fork?: string;
    // Where it is written, and its base: the imported versions, left out when
    // they are the whole position.
    at: B64Hash[];
    base?: B64Hash[];
    // What the imported versions are, for showing: `mb/chat 1.2.2`.
    on: string;
};

export type ImportPlan = {
    // The entry to write. With none, the release pins `position`.
    entry?: ForkEntry;
    position: B64Hash[];
    // What the schema loses of what the parents had: tables and columns that
    // are dropped, or reset (there again, without their rows or values).
    lost: string[];
    report?: ForkReport;
    warnings: Warning[];
    refusals: Refusal[];
};

function isRequired(def: ColumnDef): boolean {
    return !(def.nullable ?? false) && def.default === undefined;
}

function nameOf(item: Returning): string {
    return item.column === undefined ? item.table : `${item.table}.${item.column}`;
}

// The RESTORE that brings a table or column of the imported versions back.
function restoreOf(item: Returning, upstream: RSchemaView): string {
    if (item.column === undefined) return `RESTORE TABLE ${item.table}`;
    const def = upstream.getTable(item.table)!.columns[item.column]!;
    return `RESTORE COLUMN ${nameOf(item)}${isRequired(def) ? ' BACKFILL <value>' : ''}`;
}

function restores(rule: MigrationRule, item: Returning): boolean {
    if (rule.rule === 'restore-table') return item.column === undefined && rule.table === item.table;
    return rule.rule === 'restore-column' && rule.table === item.table && rule.column === item.column;
}

// What `after` no longer shows of `before`: a table or column is lost when it
// is gone, and also when it is there under another incarnation, which shows
// none of the rows or values the old one holds.
function lostBetween(before: RSchemaView, after: RSchemaView): { item: Returning; gone: boolean }[] {
    const lost: { item: Returning; gone: boolean }[] = [];
    for (const table of before.getTableNames()) {
        const incarnation = after.getTableIncarnation(table);
        if (incarnation !== before.getTableIncarnation(table)) {
            lost.push({ item: { table }, gone: incarnation === undefined });
            continue;
        }
        for (const column of Object.keys(before.getTable(table)!.columns)) {
            const columnIncarnation = after.getColumnIncarnation(table, column);
            if (columnIncarnation !== before.getColumnIncarnation(table, column)) {
                lost.push({ item: { table, column }, gone: columnIncarnation === undefined });
            }
        }
    }
    return lost;
}

// Everything a group reads from a schema version, as one string: the
// definitions, the parameters and the incarnations, which decide the rows and
// values that show.
function stateKey(view: RSchemaView): string {
    const tables: json.LiteralMap = {};
    for (const [name, def] of tablesOf(view)) {
        const columns: json.LiteralMap = {};
        for (const column of Object.keys(def.columns)) columns[column] = view.getColumnIncarnation(name, column)!;
        tables[name] = { def: def as unknown as json.Literal, incarnation: view.getTableIncarnation(name)!, columns };
    }
    return json.toStringNormalized({ tables, params: [...paramsOf(view).values()] as unknown as json.Literal });
}

// Where a fork (`fork`, the schema as the fork has it) stands against the
// imported versions it is on.
export function reportFork(schema: string, name: string, on: string, fork: RSchemaView, upstream: RSchemaView): ForkReport {
    const missing: ForkItem[] = [];
    for (const { item, gone } of lostBetween(upstream, fork)) {
        const how = item.column === undefined
            ? (gone ? 'dropped' : "replaced by a table of the fork's own")
            : (gone ? 'dropped' : "reset: the fork has a column of its own in its place");
        const required = item.column !== undefined && isRequired(upstream.getTable(item.table)!.columns[item.column]!);
        missing.push({ what: nameOf(item), note: `${how}. ${required ? 'Upstream requires it: ' : ''}${restoreOf(item, upstream)}` });
    }
    for (const table of upstream.getTableNames()) {
        if (fork.getTableIncarnation(table) !== upstream.getTableIncarnation(table)) continue;
        const theirs = upstream.getFKs(table);
        const ours = fork.getFKs(table);
        for (const column of new Set([...Object.keys(theirs), ...Object.keys(ours)])) {
            if (theirs[column] === ours[column]) continue;
            missing.push({ what: `${table}.${column}`, note: 'foreign key changed. Setting it back deletes the rows that break it' });
        }
    }
    const own = lostBetween(fork, upstream).map(({ item }) => ({
        what: nameOf(item),
        note: item.column === undefined ? "the fork's own table" : "the fork's own column",
    }));
    return { schema, fork: name, on, missing, own };
}

export function formatForkReport(report: ForkReport): string[] {
    const width = Math.max(0, ...[...report.missing, ...report.own].map((item) => item.what.length));
    const row = (item: ForkItem) => `    ${item.what.padEnd(width)}   ${item.note}`;
    const lines = [`fork ${report.fork} on ${report.on}`, `  mergeable: ${report.missing.length === 0 ? 'yes' : 'no'}`, ...report.missing.map(row)];
    if (report.own.length > 0) lines.push('  a merge would hide', ...report.own.map(row));
    return lines;
}

// What a release that restores says of each thing it brings back: what the
// rows written meanwhile read, and which rows a returning foreign key deletes.
function describeReturn(rule: MigrationRule, upstream: RSchemaView): string {
    if (rule.rule === 'restore-table') {
        const fks = Object.keys(upstream.getFKs(rule.table));
        return `table ${rule.table} comes back with the rows it held`
            + (fks.length > 0 ? `; those whose ${fks.join(', ')} points at a row that is gone are deleted` : '');
    }
    if (rule.rule !== 'restore-column') throw new Error(`${rule.rule} restores nothing`);
    const def = upstream.getTable(rule.table)!.columns[rule.column]!;
    const reads = rule.backfill !== undefined ? renderLiteral(rule.backfill)
        : def.default !== undefined ? `its default ${renderLiteral(def.default)}`
            : 'NULL';
    return `column ${rule.table}.${rule.column} comes back with the values it held; rows written meanwhile read ${reads}`
        + (upstream.getFKs(rule.table)[rule.column] !== undefined ? ', and rows whose value points at a row that is gone are deleted' : '');
}

function describeSlot(slot: string): string {
    const [kind, table, column] = slot.split(':');
    if (kind === 'p') return `parameter :${table}`;
    if (kind === 'r') return `the restrictions of table ${table}`;
    if (kind === 'f') return `the foreign keys of table ${table}`;
    if (kind === 'm') return `the concurrent deletes of table ${table}`;
    if (kind === 't') return `table ${table}`;
    return `column ${table}.${column}`;
}

// The slots of the newly imported entries that the fork's rules also write.
// Dropping a table writes over everything of it.
function overridden(incoming: Set<string>, rules: SourceRule[]): string[] {
    const written = new Set(rules.flatMap((r) => slotsTouchedByRule(r.rule)));
    const droppedTables = new Set(rules.flatMap((r) => (r.rule.rule === 'drop-table' ? [r.rule.table] : [])));
    return [...incoming].filter((slot) => written.has(slot) || droppedTables.has(slot.split(':')[1]!)).sort();
}

function sameVersion(a: Version, b: Version): boolean {
    return a.size === b.size && [...a].every((hash) => b.has(hash));
}

// Plans one name of an imported schema for a release: the import itself, or
// the catalog's fork of it. `schema` is the installed object, with the imported
// versions' entries, and `pinned` is where the parents have the groups that
// now run this name: empty when there are none.
export async function planImport(schema: RSchemaImpl, wanted: SchemaModel, pinned: B64Hash[], labels: SourceKeyLabels = {}): Promise<ImportPlan> {
    const origin = wanted.origin;
    if (origin === undefined || origin.kind === 'inline') throw new Error(`schema ${wanted.name} is not imported`);
    const packs = origin.packs;
    const written: SourceRule[] = origin.kind === 'fork' ? origin.rules : [];
    // `name` is the import, and `fork` the catalog's fork of it when that is what is planned.
    const fork = origin.kind === 'fork' ? wanted.name : undefined;
    const name = origin.kind === 'fork' ? wanted.of! : wanted.name;
    const dag = await schema.getScopedDag();

    const heads = versionOf(...packs.map((pack) => pack.manifest.release));
    const position = await dag.findMinimalCover(versionOf(...pinned, ...heads));
    const base = sameVersion(position, heads) ? undefined : heads;
    const upstream = await schema.getView(heads, heads);
    const current = await schema.getView(position, position);
    const on = await describeSchemaAt(schema, heads, labels);

    const plan: ImportPlan = { position: [...position].sort(), lost: [], warnings: [], refusals: [] };

    // The live entries of the position that are not the imported versions':
    // a fork's, or an upstream branch the source no longer imports.
    const local: SchemaContribution[] = current.getContributions().filter((c) => !packs.some((pack) => holdsEntry(pack, c.entry)));
    const where = { at: position, ...(base !== undefined ? { base } : {}) };

    // 1. What comes back. Written here with no restore, the source's rules
    //    would bring back what the entries they leave behind had dropped or
    //    reset. An entry may bring back only what it restores by name, so each
    //    such table or column takes its RESTORE from the source, and a RESTORE
    //    for anything else is left out: it would restore nothing.
    const changes = written.filter((r) => !isRestore(r.rule));
    const returning = (await schema.previewUpdate(changes.map((r) => r.rule), where)).returning;
    const needed = new Set<SourceRule>();
    const unrestored: Returning[] = [];
    for (const item of returning) {
        const restore = written.find((r) => restores(r.rule, item));
        if (restore !== undefined) needed.add(restore);
        else unrestored.push(item);
    }
    if (unrestored.length > 0) {
        // The fork the parents are on, as it stands: what the report is about.
        const last = local[local.length - 1];
        const standing = last === undefined ? name : shownName({ key: last.author, path: last.name }, labels);
        plan.report = reportFork(name, standing, on, current, upstream);
        const say = unrestored.map((item) => restoreOf(item, upstream)).join(', ');
        if (fork === undefined) {
            // groups that ran the fork now run the import: the release would merge the fork back
            plan.refusals.push({
                message: `schema ${name}: groups that ran its fork ${standing} run it as imported in ${SOURCE_FILE}, which merges the fork back into ${on}, and the fork is not mergeable: `
                    + `it lacks ${unrestored.map(nameOf).join(', ')}`,
                hint: `release the fork once more first, with ${say} in ALTER SCHEMA ${name} FORK TO ${standing}; then the merge is a release of its own`,
            });
        } else {
            plan.refusals.push({
                message: `schema ${name}: ${unrestored.map(nameOf).join(', ')} would come back, with what ${unrestored.length === 1 ? 'it' : 'they'} held: `
                    + `an earlier release of the fork dropped or reset ${unrestored.length === 1 ? 'it' : 'them'}, and ${SOURCE_FILE} no longer does`,
                hint: `say ${say} in ALTER SCHEMA ${name} FORK TO ${fork}; nothing comes back unless it is restored by name`,
            });
        }
        return plan;
    }
    const rules = written.filter((r) => !isRestore(r.rule) || needed.has(r));
    const forked = rules.length > 0;

    // 2. Nothing to write: with no rules, when the position is the imported
    //    versions alone; with rules, when the parents are already there
    //    (nothing new is imported, and their pin has that schema under that name).
    if (!forked && local.length === 0) return plan;
    const preview = await schema.previewUpdate(rules.map((r) => r.rule), where);
    if (forked) plan.report = reportFork(name, fork!, on, preview.view, upstream);
    const moved = !sameVersion(position, versionOf(...pinned));
    if (forked && !moved && stateKey(current) === stateKey(preview.view) && local.length > 0 && local.every((c) => c.name === pathOf(fork!))) return plan;

    // 3. The entry: the fork's, or with no rules, the one that puts the schema
    //    back on the imported versions alone. The schema has the last word.
    if (preview.refused !== undefined) {
        plan.refusals.push({ message: `schema ${name}: ${preview.refused}`, ...(rules[0]?.where !== undefined ? { where: rules[0].where } : {}) });
        return plan;
    }

    plan.entry = {
        rules,
        version: preview.view.getVersions()[0]!,
        ...(forked ? { fork: fork! } : {}),
        at: plan.position,
        ...(base !== undefined ? { base: [...base].sort() } : {}),
        on,
    };

    // 4. What the draft says of it: what comes back, what the parents had that
    //    is lost, and what the newly imported entries wrote that the fork writes too.
    for (const restore of needed) plan.warnings.push({ message: `schema ${name}: ${describeReturn(restore.rule, upstream)}` });
    if (pinned.length > 0) {
        const before = await schema.getView(versionOf(...pinned), versionOf(...pinned));
        plan.lost = lostBetween(before, preview.view).map(({ item, gone }) => `${gone ? 'drops' : 'resets'} ${item.column === undefined ? 'table' : 'column'} ${nameOf(item)}`);
        if (forked) {
            const incoming = slotsWrittenBetween(await schema.loadEntries(), versionOf(...pinned), position);
            for (const slot of overridden(incoming, rules)) {
                plan.warnings.push({ message: `schema ${name}: the newly imported versions change ${describeSlot(slot)}, which the fork ${fork} also writes: the fork's rule stands` });
            }
        }
    }
    return plan;
}
