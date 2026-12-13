// What a repository's drafts add to the diffs' answers: the hints that name a
// file of the repository, or say how to edit one, and the texts made from a
// schema's items. The diffs' own messages and hints name no file, so that
// another program, such as an editor, can show them as they are. The command
// line's hints are made here from a refusal's code and subject, in one place
// for both kinds of repository.

import type { MigrationRule, TableDef } from "@hhs3/rdb";

import { SOURCE_FILE, UPGRADE_MANUAL_FILE } from "./project.js";
import type { BaseState } from "./released.js";
import type { SchemaItem } from "./schema_diff.js";
import { columnResetBlocker, resetRules } from "./schema_reset.js";
import type { SourceIssue } from "./source.js";
import type { DiffRefusal, TableSetting } from "./subject.js";
import { renderRule } from "./write_source.js";

// What a schema's hints are written with: the schema's name as its
// upgrade-manual.sql writes it (the source's name in a catalog's repository,
// `$<key>:<path>` in a schema's), the file that holds the desired model, and
// the tables a reset is written from: as the hand rules leave them, and as
// the desired model has them.
export type HintContext = {
    alterName: string;
    sourceFile: string;
    working?: Map<string, TableDef>;
    desired?: Map<string, TableDef>;
};

// The refusal with the hint the command line gives for its code. A refusal
// whose hint holds for every caller keeps it.
export function withFileHint(refusal: DiffRefusal, context?: HintContext): DiffRefusal {
    const hint = fileHint(refusal, context);
    return hint === undefined ? refusal : { ...refusal, hint };
}

function fileHint(refusal: DiffRefusal, context: HintContext | undefined): string | undefined {
    const { subject } = refusal;
    switch (refusal.code) {
        case 'catalog-author-changed': return "rpack.json's key is another one";
        case 'group-removed': return `put its TABLEGROUP back in ${SOURCE_FILE}`;
        case 'files-removed': return `put its FILES back in ${SOURCE_FILE}`;
        case 'column-redefined':
            if (context === undefined || subject.kind !== 'column') return refusal.hint;
            return columnResetHint(context, subject.schema, subject.table, subject.column);
        case 'table-id-provider-changed':
            if (context === undefined || subject.kind !== 'table-setting') return refusal.hint;
            return tableResetHint(context, subject.schema, subject.table, 'to reset the table');
        default: return refusal.hint;
    }
}

// A column's reset, as upgrade-manual.sql states it: what has to be cleared
// first, then the drop. The diff adds the column again from the desired
// model, so the add is left out. A column that can't be reset on its own is
// reset with its table. One whose new definition is required and has no
// default needs one too, or NULL.
function columnResetHint(context: HintContext, schema: string, table: string, column: string): string {
    const { working, desired } = context;
    const w = working?.get(table);
    const d = desired?.get(table);
    if (working === undefined || desired === undefined || w === undefined || d === undefined) {
        return resetHint('to reset the column', context.alterName, [{ rule: 'drop-column', table, column }]);
    }
    const blocker = columnResetBlocker(w, d, column);
    if (blocker === 'reset-only-column' || blocker === 'reset-id-provider-column') {
        const why = blocker === 'reset-only-column' ? "it is the table's only column" : "the table's identity provider names it";
        return tableResetHint(context, schema, table, `the column can't be reset on its own, since ${why}; to reset the table`);
    }
    const rules = resetRules(schema, working, desired, { columns: [{ table, column }], tables: [] }).filter((r) => r.role !== 'add').map((r) => r.rule);
    const hint = resetHint('to reset the column', context.alterName, rules);
    if (blocker !== 'column-needs-default') return hint;
    return `${hint}\nand give it a DEFAULT, or make it NULL, in ${context.sourceFile}: the rows already there need a value`;
}

// A table's reset: the clearing rules of the tables that name it, then its drop.
function tableResetHint(context: HintContext, schema: string, table: string, lead: string): string {
    const { working, desired } = context;
    const rules: MigrationRule[] = working !== undefined && desired !== undefined && working.has(table)
        ? resetRules(schema, working, desired, { columns: [], tables: [table] }).map((r) => r.rule)
        : [{ rule: 'drop-table', table }];
    return resetHint(lead, context.alterName, rules);
}

// The hint for a reset: the rules upgrade-manual.sql needs, on the hint's
// line when there is one, and one to a line when there are more. A rule that
// renders over several lines keeps them, indented with it. Each renders as
// rpack writes a rule in a source file (`renderRule`).
function resetHint(lead: string, alterName: string, rules: MigrationRule[]): string {
    const head = `${lead}, add to ${UPGRADE_MANUAL_FILE}:`;
    if (rules.length === 1) return `${head}  ALTER SCHEMA ${alterName} AS (${renderRule(rules[0]!)});`;
    const body = rules.map((rule, i) => `    ${renderRule(rule).split('\n').join('\n  ')}${i < rules.length - 1 ? ',' : ''}`);
    return [head, `  ALTER SCHEMA ${alterName} AS (`, ...body, '  );'].join('\n');
}

const SETTING_NAMES: { [setting in TableSetting]: string } = {
    'fks': 'foreign keys',
    'restrictions': 'restrictions',
    'concurrent-deletes': 'concurrent deletes',
    'id-provider': 'identity provider',
};

// How the major-bump warning names a breaking item: by what the update does
// to it. A table or a column that is not reset is breaking through a drop.
export function describeItem(item: SchemaItem): string {
    const { subject } = item;
    const verb = item.status === 'reset' ? 'resets' : 'drops';
    switch (subject.kind) {
        case 'table': return `${verb} table ${subject.table}`;
        case 'column': return `${verb} column ${subject.table}.${subject.column}`;
        case 'table-setting': return `changes the ${SETTING_NAMES[subject.setting]} of ${subject.table}`;
        case 'schema-param': return `changes param :${subject.param}`;
        default: return subject.kind;
    }
}

const FILES_MISFIT = /^FILES (\S+): (?:USING IDENTITIES \S+: (?:schema \S+ has no table|\S+ isn't an IDENTITY PROVIDER table)|ALLOW WRITE IF reads \S+(?:: schema \S+ has no table|, which ))/;

// A released FILES that target-catalog.sql still lists, though its group's
// schema there no longer has what it reads: the source can't be read, and
// the way on is to leave the FILES out. Undefined when no issue is one.
export function hintReadOnlyFiles(issues: SourceIssue[], base: BaseState): SourceIssue[] | undefined {
    let hinted = false;
    const out = issues.map((issue) => {
        const name = FILES_MISFIT.exec(issue.message)?.[1];
        if (name === undefined || !base.files.has(name)) return issue;
        hinted = true;
        return { ...issue, message: `${issue.message}; ${name} is already released: remove it from ${SOURCE_FILE} to leave it read-only, and add a new FILES in its place` };
    });
    return hinted ? out : undefined;
}
