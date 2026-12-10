import type { FKs, MigrationRule, Restorable, Restriction } from "@hhs3/rdb";

import { canonicalEncodeValue } from "../bind/values.js";

import type { MigrationRuleExpr } from "../syntax/ast.js";
import { columnSetFromTableDecl, type ColumnsOf, type RuleScope } from "./rule_scope.js";
import { compileColumn, compileTable } from "./create.js";
import { lowerRestrictionPredicate } from "./query.js";

// `restorable` says what a RESTORE would bring back. A BACKFILL is encoded as
// a value of the column it is for, so compiling one needs that column.
export function compileMigrationRules(
    rules: MigrationRuleExpr[],
    columnsOf: ColumnsOf,
    params?: Set<string>,
    restorable?: Restorable,
): MigrationRule[] {
    return rules.map((rule) => {
        switch (rule.kind) {
            case 'add-table': {
                const tableScope: RuleScope = {
                    gated: { name: rule.table.name, columns: columnSetFromTableDecl(rule.table) },
                    columnsOf,
                    ...(params !== undefined ? { params } : {}),
                };
                return { rule: 'add-table', def: compileTable(rule.table, tableScope) };
            }
            case 'drop-table':
                return { rule: 'drop-table', table: rule.table };
            case 'add-column':
                return { rule: 'add-column', table: rule.table, column: rule.column.name, def: compileColumn(rule.column) };
            case 'drop-column':
                return { rule: 'drop-column', table: rule.table, column: rule.column };
            case 'restore-table':
                return { rule: 'restore-table', table: rule.table };
            case 'restore-column': {
                if (rule.backfill === undefined) return { rule: 'restore-column', table: rule.table, column: rule.column };
                if (rule.backfill.kind !== 'literal' || rule.backfill.value === null) throw new Error('BACKFILL must be a literal, and not NULL');
                const def = restorable?.column(rule.table, rule.column);
                if (def === undefined) throw new Error(`RESTORE COLUMN ${rule.table}.${rule.column}: there is no such column to restore`);
                return {
                    rule: 'restore-column', table: rule.table, column: rule.column,
                    backfill: canonicalEncodeValue(rule.backfill.value, def),
                };
            }
            case 'set-concurrent-deletes':
                return { rule: 'set-concurrent-deletes', table: rule.table, value: rule.value };
            case 'set-fks':
                return { rule: 'set-fks', table: rule.table, fks: rule.fks as FKs };
            case 'set-allow-rules': {
                const gatedCols = columnsOf(rule.table);
                const ruleScope: RuleScope = {
                    gated: gatedCols !== undefined
                        ? { name: rule.table, columns: gatedCols }
                        : undefined,
                    columnsOf,
                    ...(params !== undefined ? { params } : {}),
                };
                return {
                    rule: 'set-restrictions',
                    table: rule.table,
                    restrictions: rule.allowRules.map((r): Restriction => ({
                        on: r.op,
                        rule: lowerRestrictionPredicate(r.predicate, ruleScope),
                    })),
                };
            }
        }
    });
}
