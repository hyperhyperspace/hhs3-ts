// The check every target runs on a query plan, inside its read, before it reads
// a row (projection-api-cohesion, Design 2). The plan's table and every column
// it names must exist, its frame must be well formed, and a json column may only
// be selected, tested with IS [NOT] NULL, or compared with a value by =, !=, IN
// or NOT IN: none of the rest means the same on every target. So every target
// refuses the same queries, with the same reason.

import { json } from "@hyper-hyper-space/hhs3_json";
import type { ColumnType } from "@hyper-hyper-space/hhs3_rdb";

import {
    ID_COLUMN, QueryRefusedError,
    type BoundOperand, type BoundWhereExpr, type QueryRefusal, type SingleTableQueryPlan,
} from "./types.js";

// What a query is checked against: a table's projected columns, as its target
// keeps them. `columns` leaves out the id and author columns, as the targets'
// column types do.
export type QueryShape = { table: string; authorColumn?: string; columns: { [column: string]: ColumnType } };

// A column's type in a shape. The id and author columns hold integers; a column
// the table doesn't have gives undefined.
export function queryColumnType(shape: QueryShape, column: string): ColumnType | undefined {
    if (column === ID_COLUMN || column === shape.authorColumn) return 'integer';
    return Object.prototype.hasOwnProperty.call(shape.columns, column) ? shape.columns[column] : undefined;
}

function refuse(reason: QueryRefusal, message: string): never {
    throw new QueryRefusedError(reason, message);
}

// Throws a QueryRefusedError when the plan can't be read from the table:
// `unknown-table` without a shape, `unknown-column` for a column the table
// doesn't have, and `invalid-query` for a malformed frame, a json column used
// in a way that has no single meaning, or a value that isn't JSON. The checks
// run in that order, so a plan with several faults gets the first reason.
export function checkQuery(shape: QueryShape | undefined, plan: SingleTableQueryPlan): void {
    if (shape === undefined) refuse('unknown-table', `this target has no table '${plan.table}'`);
    checkFrame(plan);
    checkNames(shape, plan);
    checkJsonUse(shape, plan);
    checkLiterals(plan);
}

// The parts of a plan SQLite pastes into its SQL, and the cursor's row id.
function checkFrame(plan: SingleTableQueryPlan): void {
    if (plan.limit !== undefined && !(Number.isSafeInteger(plan.limit) && plan.limit >= 0)) {
        refuse('invalid-query', `a limit is a whole number of rows, not ${JSON.stringify(plan.limit)}`);
    }
    for (const item of plan.orderBy ?? []) {
        if (item.direction !== 'asc' && item.direction !== 'desc') {
            refuse('invalid-query', `an order is 'asc' or 'desc', not ${JSON.stringify(item.direction)}`);
        }
    }
    if (plan.cursor !== undefined && !Number.isSafeInteger(plan.cursor.id)) {
        refuse('invalid-query', `a page starts after or before a row id, not ${JSON.stringify(plan.cursor.id)}`);
    }
}

function checkNames(shape: QueryShape, plan: SingleTableQueryPlan): void {
    const name = (column: string): void => {
        if (queryColumnType(shape, column) === undefined) refuse('unknown-column', `'${shape.table}' has no column '${column}'`);
    };
    for (const column of plan.select ?? []) name(column);
    for (const item of plan.orderBy ?? []) name(item.column);
    if (plan.where !== undefined) {
        eachOperand(plan.where, (operand) => eachColumn(operand, name));
    }
}

function checkJsonUse(shape: QueryShape, plan: SingleTableQueryPlan): void {
    const isJson = (operand: BoundOperand): boolean =>
        operand.kind === 'col' && queryColumnType(shape, operand.name) === 'json';
    // The json column an operand computes with, inside length() or arithmetic.
    const nested = (operand: BoundOperand): string | undefined => {
        if (operand.kind === 'arith') return within(operand.left) ?? within(operand.right);
        if (operand.kind === 'length') return within(operand.arg);
        return undefined;
    };
    const within = (operand: BoundOperand): string | undefined =>
        isJson(operand) ? (operand as { name: string }).name : nested(operand);
    const misuse = (column: string, what: string): never => refuse('invalid-query',
        `'${shape.table}.${column}' is a json column, which a query can select, test with IS [NOT] NULL, `
        + `and compare with a value by =, !=, IN or NOT IN; ${what} has no meaning that holds on every target`);

    for (const item of plan.orderBy ?? []) {
        if (queryColumnType(shape, item.column) === 'json') misuse(item.column, 'ordering by it');
    }
    const visit = (expr: BoundWhereExpr): void => {
        switch (expr.kind) {
            case 'cmp': {
                for (const side of [expr.left, expr.right]) {
                    const column = nested(side);
                    if (column !== undefined) misuse(column, 'length() or arithmetic on it');
                }
                const column = isJson(expr.left) ? expr.left : isJson(expr.right) ? expr.right : undefined;
                if (column === undefined) return;
                const other = column === expr.left ? expr.right : expr.left;
                const name = (column as { name: string }).name;
                if (other.kind !== 'lit') misuse(name, 'a comparison with another column or an expression');
                if (expr.op !== '=' && expr.op !== '!=') misuse(name, `a comparison by ${expr.op}`);
                return;
            }
            case 'isNull':
            case 'in': {
                const column = nested(expr.arg);
                if (column !== undefined) misuse(column, 'length() or arithmetic on it');
                return;
            }
            case 'like': {
                const column = within(expr.arg) ?? within(expr.pattern);
                if (column !== undefined) misuse(column, 'LIKE');
                return;
            }
            case 'not':
                visit(expr.arg);
                return;
            case 'and':
            case 'or':
                for (const arg of expr.args) visit(arg);
                return;
        }
    };
    if (plan.where !== undefined) visit(plan.where);
}

// Every value a plan compares with is JSON, or null. A parameter can carry any
// JavaScript value, and SQLite's canonical json text throws on some.
function checkLiterals(plan: SingleTableQueryPlan): void {
    const check = (value: json.Literal | null): void => {
        if (value === null) return;
        const problem = json.literalProblem(value);
        if (problem !== undefined) refuse('invalid-query', `a query compares with ${String(value)}, which isn't a JSON value: ${problem}`);
    };
    if (plan.where === undefined) return;
    const visit = (expr: BoundWhereExpr): void => {
        if (expr.kind === 'in') for (const value of expr.values) check(value);
        if (expr.kind === 'not') visit(expr.arg);
        else if (expr.kind === 'and' || expr.kind === 'or') for (const arg of expr.args) visit(arg);
    };
    visit(plan.where);
    eachOperand(plan.where, (operand) => eachLiteral(operand, check));
}

// Each operand of an expression, at any depth of NOT, AND and OR.
function eachOperand(expr: BoundWhereExpr, visit: (operand: BoundOperand) => void): void {
    switch (expr.kind) {
        case 'cmp': visit(expr.left); visit(expr.right); return;
        case 'isNull': visit(expr.arg); return;
        case 'in': visit(expr.arg); return;
        case 'like': visit(expr.arg); visit(expr.pattern); return;
        case 'not': eachOperand(expr.arg, visit); return;
        case 'and':
        case 'or': for (const arg of expr.args) eachOperand(arg, visit); return;
    }
}

function eachColumn(operand: BoundOperand, visit: (column: string) => void): void {
    switch (operand.kind) {
        case 'col': visit(operand.name); return;
        case 'lit': return;
        case 'arith': eachColumn(operand.left, visit); eachColumn(operand.right, visit); return;
        case 'length': eachColumn(operand.arg, visit); return;
    }
}

function eachLiteral(operand: BoundOperand, visit: (value: json.Literal | null) => void): void {
    switch (operand.kind) {
        case 'col': return;
        case 'lit': visit(operand.value); return;
        case 'arith': eachLiteral(operand.left, visit); eachLiteral(operand.right, visit); return;
        case 'length': eachLiteral(operand.arg, visit); return;
    }
}
