// Immutable single-table query descriptors. A ColumnSetRef parameter is a
// dependency edge, not a literal, so it stays out of the fingerprint.

import type { json } from "@hyper-hyper-space/hhs3_json";

import type { BoundWhereExpr, CursorBound, OrderBySpec, OrderDirection, ProjectedRow, RowWriter, SingleTableQueryPlan } from "./types.js";
import { bindWhere, parseWhere, type BoundParam, type WhereTemplate } from "./where_parser.js";

export type ParamValue = json.Literal | null | Array<json.Literal | null> | Set<json.Literal | null> | ColumnSetRef;

export class ColumnSetRef {
    constructor(readonly query: TableQuery, readonly column: string) {}
}

export type QuerySource = {
    selectFrom(table: string): TableQuery;
    monitor(query: TableQuery | { [name: string]: TableQuery }): QuerySubscription<ProjectedRow[] | { [name: string]: ProjectedRow[] }>;
    // A row's row hash, rdb's id for it: undefined until the row is ingested
    // (HIP-20's Row identity).
    rowHash(table: string, id: number): Promise<string | undefined>;
    // The local id a row hash has in this target, if any.
    localId(table: string, rowHash: string): Promise<number | undefined>;
    // Calls onHash once with a row's row hash: when the row has one, or when
    // a settle gives it one. Never for an insert that ingestion refused.
    // Returns a function that stops the wait. In a process that doesn't run
    // the projection, the target must be given the host's commits
    // (notifyExternalCommit), as for queries.
    watchRowHash(table: string, id: number, onHash: (rowHash: string) => void): () => void;
    // The projected names of a member group's tables, keyed by their names in
    // the schema; {} for a member no table matches (HIP-20's Table names).
    tableNames(member: string): Promise<{ [schemaName: string]: string }>;
    // Present only when the source's target can write, so that
    // isWritableTarget(source) answers (HIP-20's Where apps get a writer).
    openWriter?(): RowWriter;
};

export type QuerySnapshot<T> = {
    data: T;
    events: import("./types.js").OpEvent[];
    loading: boolean;
    error?: unknown;
};

// What `monitor()` returns. Making one starts nothing: a query runs only while
// something uses it.
export interface QuerySubscription<T> {
    // What the query shows now: the result of the query while something keeps
    // it running, and loading otherwise. It only looks, and returns the same
    // object until the result changes.
    getSnapshot(): QuerySnapshot<T>;
    // Keeps the query running and calls the listener on each change, until
    // the returned function is called.
    subscribe(listener: () => void): () => void;
    // The first result. It keeps the query running only while it waits.
    whenReady(): Promise<QuerySnapshot<T>>;
}

type Fields = {
    select?: string[];
    whereText?: string;
    whereParams: { [name: string]: ParamValue };
    orderBy: OrderBySpec[];
    cursor?: { side: 'before' | 'after'; id: number };
    limit?: number;
};

export class TableQuery {
    constructor(
        readonly source: QuerySource,
        readonly table: string,
        private readonly fields: Fields = { whereParams: {}, orderBy: [] },
    ) {}

    select(...columns: string[]): TableQuery {
        return this.copy({ select: [...columns] });
    }

    where(expr: string, params: { [name: string]: ParamValue } = {}): TableQuery {
        return this.copy({ whereText: expr, whereParams: params });
    }

    orderBy(column: string, direction: OrderDirection = 'asc'): TableQuery {
        return this.copy({ orderBy: [...this.fields.orderBy, { column, direction }] });
    }

    before(id: number): TableQuery {
        if (this.fields.cursor !== undefined) throw new Error('a query has one of BEFORE or AFTER');
        return this.copy({ cursor: { side: 'before', id } });
    }

    after(id: number): TableQuery {
        if (this.fields.cursor !== undefined) throw new Error('a query has one of BEFORE or AFTER');
        return this.copy({ cursor: { side: 'after', id } });
    }

    limit(count: number): TableQuery {
        return this.copy({ limit: count });
    }

    col(column: string): ColumnSetRef {
        return new ColumnSetRef(this, column);
    }

    // A one-shot read: the rows of the query's first result. The read keeps
    // the query running only while it waits, so nothing it started is left
    // afterwards, and it never stops a query a subscription keeps running.
    async results(): Promise<ProjectedRow[]> {
        const snapshot = await this.source.monitor(this).whenReady();
        if (snapshot.error !== undefined) throw snapshot.error;
        return snapshot.data as ProjectedRow[];
    }

    template(): WhereTemplate | undefined {
        return this.fields.whereText === undefined ? undefined : parseWhere(this.fields.whereText);
    }

    dependencies(): ColumnSetRef[] {
        return Object.values(this.fields.whereParams).filter((value): value is ColumnSetRef => value instanceof ColumnSetRef);
    }

    fingerprint(): string {
        const literals: { [name: string]: json.Literal | null | Array<json.Literal | null> } = {};
        const refs: { [name: string]: string } = {};
        for (const [name, value] of Object.entries(this.fields.whereParams)) {
            if (value instanceof ColumnSetRef) refs[name] = `${value.query.fingerprint()}#${value.column}`;
            else if (value instanceof Set) literals[name] = [...value].sort(compareLiteral);
            else if (Array.isArray(value)) literals[name] = [...value].sort(compareLiteral);
            else literals[name] = value;
        }
        return JSON.stringify({
            table: this.table,
            select: this.fields.select,
            where: this.fields.whereText ?? null,
            literals,
            refs,
            orderBy: this.fields.orderBy,
            cursor: this.fields.cursor ?? null,
            limit: this.fields.limit ?? null,
        });
    }

    plan(keySets: Map<ColumnSetRef, Array<json.Literal | null>>, idColumn: string): SingleTableQueryPlan {
        const values: { [name: string]: BoundParam } = {};
        for (const [name, value] of Object.entries(this.fields.whereParams)) {
            if (value instanceof ColumnSetRef) values[name] = keySets.get(value) ?? [];
            else if (value instanceof Set) values[name] = [...value];
            else values[name] = value;
        }
        const where = this.template() === undefined ? undefined : bindWhere(this.template()!, values);
        const exported = this.dependencies().length > 0 || this.exportedColumns().length > 0;
        const select = this.fields.select === undefined ? undefined : unique([
            idColumn,
            ...this.fields.select,
            ...this.fields.orderBy.map((item) => item.column),
            ...this.exportedColumns(),
            ...(exported ? [] : []),
        ]);
        const plan: SingleTableQueryPlan = { table: this.table };
        if (select !== undefined && this.fields.select !== undefined) plan.select = select;
        if (where !== undefined) plan.where = where;
        if (this.fields.orderBy.length > 0) plan.orderBy = this.fields.orderBy;
        if (this.fields.cursor !== undefined) plan.cursor = this.fields.cursor;
        if (this.fields.limit !== undefined) plan.limit = this.fields.limit;
        return plan;
    }

    exportedColumns(): string[] {
        return [];
    }

    cursorBound(cached?: { [column: string]: json.Literal | null }): CursorBound | undefined {
        if (this.fields.cursor === undefined) return undefined;
        const bound: CursorBound = { ...this.fields.cursor };
        if (cached !== undefined) bound.cachedValues = cached;
        return bound;
    }

    whereExpr(keySets: Map<ColumnSetRef, Array<json.Literal | null>>): BoundWhereExpr | undefined {
        return this.plan(keySets, 'id').where;
    }

    private copy(patch: Partial<Fields>): TableQuery {
        return new TableQuery(this.source, this.table, { ...this.fields, ...patch });
    }
}

function unique(values: string[]): string[] {
    return [...new Set(values)];
}

function compareLiteral(a: json.Literal | null, b: json.Literal | null): number {
    return JSON.stringify(a) < JSON.stringify(b) ? -1 : JSON.stringify(a) > JSON.stringify(b) ? 1 : 0;
}

export class QuerySourceImpl implements QuerySource {
    readonly openWriter?: () => RowWriter;

    constructor(private readonly engine: {
        selectFrom(table: string): TableQuery;
        monitor(query: TableQuery | { [name: string]: TableQuery }): QuerySubscription<ProjectedRow[] | { [name: string]: ProjectedRow[] }>;
        rowHash(table: string, id: number): Promise<string | undefined>;
        localId(table: string, rowHash: string): Promise<number | undefined>;
        watchRowHash(table: string, id: number, onHash: (rowHash: string) => void): () => void;
        tableNames(member: string): Promise<{ [schemaName: string]: string }>;
    }, openWriter?: () => RowWriter) {
        if (openWriter !== undefined) this.openWriter = openWriter;
    }

    rowHash(table: string, id: number): Promise<string | undefined> {
        return this.engine.rowHash(table, id);
    }

    localId(table: string, rowHash: string): Promise<number | undefined> {
        return this.engine.localId(table, rowHash);
    }

    watchRowHash(table: string, id: number, onHash: (rowHash: string) => void): () => void {
        return this.engine.watchRowHash(table, id, onHash);
    }

    tableNames(member: string): Promise<{ [schemaName: string]: string }> {
        return this.engine.tableNames(member);
    }

    selectFrom(table: string): TableQuery {
        return this.engine.selectFrom(table);
    }

    monitor(query: TableQuery | { [name: string]: TableQuery }): QuerySubscription<ProjectedRow[] | { [name: string]: ProjectedRow[] }> {
        return this.engine.monitor(query);
    }
}
