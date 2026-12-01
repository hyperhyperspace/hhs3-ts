// Immutable single-table query descriptors. A ColumnSetRef parameter is a
// dependency edge, not a literal, so it stays out of the fingerprint.

import type { json } from "@hyper-hyper-space/hhs3_json";

import {
    ID_COLUMN, QueryRefusedError,
    type BoundWhereExpr, type CursorBound, type OpEvent, type OpEventQuery, type OrderBySpec, type OrderDirection, type ProjectedRow,
    type RowWriter, type SingleTableQueryPlan, type StoredOpEvent,
} from "./types.js";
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
    // a settle gives it one. Never for an insert that ingestion refused: then
    // onFailure, when given, is called once instead. Returns a function that
    // stops the wait. In a process that doesn't run the projection, the target
    // must be given the host's commits (notifyExternalCommit), as for queries.
    watchRowHash(table: string, id: number, onHash: (rowHash: string) => void, options?: WatchRowHashOptions): () => void;
    // The projected names of a member group's tables, keyed by their names in
    // the schema; {} for a member no table matches (HIP-20's Table names).
    tableNames(member: string): Promise<{ [schemaName: string]: string }>;
    // Resolves with tableNames(member) once the member group has tables: at
    // once when it has. A group's first projection creates all of its tables
    // in one apply, so they are all named. Meant for an app's startup screen,
    // before it renders what queries them. Rejects after the timeout, which
    // also catches a misspelled member; with the read's error when reading
    // the names fails; and with the closed error on a closed engine, also
    // when the engine closes while it waits.
    whenTableGroupReady(member: string, options?: WhenTableGroupReadyOptions): Promise<{ [schemaName: string]: string }>;
    // A public key's id in the key table, or undefined when the table doesn't
    // have it. The key is checked (validateKey) and hashed with the suite the
    // writer record names, as the writer does, and nothing is stored. Throws
    // on a malformed key, and on a target with no writer record.
    lookupKey(publicKey: string): Promise<number | undefined>;
    // The writer key's id, from the writer record; undefined when the record
    // names none, or there is no record. Unlike RowWriter.writerKeyId() it
    // needs no writer, and doesn't throw: a read-only view can ask which rows
    // are its own.
    ownKeyId(): Promise<number | undefined>;
    // Whether openWriter gives a writer: the target is set up for capture. It
    // answers at once, so a component can read it as it renders. It stays
    // true while capture is switched off.
    canWrite(): boolean;
    // The op-event log, read as RdbProjection.opEvents reads it: [] on a
    // target without one. A number is { afterId }.
    opEvents(opts?: OpEventQuery | number): Promise<StoredOpEvent[]>;
    // Calls the listener with the op events logged from the mark on, each
    // once, in log order: the refusals and flips of rows no query shows too.
    // The mark is the log's end, read when the first listener arrives, so an
    // event logged before that read comes before it (opEvents({ afterId })
    // reads it). Returns a function that stops the listener.
    onOpEvents(listener: (events: OpEvent[]) => void): () => void;
    // Present only when the source's target can write, so that
    // isWritableTarget(source) answers (HIP-20's Where apps get a writer).
    openWriter?(): RowWriter;
};

export type WatchRowHashOptions = {
    // Called once when ingestion refuses the row's insert, which then never
    // gets a hash. Never after onHash, nor after the wait is stopped.
    onFailure?: () => void;
};

export type WhenTableGroupReadyOptions = {
    // How long to wait, in milliseconds: 30 000 when left out.
    timeoutMs?: number;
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
    // it running, and loading otherwise, or once its engine is closed, the
    // engine's closed error. It only looks, and returns the same object until
    // the result changes.
    getSnapshot(): QuerySnapshot<T>;
    // Keeps the query running and calls the listener on each change, until
    // the returned function is called. Once its engine is closed it does
    // nothing.
    subscribe(listener: () => void): () => void;
    // The first result. It keeps the query running only while it waits. Once
    // its engine is closed it gives the closed error.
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
    private parsed: { template: WhereTemplate | undefined } | { error: unknown } | undefined;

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
        if (this.fields.cursor !== undefined) throw new QueryRefusedError('invalid-query', 'a query has one of BEFORE or AFTER');
        return this.copy({ cursor: { side: 'before', id } });
    }

    after(id: number): TableQuery {
        if (this.fields.cursor !== undefined) throw new QueryRefusedError('invalid-query', 'a query has one of BEFORE or AFTER');
        return this.copy({ cursor: { side: 'after', id } });
    }

    limit(count: number): TableQuery {
        if (!Number.isSafeInteger(count) || count < 0) {
            throw new QueryRefusedError('invalid-query', `a limit is a whole number of rows, not ${JSON.stringify(count)}`);
        }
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

    // The predicate, parsed once per query. One that doesn't parse throws the
    // same refusal at each use, so a monitor shows it as its error.
    template(): WhereTemplate | undefined {
        if (this.parsed === undefined) {
            try {
                this.parsed = { template: this.fields.whereText === undefined ? undefined : parseWhere(this.fields.whereText) };
            } catch (error) {
                this.parsed = { error };
            }
        }
        if ('error' in this.parsed) throw this.parsed.error;
        return this.parsed.template;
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

    plan(keySets: Map<ColumnSetRef, Array<json.Literal | null>>): SingleTableQueryPlan {
        const values: { [name: string]: BoundParam } = {};
        for (const [name, value] of Object.entries(this.fields.whereParams)) {
            if (value instanceof ColumnSetRef) values[name] = keySets.get(value) ?? [];
            else if (value instanceof Set) values[name] = [...value];
            else values[name] = value;
        }
        const where = this.template() === undefined ? undefined : bindWhere(this.template()!, values);
        const select = this.fields.select === undefined ? undefined : unique([
            ID_COLUMN,
            ...this.fields.select,
            ...this.fields.orderBy.map((item) => item.column),
        ]);
        const plan: SingleTableQueryPlan = { table: this.table };
        if (select !== undefined && this.fields.select !== undefined) plan.select = select;
        if (where !== undefined) plan.where = where;
        if (this.fields.orderBy.length > 0) plan.orderBy = this.fields.orderBy;
        if (this.fields.cursor !== undefined) plan.cursor = this.fields.cursor;
        if (this.fields.limit !== undefined) plan.limit = this.fields.limit;
        return plan;
    }

    cursorBound(cached?: { [column: string]: json.Literal | null }): CursorBound | undefined {
        if (this.fields.cursor === undefined) return undefined;
        const bound: CursorBound = { ...this.fields.cursor };
        if (cached !== undefined) bound.cachedValues = cached;
        return bound;
    }

    whereExpr(keySets: Map<ColumnSetRef, Array<json.Literal | null>>): BoundWhereExpr | undefined {
        return this.plan(keySets).where;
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
