// RSchemaView: synchronous accessors over a resolved SchemaState.
//
// All DAG access happens when the view is built (RSchemaImpl resolves and
// caches the state per version); the view itself is a pure reader.

import { B64Hash, KeyId } from "@hhs3/crypto";
import { Version } from "@hhs3/mvt";

import type { RSchema, RSchemaView } from "./interfaces.js";
import type { SchemaParamDecl } from "./payload.js";
import { SchemaContribution, SchemaState } from "./resolve.js";
import type { IncarnationId } from "./incarnation.js";
import {
    TableDef, FKs, IdProvider, Predicate,
    DEFAULT_CONCURRENT_DELETES, defaultRestrictionRule,
} from "./payload.js";

export class RSchemaViewImpl implements RSchemaView {

    private target: RSchema;
    private state: SchemaState;
    private at: Version;
    private from: Version;

    constructor(target: RSchema, state: SchemaState, at: Version, from: Version) {
        this.target = target;
        this.state = state;
        this.at = at;
        this.from = from;
    }

    getObject(): RSchema {
        return this.target;
    }

    getVersion(): Version {
        return this.at;
    }

    getFromVersion(): Version {
        return this.from;
    }

    async getReferences(): Promise<B64Hash[]> {
        return [];
    }

    async resolveRefVersion(_refId: B64Hash): Promise<Version> {
        throw new Error("RSchema holds no references");
    }

    // Immutable create-time facts

    getName(): string {
        return this.state.name;
    }

    getAuthor(): KeyId {
        return this.state.author;
    }

    getContributions(): SchemaContribution[] {
        return [...this.state.contributions];
    }

    isOwnLine(): boolean {
        return this.state.contributions.every((c) => c.name === this.state.name && c.author === this.state.author);
    }

    getVersions(): string[] {
        return [...this.state.versions];
    }

    getParams(): SchemaParamDecl[] {
        return [...this.state.params.values()];
    }

    getParam(name: string): SchemaParamDecl | undefined {
        return this.state.params.get(name);
    }

    // The effective table set

    getTableNames(): string[] {
        return [...this.state.tables.keys()];
    }

    hasTable(name: string): boolean {
        return this.state.tables.has(name);
    }

    getTable(name: string): TableDef | undefined {
        return this.state.tables.get(name);
    }

    private requireTable(name: string): TableDef {
        const def = this.state.tables.get(name);
        if (def === undefined) {
            throw new Error(`Table '${name}' does not exist at this version`);
        }
        return def;
    }

    // Per-slot accessors with defaults applied

    getConcurrentDeletes(table: string): boolean {
        return this.requireTable(table).concurrentDeletes ?? DEFAULT_CONCURRENT_DELETES;
    }

    getFKs(table: string): FKs {
        return this.requireTable(table).fks ?? {};
    }

    getRestriction(table: string, op: 'insert' | 'update' | 'delete', authenticated: boolean): Predicate {
        const def = this.requireTable(table);
        const matching = (def.restrictions ?? []).find((r) => r.on === op || r.on === 'all');
        return matching?.rule ?? defaultRestrictionRule(op, authenticated);
    }

    getPubColumns(table: string): string[] {
        const def = this.requireTable(table);
        return Object.keys(def.columns).filter((c) => def.columns[c].pub ?? false);
    }

    getIdProvider(table: string): IdProvider | undefined {
        return this.state.tables.get(table)?.idProvider;
    }

    getTableIncarnation(table: string): IncarnationId | undefined {
        return this.state.tableIncarnations.get(table);
    }

    getColumnIncarnation(table: string, column: string): IncarnationId | undefined {
        return this.state.columnIncarnations.get(table)?.get(column);
    }

    hasReturned(table: string, column?: string): boolean {
        return column === undefined
            ? this.state.returned.tables.has(table)
            : this.state.returned.columns.get(table)?.has(column) ?? false;
    }
}
