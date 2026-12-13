// Public RSchema interfaces.

import type { B64Hash, KeyId, OwnIdentity } from "@hhs3/crypto";
import type { RObject, Version, View } from "@hhs3/mvt";

import type {
    TableDef, ColumnDef, FKs, IdProvider, Predicate, MigrationRule, SchemaParamDecl,
} from "./payload.js";
import type { IncarnationId } from "./incarnation.js";
import type { SchemaContribution, SchemaLine } from "./resolve.js";

// Options of a schema update. `version` is the update's schema version; it
// must be above every version at `at`, and defaults to the next patch above
// the highest of them. `at` defaults to the current frontier. `name` is the
// fork the entry belongs to. `base` is a version at or below `at`: from the
// entry on, the schema is the state at the base plus the entry's rules.
export type SchemaUpdateOptions = {
    version?: string;
    params?: SchemaParamDecl[];
    note?: string;
    name?: string;
    base?: Version;
    at?: Version;
};

// What a restore rule would bring back: the table or column as it would be
// right after an update that does nothing but restore it. Undefined when
// there is nothing to restore.
export type Restorable = {
    table(name: string): TableDef | undefined;
    column(table: string, column: string): ColumnDef | undefined;
};

// A table, or one of its columns.
export type Returning = { table: string; column?: string };

// What an update would do if it were written, found without writing it.
export type UpdatePreview = {
    // The schema it results in. For an update that is malformed, or whose
    // base is not in its history, the schema as it is.
    view: RSchemaView;
    // Why the schema would refuse it, when it would: the write's first
    // refusal, in the write's words.
    refused?: string;
    // The tables and columns it would bring back: dropped or reset by the
    // entries it discards, and live again in its result. An update is valid
    // only with a restore rule for each. Empty when `view` is the schema as
    // it is.
    returning: Returning[];
};

export interface RSchema extends RObject {

    // The only writer beyond creation. Builds a rules-only schema-update,
    // signs it (any identity may) and appends it at `at` (defaults to the
    // current frontier). The positional form `(migration, author, note?, at?)`
    // is still accepted.
    updateSchema(migration: MigrationRule[], author: OwnIdentity, options?: SchemaUpdateOptions): Promise<B64Hash>;
    updateSchema(migration: MigrationRule[], author: OwnIdentity, note?: string, at?: Version): Promise<B64Hash>;

    getView(at?: Version, from?: Version): Promise<RSchemaView>;

    // What a restore rule would bring back in an update written at `at`, on
    // `base` when it has one. For whoever writes such an update: the
    // definition of a column says whether it takes a backfill, and of what type.
    getRestorable(at: Version, base?: Version): Promise<Restorable>;

    // What `updateSchema` would do with the same rules and options, without
    // writing or signing anything. For tools that plan an update.
    previewUpdate(migration: MigrationRule[], options?: SchemaUpdateOptions): Promise<UpdatePreview>;

    getName(): string;
    // The key that signed the create: with getName(), the schema's own name.
    getAuthor(): KeyId;
    hashAlgorithm(): string | undefined;

    // Every name the schema has entries under: its own, then its forks'.
    getLines(): Promise<SchemaLine[]>;

    // Where a name is: the highest entries its key signed under its path.
    // Undefined when the schema has no entry under that name. This is what
    // LATEST means for a name, where the frontier holds everyone's entries.
    getLineVersion(line: SchemaLine): Promise<Version | undefined>;
}

// A view over the effective schema at a version: the result of the per-slot
// LWW resolution of all create / schema-update entries at or below `at`.
//
// The RSchema DAG has no barriers (drops are slot tombstones, not barriers),
// so the effective schema is a pure function of `at`: the resolution ignores
// the view horizon, and its result is immutable and cacheable per version.
// Accessors are synchronous over that resolved state; all DAG access happens
// when the view is built. `from` only matters for the span-dependent reads
// (computeDelta on the object).

export interface RSchemaView extends View {
    getObject(): RSchema;

    // Immutable create-time facts: the schema's name, and its author (the
    // signer of the create).
    getName(): string;
    getAuthor(): KeyId;

    // Provenance: the live entries that write something at this view's
    // version, lowest first, each with its line (name and signer) and its
    // schema version. The version is on the schema's own line when every one
    // of them carries the schema's name and its author's signature.
    getContributions(): SchemaContribution[];
    isOwnLine(): boolean;

    // The schema versions of the entries at this view's version (its maxima),
    // highest first. One entry for a single-headed version.
    getVersions(): string[];

    // The effective parameter declarations at this view's version.
    getParams(): SchemaParamDecl[];
    getParam(name: string): SchemaParamDecl | undefined;

    // The effective table set at this view's version. Dropped tables are
    // absent. getTable returns the resolved def (never a carried payload).
    getTableNames(): string[];
    hasTable(name: string): boolean;
    getTable(name: string): TableDef | undefined;

    // Per-slot accessors with defaults applied (what validators call).
    // getRestriction returns the single declared restriction matching the op
    // (its own tag or 'all'; validation allows at most one), falling back to
    // defaultRestrictionRule. The default depends on the group the schema is
    // deployed in, so the caller says whether that group is `authenticated`
    // (has an idProvider).
    getConcurrentDeletes(table: string): boolean;
    getFKs(table: string): FKs;
    getRestriction(table: string, op: 'insert' | 'update' | 'delete', authenticated: boolean): Predicate;
    getPubColumns(table: string): string[];

    // The identity-provider designation of a table, or undefined if the table
    // is not a provider (or does not exist at this version).
    getIdProvider(table: string): IdProvider | undefined;

    // The live table incarnation id at this version (a structural hash of the
    // winning add-table's base def + drop generation), or undefined when the
    // table does not exist. Row liveness is scoped to this id, so a table
    // drop+re-add (or a losing concurrent-create fork) does not resurrect old
    // rows. See ./incarnation.ts.
    getTableIncarnation(table: string): IncarnationId | undefined;

    // The live column incarnation id at this version (a structural hash of the
    // winning column def, seeded by the table incarnation, + drop generation),
    // or undefined when the column is not live.
    getColumnIncarnation(table: string, column: string): IncarnationId | undefined;

    // Whether a live table, or one of its live columns, was dropped after it
    // was added and is back: restored, or dropped by an entry that was since
    // discarded. Unlike a new table or column, it may hold rows and values
    // already.
    hasReturned(table: string, column?: string): boolean;
}
