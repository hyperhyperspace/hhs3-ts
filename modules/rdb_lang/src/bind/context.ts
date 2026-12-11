import type { B64Hash, HashSuite, KeyId, OwnIdentity, PublicKey } from "@hhs3/crypto";
import type { json } from "@hhs3/json";
import type { RObject, ScopedDag, Version } from "@hhs3/mvt";
import type { FileSource, RBlobStore, RCatalogImpl, RDbImpl, RFileMap, RSchema, RTable, RTableGroup, SchemaLine } from "@hhs3/rdb";

import type { HashRef, NameOrHashRef, NameRef, TableRef, VersionExpr } from "../syntax/ast.js";
import type { NameOwner } from "./names.js";

// A FILES member of a database: its name there, and both objects.
export type ResolvedFilesRef = {
    name: string;
    database: B64Hash;
    store: RBlobStore;
    map: RFileMap;
};

// The host's local files, for PUT FILE and GET ... TO. Paths are the host's
// (Node: relative to the working directory).
export interface LocalFileAccess {
    // A re-readable source of a local file's bytes.
    open(path: string): Promise<FileSource>;
    // Replaces the file atomically, creating parent folders.
    write(path: string, chunks: AsyncIterable<Uint8Array>): Promise<void>;
}

// The identity forms of a `BY` clause (the `NOBODY` case never reaches the
// host: the binder maps it to an unauthored op directly).
export type AuthorRef =
    | { kind: 'variable'; name: string }
    | { kind: 'hash'; prefix: string };

export type HashScope =
    | { kind: 'global' }
    | { kind: 'object'; objectId: B64Hash };

export type VersionScope =
    // `line` is the name the schema was referred to by. LATEST is then the
    // latest of that name, and not every head of the object, which holds
    // other keys' forks too.
    | { kind: 'schema'; id: B64Hash; schema?: RSchema; line?: SchemaLine }
    | { kind: 'group'; id: B64Hash; group?: RTableGroup }
    | { kind: 'table'; groupId: B64Hash; tableName: string; table?: RTable }
    | { kind: 'object'; id: B64Hash; object?: RObject };

export type LangValue =
    | json.Literal
    | null
    | OwnIdentity
    | { keyId: KeyId; publicKey?: PublicKey }
    | { kind: 'key-id'; keyId: KeyId };

// `line` is the name the schema was found by, when it was found by name: the
// schema's own, or a fork's that lives in it.
export type ResolvedSchemaRef = { id: B64Hash; schema?: RSchema; line?: SchemaLine };
export type ResolvedGroupRef = { id: B64Hash; group?: RTableGroup };
export type ResolvedDatabaseRef = { id: B64Hash; db?: RDbImpl };
export type ResolvedCatalogRef = { id: B64Hash; catalog?: RCatalogImpl };
export type ResolvedTableRef = {
    groupId: B64Hash;
    group: RTableGroup;
    tableName: string;
    table: RTable;
};

export type LoggableObject = RObject & {
    getScopedDag(): Promise<ScopedDag>;
};

export type ResolvedLogTarget =
    | { kind: 'database'; id: B64Hash; object: RDbImpl & LoggableObject }
    | { kind: 'catalog'; id: B64Hash; object: RCatalogImpl & LoggableObject }
    | { kind: 'schema'; id: B64Hash; object: RSchema & LoggableObject }
    | { kind: 'group'; id: B64Hash; object: RTableGroup & LoggableObject }
    | { kind: 'table'; id: B64Hash; object: RTable & LoggableObject; groupId: B64Hash; group: RTableGroup & LoggableObject; tableName: string };

export type ResolvedImportedSchema = {
    schemaId: B64Hash;
    schema?: RSchema;
    at: Version;
};

export interface LangBindContext {
    // A schema's or a catalog's name is a key and a path (see names.ts). A
    // word with no key is a session's alias for one, or its full id.
    resolveSchema(ref: NameOrHashRef): Promise<ResolvedSchemaRef>;
    // Source mode (`IMPORT SCHEMA <name> VERSION '<v1>' [, '<v2>', ...]`):
    // resolves an imported schema and the position pinning those versions.
    // `owner` is the key the name is under.
    resolveImport?(name: string, versions: string[], owner: NameOwner): Promise<ResolvedImportedSchema | undefined>;
    // A group name is `group` or `db.group` (NameRef parts); a bare name
    // resolves within the default database when one is set.
    resolveGroup(ref: NameOrHashRef): Promise<ResolvedGroupRef>;
    resolveDatabase(ref: NameOrHashRef): Promise<ResolvedDatabaseRef>;
    resolveCatalog(ref: NameOrHashRef): Promise<ResolvedCatalogRef>;
    resolveTable(ref: TableRef): Promise<ResolvedTableRef>;
    // A FILES name is `files` or `db.files`, resolved like a group name.
    resolveFiles?(ref: NameRef): Promise<ResolvedFilesRef>;
    // Absent: PUT FILE and GET ... TO are refused.
    readonly localFiles?: LocalFileAccess;
    resolveDefaultGroup?(): Promise<NameOrHashRef | undefined>;
    resolveDefaultDatabase?(): Promise<ResolvedDatabaseRef | undefined>;
    resolveHash(ref: HashRef, scope: HashScope): Promise<B64Hash>;
    resolveRowId?(ref: HashRef, table: ResolvedTableRef, at: Version, from?: Version): Promise<B64Hash>;
    resolveFkRowId?(
        prefix: string,
        sourceTable: ResolvedTableRef,
        column: string,
        at: Version,
        from?: Version,
    ): Promise<B64Hash>;
    resolveVersion(expr: VersionExpr | undefined, scope: VersionScope): Promise<Version>;
    resolveDefaultView?(scope: VersionScope): Promise<{ at: Version; from?: Version } | undefined>;
    resolveVariable(name: string): Promise<LangValue>;
    // Resolve a keystore label, key-id prefix, or full key id to a creator record.
    resolvePublicKey?(labelOrPrefix: string): Promise<{ keyId: KeyId; publicKey: PublicKey }>;
    // The replica's hash suite, used to derive key ids from literal public
    // keys (`CREATORS (publicKey('<base64>'))`). SHA-256 when absent.
    hashSuite?(): HashSuite;
    resolveLogTarget(ref: NameOrHashRef): Promise<ResolvedLogTarget>;
    // For a group's LOG: version key (sorted hashes, comma-joined) -> a label
    // for the deployed release that pins it (e.g. "editor 1.1.0"), from the
    // database the group belongs to. Rendering only; never normative.
    resolveDeployLabels?(groupId: B64Hash): Promise<{ [versionKey: string]: string } | undefined>;
    currentAuthor(): Promise<OwnIdentity | undefined>;
    // Resolve an explicit `BY $name` / `BY #prefix` author to an unlocked
    // identity able to sign. Throws if the identity is unknown or still locked.
    resolveAuthor(ref: AuthorRef): Promise<OwnIdentity>;
    // The version of a CREATE CATALOG parsed without VERSION (source mode,
    // see ParseOptions.catalogVersionOptional). Absent: such a statement is
    // a bind error.
    defaultCatalogVersion?(): Promise<string | undefined>;
    // The version of a CREATE SCHEMA parsed without VERSION, while target-catalog.sql
    // is evaluated. Absent: the schema defaults to 0.0.1.
    defaultSchemaVersion?(): Promise<string | undefined>;
    createUuid(): string;
    createSeed(kind: 'rdb' | 'group', name?: string): string;
}
