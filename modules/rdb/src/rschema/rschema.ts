// RSchema: the spec for one table group, as a standalone RObject in its own
// DAG.
//
// ACTIONS (see payload.ts for formats):
//
//   create
//     Genesis of a schema. Carries: name, the schema's first version (strict
//     semver), the initial TableDef[] (columns with types / nullable /
//     default / pub, concurrentDeletes, fks: column -> table with at-use
//     semantics, restrictions: at-use predicates tagged insert / update /
//     delete / all), hash algorithm, and the signature of its AUTHOR. A schema
//     grants no authority: what a group runs is that group's own policy
//     (RTableGroup's canDeploy).
//
//   schema-update
//     Evolves the spec. Carries the update's version (above every version at
//     its position, so versions increase along every causal path) and ONLY
//     the migration rules — the slot writes: add/drop-table, add/drop-column,
//     set-concurrent-deletes, set-fks, set-restrictions. No resulting defs
//     and no result hash: the effective schema is derived by the per-slot
//     LWW resolution and never serialized. Plus an optional note, and the
//     signature of whoever wrote it: anyone may. An update may carry the name
//     of a fork, and a base (see payload.ts). Deploying an update is a
//     separate act: each observing RTableGroup barrier-ref-advances to the
//     new RSchema version at its own pace; concurrent deploys resolve by
//     union (the effective schema is the resolution at the merged version,
//     where a slot both lines wrote goes to the higher version).
//
// The DAG has no barriers, so the effective schema is a pure function of the
// position `at` (see resolve.ts); resolved states are cached per normalized
// position. Schema DAGs are small: ops carry no entry meta and resolution
// does a full scan.
//
// RSchema does not sync on its own (no startSync): the RDb orchestrates
// sync for its members later if needed.

import { json } from "@hhs3/json";
import { B64Hash, HASH_SHA256 } from "@hhs3/crypto";
import type { KeyId, OwnIdentity } from "@hhs3/crypto";
import { dag, Entry, position } from "@hhs3/dag";

import {
    Payload, RObjectFactory, RContext, LoadObjectOptions,
    Version, version as emptyVersion, ForeignDep, Delta, DeltaAccumulator,
    formatValidationFailure, ValidationRejectedError, ValidationResult,
} from "@hhs3/mvt";
import { RootScopedDag, ScopedDag, CausalDag, ScopedDagSubscription } from "@hhs3/mvt";
import { signPayload as signPayloadHelper, serializePublicKeyToBase64, version } from "@hhs3/mvt";

import type { RSchema as RSchemaContract, RSchemaView as RSchemaViewContract, Restorable, SchemaUpdateOptions, UpdatePreview } from "./interfaces.js";
import { CreateRSchemaPayload, SchemaUpdatePayload, RSCHEMA_TYPE_ID, DEFAULT_SCHEMA_VERSION } from "./payload.js";
import { TableDef, MigrationRule, SchemaParamDecl } from "./payload.js";
import { compareSemver, nextPatch } from "../semver.js";
import { restorableAt, returningWith, updateProblem, validateRSchemaPayload, type UpdateContent } from "./validate_ops.js";
import { schemaUpdateFormatProblem, type SchemaUpdateFields } from "./validate.js";
import { baseProblem, resolveSchemaState, resolveWithUpdate, positionKey, lineOf, sameLine, SchemaLine, SchemaState } from "./resolve.js";
import { RSchemaViewImpl } from "./view.js";
import { RSchemaDelta, RSchemaDeltaAccumulator, computeRSchemaDelta } from "./delta.js";

export { RSCHEMA_TYPE_ID } from "./payload.js";

// Signs a schema update for the position `at`, as `author`: it adds the
// author's key and the signature. The one place that knows what a signed
// update looks like.
export async function signSchemaUpdate(
    update: Omit<SchemaUpdatePayload, 'author' | 'authorKey' | 'signature'>, author: OwnIdentity, at: Version,
): Promise<SchemaUpdatePayload> {
    const withKey = { ...update, authorKey: serializePublicKeyToBase64(author.publicKey) };
    return signPayloadHelper(withKey as unknown as json.LiteralMap, author, at) as unknown as SchemaUpdatePayload;
}

export const rSchemaFactory: RObjectFactory = {

    computeRootObjectId: async (payload: json.Literal, ctx: RContext) => {
        const entry = dag.createEntry(payload, {}, position(), ctx.getCrypto().hash(HASH_SHA256));
        return entry.hash;
    },

    validateCreationPayload: async (payload: json.Literal, ctx: RContext) =>
        validateRSchemaPayload(payload, { mode: 'create', ctx }),

    executeCreationPayload: async (payload: json.Literal, _ctx: RContext, scopedDag: ScopedDag) => {
        return await scopedDag.append(payload, {}, position());
    },

    loadObject: async (id: B64Hash, ctx: RContext, opts?: LoadObjectOptions) => {
        if (opts?.parent !== undefined) {
            throw new Error("RSchema is a standalone object (no nesting parent)");
        }

        const backendLabel = opts?.backendLabel ?? 'default';
        const rawDag = await ctx.getDag(id, backendLabel);
        if (rawDag === undefined) throw new Error(`DAG '${id}' not found`);

        const scopedDag = new RootScopedDag(rawDag);
        const createOp = (await scopedDag.loadEntry(id))!.payload as CreateRSchemaPayload;
        return new RSchemaImpl(id, createOp, ctx, backendLabel);
    },
};

export class RSchemaImpl implements RSchemaContract {

    // `version` is the schema's first version; defaults to DEFAULT_SCHEMA_VERSION.
    // `author` signs the create, and is the schema's author from then on.
    static create = async (options: {
        name: string;
        version?: string;
        author: OwnIdentity;
        params?: SchemaParamDecl[];
        tables: TableDef[];
        hashAlgorithm?: string;
        note?: string;
    }): Promise<CreateRSchemaPayload> => {

        const unsigned: Omit<CreateRSchemaPayload, 'author' | 'signature'> = {
            action: 'create',
            type: RSCHEMA_TYPE_ID,
            name: options.name,
            version: options.version ?? DEFAULT_SCHEMA_VERSION,
            tables: options.tables,
            authorKey: serializePublicKeyToBase64(options.author.publicKey),
        };

        if (options.params !== undefined && options.params.length > 0) unsigned.params = options.params;
        if (options.hashAlgorithm !== undefined) unsigned.hashAlgorithm = options.hashAlgorithm;
        if (options.note !== undefined) unsigned.note = options.note;

        return signPayloadHelper(unsigned as unknown as json.LiteralMap, options.author, emptyVersion()) as unknown as CreateRSchemaPayload;
    };

    static typeId = RSCHEMA_TYPE_ID;

    createOpId: B64Hash;
    createOp: CreateRSchemaPayload;
    private ctx: RContext;
    private readonly backendLabel: string;

    private _scopedDag: ScopedDag | undefined;
    private _causalDag: CausalDag | undefined;

    // resolved states are immutable per position; keyed by normalized `at`
    private resolveCache: Map<string, SchemaState> = new Map();

    constructor(createOpId: B64Hash, createOp: CreateRSchemaPayload, ctx: RContext, backendLabel: string = 'default') {
        this.createOpId = createOpId;
        this.createOp = createOp;
        this.ctx = ctx;
        this.backendLabel = backendLabel;
    }

    getId(): B64Hash { return this.createOpId; }
    getType(): string { return RSchemaImpl.typeId; }
    getBackendLabel(): string { return this.backendLabel; }

    getName(): string { return this.createOp.name; }
    getAuthor(): KeyId { return this.createOp.author; }
    hashAlgorithm(): string | undefined { return this.createOp.hashAlgorithm; }

    getContext(): RContext { return this.ctx; }

    private selfValidate(): boolean {
        return this.ctx.getConfig().selfValidate || false;
    }

    // The only writer beyond creation: build a rules-only schema-update,
    // sign it and append it at `at` (defaults to the current frontier). The
    // version defaults to the next patch above the highest version at `at`.
    // Any identity may sign. `name` puts the entry on a fork, and `base` makes
    // the schema, from this entry on, the state at that version plus `migration`.
    async updateSchema(migration: MigrationRule[], author: OwnIdentity, options?: SchemaUpdateOptions): Promise<B64Hash>;
    async updateSchema(migration: MigrationRule[], author: OwnIdentity, note?: string, at?: Version): Promise<B64Hash>;
    async updateSchema(
        migration: MigrationRule[], author: OwnIdentity,
        optionsOrNote?: SchemaUpdateOptions | string, positionalAt?: Version,
    ): Promise<B64Hash> {
        const options: SchemaUpdateOptions = typeof optionsOrNote === 'string' || optionsOrNote === undefined
            ? { note: optionsOrNote, at: positionalAt }
            : optionsOrNote;

        const { at, content } = await this.updateContent(migration, options);

        const unsigned: Omit<SchemaUpdatePayload, 'author' | 'authorKey' | 'signature'> = { action: 'schema-update', ...content };
        if (options.note !== undefined) unsigned.note = options.note;
        // a fork that keeps the schema's name names none
        if (options.name !== undefined && options.name !== this.getName()) unsigned.name = options.name;

        const signed = await signSchemaUpdate(unsigned, author, at);

        if (this.selfValidate()) {
            const result = await this.validatePayload(signed, at);
            if (!result.valid) {
                throw new ValidationRejectedError(formatValidationFailure(result.why), result.why);
            }
        }

        return this.applyPayload(signed, at);
    }

    // RObject interface

    async validatePayload(payload: Payload, at: Version): Promise<ValidationResult> {
        return validateRSchemaPayload(payload, { mode: 'op', schema: this, at });
    }

    async applyPayload(payload: Payload, at: Version): Promise<B64Hash> {
        const scopedDag = await this.getScopedDag();
        return await scopedDag.append(payload, {}, at);
    }

    async getView(at?: Version, from?: Version): Promise<RSchemaViewContract> {
        const scopedDag = await this.getScopedDag();

        at = at ?? await scopedDag.getFrontier();
        from = from ?? await scopedDag.getFrontier();

        const state = await this.resolveAt(at);
        return new RSchemaViewImpl(this, state, at, from);
    }

    // Resolve the effective schema at `at`, with a per-version cache (the
    // resolution ignores the view horizon, so the result is immutable).
    async resolveAt(at: Version): Promise<SchemaState> {
        const scopedDag = await this.getScopedDag();
        const normalized = await scopedDag.findMinimalCover(at);

        const key = positionKey(normalized);
        const cached = this.resolveCache.get(key);
        if (cached !== undefined) return cached;

        const state = resolveSchemaState(await this.loadEntries(), normalized);
        this.resolveCache.set(key, state);
        return state;
    }

    // Where an update goes and what it says, with the defaults filled in:
    // the frontier, and the next patch above the highest version there.
    private async updateContent(migration: MigrationRule[], options: SchemaUpdateOptions): Promise<{ at: Version; content: UpdateContent }> {
        const at = options.at ?? await (await this.getScopedDag()).getFrontier();
        const content: UpdateContent = {
            version: options.version ?? nextPatch(highestVersion((await this.getView(at, at)).getVersions())),
            migration,
        };
        if (options.params !== undefined && options.params.length > 0) content.params = options.params;
        if (options.base !== undefined) content.base = json.toSet(options.base);
        return { at, content };
    }

    // The write's checks, in the write's order and words. An update that is
    // malformed, or whose base is not in its history, has no state to
    // resolve: the view is then the schema as it is, and nothing comes back.
    async previewUpdate(migration: MigrationRule[], options: SchemaUpdateOptions = {}): Promise<UpdatePreview> {
        const { at, content } = await this.updateContent(migration, options);
        // the fields as updateSchema signs them: a name and a note only when there is one
        const fields: SchemaUpdateFields = { ...content };
        if (options.note !== undefined) fields.note = options.note;
        if (options.name !== undefined && options.name !== this.getName()) fields.name = options.name;
        const malformed = schemaUpdateFormatProblem(fields);
        if (malformed !== undefined) return { view: await this.getView(at, at), refused: malformed, returning: [] };

        const refused = await updateProblem(content, this, at);
        const badBase = content.base === undefined ? undefined : baseProblem(await this.loadEntries(), at, new Set(json.fromSet(content.base)));
        if (badBase !== undefined) {
            return { view: await this.getView(at, at), refused: refused ?? `schema-update base is invalid: ${badBase}`, returning: [] };
        }
        return {
            view: new RSchemaViewImpl(this, resolveWithUpdate(await this.loadEntries(), at, content), at, at),
            ...(refused !== undefined ? { refused } : {}),
            returning: await returningWith(content, this, at),
        };
    }

    async getRestorable(at: Version, base?: Version): Promise<Restorable> {
        return restorableAt(await this.loadEntries(), at, base === undefined ? undefined : json.toSet(base));
    }

    async getLines(): Promise<SchemaLine[]> {
        const lines: SchemaLine[] = [];
        for (const entry of await this.loadEntries()) {
            const line = lineOf(entry.payload as { author: KeyId; name?: string }, this.getName());
            if (!lines.some((known) => sameLine(known, line))) lines.push(line);
        }
        return lines;
    }

    async getLineVersion(line: SchemaLine): Promise<Version | undefined> {
        const under = (await this.loadEntries())
            .filter((entry) => sameLine(lineOf(entry.payload as { author: KeyId; name?: string }, this.getName()), line))
            .map((entry) => entry.hash);
        if (under.length === 0) return undefined;
        return (await this.getScopedDag()).findMinimalCover(version(...under));
    }

    // Every entry of the schema's DAG, in topological order.
    async loadEntries(): Promise<Entry[]> {
        const scopedDag = await this.getScopedDag();
        const entries: Entry[] = [];
        for await (const entry of scopedDag.loadAllEntries()) {
            entries.push(entry);
        }
        return entries;
    }

    extractForeignDeps(_payload: Payload, _at: Version): ForeignDep[] | undefined {
        return undefined;
    }

    async computeDelta(start: Version, end: Version): Promise<RSchemaDelta> {
        const rawDag = await this.ctx.getDag(this.createOpId, this.backendLabel);
        if (rawDag === undefined) throw new Error(`DAG '${this.createOpId}' not found`);
        return computeRSchemaDelta(this, rawDag, start, end);
    }

    createDeltaAccumulator(start: Version, end: Version): DeltaAccumulator {
        return new RSchemaDeltaAccumulator(this, start, end);
    }

    private _subscription: ScopedDagSubscription | undefined;

    private subscription(): ScopedDagSubscription {
        if (this._subscription === undefined) {
            this._subscription = new ScopedDagSubscription(() => this.getScopedDag());
        }
        return this._subscription;
    }

    subscribe(callback: (version: Version) => void): Promise<void> {
        return this.subscription().subscribe(callback);
    }

    unsubscribe(callback: (version: Version) => void): void {
        this.subscription().unsubscribe(callback);
    }

    async getScopedDag(): Promise<ScopedDag> {
        if (this._scopedDag === undefined) {
            const rawDag = await this.ctx.getDag(this.createOpId, this.backendLabel);
            if (rawDag === undefined) throw new Error(`DAG '${this.createOpId}' not found`);
            this._scopedDag = new RootScopedDag(rawDag);
        }
        return this._scopedDag;
    }

    async getCausalDag(): Promise<CausalDag> {
        if (this._causalDag === undefined) {
            const rawDag = await this.ctx.getDag(this.createOpId, this.backendLabel);
            if (rawDag === undefined) throw new Error(`DAG '${this.createOpId}' not found`);
            this._causalDag = rawDag;
        }
        return this._causalDag;
    }

    async destroy(): Promise<void> {
        this._scopedDag = undefined;
        this._causalDag = undefined;
        this.resolveCache.clear();
    }
}

// The highest of a view's versions (they come highest first, but don't rely on it).
function highestVersion(versions: string[]): string {
    if (versions.length === 0) throw new Error("schema position has no versions");
    return versions.reduce((best, v) => (compareSemver(v, best) > 0 ? v : best));
}

export { RSchemaViewImpl } from "./view.js";
