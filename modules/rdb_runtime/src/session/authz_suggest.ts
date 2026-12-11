import type { B64Hash, KeyId, OwnIdentity, PublicKey } from "@hhs3/crypto";
import type { Version } from "@hhs3/mvt";
import {
    deriveRowId,
    evaluatePredicate,
    evaluateRowOpRestriction,
    rowWriteParts,
    RTableGroupImpl,
} from "@hhs3/rdb";
import type { ObserveGateOptions, RowOpPayload } from "@hhs3/rdb";
import type {
    AlterCatalogStatement,
    AlterSchemaStatement,
    AstStatement,
    AuthorExpr,
    BoundDelete,
    BoundInsert,
    BoundStatement,
    BoundUpdate,
    BoundUpdateRef,
    LangBindContext,
    LangDiagnostic,
    NameOrHashRef,
    UpdateCatalogStatement,
} from "@hhs3/rdb_lang";

import type { KeyRecord } from "../keys/key_vault.js";
import type { RdbSession } from "./session.js";

export type AuthRetryBound =
    | BoundInsert
    | BoundUpdate
    | BoundDelete
    | BoundUpdateRef;

export type BindAuthorRetryStatement = AlterSchemaStatement | AlterCatalogStatement | UpdateCatalogStatement;

// What validation would say about a write signed by a key: accepted, or
// refused because the gate or restriction refuses the key (not-permitted), or
// because the group can't verify the key's signature at the write's position
// (unverifiable: its identity provider doesn't hold the key there, or the
// group has none).
export type AuthorCheck = 'accepted' | 'not-permitted' | 'unverifiable';

export type AuthorCandidate = {
    keyId: KeyId;
    label: string;
    unlocked: boolean;
    // why the key was refused; set on the entries of AuthorResolution.rejected
    reason?: Exclude<AuthorCheck, 'accepted'>;
};

export type AuthorResolution = {
    identity?: OwnIdentity;
    locked?: AuthorCandidate;
    candidates: AuthorCandidate[];
    rejected?: AuthorCandidate[];
};

export type ResolveAuthorOptions = {
    scanKeystore?: boolean;
};

const AUTH_FAILURE_PATTERNS = [
    'does not satisfy ALLOW',
    'canObserve predicate rejected',
    'canDeploy predicate rejected',
    'must be authored',
    'rowAuthor = $author',
];

const BIND_AUTHOR_REQUIRED_MESSAGES = new Set([
    'ALTER SCHEMA requires an author identity',
    'ALTER CATALOG requires an author identity: every catalog entry is signed',
    'UPDATE CATALOG requires an author when the database declares creators',
]);

// A name under `$me`, or a `BY $me`, with no identity selected: the statement
// says "mine" and the session does not say whose that is.
const NO_IDENTITY_SELECTED = 'no identity is selected';

function needsAnIdentity(diagnostics: LangDiagnostic[]): boolean {
    return diagnostics.some((d) => d.code === 'BIND_UNKNOWN_NAME' && d.message.includes(NO_IDENTITY_SELECTED));
}

export function isBindAuthorRequiredFailure(diagnostics: LangDiagnostic[]): boolean {
    return needsAnIdentity(diagnostics) || diagnostics.some((d) =>
        d.code === 'BIND_UNKNOWN_NAME' && BIND_AUTHOR_REQUIRED_MESSAGES.has(d.message),
    );
}

// A reference whose name is under `$me`, with `keyId` in the place of `$me`:
// what the name would be were that key the session's identity.
export function asKey<T extends NameOrHashRef>(ref: T, keyId: KeyId): T {
    if (ref.kind !== 'name' || ref.key === undefined || ref.key.kind !== 'variable' || ref.key.name !== 'me') return ref;
    return { ...ref, key: { kind: 'hash', prefix: keyId, span: ref.key.span } };
}

export function hasExplicitByAst(stmt: { author?: AuthorExpr }): boolean {
    return stmt.author !== undefined;
}

export function isBindAuthorRetryStatement(stmt: AstStatement): stmt is BindAuthorRetryStatement {
    return stmt.kind === 'alter-schema' || stmt.kind === 'alter-catalog' || stmt.kind === 'update-catalog';
}

export function labelForKeyId(session: RdbSession, keyId: KeyId): string {
    const named = session.keyNames?.nameOf(keyId);
    if (named !== undefined) return `$${named}`;
    const record = session.keyVault?.list().find((key) => key.keyId === keyId);
    if (record !== undefined) return `$${record.label}`;
    return `#${keyId.slice(0, 8)}`;
}

export function formatAuthorHint(candidates: AuthorCandidate[]): string | undefined {
    if (candidates.length === 0) return undefined;
    const labels = candidates.map((c) => `$${c.label}`);
    if (labels.length === 1) return `hint: BY ${labels[0]}`;
    return `hint: BY ${labels.slice(0, -1).join(', ')} or ${labels[labels.length - 1]}`;
}

function toCandidate(session: RdbSession, record: KeyRecord): AuthorCandidate {
    return {
        keyId: record.keyId,
        label: record.label,
        unlocked: session.isUnlocked(record.keyId),
    };
}

function candidateFromIdentity(session: RdbSession, identity: OwnIdentity): AuthorCandidate {
    const record = session.keyVault?.list().find((key) => key.keyId === identity.keyId);
    return {
        keyId: identity.keyId,
        label: record?.label ?? identity.keyId,
        unlocked: session.isUnlocked(identity.keyId),
    };
}

// The keys of the keystore that `test` accepts, in keystore order.
export async function scanKeystore(
    session: RdbSession,
    test: (keyId: KeyId) => Promise<AuthorCheck>,
): Promise<AuthorCandidate[]> {
    if (session.keyVault === undefined) return [];
    const out: AuthorCandidate[] = [];
    for (const record of session.keyVault.list()) {
        if (await test(record.keyId) === 'accepted') out.push(toCandidate(session, record));
    }
    return out;
}

export async function resolveAuthorForGate(
    session: RdbSession,
    test: (keyId: KeyId) => Promise<AuthorCheck>,
    preferred: (OwnIdentity | undefined)[],
    options?: ResolveAuthorOptions,
): Promise<AuthorResolution> {
    const doScanKeystore = options?.scanKeystore !== false;
    const rejected: AuthorCandidate[] = [];
    const seen = new Set<KeyId>();

    for (const identity of preferred) {
        if (identity === undefined || seen.has(identity.keyId)) continue;
        seen.add(identity.keyId);
        const candidate = candidateFromIdentity(session, identity);

        const check = await test(identity.keyId);
        if (check !== 'accepted') {
            rejected.push({ ...candidate, reason: check });
            continue;
        }

        if (session.isUnlocked(identity.keyId)) {
            return {
                identity,
                candidates: doScanKeystore ? await scanKeystore(session, test) : [],
                rejected: rejected.length > 0 ? rejected : undefined,
            };
        }

        return {
            locked: candidate,
            candidates: [],
            rejected: rejected.length > 0 ? rejected : undefined,
        };
    }

    if (!doScanKeystore) {
        return { candidates: [], rejected: rejected.length > 0 ? rejected : undefined };
    }

    const candidates = await scanKeystore(session, test);
    const unlocked = candidates.find((c) => c.unlocked);
    if (unlocked !== undefined) {
        const identity = session.resolveIdentity(unlocked.label);
        if (identity !== undefined) return { identity, candidates };
    }

    const locked = candidates.find((c) => !c.unlocked);
    return { locked, candidates };
}

// Whether validation would accept a write signed by a key. `permitted` is
// the gate or restriction the write must pass. `resolveKey` looks the key up
// where validation will when it checks the signature (verifyOpAuthorship),
// and gives undefined when the group can't verify the key there. Permission
// is checked first, so a key that fails both is not-permitted, since
// registering it wouldn't help. Resolving a key whose provider is in a bound
// group missing from the replica throws, as it does in validation.
export async function checkAuthor(
    permitted: () => Promise<boolean>,
    resolveKey: () => Promise<PublicKey | undefined>,
): Promise<AuthorCheck> {
    if (!await permitted()) return 'not-permitted';
    if (await resolveKey() === undefined) return 'unverifiable';
    return 'accepted';
}

// Whether validation would accept an observe signed by `keyId`, on the
// observer's binding of `foreignGroupId`, written at `gate.opPos` (a position
// of the observer) and importing `gate.imported` (a version of the bound
// group): the binding's gate, and the observer's identities. Those are read
// at `gate.opPos`, or at `gate.imported` when the bound group is the one that
// holds them, so a key that group has just registered can sign the observe
// that brings it in (resolveObserveAuthorKey).
export async function evaluateObserveGateKey(
    observer: RTableGroupImpl,
    foreignGroupId: B64Hash,
    gate: ObserveGateOptions,
    keyId: KeyId,
): Promise<AuthorCheck> {
    return checkAuthor(
        () => observer.evaluateObserveGate(foreignGroupId, keyId, gate),
        () => observer.resolveObserveAuthorKey(foreignGroupId, keyId, gate.opPos, gate.imported),
    );
}

function rowOpFromBound(bound: BoundInsert | BoundUpdate | BoundDelete, keyId: KeyId): RowOpPayload {
    switch (bound.kind) {
        case 'insert':
            return {
                action: 'insert',
                rowId: deriveRowId(bound.uuid, keyId),
                uuid: bound.uuid,
                ...rowWriteParts(bound.values),
                author: keyId,
            };
        case 'update':
            return { action: 'update', rowId: bound.rowId, ...rowWriteParts(bound.values), author: keyId };
        case 'delete':
            return { action: 'delete', rowId: bound.rowId, author: keyId };
    }
}

// Whether validation would accept the bound row write signed by `keyId`, at
// the statement's bound version: the table's restriction, and the group's
// identities there.
export async function evaluateRowRestrictionKey(
    bound: BoundInsert | BoundUpdate | BoundDelete,
    keyId: KeyId,
): Promise<AuthorCheck> {
    const group = bound.table.group as RTableGroupImpl;
    const at = bound.at;

    return checkAuthor(async () => {
        const groupView = await group.getView(at, at);
        const schemaView = groupView.getSchemaView();
        const table = bound.table.tableName;
        const op = rowOpFromBound(bound, keyId);

        return evaluateRowOpRestriction(
            op,
            table,
            schemaView,
            group.getIdProvider() !== undefined,
            (name) => groupView.getTableView(name),
            (groupName, name) => group.resolveSchemaForeignTableView(groupName, name, at, at),
            await group.resolveEffectiveParams(at, at),
        );
    }, () => group.resolveAuthorKey(keyId, at));
}

export async function resolveObserveAuthor(
    session: RdbSession,
    observer: RTableGroupImpl,
    foreignGroupId: B64Hash,
    gate: ObserveGateOptions,
    preferred: (OwnIdentity | undefined)[],
    options?: ResolveAuthorOptions,
): Promise<AuthorResolution> {
    return resolveAuthorForGate(
        session,
        (keyId) => evaluateObserveGateKey(observer, foreignGroupId, gate, keyId),
        preferred,
        options,
    );
}

function isAuthRelatedFailure(diagnostics: LangDiagnostic[]): boolean {
    return diagnostics.some((d) =>
        d.code === 'VALIDATION_REJECTED'
        && AUTH_FAILURE_PATTERNS.some((pattern) => d.message.includes(pattern)),
    );
}

export function isAuthRetryBound(bound: BoundStatement): bound is AuthRetryBound {
    switch (bound.kind) {
        case 'insert':
        case 'update':
        case 'delete':
        case 'update-ref':
            return true;
        default:
            return false;
    }
}

export function hasExplicitBy(bound: AuthRetryBound): boolean {
    return bound.ast.author !== undefined;
}

// Whether the target group can verify an author. One without an identity
// provider rejects every author, so signing the statement can't help.
export function boundGroupVerifiesAuthors(bound: AuthRetryBound): boolean {
    const group = bound.kind === 'update-ref' ? bound.group.group : bound.table.group;
    return group?.getIdProvider() !== undefined;
}

export function boundWithAuthor(bound: AuthRetryBound, author: OwnIdentity): AuthRetryBound {
    return { ...bound, author };
}

async function gateTestForBound(bound: AuthRetryBound): Promise<(keyId: KeyId) => Promise<AuthorCheck>> {
    switch (bound.kind) {
        case 'insert':
        case 'update':
        case 'delete':
            return (keyId) => evaluateRowRestrictionKey(bound, keyId);
        case 'update-ref': {
            const group = bound.group.group as RTableGroupImpl | undefined;
            if (group === undefined) throw new Error('UPDATE REF target group is not loaded');
            const foreignId = resolveForeignGroupId(group, bound.ref);
            if (foreignId === undefined) throw new Error(`Unknown bound group '${bound.ref}'`);
            const gate: ObserveGateOptions = { opPos: bound.at, imported: bound.version, fold: 'admission' };
            return (keyId) => evaluateObserveGateKey(group, foreignId, gate, keyId);
        }
    }
}

export async function resolveAuthorForBoundFailure(
    session: RdbSession,
    bound: AuthRetryBound,
): Promise<AuthorResolution> {
    const test = await gateTestForBound(bound);
    return resolveAuthorForGate(
        session,
        test,
        [bound.author, await session.currentAuthor()],
    );
}

function resolveForeignGroupId(group: RTableGroupImpl, ref: string): B64Hash | undefined {
    const bindings = group.getBindings();
    if (Object.prototype.hasOwnProperty.call(bindings, ref)) return bindings[ref];
    if (Object.values(bindings).includes(ref as B64Hash)) return ref as B64Hash;
    return undefined;
}

export async function suggestAuthorsForFailure(
    session: RdbSession,
    bound: BoundStatement,
    diagnostics: LangDiagnostic[],
): Promise<string | undefined> {
    if (!isAuthRelatedFailure(diagnostics)) return undefined;
    if (isAuthRetryBound(bound) && !boundGroupVerifiesAuthors(bound)) return undefined;

    let candidates: AuthorCandidate[] = [];

    switch (bound.kind) {
        case 'insert':
        case 'update':
        case 'delete':
            candidates = await scanKeystore(session, (keyId) => evaluateRowRestrictionKey(bound, keyId));
            break;
        case 'update-ref': {
            const group = bound.group.group as RTableGroupImpl | undefined;
            if (group === undefined) break;
            const foreignId = resolveForeignGroupId(group, bound.ref);
            if (foreignId === undefined) break;
            const gate: ObserveGateOptions = { opPos: bound.at, imported: bound.version, fold: 'admission' };
            candidates = await scanKeystore(session, (keyId) =>
                evaluateObserveGateKey(group, foreignId, gate, keyId),
            );
            break;
        }
        default:
            break;
    }

    return formatAuthorHint(candidates);
}

// The check for the statements only some keys sign: a database's creators, a
// catalog's author, and a schema's author on the schema's own line. Such a
// key always verifies: the object carries it.
function creatorCheck(isCreator: boolean): Promise<AuthorCheck> {
    return Promise.resolve(isCreator ? 'accepted' : 'not-permitted');
}

export async function resolveAuthorsForAlterSchema(
    session: RdbSession,
    stmt: AlterSchemaStatement,
    context: LangBindContext,
): Promise<AuthorResolution> {
    // Any identity may sign an ALTER SCHEMA that says FORK TO, or one that
    // writes nothing (a merge back). Otherwise the statement extends the name
    // it alters, which the key of that name signs: the schema's author on the
    // schema's own name. A name under `$me` is tried as each key's own.
    const anyone = stmt.fork !== undefined || (stmt.rules.length === 0 && stmt.params === undefined);
    const check = async (keyId: KeyId): Promise<AuthorCheck> => {
        let named;
        try {
            named = await context.resolveSchema(asKey(stmt.schema, keyId));
        } catch {
            return 'not-permitted';
        }
        if (named.schema === undefined) return 'not-permitted';
        if (anyone) return 'accepted';
        const owner = named.line?.author ?? named.schema.getAuthor();
        return creatorCheck(keyId === owner);
    };
    return resolveAuthorForGate(session, check, [await session.currentAuthor()]);
}

// Catalog entries are signed by the catalog's author, and by nobody else.
export async function resolveAuthorsForAlterCatalog(
    session: RdbSession,
    stmt: AlterCatalogStatement,
    context: LangBindContext,
): Promise<AuthorResolution> {
    const check = async (keyId: KeyId): Promise<AuthorCheck> => {
        try {
            const catalog = await context.resolveCatalog(asKey(stmt.catalog, keyId));
            return creatorCheck(catalog.catalog !== undefined && keyId === catalog.catalog.getAuthor());
        } catch {
            return 'not-permitted';
        }
    };
    return resolveAuthorForGate(session, check, [await session.currentAuthor()]);
}

// A database with creators only accepts deploys signed by one of them.
export async function resolveAuthorsForUpdateCatalog(
    session: RdbSession,
    stmt: UpdateCatalogStatement,
    context: LangBindContext,
): Promise<AuthorResolution> {
    const database = await context.resolveDatabase(stmt.database);
    if (database.db === undefined) return { candidates: [] };
    const creators = database.db.getCreators();
    // A deploy needs a signer where the database declares creators. Its
    // catalog may be named under `$me`, and then the signer is a key that has
    // a catalog by that name.
    const check = async (keyId: KeyId): Promise<AuthorCheck> => {
        if (creators.length > 0 && !database.db!.isCreator(keyId)) return 'not-permitted';
        try {
            await context.resolveCatalog(asKey(stmt.catalog, keyId));
            return 'accepted';
        } catch {
            return 'not-permitted';
        }
    };
    return resolveAuthorForGate(session, check, [await session.currentAuthor()]);
}

export async function resolveAuthorsForBindStatement(
    session: RdbSession,
    stmt: BindAuthorRetryStatement,
    context: LangBindContext,
): Promise<AuthorResolution> {
    switch (stmt.kind) {
        case 'alter-schema':
            return resolveAuthorsForAlterSchema(session, stmt, context);
        case 'alter-catalog':
            return resolveAuthorsForAlterCatalog(session, stmt, context);
        case 'update-catalog':
            return resolveAuthorsForUpdateCatalog(session, stmt, context);
    }
}

export async function suggestAuthorsForBindFailure(
    session: RdbSession,
    stmt: AstStatement,
    diagnostics: LangDiagnostic[],
    context: LangBindContext,
): Promise<string | undefined> {
    if (!isBindAuthorRequiredFailure(diagnostics)) return undefined;
    if (!isBindAuthorRetryStatement(stmt)) return undefined;
    try {
        const resolution = await resolveAuthorsForBindStatement(session, stmt, context);
        // With no identity selected a BY does not say whose `$me` is: the key does, written in its place.
        if (needsAnIdentity(diagnostics)) {
            const labels = resolution.candidates.map((c) => `$${c.label}`);
            if (labels.length === 0) return undefined;
            return `hint: select an identity, or write ${labels.length === 1 ? labels[0] : `${labels.slice(0, -1).join(', ')} or ${labels[labels.length - 1]}`} in place of $me`;
        }
        return formatAuthorHint(resolution.candidates);
    } catch {
        return undefined;
    }
}
