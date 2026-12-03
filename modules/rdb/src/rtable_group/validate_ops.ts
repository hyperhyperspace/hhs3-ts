// Semantic (position-dependent) validation for RTableGroup payloads, layered
// on top of the format checks in validate.ts.
//
//   create       - format + the pinned RSchema resolves (a MISSING schema
//                  object or binding target is an infrastructure error:
//                  throw, never `false`) + every initial row validates as an
//                  insert against the pinned schema + deployKeys are
//                  self-certifying + a canDeploy over $author has a key source
//                  + without an idProvider, no canObserve gate or pinned
//                  restriction reads $author.
//   row          - format + table exists in the effective schema at `at` +
//                  the op conforms to it + a claimed author verifies through
//                  the idProvider (no provider: the op must be anonymous) +
//                  identity rules: rowIds are
//                  write-once (an insert is valid only if NO insert or
//                  delete for its rowId is at or below `at`, so a
//                  deleted rowId can never be re-inserted); updates and
//                  deletes need a view-live row at `(at, at)` (`hasRow`) + the row restriction passes at the
//                  parent frontier `(at, at)`.
//   ref-advance  - EITHER the schema deploy (refId is the group's schema ref:
//                  its `gate` hashes are exactly the RDeployGate mirrors of the
//                  target version; monotonic against the schema DAG, at or
//                  above the pinned version; a claimed author verifies through
//                  the idProvider, then deployKeys, and canDeploy is evaluated
//                  in 'object' context against the verified author; the new
//                  version keeps a local provider table and, without a
//                  provider, declares no restriction over $author. A deploy
//                  that adds or retargets an FK is never rejected for the
//                  existing rows it strands: it deletes them, see
//                  deriveDeployMeta in group.ts) OR a foreign-group
//                  observation (refId is a bound group: monotonic against
//                  that group's DAG; a claimed author verifies through the
//                  idProvider; a canObserve gate must hold). Any other refId
//                  is unknown (false).
//   bundle       - format + every table exists + per-op schema conformance +
//                  per-rowId uniqueness across the bundle + identity/liveness
//                  and restrictions at the PRE-state (`at`) + FK checks at each
//                  op's sequential cut (`at` plus the inserts before it in
//                  bundle order, minus the deletes before it).
//
// FK write-time checks (insert/update ops carrying FK columns): the named
// target must be live. A local target resolves on a sibling table at `at`
// (sequential cut inside a bundle); a `group.table` target resolves through
// the bound foreign group at the foreign version observed at `at` (an absent
// foreign table is a missing reference, so the dangling write is rejected).
// At-use op-voiding (view-time, in isEntryVoided) handles cases the
// parent-frontier validation check cannot catch: a barrier delete of a
// restriction witness or FK target CONCURRENT with the write voids it at the
// merge (a causally-later delete is inert).

import { json } from "@hyper-hyper-space/hhs3_json";
import { B64Hash, KeyId, PublicKey, HashSuite } from "@hyper-hyper-space/hhs3_crypto";
import {
    RContext, ScopedDag, CausalDag, Version, version,
    validationFailure, validationOk, ValidationResult, wrapValidationFailure,
} from "@hyper-hyper-space/hhs3_mvt";
import {
    isRefAdvancePayload, extractRefVersion, validateRefAdvanceMonotonicity, validateRefVersionShape,
    canonicalVersion, refVersionAtOrAbove,
    extractAuthor, verifyPayloadSignature, deserializePublicKeyFromBase64, computeKeyId,
} from "@hyper-hyper-space/hhs3_mvt";
import type { RefAdvancePayload, SigningScope } from "@hyper-hyper-space/hhs3_mvt";

import type { RSchema, RSchemaView } from "../rschema/interfaces.js";
import type { Predicate, SchemaCreator } from "../rschema/payload.js";
import { splitTableRef } from "../rschema/payload.js";
import { formatPredicate, formatRestrictionFailureReason } from "../rschema/format_predicate.js";
import { collectExistsAtoms, columnValueMatchesType, columnValueValidReason, findAuthorRestriction, predicateReferencesAuthor } from "../rschema/validate.js";
import { isValidTableRef } from "../rschema/validate.js";
import type { RTable, RTableView } from "../rtable/interfaces.js";
import type { InsertRowPayload, RowOpPayload } from "../rtable/payload.js";
import { validateInsertAgainstSchema, validateRowOpAgainstSchema, validateProviderInsertIntegrity } from "../rtable/validate_ops.js";

import { CreateTableGroupPayload, RowEnvelopePayload, BundlePayload, tableSigningContext, deployGateSetFormat } from "./payload.js";
import { validateTableGroupPayloadFormat } from "./validate.js";
import { evaluatePredicate, evaluateRowOpRestriction, fkObligation } from "./predicates.js";
import { rowTag } from "./scopes.js";

// How a gate is evaluated before an observe is written: the observe's
// position in the observer, the version it imports, and how the observer's
// other bindings are folded ('admission': geometric, every observe counts, as
// validation reads them; 'use': live, with opPos as the horizon, as the
// runtime's guard reads them).
export type ObserveGateOptions = { opPos: Version; imported: Version; fold: 'admission' | 'use' };

// What op-mode validation needs from the group (implemented by
// RTableGroupImpl; a structural type to avoid an import cycle).
export type GroupOpHost = {
    getId(): B64Hash;
    getSchemaRef(): B64Hash;
    getPinnedSchemaVersion(): Version;
    getCanDeploy(): Predicate | undefined;
    // The canObserve gate for an observation of `refId` (a bound group id), or
    // undefined when the binding is ungated.
    observeGateFor(refId: B64Hash): Predicate | undefined;
    // Evaluate a binding's canObserve gate in the observer's frame for
    // `author` importing `options.imported` at position `options.opPos`.
    // True when ungated.
    evaluateObserveGate(refId: B64Hash, author: KeyId | undefined, options: ObserveGateOptions): Promise<boolean>;
    getBindings(): { [name: string]: B64Hash };
    getIdProvider(): string | undefined;
    // The embedded deploy signature keys (empty when the group declares none).
    getDeployKeys(): SchemaCreator[];
    // The RDeployGate mirror hashes of a schema version (sorted), computed
    // from the schema DAG alone.
    computeGateHashes(schemaVersion: Version): Promise<B64Hash[]>;
    getHashSuite(): HashSuite;
    getScopedDag(): Promise<ScopedDag>;
    getSchemaObject(): Promise<RSchema>;
    getForeignGroupCausalDag(groupId: B64Hash): Promise<CausalDag>;
    resolveSchemaVersion(at: Version, from?: Version): Promise<Version>;
    resolveSchemaView(at: Version, from?: Version): Promise<RSchemaView>;
    resolveEffectiveParams(at: Version, from?: Version): Promise<{ [name: string]: json.Literal }>;
    // KeyLookup over the selected provider, anchored at a group position,
    // liveness-bypassed. undefined = unresolvable (reject); throws on a missing
    // bound provider object (defer).
    resolveAuthorKey(keyId: KeyId, at: Version): Promise<PublicKey | undefined>;
    // KeyLookup for an observe of bound group `refId` at `at` importing
    // `imported`: at `imported` when `refId` holds the identity provider, as
    // resolveAuthorKey otherwise.
    resolveObserveAuthorKey(refId: B64Hash, keyId: KeyId, at: Version, imported: Version): Promise<PublicKey | undefined>;
    makeTable(name: string): RTable;
    // A bound foreign group's member-table view at the resolved foreign
    // version. undefined = unbound name or table absent at that version (the
    // caller treats both as a missing reference); throws if the bound object
    // is not present in the replica.
    resolveForeignTableView(groupName: string, table: string, at: Version, from: Version): Promise<RTableView | undefined>;
    // `live`: read the bound group through the live observes only, as a
    // verdict does, instead of through every observe.
    resolveSchemaForeignTableView(groupName: string, schemaTable: string, at: Version, from: Version, live?: boolean): Promise<RTableView | undefined>;
};

export type TableGroupValidationContext =
    | { mode: 'create'; ctx: RContext }
    // `liveReads`: read bound groups through the live observes only, as the
    // op's verdict will (HIP-29's second validation of a local op).
    | { mode: 'op'; group: GroupOpHost; at: Version; liveReads?: boolean };

export async function validateTableGroupPayload(payload: json.Literal, context: TableGroupValidationContext): Promise<ValidationResult> {
    const formatResult = validateTableGroupPayloadFormat(payload);
    if (!formatResult.valid) return formatResult;

    if (context.mode === 'create') {
        return validateCreate(payload as CreateTableGroupPayload, context.ctx);
    }

    const { group, at } = context;
    const live = context.liveReads === true;

    if (isRefAdvancePayload(payload)) {
        return validateRefAdvance(payload as RefAdvancePayload, group, at);
    }

    const action = (payload as json.LiteralMap)['action'];

    if (action === 'row') {
        return wrapValidationFailure(
            'row envelope rejected',
            await validateRowEnvelope(payload as RowEnvelopePayload, group, at, live),
            group.getId(),
        );
    }

    if (action === 'bundle') {
        return wrapValidationFailure(
            `bundle rejected by group '${group.getId()}'`,
            await validateBundle(payload as BundlePayload, group, at, live),
            group.getId(),
        );
    }

    // 'create' is never applied to an existing group
    return validationFailure("create payload cannot be applied to an existing table group", { objectHash: group.getId() });
}

async function validateCreate(create: CreateTableGroupPayload, ctx: RContext): Promise<ValidationResult> {
    // a missing referenced object is an infrastructure error, never an MVT
    // data condition: throw
    const schemaObj = await ctx.getObject(create.schemaRef);
    if (schemaObj === undefined) {
        throw new Error(`RSchema '${create.schemaRef}' is not present in the replica`);
    }
    const schema = schemaObj as RSchema;

    const pinned = version(...json.fromSet(create.schemaVersion));
    const schemaView = await schema.getView(pinned, pinned);

    const hashSuite = ctx.getHashSuite();

    for (const table of Object.keys(create.initialRows ?? {})) {
        if (!schemaView.hasTable(table)) return validationFailure(`initial row table '${table}' does not exist in pinned schema`);

        const seenRowIds = new Set<B64Hash>();
        for (const [index, row] of create.initialRows![table].entries()) {
            const insert = row as InsertRowPayload;
            if (seenRowIds.has(insert.rowId)) return validationFailure(`duplicate initial rowId '${insert.rowId}' in table '${table}'`);
            seenRowIds.add(insert.rowId);
            const schemaResult = validateInsertAgainstSchema(insert, schemaView, table);
            if (!schemaResult.valid) {
                return wrapValidationFailure(`initial row ${index} in table '${table}' does not match schema`, schemaResult);
            }
            // genesis rows of a provider table must be self-certifying too
            const providerResult = validateProviderInsertIntegrity(insert, schemaView, table, hashSuite);
            if (!providerResult.valid) {
                return wrapValidationFailure(`initial provider row ${index} in table '${table}' is not self-certifying`, providerResult);
            }
        }
    }

    for (const [name, target] of Object.entries(create.bindings ?? {})) {
        const bound = await ctx.getObject(target);
        if (bound === undefined) {
            throw new Error(`Binding '${name}' -> '${target}' is not present in the replica`);
        }
    }

    // Binding-time validation, name-resolvability only: every qualified
    // (group.table) FK / exists target named by the pinned schema must have
    // its group-name declared in `bindings`. Whether that bound group's
    // schema currently has the table/columns is NOT checked here — a missing
    // foreign table/column is a runtime data condition (an FK write against it
    // is voided at-use; an `exists` over it is false), not a create rejection.
    // (The schema itself cannot check this: it is shared across group instances
    // and knows no bindings.)
    const bindings = create.bindings ?? {};
    for (const [groupName, reference] of qualifiedTargetReferences(schemaView)) {
        if (!Object.prototype.hasOwnProperty.call(bindings, groupName)) {
            return validationFailure(unboundTargetReason(schema.getName(), groupName, reference));
        }
    }

    // every canObserve gate must key a DECLARED binding name: the gate is
    // attributed to an observation through the binding's id, so an entry for a
    // non-bound name could never be reached (and signals a malformed create).
    for (const groupName of Object.keys(create.canObserve ?? {})) {
        if (!Object.prototype.hasOwnProperty.call(bindings, groupName)) {
            return validationFailure(`canObserve gate names group '${groupName}' which is not bound`);
        }
    }

    // gates are read in this group's frame: every atom is qualified with a
    // binding alias, read through that binding, or names a table of the
    // pinned schema, read as this group's own table. (A later deploy that
    // drops the table makes the atom read false, as any missing reference.)
    for (const [alias, gate] of Object.entries(create.canObserve ?? {})) {
        for (const atom of collectExistsAtoms(gate)) {
            const [qualifier, table] = splitTableRef(atom.table);
            if (qualifier === undefined) {
                if (!schemaView.hasTable(table)) {
                    return validationFailure(`canObserve gate on '${alias}' reads table '${table}', which is not in the pinned schema`);
                }
            } else if (!Object.prototype.hasOwnProperty.call(bindings, qualifier)) {
                return validationFailure(`canObserve gate on '${alias}' reads '${atom.table}', and '${qualifier}' is not bound`);
            }
        }
    }

    // deploy keys are self-certifying, like schema creators
    const seenKeys = new Set<KeyId>();
    for (const key of create.deployKeys ?? []) {
        if (seenKeys.has(key.keyId)) return validationFailure(`duplicate deploy key '${key.keyId}'`);
        seenKeys.add(key.keyId);
        try {
            const pk = deserializePublicKeyFromBase64(key.publicKey);
            if (computeKeyId(pk, hashSuite) !== key.keyId) {
                return validationFailure(`deploy key '${key.keyId}' does not match its public key`);
            }
        } catch {
            return validationFailure(`deploy key '${key.keyId}' public key is invalid`);
        }
    }

    // a canDeploy that reads $author is only sound when the author is
    // signature-verified: it needs a key source
    if (create.canDeploy !== undefined && predicateReferencesAuthor(create.canDeploy)
        && create.idProvider === undefined && (create.deployKeys ?? []).length === 0) {
        return validationFailure("a canDeploy predicate over $author requires an idProvider or deployKeys");
    }

    // without an idProvider every row op and observation is anonymous, so a
    // gate or restriction over $author could never pass
    if (create.idProvider === undefined) {
        const identityReason = anonymousGroupReason(create.canObserve ?? {}, schemaView);
        if (identityReason !== undefined) return validationFailure(identityReason);
    }

    for (const name of Object.keys(create.params ?? {})) {
        if (schemaView.getParam(name) === undefined) {
            return validationFailure(`group create sets undeclared schema parameter ':${name}'`);
        }
    }

    // idProvider selection: a LOCAL provider must exist in the pinned schema and
    // be flagged idProvider; a qualified 'group.table' provider is
    // name-resolvability only (its group must be bound — the foreign table being
    // a provider is checked at runtime, fail-closed).
    if (create.idProvider !== undefined) {
        if (!isValidTableRef(create.idProvider)) return validationFailure(`idProvider '${create.idProvider}' is not a valid table reference`);
        const [groupName, table] = splitTableRef(create.idProvider);
        if (groupName === undefined) {
            if (!schemaView.hasTable(table)) return validationFailure(`idProvider table '${table}' does not exist`);
            if (schemaView.getIdProvider(table) === undefined) return validationFailure(`table '${table}' is not an identity provider`);
        } else {
            if (!Object.prototype.hasOwnProperty.call(bindings, groupName)) {
                return validationFailure(`idProvider group '${groupName}' is not bound`);
            }
        }
    }

    return validationOk();
}

// A qualified (group.table) FK or exists target, and the table that names it.
export type QualifiedTargetReference = { from: string; target: string };

// Each group-name that qualified FK and exists targets in the effective schema
// use, with the first reference to it.
export function qualifiedTargetReferences(schemaView: RSchemaView): Map<string, QualifiedTargetReference> {
    const references = new Map<string, QualifiedTargetReference>();
    const note = (from: string, target: string) => {
        const [group] = splitTableRef(target);
        if (group !== undefined && !references.has(group)) references.set(group, { from, target });
    };

    for (const table of schemaView.getTableNames()) {
        for (const target of Object.values(schemaView.getFKs(table))) note(table, target);

        for (const restriction of schemaView.getTable(table)?.restrictions ?? []) {
            for (const atom of collectExistsAtoms(restriction.rule)) note(table, atom.table);
        }
    }

    return references;
}

// The distinct group-names of all qualified (group.table) FK and exists
// targets in the effective schema.
export function qualifiedTargetGroups(schemaView: RSchemaView): Set<string> {
    return new Set(qualifiedTargetReferences(schemaView).keys());
}

export function unboundTargetReason(schemaName: string, alias: string, reference: QualifiedTargetReference): string {
    return `schema ${schemaName} references ${reference.target} (from ${reference.from}), and the TABLEGROUP doesn't BIND ${alias}`;
}

// Why a group without an idProvider cannot hold these canObserve gates or
// this schema version: one of them reads $author. undefined when none does.
function anonymousGroupReason(canObserve: { [binding: string]: Predicate }, schemaView: RSchemaView): string | undefined {
    for (const [binding, gate] of Object.entries(canObserve)) {
        if (predicateReferencesAuthor(gate)) {
            return `the canObserve gate on '${binding}' reads $author, which needs an idProvider`;
        }
    }
    const found = findAuthorRestriction(schemaView);
    if (found !== undefined) {
        return `the ${found.restriction.on} restriction of table '${found.table}' reads $author, which needs an idProvider`;
    }
    return undefined;
}

// AUTHENTICATION at validation (the op's own (at, at) position). A claimed
// author must verify: a bad or present-but-unresolvable signature is a HARD
// REJECT (false), so the op is discarded, never a prev, never gossiped. A
// missing bound provider OBJECT throws out of resolveAuthorKey (the sync layer
// defers, then revalidates). An unauthored op is validly anonymous. A group
// with no idProvider has no key source for row ops, bundles or observations,
// so every op it admits is anonymous. Verdict is monotone, so the view-time
// `from` never refines it (isEntryVoided then TRUSTS op.author).
//
// `lookup` is where the author's key is read: through the group's provider at
// `at`, unless the caller gives another (an observation, see
// validateObserveGate).
//
// `scope` is the signing scope the op was signed in: [tableSigningContext(t)]
// for a single row op (signed by its RTable), [] for group-level ops (bundles,
// observations). Groups are always root objects.
async function verifyOpAuthorship(
    op: json.Literal, group: GroupOpHost, at: Version, scope: SigningScope,
    lookup: (keyId: KeyId) => Promise<PublicKey | undefined> = (keyId) => group.resolveAuthorKey(keyId, at),
): Promise<ValidationResult> {
    const author = extractAuthor(op);
    if (author === undefined) return validationOk();
    if (group.getIdProvider() === undefined) {
        return validationFailure(`author '${author}' cannot be verified: the group has no identity provider, so its ops must be anonymous`);
    }
    return await verifyPayloadSignature(op as json.LiteralMap, at, lookup, scope)
        ? validationOk()
        : validationFailure(`signature from author '${author}' could not be verified`);
}

// Authorization is a hard validation gate at the parent frontier. Bundle
// sibling writes do not authorize each other; grants must causally precede the
// op they authorize.
async function validateRowOpRestrictionAt(
    op: RowOpPayload,
    table: string,
    schemaView: RSchemaView,
    group: GroupOpHost,
    at: Version,
    live: boolean,
): Promise<ValidationResult> {
    const authenticated = group.getIdProvider() !== undefined;
    const rule = schemaView.getRestriction(table, op.action, authenticated);
    const effectiveParams = await group.resolveEffectiveParams(at, at);
    const ok = await evaluateRowOpRestriction(op, table, schemaView, authenticated,
        (targetTable) => group.makeTable(targetTable).getView(at, at),
        (groupName, targetTable) => group.resolveSchemaForeignTableView(groupName, targetTable, at, at, live),
        effectiveParams,
    );
    return ok
        ? validationOk()
        : validationFailure(formatRestrictionFailureReason(table, op, rule));
}

async function validateRowEnvelope(envelope: RowEnvelopePayload, group: GroupOpHost, at: Version, live: boolean): Promise<ValidationResult> {
    const schemaView = await group.resolveSchemaView(at);
    const op = envelope.op as RowOpPayload;

    const schemaResult = validateRowOpAgainstSchema(op, schemaView, envelope.table);
    if (!schemaResult.valid) return wrapValidationFailure(`row op for table '${envelope.table}' does not match schema`, schemaResult);

    // provider content-integrity (self-certifying identity rows)
    const providerResult = validateProviderInsertIntegrity(op, schemaView, envelope.table, group.getHashSuite());
    if (!providerResult.valid) return wrapValidationFailure(`provider row for table '${envelope.table}' is not self-certifying`, providerResult);

    // authentication (validation, at the op's own position)
    const authorshipResult = await verifyOpAuthorship(op, group, at, [tableSigningContext(envelope.table)]);
    if (!authorshipResult.valid) return authorshipResult;

    // identity / liveness at the op's own position
    const table = group.makeTable(envelope.table);

    if (op.action === 'insert') {
        // rowIds are write-once WITHIN a table incarnation: any prior insert
        // or delete for this rowId at or below `at` makes the insert invalid
        // (a deleted rowId can never be re-inserted). The `rows` cover is
        // identity-only (updates do not match) and has no void predicate — a
        // voided insert still occupies the rowId. Incarnation-scoped, so a
        // table drop+re-add starts a fresh rowId namespace.
        const incarnation = schemaView.getTableIncarnation(envelope.table);
        if (incarnation === undefined) return validationFailure(`table '${envelope.table}' is not live`);
        const tableDag = await table.getScopedDag();
        const cover = await tableDag.findCoverWithFilter(at, { containsValues: { rows: [rowTag(incarnation, op.rowId)] } });
        if (cover.size !== 0) return validationFailure(`rowId '${op.rowId}' already exists or was deleted in table '${envelope.table}'`);
    } else {
        // updates and deletes need a view-live row at the parent frontier
        // (same hasRow / liveInsert as FK targets and reads)
        if (!await (await table.getView(at, at)).hasRow(op.rowId)) {
            return validationFailure(`rowId '${op.rowId}' is not live in table '${envelope.table}'`);
        }
    }

    // Restrictions must pass at the parent frontier `(at, at)`; concurrent
    // revokes are still handled by view-time rechecks.
    const restrictionResult = await validateRowOpRestrictionAt(op, envelope.table, schemaView, group, at, live);
    if (!restrictionResult.valid) return restrictionResult;

    // FK targets must be live at `at` (single-op entry: no bundle siblings).
    // A cross-group target resolves through the bound foreign group at the
    // foreign version observed at `at`; an absent foreign table is a missing
    // reference (not live), so the dangling write is rejected.
    return fkTargetsLive(op, envelope.table, schemaView,
        async (ref, rowId) => {
            const [groupName, targetTable] = splitTableRef(ref);
            if (groupName !== undefined) {
                const fv = await group.resolveSchemaForeignTableView(groupName, targetTable, at, at, live);
                return fv !== undefined && fv.hasRow(rowId);
            }
            return (await group.makeTable(targetTable).getView(at, at)).hasRow(rowId);
        });
}

// Every reference the op answers for (see fkObligation: the FK columns it
// sets, and for an insert the default of each one it leaves out) must name a
// live target row, per `isTargetLive` (the full target ref, local or
// `group.table`). Deletes carry no FK obligations, and neither does a column
// set to NULL.
async function fkTargetsLive(
    op: RowOpPayload,
    table: string,
    schemaView: RSchemaView,
    isTargetLive: (targetRef: string, rowId: B64Hash) => Promise<boolean>,
): Promise<ValidationResult> {
    if (op.action === 'delete') return validationOk();

    const fks = schemaView.getFKs(table);
    const def = schemaView.getTable(table);

    for (const column of Object.keys(fks)) {
        const value = fkObligation(op, column, def, true);
        if (value === undefined) continue;             // no reference to answer for
        if (typeof value !== 'string') return validationFailure(`FK column '${column}' in table '${table}' must be a rowId string`);

        if (!await isTargetLive(fks[column], value)) {
            return validationFailure(`FK column '${column}' in table '${table}' points to non-live row '${value}' in '${fks[column]}'`);
        }
    }

    return validationOk();
}

// A bundle is a single entry carrying an ordered list of ops across member
// tables. All-or-nothing: any invalid op rejects the whole bundle.
//
//   - every table exists; each op conforms to the schema;
//   - each rowId appears in at most one op across the bundle;
//   - identity / liveness and restrictions at the PRE-state (`at`): write-once
//     inserts, live rows for updates/deletes, authorizing rows already present;
//   - FK checks at each op's SEQUENTIAL CUT: a target is live iff it is live
//     at `at` and not deleted by an earlier op, OR inserted by an earlier op
//     (and not since deleted) — bundle order matters (decision 4).
async function validateBundle(bundle: BundlePayload, group: GroupOpHost, at: Version, live: boolean): Promise<ValidationResult> {
    // single signer, verified once over the whole bundle; format validation
    // already pinned every op's author claim to the bundle author
    const authorshipResult = await verifyOpAuthorship(bundle as unknown as json.Literal, group, at, []);
    if (!authorshipResult.valid) return wrapValidationFailure("bundle has invalid authorship", authorshipResult);

    const schemaView = await group.resolveSchemaView(at);

    const seenRowIds = new Set<B64Hash>();
    // effective insert/delete state contributed by earlier bundle ops, per table
    const insertedBefore = new Map<string, Set<B64Hash>>();
    const deletedBefore = new Map<string, Set<B64Hash>>();

    // Local targets use the sequential-cut overlay (earlier bundle ops);
    // cross-group targets resolve through the bound foreign group (no bundle
    // op can touch a foreign group, so no overlay applies there).
    const isTargetLive = async (targetRef: string, rowId: B64Hash): Promise<boolean> => {
        const [groupName, targetTable] = splitTableRef(targetRef);
        if (groupName !== undefined) {
            const fv = await group.resolveSchemaForeignTableView(groupName, targetTable, at, at, live);
            return fv !== undefined && fv.hasRow(rowId);
        }
        if ((deletedBefore.get(targetTable)?.has(rowId)) ?? false) return false;
        if ((insertedBefore.get(targetTable)?.has(rowId)) ?? false) return true;
        return (await group.makeTable(targetTable).getView(at, at)).hasRow(rowId);
    };

    for (const [index, write] of bundle.writes.entries()) {
        const table = write.table;
        const op = write.op as RowOpPayload;

        const schemaResult = validateRowOpAgainstSchema(op, schemaView, table);
        if (!schemaResult.valid) {
            return wrapValidationFailure(`bundle write ${index} for table '${table}' does not match schema`, schemaResult);
        }

        const providerResult = validateProviderInsertIntegrity(op, schemaView, table, group.getHashSuite());
        if (!providerResult.valid) {
            return wrapValidationFailure(`bundle write ${index} provider row for table '${table}' is not self-certifying`, providerResult);
        }

        if (seenRowIds.has(op.rowId)) {
            return validationFailure(`bundle writes rowId '${op.rowId}' more than once`);
        }
        seenRowIds.add(op.rowId);

        const tbl = group.makeTable(table);
        if (op.action === 'insert') {
            // cover of identity-only `rows` (insert/delete); no void predicate
            // — a voided insert still occupies the rowId.
            const incarnation = schemaView.getTableIncarnation(table);
            if (incarnation === undefined) return validationFailure(`table '${table}' is not live`);
            const tableDag = await tbl.getScopedDag();
            const cover = await tableDag.findCoverWithFilter(at, { containsValues: { rows: [rowTag(incarnation, op.rowId)] } });
            if (cover.size !== 0) return validationFailure(`bundle insert rowId '${op.rowId}' already exists or was deleted in table '${table}'`);
        } else {
            if (!await (await tbl.getView(at, at)).hasRow(op.rowId)) {
                return validationFailure(`bundle op rowId '${op.rowId}' is not live in table '${table}'`);
            }
        }

        // Authorization reads only the parent frontier; sibling writes in this
        // bundle can satisfy FK targets, but not permission predicates.
        const restrictionResult = await validateRowOpRestrictionAt(op, table, schemaView, group, at, live);
        if (!restrictionResult.valid) return wrapValidationFailure(`bundle write ${index} failed restrictions`, restrictionResult);

        const fkResult = await fkTargetsLive(op, table, schemaView, isTargetLive);
        if (!fkResult.valid) return wrapValidationFailure(`bundle write ${index} failed FK checks`, fkResult);

        if (op.action === 'insert') {
            (insertedBefore.get(table) ?? setInMap(insertedBefore, table)).add(op.rowId);
        } else if (op.action === 'delete') {
            (deletedBefore.get(table) ?? setInMap(deletedBefore, table)).add(op.rowId);
        }
    }

    return validationOk();
}

function setInMap(map: Map<string, Set<B64Hash>>, key: string): Set<B64Hash> {
    const set = new Set<B64Hash>();
    map.set(key, set);
    return set;
}

// A ref-advance is either THE schema deploy (the group's own schema ref,
// canDeploy-gated) or a foreign-group observation (a bound group's id, no
// deploy gate). Both are barriers. Any other refId is unknown.
async function validateRefAdvance(payload: RefAdvancePayload, group: GroupOpHost, at: Version): Promise<ValidationResult> {
    if (payload.refId === group.getSchemaRef()) {
        return validateDeploy(payload, group, at);
    }

    if ((payload as unknown as json.LiteralMap)['params'] !== undefined) {
        return validationFailure("foreign-group observation cannot carry schema params");
    }

    // foreign-group observation (cross-group FK / exists). The refId must be a
    // bound group; advancing observation needs no deploy authority unless the
    // binding declares a canObserve gate. A missing bound-group object is an
    // infrastructure error (throw, in getForeignGroupCausalDag), never a `false`.
    const boundIds = new Set(Object.values(group.getBindings()));
    if (!boundIds.has(payload.refId)) return validationFailure(`ref '${payload.refId}' is neither the schema nor a bound foreign group`);

    const foreignCausalDag = await group.getForeignGroupCausalDag(payload.refId);
    const newRefVersion = extractRefVersion(payload);
    const shape = await validateRefVersionShape(foreignCausalDag, newRefVersion);
    if (!shape.valid) return shape;
    const groupDag = await group.getScopedDag();
    if (!await validateRefAdvanceMonotonicity(groupDag, foreignCausalDag, payload.refId, newRefVersion, at)) {
        return validationFailure(`ref-advance for bound group '${payload.refId}' is not monotonic`);
    }

    return validateObserveGate(payload, group, at, newRefVersion);
}

// Observation authorship and the canObserve gate at write-admission (mirrors
// validateDeploy's canDeploy block). A claimed author is authenticated through
// the group's OWN provider, gated binding or not: at the op's own position,
// or, when the observed group is the one that holds the provider, at the
// IMPORTED version, as the gate reads that group (resolveObserveAuthorKey).
// So a key the provider's group has just registered can sign the observation
// that brings it in, and no key already known has to. A gate that reads
// $author requires an author. The gate is read in the observer's frame, and
// admission is mixed: the gated binding at the IMPORTED
// version (refAt = refFrom = newRefVersion), "was the author authorized in
// the observed group at the version they import", and everything else at the
// op's own position `at`, as a row op's admission reads it: other bindings
// through the geometric fold, which counts every observe the author has seen,
// void ones included, and the observer's tables at (at, at). At-use voiding
// (isEntryVoided) then catches a back-dated observation a later concurrent
// revoke retroactively unauthorizes.
async function validateObserveGate(
    payload: RefAdvancePayload, group: GroupOpHost, at: Version, newRefVersion: Version,
): Promise<ValidationResult> {
    const p = payload as unknown as json.LiteralMap;
    const authorship = await verifyOpAuthorship(p, group, at, [],
        (keyId) => group.resolveObserveAuthorKey(payload.refId, keyId, at, newRefVersion));
    if (!authorship.valid) return wrapValidationFailure('observation has invalid authorship', authorship);

    const gate = group.observeGateFor(payload.refId);
    if (gate === undefined) return validationOk();   // ungated binding

    const author = extractAuthor(p);
    if (author === undefined && predicateReferencesAuthor(gate)) {
        return validationFailure(`observation of gated group '${payload.refId}' must be authored`);
    }

    return await group.evaluateObserveGate(payload.refId, author, { opPos: at, imported: newRefVersion, fold: 'admission' })
        ? validationOk()
        : validationFailure(`canObserve predicate rejected observation of '${bindingNameFor(group, payload.refId)}': ${formatPredicate(gate)}`);
}

function bindingNameFor(group: GroupOpHost, refId: B64Hash): string {
    const names = Object.entries(group.getBindings())
        .filter(([, id]) => id === refId)
        .map(([name]) => name)
        .sort();
    return names.length > 0 ? names.join('/') : refId;
}

// A deploy author's key: through the group's provider first, then the embedded
// deployKeys. A missing bound provider object throws (the sync layer defers).
async function resolveDeployKey(group: GroupOpHost, keyId: KeyId, at: Version): Promise<PublicKey | undefined> {
    if (group.getIdProvider() !== undefined) {
        const pk = await group.resolveAuthorKey(keyId, at);
        if (pk !== undefined) return pk;
    }
    const key = group.getDeployKeys().find((k) => k.keyId === keyId);
    if (key === undefined) return undefined;
    try {
        return deserializePublicKeyFromBase64(key.publicKey);
    } catch {
        return undefined;
    }
}

async function validateDeploy(payload: RefAdvancePayload, group: GroupOpHost, at: Version): Promise<ValidationResult> {
    const p = payload as unknown as json.LiteralMap;
    const author = extractAuthor(p);
    const newRefVersion = extractRefVersion(payload);

    // The gate hashes must be exactly the mirrors of the target version,
    // recomputed from the schema DAG. This never reads the gate, so validity is
    // the same on every replica whatever each one has adopted.
    const gate = p['gate'];
    if (gate === undefined || !json.checkFormat(deployGateSetFormat, gate)) {
        return validationFailure("schema deploy must carry the gate hashes of its version");
    }
    const expected = await group.computeGateHashes(newRefVersion);
    if ([...json.fromSet(gate as json.Set)].sort().join(',') !== expected.join(',')) {
        return validationFailure("schema deploy gate hashes do not mirror its version");
    }

    // AUTHENTICATION at validation: an authored deploy's signature must verify
    // against a key from the group's OWN provider or its embedded deployKeys,
    // else HARD REJECT (a group with neither admits only anonymous deploys). A
    // missing bound provider object throws (defer). canDeploy then evaluates
    // $author against the VERIFIED author.
    if (author !== undefined) {
        if (!await verifyPayloadSignature(p, at, (keyId) => resolveDeployKey(group, keyId, at))) {
            return validationFailure(`deploy signature from author '${author}' could not be verified`);
        }
    }

    // canDeploy is evaluated against the (now verified) ref-advance author
    // ('object' context: $author only, no subject row). A missing author makes
    // $author-dependent terms unprovable.
    const canDeploy = group.getCanDeploy();
    if (canDeploy !== undefined) {
        const ok = await evaluatePredicate(canDeploy, {
            getTableView: async (table) => group.makeTable(table).getView(at, at),
            // written in the catalog, beside the schema: translated through the table maps
            getForeignTableView: (groupName, table) => group.resolveSchemaForeignTableView(groupName, table, at, at),
            author,
            context: 'object',
        });
        if (!ok) return validationFailure(`canDeploy predicate rejected schema deploy: ${formatPredicate(canDeploy)}`);
    }

    const schema = await group.getSchemaObject();
    const schemaCausalDag = await schema.getCausalDag();

    const shape = await validateRefVersionShape(schemaCausalDag, newRefVersion);
    if (!shape.valid) return shape;

    // never deploy below the pinned genesis version
    if (!await refVersionAtOrAbove(schemaCausalDag, newRefVersion, group.getPinnedSchemaVersion())) {
        return validationFailure("schema deploy is below the pinned schema version");
    }

    const groupDag = await group.getScopedDag();
    if (!await validateRefAdvanceMonotonicity(groupDag, schemaCausalDag, payload.refId, newRefVersion, at)) {
        return validationFailure("schema deploy ref-advance is not monotonic");
    }

    const newVersion = version(...group.getPinnedSchemaVersion());
    for (const hash of newRefVersion) newVersion.add(hash);
    const canonicalNew = await canonicalVersion(schemaCausalDag, newVersion);
    const newSchema = await schema.getView(canonicalNew, canonicalNew);

    const deployParams = p['params'] as { [name: string]: json.Literal } | undefined;
    if (deployParams !== undefined) {
        for (const [name, value] of Object.entries(deployParams)) {
            const decl = newSchema.getParam(name);
            if (decl === undefined) {
                return validationFailure(`schema deploy sets undeclared parameter ':${name}'`);
            }
            if (typeof value === 'string' && value.startsWith('$')) {
                return validationFailure(`schema deploy: :${name} string value cannot start with '$'`);
            }
            if (!columnValueMatchesType(value, decl.type)) {
                const reason = columnValueValidReason(value, { type: decl.type }) ?? `expected a ${decl.type}`;
                return validationFailure(`schema deploy: :${name} (${decl.type}): ${reason}`);
            }
        }
        const currentVersion = await group.resolveSchemaVersion(at, at);
        const same = currentVersion.size === canonicalNew.size && [...currentVersion].every((h) => canonicalNew.has(h));
        if (same) {
            return validationFailure("a schema deploy carrying params must advance the schema version");
        }
    }

    return validateDeployedIdentity(group, newSchema);
}

// The deployed version must keep what the group's identity setup relies on.
// idProvider is fixed at create, so a local provider table must stay present
// and flagged; a group without one admits only anonymous ops, so the version
// must not declare a restriction over $author.
function validateDeployedIdentity(group: GroupOpHost, newSchema: RSchemaView): ValidationResult {
    const provider = group.getIdProvider();
    if (provider === undefined) {
        const reason = anonymousGroupReason({}, newSchema);
        return reason === undefined ? validationOk() : validationFailure(`schema deploy rejected: ${reason}`);
    }

    const [groupName, table] = splitTableRef(provider);
    if (groupName !== undefined) return validationOk();
    if (!newSchema.hasTable(table)) {
        return validationFailure(`schema deploy would drop identity provider table '${table}'`);
    }
    if (newSchema.getIdProvider(table) === undefined) {
        return validationFailure(`schema deploy would unmark table '${table}' as the identity provider`);
    }
    return validationOk();
}
