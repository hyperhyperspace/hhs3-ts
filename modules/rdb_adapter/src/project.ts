// Orchestrator: drives one RTableGroup into a MaterializationTarget for a
// single checkpoint advance. It is engine-agnostic - it only produces the
// SchemaAction / RowAction lists (via the pure planners) and hands them to
// target.apply(); the target owns all IO and atomicity.
//
//   const target = new SqliteTarget(new Database(path));
//   await projectGroup(group, target);        // initial backfill, then
//   await projectGroup(group, target);        // incremental (idempotent per version)
//
// The initial-vs-delta decision is the target's checkpoint: absent -> full
// backfill (schema + a live-row scan); present -> group.computeDelta from it.

import type { json } from "@hhs3/json";
import type { B64Hash } from "@hhs3/crypto";
import type { Version } from "@hhs3/mvt";
import type {
    OpVerdictChange, Row, RSchemaView, RTableGroup, RTableGroupDelta, RTableGroupView,
} from "@hhs3/rdb";

import {
    AdapterConfig, isIndexTarget, MaterializationTarget, OpEvent, RowAction, SchemaAction, versionsEqual,
} from "./types.js";
import {
    isLocalFkRef, projectedColumnName, projectedIdentityColumnName, providerColumnRole, targetTableName,
} from "./names.js";
import { initialSchemaActions, reprojectedTables, schemaDeltaActions } from "./schema_actions.js";
import { rowActionsForDelta } from "./row_actions.js";
import { groupIndexDecls, planIndexActions, resolveIndexes, withIndexActions } from "./index_actions.js";

// Project one live rdb Row into a full-row upsert action: every column of the
// table, with `null` for the ones the row holds no value in. A row's values
// already include its defaults, so a missing value is a NULL. Naming it keeps
// a target from filling the column's default into a new row, and clears a
// local edit when the action reverts a row to what rdb holds.
// Shared by the initial backfill and the ingestion-failure recovery path (which
// re-materializes a genuinely-failed row from rdb truth). Provider public-key
// columns are captured into keyMaterial; identity columns project as `_key_id`.
export function rowToUpsertAction(
    row: Row, rdbTable: string, schemaView: RSchemaView, config: AdapterConfig,
): RowAction {
    const table = targetTableName(config, rdbTable);
    const fks = schemaView.getFKs(rdbTable);
    const provider = schemaView.getIdProvider?.(rdbTable);

    const values: { [column: string]: json.Literal | null } = {};
    const keyMaterial: { [keyHash: string]: string } = {};
    let keyHash: string | undefined;
    let publicKey: string | undefined;

    // the table's columns; without a table def, the ones the row has
    const columnDefs = schemaView.getTable?.(rdbTable)?.columns;
    for (const column of Object.keys(columnDefs ?? row.values)) {
        const value: json.Literal | null = row.values[column] ?? null;
        // The provider check comes first: a public-key column is never
        // projected, with a value or without, and has no projected name.
        const role = providerColumnRole(provider, column);
        if (role.role === 'publicKey') {
            if (typeof value === 'string') publicKey = value;
            continue;
        }
        if (role.role === 'keyId') {
            if (typeof value === 'string') keyHash = value;
        }
        const colDef = columnDefs?.[column];
        if (colDef !== undefined && colDef.type === 'identity') {
            values[projectedIdentityColumnName(config, rdbTable, column)] = value;
            continue;
        }
        values[projectedColumnName(config, rdbTable, column, fks, provider)] = value;
    }

    if (keyHash !== undefined && publicKey !== undefined) keyMaterial[keyHash] = publicKey;

    const action: RowAction = { kind: 'upsert-row', table, rowId: row.rowId, values };
    if (row.author !== undefined) action.author = row.author;
    if (Object.keys(keyMaterial).length > 0) action.keyMaterial = keyMaterial;
    return action;
}

// Map the delta's op-verdict flips into durable concurrency op-events. A flip to
// voided is a 'void'; a flip back to live is a 'reinstate'. Both are surfaced so
// the app learns of a voided (or reinstated) op exactly as it learns of an
// ingestion failure. The op itself is fetchable via loadEntry(opHash); the
// structured reason (when present) is carried through.
export function opVerdictEvents(
    changes: OpVerdictChange[], groupId: B64Hash, config: AdapterConfig,
): OpEvent[] {
    const events: OpEvent[] = [];
    for (const c of changes) {
        const direction = c.voidAfter && !c.voidBefore ? 'void'
            : !c.voidAfter && c.voidBefore ? 'reinstate' : undefined;
        if (direction === undefined) continue;
        const event: OpEvent = { origin: 'concurrency', direction, groupId, opHash: c.entry, kind: c.kind };
        if (c.table !== undefined) event.table = targetTableName(config, c.table);
        if (c.rowId !== undefined) event.rowId = c.rowId;
        // A bundle has no row of its own: it names the rows it writes.
        if (c.writes !== undefined) {
            event.writes = c.writes.map((w) => ({ table: targetTableName(config, w.table), action: w.action, rowId: w.rowId }));
        }
        if (c.author !== undefined) event.author = c.author;
        if (c.reason !== undefined) event.reason = { source: 'void', detail: c.reason };
        events.push(event);
    }
    return events;
}

// Scan every live row at the view's horizon into upsert-row actions. Lives here
// (async, view-reading) rather than in the pure row_actions.ts. Engine-agnostic:
// any future target reuses it. All upserts (an initial backfill has no deletes);
// table + column names are the resolved target names. Provider publicKeyColumns
// are dropped (captured into keyMaterial); keyIdColumns project as key_id.
export async function initialRowActions(
    view: RTableGroupView,
    config: AdapterConfig = {},
): Promise<RowAction[]> {
    const actions: RowAction[] = [];
    const schemaView = view.getSchemaView();

    for (const rdbTable of view.getTableNames()) {
        const tableView = await view.getTableView(rdbTable);
        const rows = await tableView.query({});
        for (const row of rows) actions.push(rowToUpsertAction(row, rdbTable, schemaView, config));
    }

    return actions;
}

// Advance `target` to version `to`. Initial (no checkpoint): full schema +
// live-row backfill at `to`. Incremental: the schema + row channels of
// group.computeDelta(checkpoint, to). Both apply atomically in one call.
// Callers must pass a `to` that extends the target's current checkpoint.
// Already at `to`: no-op (no getView, no apply) so an idle re-project cannot
// rewrite the checkpoint and wake a WAL watcher.
export async function projectGroupTo(
    group: RTableGroup,
    target: MaterializationTarget,
    to: Version,
    config: AdapterConfig = {},
): Promise<void> {
    const groupId = group.getId();
    const checkpoint = await target.getCheckpoint(groupId);
    if (versionsEqual(checkpoint, to)) return;

    const view = await group.getView(to, to);
    const endView = view.getSchemaView();
    // Each table's meta records whether its group has an identity provider,
    // which never changes (HIP-20).
    const anonymous = group.getIdProvider() === undefined;

    if (checkpoint === undefined) {
        const planned = await withGroupIndexes(
            group, target, endView, initialSchemaActions(endView, config, anonymous), config);
        const rowActions = await initialRowActions(view, config);
        // expectFrom null: this must be the FIRST materialization; if a concurrent
        // projector created the checkpoint meanwhile, apply() rejects (CAS).
        await target.apply(groupId, planned.schemaActions, rowActions, to, undefined, null, planned.expectIndexSpec);
        return;
    }

    const delta = (await group.computeDelta(checkpoint, to)) as RTableGroupDelta;
    const startView = (await group.getView(checkpoint, checkpoint)).getSchemaView();
    const planned = await withGroupIndexes(
        group, target, endView, schemaDeltaActions(delta.schemaChanges, endView, startView, config, anonymous), config);
    const rowActions = await planIncrementalRowActions(view, delta, startView, endView, groupId, config);
    const events = opVerdictEvents(delta.opVerdictChanges, groupId, config);
    // expectFrom the checkpoint this delta was computed against: if another
    // projector advanced the group in between, apply() rejects (CAS) and the
    // caller recomputes from the new checkpoint.
    await target.apply(groupId, planned.schemaActions, rowActions, to, events, checkpoint, planned.expectIndexSpec);
}

// Splice this group's index maintenance into the schema channel. The desired
// set is the INSTALLED spec (never one passed at open time) resolved at the
// end view; the materialized records are this group's. The spec fingerprint
// rides apply() as a compare-and-set so a concurrent reconcile forces a replan.
// A target that is not an IndexTarget gets the schema actions unchanged.
async function withGroupIndexes(
    group: RTableGroup, target: MaterializationTarget, endView: RSchemaView,
    schemaActions: SchemaAction[], config: AdapterConfig,
): Promise<{ schemaActions: SchemaAction[]; expectIndexSpec?: string | null }> {
    if (!isIndexTarget(target)) return { schemaActions };
    const groupId = group.getId();
    const state = await target.getIndexState();
    const decls = groupIndexDecls(state.spec, group.getName(), endView);
    const { resolved } = resolveIndexes(decls, groupId, endView, config);
    const materialized = state.materialized.filter((m) => m.groupId === groupId);
    const plan = planIndexActions(resolved, materialized, schemaActions);
    return { schemaActions: withIndexActions(schemaActions, plan), expectIndexSpec: state.specFingerprint ?? null };
}

// Advance `target` to the group's current frontier.
export async function projectGroup(
    group: RTableGroup,
    target: MaterializationTarget,
    config: AdapterConfig = {},
): Promise<void> {
    const to = await (await group.getScopedDag()).getFrontier();
    return projectGroupTo(group, target, to, config);
}

// Incremental row channel matching projectGroup: delta row actions, plus a
// live-view backfill of any table that needs a full re-scan to converge:
//   - REPROJECTED tables (a set-fks flip) whose existing rows' companions moved;
//   - NEWLY-CREATED tables, whose live rows may have been inserted BELOW the
//     delta's revision bound (a concurrent create+insert), so the row walk does
//     not enumerate them — the schema channel's create-table would otherwise
//     leave an empty table where the full projection has rows;
//   - REINCARNATED tables, which the schema channel drops and recreates, and
//     the tables with a local FK into one, whose companions point at its ids.
// Shared with the planner-parity fuzzer so the sweep cannot drift from production.
export async function planIncrementalRowActions(
    view: RTableGroupView,
    delta: RTableGroupDelta,
    startView: RSchemaView,
    endView: RSchemaView,
    groupId: B64Hash,
    config: AdapterConfig = {},
): Promise<RowAction[]> {
    const deltaRows = rowActionsForDelta(delta, endView, groupId, config);
    const backfillTables = reprojectedTables(delta.schemaChanges, endView, startView, config);
    for (const change of delta.schemaChanges.tableChanges) {
        // newly-created tables (rows may sit below the delta's revision bound)
        // and same-shape reincarnations (schema_actions drops+recreates them,
        // clearing every row) both need a full live-row re-scan to converge.
        if ((!change.existedBefore && change.existsAfter) || change.reincarnated) {
            backfillTables.add(change.table);
        }
        // a column that came back holds the values it had, and its rows with
        // none read its backfill: it is filled from the rows, where a new
        // column is filled from its default.
        if (change.columnChanges.some((c) => c.restored)) backfillTables.add(change.table);
    }
    // Recreating a reincarnated table also resets its local ids, so a table
    // with a local FK into it is re-scanned too: its rows' FK values (dangling
    // into the fresh incarnation) must be interned again for their companions.
    const reset = new Set(delta.schemaChanges.tableChanges.filter((c) => c.reincarnated).map((c) => c.table));
    if (reset.size > 0) {
        for (const table of endView.getTableNames()) {
            if (Object.values(endView.getFKs(table)).some((ref) => isLocalFkRef(ref) && reset.has(ref))) {
                backfillTables.add(table);
            }
        }
    }
    return backfillTables.size === 0
        ? deltaRows
        : await mergeReprojectionBackfill(view, deltaRows, backfillTables, config);
}

// Merge a full-row live-view backfill of the reprojected (flipped) tables with
// the delta's own row actions. The backfill scans only the flipped tables'
// LIVE rows (rare set-fks migrations) and re-projects each as a full-row upsert
// via the same rowToUpsertAction the initial backfill / gold projection use, so
// it is idempotent for unchanged columns and populates the flipped companion.
// It SUPERSEDES the delta's now-redundant upserts for those tables (a full row
// is a superset of any per-column delta upsert of the same row) but KEEPS their
// deletes (the scan sees only live rows; a non-live row is a delta delete).
// Global order stays upserts-before-deletes, applied atomically by target.apply.
async function mergeReprojectionBackfill(
    view: RTableGroupView, deltaRows: RowAction[], backfillRdbTables: Set<string>, config: AdapterConfig,
): Promise<RowAction[]> {
    const schemaView = view.getSchemaView();
    const backfillTargets = new Set([...backfillRdbTables].map((t) => targetTableName(config, t)));
    const upserts: RowAction[] = [];
    for (const rdbTable of backfillRdbTables) {
        const tableView = await view.getTableView(rdbTable);
        for (const row of await tableView.query({})) upserts.push(rowToUpsertAction(row, rdbTable, schemaView, config));
    }
    const deletes: RowAction[] = [];
    for (const a of deltaRows) {
        if (a.kind === 'upsert-row') { if (!backfillTargets.has(a.table)) upserts.push(a); }
        else deletes.push(a);
    }
    return [...upserts, ...deletes];
}
