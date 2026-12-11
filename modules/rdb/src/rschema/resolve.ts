// Per-slot LWW resolution of an RSchema's effective state at a version.
//
// The RSchema DAG has no barriers, so the effective schema is a pure function
// of the position `at`: collect the create + schema-update entries at or
// below `at`, decompose them into slot writes, and resolve each slot by LWW
// (the causally-maximal write wins; among concurrent maxima the write from
// the entry with the higher schema version wins, then the larger entry hash;
// within one entry, the later migration rule wins; drops are tombstones).
// Versions increase along every causal path (validated), so the version only
// ever decides between concurrent lines of the schema: the author's numbering
// says which line wins a slot both lines wrote.
//
// Slots:
//   - (table) existence          written by add-table / drop-table (tombstone)
//   - (table) concurrentDeletes  written by add-table (base) / set-concurrent-deletes
//   - (table) fks                written by add-table (base) / set-fks
//   - (table) restrictions       written by add-table (base) / set-restrictions
//   - (table, column) def        written by add-table (base) / add-column /
//                                drop-column (tombstone)
//
// Incarnation masking: the winning add-table write is a RESET of the whole
// table namespace, identified by its STRUCTURAL incarnation id (base def +
// drop generation; see incarnation.ts). Add-table writes sharing that id
// CONVERGE (structurally-identical concurrent creates merge, with no pick);
// add-table writes of a DIFFERENT id are losers and their base writes are
// masked (a table def never merges fields from two structurally-different
// creations). Subordinate writes causally at-or-below ANY winning-class add
// belong to a previous incarnation and are masked; subordinate rule writes
// (add/drop-column, set-*) concurrent with or after the winning add
// participate normally.
//
// Bases: an update may name a base, a version at or below it. From that
// entry on the schema is the state at the base plus the entry's own rules, so
// the entry DISCARDS every other entry below it. Only LIVE entries (those not
// discarded) write slots: a discarded entry counts for nothing, neither its
// rules nor its drops. This is how a fork follows a new upstream version, and
// how it ends (see liveEntries).
//
// Restores: a restore-table / restore-column write CANCELS the drops below it
// that hide what it brings back (see withoutCancelledDrops). The add they hid
// wins the slot again under the incarnation it had, so the rows and values
// written under it are visible again. A restore-column may carry a BACKFILL,
// which a row with no value reads when the column has no default. A backfill
// says what rows already written read, so it is the one write of a discarded
// entry that still counts.
//
// Schema DAGs are small: the resolution loads every entry, computes ancestor
// sets directly, and does no meta indexing. Results are immutable per `at`
// and cached by RSchemaImpl.

import { json } from "@hhs3/json";
import { B64Hash, KeyId } from "@hhs3/crypto";
import { Entry, Position } from "@hhs3/dag";

import {
    TableDef, ColumnDef, FKs, Restriction,
    MigrationRule, SchemaParamDecl,
} from "./payload.js";
import { CreateRSchemaPayload, SchemaUpdatePayload } from "./payload.js";
import { IncarnationId, tableIncarnationId, columnIncarnationId } from "./incarnation.js";
import { SemVer, compareParsedSemver, formatSemver, parseSemver } from "../semver.js";

// The resolved, effective schema at a position.

// A name a schema has entries under: the key that signs them, and their path.
export type SchemaLine = { author: KeyId; name: string };

// The name an entry is under. `schemaName` is the path in the schema's create,
// which an entry with no name of its own takes.
export function lineOf(payload: { author: KeyId; name?: string }, schemaName: string): SchemaLine {
    return { author: payload.author, name: payload.name ?? schemaName };
}

export function sameLine(a: SchemaLine, b: SchemaLine): boolean {
    return a.author === b.author && a.name === b.name;
}

// A live entry that writes something, as the provenance of a version: which
// name it is under (its signer and its path) and its schema version.
export type SchemaContribution = {
    entry: B64Hash;
    name: string;
    author: KeyId;
    version: string;
};

export type SchemaState = {
    name: string;
    // The signer of the create.
    author: KeyId;
    // The live entries that write something, lowest first. The version is on
    // the schema's own line when all of them carry the schema's name and its
    // author's signature.
    contributions: SchemaContribution[];
    // The live tables and columns that were dropped after they were added, and
    // are back: a drop of them, at or below this position, does not precede
    // their live add. Unlike a new table or column, they may hold rows and
    // values already.
    returned: { tables: Set<string>; columns: Map<string, Set<string>> };
    hashAlgorithm?: string;
    // The schema versions of the entries at `at` (the position's maxima),
    // highest first. A single-headed position has one.
    versions: string[];
    params: Map<string, SchemaParamDecl>;
    tables: Map<string, TableDef>;
    // The live table incarnation id per existing table (see incarnation.ts).
    tableIncarnations: Map<string, IncarnationId>;
    columnIncarnations: Map<string, Map<string, IncarnationId>>;
};

// A single slot write, tagged with its origin for LWW resolution.

type SlotValue =
    | { kind: 'table'; def: TableDef }                     // add-table (existence + base)
    | { kind: 'column'; def: ColumnDef }
    | { kind: 'concurrent-deletes'; value: boolean | undefined }
    | { kind: 'fks'; fks: FKs | undefined }
    | { kind: 'restrictions'; restrictions: Restriction[] | undefined }
    | { kind: 'param'; decl: SchemaParamDecl }
    | { kind: 'backfill'; value: json.Literal }
    | { kind: 'tombstone' }
    | { kind: 'restore' };

type SlotWrite = {
    entryHash: B64Hash;
    entryIdx: number;      // topological index of the entry
    ruleIndex: number;     // position within the entry's migration rules
    version: SemVer;       // the entry's schema version
    value: SlotValue;
};

type WriteOrigin = { entryHash: B64Hash; entryIdx: number; ruleIndex: number; version: SemVer };

// Slot keys. Table and column names cannot contain '/' or ':' (isValidName),
// so these are collision-free. The existence and column slots are exported
// for readers that compare the slots two schema versions differ in.

export function existenceSlot(table: string): string { return `t:${table}`; }
function modeSlot(table: string): string { return `m:${table}`; }
function fksSlot(table: string): string { return `f:${table}`; }
function restrictionsSlot(table: string): string { return `r:${table}`; }
export function columnSlot(table: string, column: string): string { return `c:${table}:${column}`; }
function backfillSlot(table: string, column: string): string { return `b:${table}:${column}`; }
function paramSlot(name: string): string { return `p:${name}`; }

// Decompose one migration rule into its slot writes. Exported for the
// validation and delta code, which need to know which slots a rule touches.

export function slotsTouchedByRule(rule: MigrationRule): string[] {
    switch (rule.rule) {
        case 'add-table': {
            const slots = [existenceSlot(rule.def.name), modeSlot(rule.def.name),
                fksSlot(rule.def.name), restrictionsSlot(rule.def.name)];
            for (const column of Object.keys(rule.def.columns)) {
                slots.push(columnSlot(rule.def.name, column));
            }
            return slots;
        }
        case 'drop-table':
        case 'restore-table':
            return [existenceSlot(rule.table)];
        case 'add-column':
        case 'drop-column':
        case 'restore-column':
            return [columnSlot(rule.table, rule.column)];
        case 'set-concurrent-deletes':
            return [modeSlot(rule.table)];
        case 'set-fks':
            return [fksSlot(rule.table)];
        case 'set-restrictions':
            return [restrictionsSlot(rule.table)];
    }
}

type WritesBySlot = Map<string, SlotWrite[]>;

function pushWrite(writes: WritesBySlot, slot: string, write: SlotWrite): void {
    let list = writes.get(slot);
    if (list === undefined) {
        list = [];
        writes.set(slot, list);
    }
    list.push(write);
}

// add-table writes the existence slot plus base writes for every subordinate
// slot of the table (the reset). The base writes share the rule's position.
function pushTableWrites(writes: WritesBySlot, def: TableDef, origin: WriteOrigin): void {
    pushWrite(writes, existenceSlot(def.name), { ...origin, value: { kind: 'table', def } });
    pushWrite(writes, modeSlot(def.name), { ...origin, value: { kind: 'concurrent-deletes', value: def.concurrentDeletes } });
    pushWrite(writes, fksSlot(def.name), { ...origin, value: { kind: 'fks', fks: def.fks } });
    pushWrite(writes, restrictionsSlot(def.name), { ...origin, value: { kind: 'restrictions', restrictions: def.restrictions } });
    for (const [column, columnDef] of Object.entries(def.columns)) {
        pushWrite(writes, columnSlot(def.name, column), { ...origin, value: { kind: 'column', def: columnDef } });
    }
}

function pushRuleWrites(writes: WritesBySlot, rule: MigrationRule, origin: WriteOrigin): void {
    switch (rule.rule) {
        case 'add-table':
            pushTableWrites(writes, rule.def, origin);
            break;
        case 'drop-table':
            pushWrite(writes, existenceSlot(rule.table), { ...origin, value: { kind: 'tombstone' } });
            break;
        case 'add-column':
            pushWrite(writes, columnSlot(rule.table, rule.column), { ...origin, value: { kind: 'column', def: rule.def } });
            break;
        case 'drop-column':
            pushWrite(writes, columnSlot(rule.table, rule.column), { ...origin, value: { kind: 'tombstone' } });
            break;
        case 'restore-table':
            pushWrite(writes, existenceSlot(rule.table), { ...origin, value: { kind: 'restore' } });
            break;
        case 'restore-column':
            pushWrite(writes, columnSlot(rule.table, rule.column), { ...origin, value: { kind: 'restore' } });
            if (rule.backfill !== undefined) {
                pushWrite(writes, backfillSlot(rule.table, rule.column), { ...origin, value: { kind: 'backfill', value: rule.backfill } });
            }
            break;
        case 'set-concurrent-deletes':
            pushWrite(writes, modeSlot(rule.table), { ...origin, value: { kind: 'concurrent-deletes', value: rule.value } });
            break;
        case 'set-fks':
            pushWrite(writes, fksSlot(rule.table), { ...origin, value: { kind: 'fks', fks: rule.fks } });
            break;
        case 'set-restrictions':
            pushWrite(writes, restrictionsSlot(rule.table), { ...origin, value: { kind: 'restrictions', restrictions: rule.restrictions } });
            break;
    }
}

// Causal structure over the included entries: topo index + ancestor sets.

type Causality = {
    indexOf: Map<B64Hash, number>;
    ancestors: Set<number>[];      // ancestors[i] = topo indices strictly below entry i
};

// strictly-before: a < b in the causal order
function before(c: Causality, a: SlotWrite, b: SlotWrite): boolean {
    return a.entryHash !== b.entryHash && c.ancestors[b.entryIdx].has(a.entryIdx);
}

// Does write `a` causally precede write `b`: in an entry below b's, or as an
// earlier rule of the same entry?
function precedes(c: Causality, a: SlotWrite, b: SlotWrite): boolean {
    return a.entryHash === b.entryHash
        ? a.ruleIndex < b.ruleIndex
        : c.ancestors[b.entryIdx].has(a.entryIdx);
}

// The writes of an existence or column slot, once its restores have taken
// effect. A restore cancels the drops that precede it with no add in between:
// those hide what the restore brings back. Neither they nor the restore stay
// in the slot, so the add they hid wins again, and its drop generation, which
// counts the drops that are left, is the one it had.
function withoutCancelledDrops(c: Causality, writes: SlotWrite[]): SlotWrite[] {
    const restores = writes.filter((w) => w.value.kind === 'restore');
    if (restores.length === 0) return writes;

    const adds = writes.filter((w) => w.value.kind !== 'tombstone' && w.value.kind !== 'restore');
    const cancelled = (drop: SlotWrite): boolean =>
        restores.some((restore) => precedes(c, drop, restore)
            && !adds.some((add) => precedes(c, drop, add) && precedes(c, add, restore)));

    return writes.filter((w) => w.value.kind !== 'restore' && !(w.value.kind === 'tombstone' && cancelled(w)));
}

// LWW: causal maxima first; among concurrent maxima the higher schema version
// wins, then the larger entry hash; within one entry the later rule wins.
function resolveSlot(c: Causality, writes: SlotWrite[]): SlotWrite | undefined {
    if (writes.length === 0) return undefined;

    // collapse per entry: the later rule in the same entry wins
    const perEntry = new Map<B64Hash, SlotWrite>();
    for (const write of writes) {
        const prev = perEntry.get(write.entryHash);
        if (prev === undefined || write.ruleIndex > prev.ruleIndex) {
            perEntry.set(write.entryHash, write);
        }
    }

    const candidates = [...perEntry.values()];
    const maxima = candidates.filter((w) => !candidates.some((other) => before(c, w, other)));

    let winner = maxima[0];
    for (const w of maxima) {
        if (outranks(w, winner)) winner = w;
    }
    return winner;
}

// Between two concurrent writes: the higher schema version, then the larger
// entry hash.
function outranks(a: SlotWrite, b: SlotWrite): boolean {
    const byVersion = compareParsedSemver(a.version, b.version);
    if (byVersion !== 0) return byVersion > 0;
    return a.entryHash > b.entryHash;
}

function entryVersion(entry: Entry, raw: string): SemVer {
    const parsed = parseSemver(raw);
    if (parsed === undefined) throw new Error(`resolveSchemaState: entry '${entry.hash}' has an invalid version '${raw}'`);
    return parsed;
}

// Collect the entries at or below `at` (by hash ancestry) from the full,
// topologically ordered entry list, and compute their causal structure.

function includeAt(entries: Entry[], at: Position): { included: Entry[]; causality: Causality } {
    const byHash = new Map<B64Hash, Entry>();
    for (const entry of entries) byHash.set(entry.hash, entry);

    const includedHashes = new Set<B64Hash>();
    const pending = [...at];
    while (pending.length > 0) {
        const hash = pending.pop()!;
        if (includedHashes.has(hash)) continue;
        const entry = byHash.get(hash);
        if (entry === undefined) throw new Error(`resolveSchemaState: entry '${hash}' not found`);
        includedHashes.add(hash);
        for (const prev of json.fromSet(entry.header.prevEntryHashes)) {
            pending.push(prev);
        }
    }

    // entries arrive in topo order; preserve it
    const included = entries.filter((e) => includedHashes.has(e.hash));

    const indexOf = new Map<B64Hash, number>();
    included.forEach((e, i) => indexOf.set(e.hash, i));

    const ancestors: Set<number>[] = [];
    for (const entry of included) {
        const set = new Set<number>();
        for (const prev of json.fromSet(entry.header.prevEntryHashes)) {
            const prevIdx = indexOf.get(prev);
            if (prevIdx === undefined) throw new Error(`resolveSchemaState: topological order violated at '${entry.hash}'`);
            set.add(prevIdx);
            for (const a of ancestors[prevIdx]) set.add(a);
        }
        ancestors.push(set);
    }

    return { included, causality: { indexOf, ancestors } };
}

// The base an entry names, if any.
function baseOf(entry: Entry): Iterable<B64Hash> | undefined {
    const base = (entry.payload as json.LiteralMap)['base'];
    return base === undefined ? undefined : json.fromSet(base as json.Set);
}

// Which of the included entries are live. Walk the entries from the top: an
// entry with a base is IN EFFECT unless an entry already in effect discards
// it, and it discards the entries strictly below it that are not at or below
// its base. An entry is live unless an entry in effect discards it.
//
// An entry only discards entries below it, so one pass in reverse topological
// order decides every entry once.
function liveEntries(included: Entry[], causality: Causality): boolean[] {
    const live = included.map(() => true);

    for (let idx = included.length - 1; idx >= 0; idx--) {
        if (!live[idx]) continue;
        const base = baseOf(included[idx]);
        if (base === undefined) continue;

        const kept = new Set<number>();
        for (const hash of base) {
            const baseIdx = causality.indexOf.get(hash);
            if (baseIdx === undefined) throw new Error(`resolveSchemaState: base entry '${hash}' is not below '${included[idx].hash}'`);
            kept.add(baseIdx);
            for (const ancestor of causality.ancestors[baseIdx]) kept.add(ancestor);
        }
        for (const below of causality.ancestors[idx]) {
            if (!kept.has(below)) live[below] = false;
        }
    }

    return live;
}

// Why `base` cannot be the base of an update written at `at`, if it can't. A
// base is a version at or below the update: every entry of it is in the
// history of `at`, none of them is below another (a minimal cover), and it is
// not `at` itself. An update directly on top of its base names none, which
// keeps one payload for one meaning.
export function baseProblem(entries: Entry[], at: Position, base: Position): string | undefined {
    const { included, causality } = includeAt(entries, at);

    const baseIdx: number[] = [];
    for (const hash of base) {
        const idx = causality.indexOf.get(hash);
        if (idx === undefined) return `entry '${hash}' is not at or below the update's position`;
        baseIdx.push(idx);
    }
    if (baseIdx.some((a) => baseIdx.some((b) => causality.ancestors[b].has(a)))) {
        return "one of its entries is below another";
    }

    // the heads of `at`: the included entries that no other is above
    const heads = included.filter((_, idx) => !causality.ancestors.some((above) => above.has(idx)));
    if (heads.length === base.size && heads.every((head) => base.has(head.hash))) {
        return "it is the update's own position, where no base is named";
    }

    return undefined;
}

// The hashes of the entries that are live at `at`: at or below it, and not
// discarded by an entry with a base. `entries` is the schema DAG's full entry
// list, as resolveSchemaState takes it.
export function liveEntryHashes(entries: Entry[], at: Position): Set<B64Hash> {
    const { included, causality } = includeAt(entries, at);
    const live = liveEntries(included, causality);
    return new Set(included.filter((_, idx) => live[idx]).map((entry) => entry.hash));
}

// The slots that may resolve differently at `newer` than at `older`: those
// written by the schema updates that are live at one and not at the other. An
// update is not live where it is not yet in the history, or where an entry
// with a base discards it. This is structural: it says which slots may
// differ, never what they resolve to, so it adds up over versions where
// resolved values do not. `entries` is the schema DAG's full entry list, as
// resolveSchemaState takes it.
export function slotsWrittenBetween(entries: Entry[], older: Position, newer: Position): Set<string> {
    const liveAtOlder = liveEntryHashes(entries, older);
    const liveAtNewer = liveEntryHashes(entries, newer);

    const slots = new Set<string>();
    for (const entry of entries) {
        if (liveAtOlder.has(entry.hash) === liveAtNewer.has(entry.hash)) continue;
        const payload = entry.payload as json.LiteralMap;
        if (payload['action'] !== 'schema-update') continue;
        for (const rule of (payload as SchemaUpdatePayload).migration) {
            for (const slot of slotsTouchedByRule(rule)) slots.add(slot);
        }
    }
    return slots;
}

// The state a schema update would resolve to if it were appended at `at`. For
// validation, which has to judge an entry by what it results in before it is
// in the DAG. The entry would be the only head, so its hash never decides a
// slot and a placeholder does.
export function resolveWithUpdate(
    entries: Entry[], at: Position, update: Pick<SchemaUpdatePayload, 'version' | 'migration' | 'params' | 'base'>,
): SchemaState {
    const pending: Entry = {
        hash: PENDING_ENTRY,
        header: { payloadHash: '', prevEntryHashes: json.toSet(at) },
        payload: { ...update, action: 'schema-update' } as unknown as json.Literal,
        meta: {},
    };
    return resolveSchemaState([...entries, pending], new Set([PENDING_ENTRY]));
}

const PENDING_ENTRY = '(pending)';

// Resolve the effective schema at `at`. `entries` must be the full entry list
// of the schema's (scoped) DAG in topological order; exactly one of them must
// be the create entry.

export function resolveSchemaState(entries: Entry[], at: Position): SchemaState {
    const { included, causality } = includeAt(entries, at);
    const live = liveEntries(included, causality);

    let create: CreateRSchemaPayload | undefined;
    const writes: WritesBySlot = new Map();
    // What the discarded entries wrote. It never resolves a slot. It is kept
    // for their backfills, which still count, and for their drops, which say
    // what came back when they were discarded.
    const discardedWrites: WritesBySlot = new Map();
    const headVersions: SemVer[] = [];
    const contributions: SchemaContribution[] = [];

    for (const entry of included) {
        const payload = entry.payload as json.LiteralMap;
        const entryIdx = causality.indexOf.get(entry.hash)!;

        if (payload['action'] === 'create') {
            if (create !== undefined) throw new Error("resolveSchemaState: multiple create entries");
            create = payload as CreateRSchemaPayload;
            const version = entryVersion(entry, create.version);
            if (at.has(entry.hash)) headVersions.push(version);
            contributions.push({ entry: entry.hash, name: create.name, author: create.author, version: create.version });
            (create.params ?? []).forEach((decl, i) => {
                pushWrite(writes, paramSlot(decl.name), { entryHash: entry.hash, entryIdx, ruleIndex: i, version, value: { kind: 'param', decl } });
            });
            create.tables.forEach((def, i) => {
                pushTableWrites(writes, def, { entryHash: entry.hash, entryIdx, ruleIndex: i, version });
            });
        } else if (payload['action'] === 'schema-update') {
            const update = payload as SchemaUpdatePayload;
            const version = entryVersion(entry, update.version);
            if (at.has(entry.hash)) headVersions.push(version);
            if (!live[entryIdx]) {
                update.migration.forEach((rule, i) => {
                    pushRuleWrites(discardedWrites, rule, { entryHash: entry.hash, entryIdx, ruleIndex: i, version });
                });
                continue;
            }
            if (update.migration.length > 0 || update.params !== undefined) {
                // the create comes first in topological order, so its name is known
                contributions.push({ entry: entry.hash, name: update.name ?? create!.name, author: update.author, version: update.version });
            }
            (update.params ?? []).forEach((decl, i) => {
                pushWrite(writes, paramSlot(decl.name), { entryHash: entry.hash, entryIdx, ruleIndex: i, version, value: { kind: 'param', decl } });
            });
            update.migration.forEach((rule, i) => {
                pushRuleWrites(writes, rule, { entryHash: entry.hash, entryIdx, ruleIndex: i, version });
            });
        } else {
            throw new Error(`resolveSchemaState: unknown action '${payload['action']}'`);
        }
    }

    if (create === undefined) throw new Error("resolveSchemaState: create entry not at or below the requested position");

    // Resolve existence slots first. The winning add-table's STRUCTURAL id (a
    // hash of its base def + drop generation, see incarnation.ts) is the
    // table's live incarnation. Add-table writes that share that id CONVERGE
    // with the winner (no masking, both branches' base writes survive); add
    // writes with a DIFFERENT id are losers (their base writes are masked). A
    // subordinate write survives the reset iff it is not causally at-or-below
    // ANY winning-class add write.
    const tables = new Map<string, TableDef>();
    const tableIncarnations = new Map<string, IncarnationId>();
    const columnIncarnations = new Map<string, Map<string, IncarnationId>>();
    const returned = { tables: new Set<string>(), columns: new Map<string, Set<string>>() };

    const precedesWrite = (a: SlotWrite, b: SlotWrite): boolean => precedes(causality, a, b);

    // Whether what `birth` added came back: a drop of the slot, live or
    // discarded, does not precede it.
    const cameBack = (slot: string, liveSlotWrites: SlotWrite[], birth: SlotWrite): boolean =>
        [...liveSlotWrites, ...(discardedWrites.get(slot) ?? [])]
            .some((w) => w.value.kind === 'tombstone' && !precedesWrite(w, birth));

    // The drop generation of a birth write: the number of tombstone writes in
    // its slot that causally precede it (a convergent count, see incarnation.ts).
    // Only live entries write, so a discarded drop does not count: what a
    // discarded entry had dropped is back under the incarnation it had.
    const dropGeneration = (slotWrites: SlotWrite[], birth: SlotWrite): number => {
        let n = 0;
        for (const w of slotWrites) {
            if (w.value.kind === 'tombstone' && precedesWrite(w, birth)) n++;
        }
        return n;
    };

    for (const [slot, rawSlotWrites] of writes) {
        if (!slot.startsWith('t:')) continue;
        const table = slot.slice(2);

        const slotWrites = withoutCancelledDrops(causality, rawSlotWrites);
        const winner = resolveSlot(causality, slotWrites);
        if (winner === undefined || winner.value.kind !== 'table') continue;   // tombstone or absent
        if (cameBack(slot, rawSlotWrites, winner)) returned.tables.add(table);

        const base = winner.value as Extract<SlotValue, { kind: 'table' }>;

        // the winning add's structural id is the live table incarnation
        const structuralTableId = (w: SlotWrite): IncarnationId =>
            tableIncarnationId((w.value as Extract<SlotValue, { kind: 'table' }>).def,
                dropGeneration(slotWrites, w));
        const tableInc = structuralTableId(winner);
        tableIncarnations.set(table, tableInc);

        // every add-table write of the SAME structural id converges with the
        // winner (a shared reset point); adds of a DIFFERENT id are losers.
        const winningAdds: SlotWrite[] = [];
        const losingOrigins = new Set<string>();
        for (const w of slotWrites) {
            if (w.value.kind !== 'table') continue;
            if (structuralTableId(w) === tableInc) winningAdds.push(w);
            else losingOrigins.add(`${w.entryHash}#${w.ruleIndex}`);
        }

        // a subordinate write is masked iff it is causally at-or-below (or an
        // earlier rule in the same entry as) ANY winning-class add write; base
        // writes carried by a winning add (same entry + rule index) survive.
        const survives = (w: SlotWrite): boolean =>
            !winningAdds.some((add) =>
                w.entryHash === add.entryHash
                    ? w.ruleIndex < add.ruleIndex
                    : causality.ancestors[add.entryIdx].has(w.entryIdx));

        // base writes from LOSING add-table entries must not bleed through:
        // they are 'table'-kind only for the existence slot, but their
        // subordinate base writes share the losing entry hash + rule index.
        const fromLosingAddTable = (w: SlotWrite): boolean =>
            losingOrigins.has(`${w.entryHash}#${w.ruleIndex}`);

        const survivingSubWrites = (subSlot: string): SlotWrite[] =>
            (writes.get(subSlot) ?? []).filter((w) => survives(w) && !fromLosingAddTable(w));

        const resolveSubordinate = (subSlot: string): SlotWrite | undefined =>
            resolveSlot(causality, survivingSubWrites(subSlot));

        const columns: { [column: string]: ColumnDef } = {};
        const colIncarnations = new Map<string, IncarnationId>();
        for (const subSlot of writes.keys()) {
            if (!subSlot.startsWith(`c:${table}:`)) continue;
            const column = subSlot.slice(`c:${table}:`.length);
            const rawSubWrites = survivingSubWrites(subSlot);
            const subWrites = withoutCancelledDrops(causality, rawSubWrites);
            const columnWinner = resolveSlot(causality, subWrites);
            if (columnWinner !== undefined && columnWinner.value.kind === 'column') {
                const birth = columnWinner;
                colIncarnations.set(column, columnIncarnationId(
                    columnWinner.value.def, tableInc, dropGeneration(subWrites, birth)));

                // A backfill reaches only the column it was given for: one
                // whose live add is below the entry that gave it. The
                // incarnation above is computed from the definition as it
                // was written, so the backfill never changes it.
                const backfills = [...(writes.get(backfillSlot(table, column)) ?? []), ...(discardedWrites.get(backfillSlot(table, column)) ?? [])]
                    .filter((w) => precedesWrite(birth, w));
                const backfill = resolveSlot(causality, backfills);
                columns[column] = backfill !== undefined && backfill.value.kind === 'backfill'
                    ? { ...columnWinner.value.def, backfill: backfill.value.value }
                    : columnWinner.value.def;

                if (cameBack(subSlot, rawSubWrites, birth)) {
                    let columnsBack = returned.columns.get(table);
                    if (columnsBack === undefined) returned.columns.set(table, columnsBack = new Set());
                    columnsBack.add(column);
                }
            }
        }
        if (colIncarnations.size > 0) columnIncarnations.set(table, colIncarnations);

        const def: TableDef = { name: base.def.name, columns };

        // idProvider is structural: written only by the incarnation add-table,
        // never by a set-* rule, so it rides on the winning base def.
        if (base.def.idProvider !== undefined) def.idProvider = base.def.idProvider;

        const modeWinner = resolveSubordinate(modeSlot(table));
        if (modeWinner !== undefined && modeWinner.value.kind === 'concurrent-deletes' && modeWinner.value.value !== undefined) {
            def.concurrentDeletes = modeWinner.value.value;
        }

        const fksWinner = resolveSubordinate(fksSlot(table));
        if (fksWinner !== undefined && fksWinner.value.kind === 'fks' && fksWinner.value.fks !== undefined) {
            def.fks = fksWinner.value.fks;
        }

        const restrictionsWinner = resolveSubordinate(restrictionsSlot(table));
        if (restrictionsWinner !== undefined && restrictionsWinner.value.kind === 'restrictions' && restrictionsWinner.value.restrictions !== undefined) {
            def.restrictions = restrictionsWinner.value.restrictions;
        }

        tables.set(table, def);
    }

    const params = new Map<string, SchemaParamDecl>();
    for (const [slot, slotWrites] of writes) {
        if (!slot.startsWith('p:')) continue;
        const winner = resolveSlot(causality, slotWrites);
        if (winner !== undefined && winner.value.kind === 'param') {
            params.set(winner.value.decl.name, winner.value.decl);
        }
    }

    const state: SchemaState = {
        name: create.name,
        author: create.author,
        contributions,
        returned,
        versions: headVersions.sort((a, b) => compareParsedSemver(b, a)).map(formatSemver),
        params,
        tables,
        tableIncarnations,
        columnIncarnations,
    };
    if (create.hashAlgorithm !== undefined) state.hashAlgorithm = create.hashAlgorithm;

    return state;
}

// A stable cache key for a position (order-insensitive).

export function positionKey(at: Position): string {
    return [...at].sort().join('|');
}
