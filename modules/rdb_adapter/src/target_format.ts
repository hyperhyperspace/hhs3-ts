// A projection target's format: what its storage looks like, so that code can
// tell a target it can use from one made by other code. Each persistent target
// records TARGET_FORMAT when it creates its storage (SQLite in `PRAGMA
// user_version`, IndexedDB in its capture_config store), and whoever opens it
// checks first (projectionFormatCheck).
//
// A target can be made again from the replica at any time, except for its
// outbox: local writes the replica hasn't taken yet. So an outdated target with
// an empty outbox is rebuilt, and one holding changes, or made by newer code,
// is refused unless the caller forces it.

// Raise it on every change of a target's stored layout or of what it means:
// a table-meta field, the capture triggers, a store or table, an index, a
// column of the op-event log, the writer record. 0 is a target that recorded
// no format, as every target made before this number existed.
// A new format can't move the outbox (SQLite's rdb_outbox table, IndexedDB's
// outbox store, one row per change) or where the format is recorded: inspect
// reads both on a target of any format. A missing outbox counts as empty, so a
// moved one would let a rebuild drop an old target's changes. A missing format
// counts as 0, so a moved one would make older code take a newer target for an
// old one and rebuild it.
export const TARGET_FORMAT = 1;

// What a target's storage says about itself, read without opening it as a
// target: its format, and how many changes its outbox holds.
export type TargetFormatInfo = { format: number; pending: number };

// The target was made by older code and holds changes not yet ingested, or was
// made by newer code. Nothing was changed. Opening it again with a forced
// rebuild drops it and its pending changes, and projects the replica anew.
export class OutdatedProjectionError extends Error {
    readonly current = TARGET_FORMAT;

    constructor(readonly format: number, readonly pending: number) {
        const changes = `${pending} local ${pending === 1 ? 'change' : 'changes'} not yet ingested`;
        super(format > TARGET_FORMAT
            ? `the projection was made by newer code (format ${format}, this code reads ${TARGET_FORMAT})`
                + (pending > 0 ? `, and holds ${changes}` : '') + '; a forced rebuild would replace it'
                + (pending > 0 ? ' and drop them' : '')
            : `the projection is in an older format (${format}, this code reads ${TARGET_FORMAT}) and holds ${changes}; `
                + 'open it with the code that made it to ingest them, or force a rebuild to drop them');
        this.name = 'OutdatedProjectionError';
    }
}

// What to do with a target before opening it. `info` is undefined when there
// is no target yet. Throws OutdatedProjectionError when the target can't be
// rebuilt without losing something, unless `force`.
export function projectionFormatCheck(info: TargetFormatInfo | undefined, force = false): 'open' | 'rebuild' {
    if (info === undefined || info.format === TARGET_FORMAT) return 'open';
    if (info.format < TARGET_FORMAT && info.pending === 0) return 'rebuild';
    if (force) return 'rebuild';
    throw new OutdatedProjectionError(info.format, info.pending);
}
