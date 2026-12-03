// IndexedDB schema for the rdb_adapter projection target.
//
// Logical app tables are data, not object stores: a fixed set of stores holds
// rows, sync mappings, meta, keys, outbox, and op-events. create-table is a
// meta put, so apply() never needs a versionchange upgrade (and never blocks
// other tabs with onblocked).

import type { json } from "@hyper-hyper-space/hhs3_json";
import type { ColumnType } from "@hyper-hyper-space/hhs3_rdb";
import { TARGET_FORMAT, type ChangeRecord, type IndexSpec, type OpEvent, type SyncStatus, type TargetFormatInfo } from "@hyper-hyper-space/hhs3_rdb_adapter";

export const SCHEMA_VERSION = 1;

export const TABLE_META = 'table_meta';
export const CHECKPOINT = 'checkpoint';
export const ROWS = 'rows';
export const SYNC = 'sync';
export const KEYS = 'keys';
export const COUNTERS = 'counters';
export const OUTBOX = 'outbox';
export const OP_EVENTS = 'op_events';
export const CAPTURE_CONFIG = 'capture_config';
// Projection-local indexes: one shadow entry per (index, indexed row), keyed
// [table, name, key, id] so IndexedDB orders them exactly like a native index
// (by key, then primary key). See idb_index_keys.ts.
export const INDEX_ENTRIES = 'index_entries';
export const INDEX_META = 'index_meta';
export const INDEX_SPEC = 'index_spec';

export const ALL_STORES = [
    TABLE_META, CHECKPOINT, ROWS, SYNC, KEYS, COUNTERS, OUTBOX, OP_EVENTS, CAPTURE_CONFIG,
    INDEX_ENTRIES, INDEX_META, INDEX_SPEC,
];

export const COUNTER_NEXT_KEY_ID = 'nextKeyId';
export const CAPTURE_KEY = 'capture';
// The writer record (HIP-20) is a record of the capture config store: in the
// meta store it would be taken for a table.
export const WRITER_RECORD_KEY = 'writer';
// The target's format (rdb_adapter's TARGET_FORMAT), recorded when the
// database is created: { key, value }. A database without it is format 0.
export const FORMAT_KEY = 'format';

export type TableMetaRecord = {
    table: string;
    idColumn: string;
    authorColumn?: string;
    syncTable: string;
    columnTypes: { [column: string]: ColumnType };
    fkColumns: { [column: string]: { targetTable: string } };
    keyRefColumns: string[];
    defaults: { [column: string]: json.Literal };
    // The nullable columns, which the writer's checks read (HIP-20).
    nullable: string[];
    nextId: number;
    // The group the table was created for, its name in that group's schema,
    // and whether the group has no identity provider (HIP-20). Capture fills
    // in the author only in a table whose group has one.
    groupId?: string;
    schemaName: string;
    anonymous: boolean;
};

// `endObserves`: the observes an end of a pass recorded beside the
// checkpoint, cleared by every settle (HIP-29). A group with a list and no
// checkpoint yet has no version.
export type CheckpointRecord = {
    groupId: string;
    version?: string[];
    endObserves?: string[];
};

export type RowRecord = {
    table: string;
    id: number;
    [column: string]: json.Literal | undefined;
};

export type SyncRecord = {
    table: string;
    rowHash: string;
    id: number;
    uuid: string;
    status: SyncStatus;
};

export type KeyRecord = {
    id: number;
    keyHash: string;
    publicKey?: string;
};

export type CounterRecord = {
    key: string;
    value: number;
};

export type OutboxRecord = {
    id?: number;
    table: string;
    localId: number;
    op: 'insert' | 'update' | 'delete';
    changed?: { [column: string]: json.Literal | null };   // null: the column was set to NULL
    record?: ChangeRecord;   // what ingestion wrote of the change (HIP-29)
};

export type OpEventRecord = OpEvent & { id?: number };

export type CaptureConfigRecord = {
    key: string;
    enabled: boolean;
};

export type WriterRecordRecord = {
    key: string;
    writerKeyId?: number;
    hashSuite: string;
    author: 'auto' | 'manual';
};

export type IndexEntryRecord = {
    table: string;
    name: string;
    key: IDBValidKey;
    id: number;
};

// index_meta records are the ResolvedIndex itself (keyed by its table + name).

export type IndexSpecRecord = {
    id: 1;
    spec: IndexSpec;
    fingerprint: string;
};

export function reqToPromise<T>(req: IDBRequest<T>): Promise<T> {
    return new Promise<T>((resolve, reject) => {
        req.onsuccess = () => resolve(req.result);
        req.onerror = () => reject(req.error);
    });
}

export function txDone(tx: IDBTransaction): Promise<void> {
    return new Promise<void>((resolve, reject) => {
        tx.oncomplete = () => resolve();
        tx.onerror = () => reject(tx.error);
        tx.onabort = () => reject(tx.error ?? new Error('transaction aborted'));
    });
}

// An empty array sorts after any number/string/date key in IndexedDB's key
// ordering, so it works as an exclusive upper bound for prefix ranges.
const MAX_KEY: IDBValidKey = [];

export function prefixRange(prefix: IDBValidKey[]): IDBKeyRange {
    return IDBKeyRange.bound(prefix as IDBValidKey, [...prefix, MAX_KEY], false, true);
}

export function openDatabase(name: string, factory: IDBFactory): Promise<IDBDatabase> {
    return new Promise<IDBDatabase>((resolve, reject) => {
        const req = factory.open(name, SCHEMA_VERSION);

        req.onupgradeneeded = () => {
            createStores(req.result);
            req.transaction!.objectStore(CAPTURE_CONFIG).put({ key: FORMAT_KEY, value: TARGET_FORMAT });
        };

        req.onsuccess = () => resolve(req.result);
        req.onerror = () => reject(req.error);
        req.onblocked = () => { /* wait for other connections to close */ };
    });
}

// What a database says about itself as a target, read without creating or
// changing anything, whatever code made it: undefined when there is no such
// database, else its format (0 when it recorded none) and how many changes its
// outbox holds (rdb_adapter's TARGET_FORMAT and projectionFormatCheck).
export function inspectDatabase(name: string, factory: IDBFactory): Promise<TargetFormatInfo | undefined> {
    return new Promise<TargetFormatInfo | undefined>((resolve, reject) => {
        let absent = false;
        // No version: an existing database opens as it is, with no upgrade.
        const req = factory.open(name);
        req.onupgradeneeded = () => {
            // Only a database that doesn't exist asks for an upgrade here.
            // Aborting it creates nothing.
            absent = true;
            req.transaction!.abort();
        };
        req.onerror = (ev) => {
            if (absent) { ev.preventDefault(); resolve(undefined); return; }
            reject(req.error);
        };
        req.onsuccess = () => {
            const db = req.result;
            const read = async (): Promise<TargetFormatInfo> => {
                const names = [CAPTURE_CONFIG, OUTBOX].filter((n) => db.objectStoreNames.contains(n));
                if (names.length === 0) return { format: 0, pending: 0 };
                const tx = db.transaction(names, 'readonly');
                const record = names.includes(CAPTURE_CONFIG)
                    ? await reqToPromise(tx.objectStore(CAPTURE_CONFIG).get(FORMAT_KEY)) as { value?: unknown } | undefined
                    : undefined;
                const pending = names.includes(OUTBOX) ? await reqToPromise(tx.objectStore(OUTBOX).count()) : 0;
                return { format: typeof record?.value === 'number' ? record.value : 0, pending };
            };
            read().then((info) => { db.close(); resolve(info); }, (err: unknown) => { db.close(); reject(err); });
        };
    });
}

function createStores(db: IDBDatabase): void {
    db.createObjectStore(TABLE_META, { keyPath: 'table' });
    db.createObjectStore(CHECKPOINT, { keyPath: 'groupId' });

    db.createObjectStore(ROWS, { keyPath: ['table', 'id'] });

    const sync = db.createObjectStore(SYNC, { keyPath: ['table', 'rowHash'] });
    sync.createIndex('by_local_id', ['table', 'id'], { unique: true });

    const keys = db.createObjectStore(KEYS, { keyPath: 'id' });
    keys.createIndex('by_hash', 'keyHash', { unique: true });

    db.createObjectStore(COUNTERS, { keyPath: 'key' });

    db.createObjectStore(OUTBOX, { keyPath: 'id', autoIncrement: true });

    const events = db.createObjectStore(OP_EVENTS, { keyPath: 'id', autoIncrement: true });
    events.createIndex('by_op', ['opHash', 'direction'], { unique: true });

    db.createObjectStore(CAPTURE_CONFIG, { keyPath: 'key' });

    db.createObjectStore(INDEX_ENTRIES, { keyPath: ['table', 'name', 'key', 'id'] });
    db.createObjectStore(INDEX_META, { keyPath: ['table', 'name'] });
    db.createObjectStore(INDEX_SPEC, { keyPath: 'id' });
}
