// The same sealed records as the Node keystore, in IndexedDB (rdb_runtime's
// sealed_keys.ts): a record exported from one imports into the other as is.
// `resolvePublic` needs no passphrase. Loaded once; `list` and
// `resolveRecord` stay synchronous.

import {
    createIdentity,
    SIGNING_ED25519,
    type HashSuite,
    type KeyId,
    type OwnIdentity,
    type SigningName,
} from "@hhs3/crypto";
import {
    copyStoredKeyRecord,
    decodePublicKey,
    isStoredKeyRecord,
    planKeyImport,
    resolveKeyRef,
    sealIdentity,
    unsealIdentity,
    type KeyImport,
    type SealedKeyVault,
    type StoredKeyRecord,
} from "@hhs3/rdb_runtime";

import { idbRequest, idbTransactionDone, openDatabase } from "./idb.js";

const STORE = 'keys';
const VERSION = 1;

export class IdbKeyStore implements SealedKeyVault {
    private records: StoredKeyRecord[] = [];
    private db: IDBDatabase | undefined;

    private constructor(
        private readonly name: string,
        private readonly factory: IDBFactory,
        private readonly hashSuite: HashSuite,
    ) {}

    static async open(name: string, factory: IDBFactory, hashSuite: HashSuite): Promise<IdbKeyStore> {
        const store = new IdbKeyStore(name, factory, hashSuite);
        store.db = await openDatabase(factory, name, VERSION, (db) => {
            if (!db.objectStoreNames.contains(STORE)) db.createObjectStore(STORE, { keyPath: 'keyId' });
        });
        const tx = store.db.transaction(STORE, 'readonly');
        const records = await idbRequest<unknown[]>(tx.objectStore(STORE).getAll());
        await idbTransactionDone(tx);
        records.forEach((record, i) => {
            if (!isStoredKeyRecord(record)) {
                store.close();
                throw new Error(`${name}: entry ${i + 1} is not a key record`);
            }
        });
        store.records = records as StoredKeyRecord[];
        return store;
    }

    close(): void {
        this.db?.close();
        this.db = undefined;
    }

    list(): StoredKeyRecord[] {
        return this.records.map(copyStoredKeyRecord);
    }

    async create(label: string, passphrase: string, signingName: SigningName = SIGNING_ED25519): Promise<OwnIdentity> {
        if (this.records.some((key) => key.label === label)) throw new Error(`Key label '${label}' already exists`);
        const identity = await createIdentity(signingName, this.hashSuite);
        const record = sealIdentity(label, identity, passphrase);
        this.records.push(record);
        await this.persist([record]);
        return identity;
    }

    // Add records exported from another keystore (`rkeys export`, a Node
    // keys.json, another browser's list()), still sealed with their own
    // passphrases. A key already held under the same label is left as it is.
    async importRecords(records: readonly StoredKeyRecord[]): Promise<KeyImport[]> {
        const { add, imports } = planKeyImport(this.records, records, this.hashSuite);
        if (add.length === 0) return imports;
        this.records.push(...add);
        try {
            await this.persist(add);
        } catch (e) {
            this.records = this.records.filter((record) => !add.includes(record));
            throw e;
        }
        return imports;
    }

    async unlock(labelOrPrefix: string, passphrase: string): Promise<OwnIdentity> {
        return unsealIdentity(resolveKeyRef(this.records, labelOrPrefix), passphrase, this.hashSuite);
    }

    resolvePublic(labelOrPrefix: string): { keyId: KeyId; publicKey: ReturnType<typeof decodePublicKey> } {
        const record = resolveKeyRef(this.records, labelOrPrefix);
        return { keyId: record.keyId, publicKey: decodePublicKey(record.publicKey) };
    }

    resolveRecord(labelOrPrefix: string): StoredKeyRecord {
        return copyStoredKeyRecord(resolveKeyRef(this.records, labelOrPrefix));
    }

    // One transaction: every record is written, or none.
    private async persist(records: StoredKeyRecord[]): Promise<void> {
        const db = this.db ?? await openDatabase(this.factory, this.name, VERSION, () => {});
        this.db = db;
        const tx = db.transaction(STORE, 'readwrite');
        const store = tx.objectStore(STORE);
        for (const record of records) store.put(record);
        await idbTransactionDone(tx);
    }
}
