import { promises as fs } from "node:fs";
import { homedir } from "node:os";
import { dirname, join } from "node:path";

import { createIdentity, SIGNING_ED25519, type HashSuite, type KeyId, type OwnIdentity, type SigningName } from "@hhs3/crypto";
import {
    copyStoredKeyRecord,
    decodePublicKey,
    formatKeystoreFile,
    parseKeystoreFile,
    planKeyImport,
    resolveKeyRef,
    sealIdentity,
    unsealIdentity,
    type KeyImport,
    type SealedKeyVault,
    type StoredKeyRecord,
} from "@hhs3/rdb_runtime";

export type { StoredKeyRecord } from "@hhs3/rdb_runtime";

// Resolve the global keystore path. The keystore is shared across all
// workspaces and lives in the user's home directory by default. The env
// overrides exist mainly so tests never touch the real file.
export function defaultKeystorePath(): string {
    const explicit = process.env.RDB_KEYSTORE;
    if (explicit !== undefined && explicit !== '') return explicit;
    const home = process.env.RDB_HOME ?? join(homedir(), '.rdb');
    return join(home, 'keys.json');
}

// A keystore file of sealed records (rdb_runtime's sealed_keys.ts), the same
// records the browser's IdbKeyStore keeps in IndexedDB.
export class KeyStore implements SealedKeyVault {
    private records: StoredKeyRecord[] = [];

    private constructor(private readonly path: string, private readonly hashSuite: HashSuite) {}

    static async open(path: string, hashSuite: HashSuite): Promise<KeyStore> {
        const store = new KeyStore(path, hashSuite);
        await store.load();
        return store;
    }

    list(): StoredKeyRecord[] {
        return this.records.map(copyStoredKeyRecord);
    }

    // Create a new key and persist it. The returned identity is unlocked, but
    // tracking that (and selecting a default author) is the caller's concern:
    // the keystore is a pure on-disk vault and holds no session state.
    async create(label: string, passphrase: string, signingName: SigningName = SIGNING_ED25519): Promise<OwnIdentity> {
        if (this.records.some((key) => key.label === label)) throw new Error(`Key label '${label}' already exists`);
        const identity = await createIdentity(signingName, this.hashSuite);
        this.records.push(sealIdentity(label, identity, passphrase));
        await this.save();
        return identity;
    }

    // Add records exported from another keystore, still sealed with their own
    // passphrases. A key already held under the same label is left as it is.
    async importRecords(records: readonly StoredKeyRecord[]): Promise<KeyImport[]> {
        const { add, imports } = planKeyImport(this.records, records, this.hashSuite);
        if (add.length === 0) return imports;
        this.records.push(...add);
        try {
            await this.save();
        } catch (e) {
            this.records = this.records.filter((record) => !add.includes(record));
            throw e;
        }
        return imports;
    }

    // Decrypt a stored key with its passphrase and return the identity. This is
    // a pure read: it does not mutate the vault or any session state.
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

    private async load(): Promise<void> {
        let raw: string;
        try {
            raw = await fs.readFile(this.path, 'utf8');
        } catch (e) {
            if ((e as NodeJS.ErrnoException).code === 'ENOENT') return;
            throw e;
        }
        this.records = parseKeystoreFile(raw, this.path);
    }

    private async save(): Promise<void> {
        // The file holds encrypted signing secrets, so keep the directory and
        // file private to the user.
        await fs.mkdir(dirname(this.path), { recursive: true, mode: 0o700 });
        await fs.writeFile(this.path, formatKeystoreFile(this.records), { mode: 0o600 });
    }
}
