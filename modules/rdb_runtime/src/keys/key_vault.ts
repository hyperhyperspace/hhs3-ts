import type { KeyId, OwnIdentity, SigningName } from "@hhs3/crypto";

import type { StoredPublicKey } from "./identity.js";

export type KeyRecord = {
    label: string;
    keyId: KeyId;
    publicKey: StoredPublicKey;
};

// A key as a keystore holds it: the label, key id and public key in the clear,
// and the key pair sealed with its passphrase (scrypt, then ChaCha20-Poly1305
// with the key id as associated data). Node's keys.json and the browser's
// IndexedDB keystore hold the same records, so one moves between them as is.
export type StoredKeyRecord = KeyRecord & {
    kdf: {
        name: 'scrypt';
        salt: string;
        N: number;
        r: number;
        p: number;
        dkLen: number;
    };
    aead: {
        name: 'chacha20-poly1305';
        nonce: string;
        ciphertext: string;
    };
};

export interface KeyVault {
    list(): KeyRecord[];
    create(label: string, passphrase: string, signingName?: SigningName): Promise<OwnIdentity>;
    unlock(labelOrPrefix: string, passphrase: string): Promise<OwnIdentity>;
    resolvePublic(labelOrPrefix: string): { keyId: KeyId; publicKey: ReturnType<typeof import("./identity.js").decodePublicKey> };
    resolveRecord(labelOrPrefix: string): KeyRecord;
}

// One record of an import: added, or already held under the same label.
export type KeyImport = {
    label: string;
    keyId: KeyId;
    present: boolean;
};

// A vault of sealed records: Node's KeyStore and the browser's IdbKeyStore.
// It lists its records whole, so they can be exported, and takes in records
// from another keystore, still sealed, without their passphrases.
export interface SealedKeyVault extends KeyVault {
    list(): StoredKeyRecord[];
    resolveRecord(labelOrPrefix: string): StoredKeyRecord;
    // Checks every record before writing any (planKeyImport): one refusal
    // throws a KeyImportError and imports none.
    importRecords(records: readonly StoredKeyRecord[]): Promise<KeyImport[]>;
}
