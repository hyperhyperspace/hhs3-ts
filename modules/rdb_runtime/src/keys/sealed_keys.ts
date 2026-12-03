// What Node's KeyStore and the browser's IdbKeyStore share: sealing and
// unsealing a key pair, finding a record by label or key id prefix, the checks
// an import makes, and the keystore file an export writes and an import reads.

import {
    chacha20Poly1305,
    getSigningSuite,
    keyIdFromPublicKey,
    random,
    type HashSuite,
    type OwnIdentity,
} from "@hhs3/crypto";
import { scrypt } from "@noble/hashes/scrypt.js";

import {
    base64ToBytes,
    bytesToBase64,
    decodeIdentitySecret,
    decodePublicKey,
    encodeIdentitySecret,
    encodePublicKey,
} from "./identity.js";
import type { KeyImport, KeyRecord, StoredKeyRecord } from "./key_vault.js";

const KEY_PAIR_PROBE = new TextEncoder().encode('hhs3 keystore: key pair check');

// Seal a key pair with a passphrase, under a fresh salt and nonce.
export function sealIdentity(label: string, identity: OwnIdentity, passphrase: string): StoredKeyRecord {
    const kdf = {
        name: 'scrypt' as const,
        salt: bytesToBase64(random.getBytes(16)),
        N: 2 ** 15,
        r: 8,
        p: 1,
        dkLen: chacha20Poly1305.keySize,
    };
    const key = deriveKey(passphrase, kdf);
    const nonce = random.getBytes(chacha20Poly1305.nonceSize);
    const plaintext = new TextEncoder().encode(JSON.stringify(encodeIdentitySecret(identity)));
    const ciphertext = chacha20Poly1305.encrypt(plaintext, key, nonce, new TextEncoder().encode(identity.keyId));
    return {
        label,
        keyId: identity.keyId,
        publicKey: encodePublicKey(identity.publicKey),
        kdf,
        aead: {
            name: 'chacha20-poly1305',
            nonce: bytesToBase64(nonce),
            ciphertext: bytesToBase64(ciphertext),
        },
    };
}

// Decrypt a record's key pair with its passphrase. The key id is the record's
// plaintext; the key pair is what was sealed. Whoever can write the keystore
// can seal any key pair under a real key id (it is only the AEAD's associated
// data), so check that they agree.
export async function unsealIdentity(record: StoredKeyRecord, passphrase: string, hashSuite: HashSuite): Promise<OwnIdentity> {
    const key = deriveKey(passphrase, record.kdf);
    const ciphertext = base64ToBytes(record.aead.ciphertext);
    const nonce = base64ToBytes(record.aead.nonce);
    let plaintext: Uint8Array;
    try {
        plaintext = chacha20Poly1305.decrypt(ciphertext, key, nonce, new TextEncoder().encode(record.keyId));
    } catch {
        throw new Error(`Wrong passphrase for key '${record.label}'`);
    }
    const secret = JSON.parse(new TextDecoder().decode(plaintext));
    const identity = decodeIdentitySecret(record.keyId, secret);

    if (keyIdFromPublicKey(identity.publicKey, hashSuite) !== identity.keyId) {
        throw new Error(`Key '${record.label}' does not match its key id`);
    }
    const suite = getSigningSuite(identity.publicKey.suite);
    if (suite === undefined) throw new Error(`Key '${record.label}' uses an unknown signing suite '${identity.publicKey.suite}'`);
    let verified: boolean;
    try {
        verified = await suite.verify(KEY_PAIR_PROBE, await suite.sign(KEY_PAIR_PROBE, identity.secretKey), identity.publicKey.key);
    } catch {
        verified = false;
    }
    if (!verified) throw new Error(`Key '${record.label}' holds a secret key that does not match its public key`);
    return identity;
}

// The record a label names, else the one whose key id starts with the prefix
// (`#` in front is allowed).
export function resolveKeyRef<R extends KeyRecord>(records: readonly R[], labelOrPrefix: string): R {
    const normalized = labelOrPrefix.startsWith('#') ? labelOrPrefix.slice(1) : labelOrPrefix;
    const labelMatch = records.filter((key) => key.label === normalized);
    if (labelMatch.length === 1) return labelMatch[0]!;

    const keyMatches = records.filter((key) => key.keyId.startsWith(normalized));
    if (keyMatches.length === 1) return keyMatches[0]!;
    if (keyMatches.length === 0) throw new Error(`Unknown key '${labelOrPrefix}'`);
    throw new Error(`Ambiguous key prefix '${labelOrPrefix}'`);
}

export function copyStoredKeyRecord(record: StoredKeyRecord): StoredKeyRecord {
    return {
        label: record.label,
        keyId: record.keyId,
        publicKey: { suite: record.publicKey.suite, key: record.publicKey.key },
        kdf: {
            name: record.kdf.name,
            salt: record.kdf.salt,
            N: record.kdf.N,
            r: record.kdf.r,
            p: record.kdf.p,
            dkLen: record.kdf.dkLen,
        },
        aead: { name: record.aead.name, nonce: record.aead.nonce, ciphertext: record.aead.ciphertext },
    };
}

export function isStoredKeyRecord(value: unknown): value is StoredKeyRecord {
    if (typeof value !== 'object' || value === null) return false;
    const record = value as Partial<StoredKeyRecord>;
    const kdf = record.kdf;
    const aead = record.aead;
    return typeof record.label === 'string'
        && typeof record.keyId === 'string'
        && typeof record.publicKey?.suite === 'string'
        && typeof record.publicKey?.key === 'string'
        && typeof kdf === 'object' && kdf !== null
        && kdf.name === 'scrypt'
        && typeof kdf.salt === 'string'
        && [kdf.N, kdf.r, kdf.p, kdf.dkLen].every((n) => Number.isSafeInteger(n) && n > 0)
        && typeof aead === 'object' && aead !== null
        && aead.name === 'chacha20-poly1305'
        && typeof aead.nonce === 'string'
        && typeof aead.ciphertext === 'string';
}

// An import refused: every problem found, and nothing was written.
export class KeyImportError extends Error {
    constructor(readonly problems: string[]) {
        super(problems.join('\n'));
        this.name = 'KeyImportError';
    }
}

// What importing `records` into a vault holding `held` does: the records to
// add (copies), and each record's outcome in order. Throws a KeyImportError
// naming every record it refuses: one that is not a key record, one whose key
// id does not match its public key, a label held for another key, a key held
// under another label. A key held under the same label is already present.
// The sealed key pair can't be checked without its passphrase: unsealIdentity
// checks it on every unlock.
export function planKeyImport(
    held: readonly KeyRecord[],
    records: readonly StoredKeyRecord[],
    hashSuite: HashSuite,
): { add: StoredKeyRecord[]; imports: KeyImport[] } {
    const holding: KeyRecord[] = [...held];
    const add: StoredKeyRecord[] = [];
    const imports: KeyImport[] = [];
    const problems: string[] = [];
    records.forEach((record, i) => {
        if (!isStoredKeyRecord(record)) {
            problems.push(`Entry ${i + 1} is not a key record`);
            return;
        }
        if (!matchesPublicKey(record, hashSuite)) {
            problems.push(`Key '${record.label}' does not match its public key`);
            return;
        }
        const sameLabel = holding.find((key) => key.label === record.label);
        if (sameLabel !== undefined) {
            if (sameLabel.keyId === record.keyId) imports.push({ label: record.label, keyId: record.keyId, present: true });
            else problems.push(`Key label '${record.label}' already exists with another key`);
            return;
        }
        const sameKey = holding.find((key) => key.keyId === record.keyId);
        if (sameKey !== undefined) {
            problems.push(`Key '${record.label}' is already held as '${sameKey.label}'`);
            return;
        }
        const copy = copyStoredKeyRecord(record);
        holding.push(copy);
        add.push(copy);
        imports.push({ label: record.label, keyId: record.keyId, present: false });
    });
    if (problems.length > 0) throw new KeyImportError(problems);
    return { add, imports };
}

// A keystore file: Node's keys.json, and what an export writes.
export function formatKeystoreFile(records: readonly StoredKeyRecord[]): string {
    return JSON.stringify({ version: 1, keys: records }, undefined, 2) + '\n';
}

// The records of a keystore file. `source` names it in the errors.
export function parseKeystoreFile(text: string, source: string): StoredKeyRecord[] {
    let data: unknown;
    try {
        data = JSON.parse(text);
    } catch {
        throw new Error(`${source} is not JSON`);
    }
    const file = data as { version?: unknown; keys?: unknown };
    if (typeof data !== 'object' || data === null || file.version !== 1 || !Array.isArray(file.keys)) {
        throw new Error(`${source} is not a keystore file (version 1, with a keys list)`);
    }
    file.keys.forEach((record, i) => {
        if (!isStoredKeyRecord(record)) throw new Error(`${source}: entry ${i + 1} is not a key record`);
    });
    return file.keys as StoredKeyRecord[];
}

function matchesPublicKey(record: StoredKeyRecord, hashSuite: HashSuite): boolean {
    try {
        return keyIdFromPublicKey(decodePublicKey(record.publicKey), hashSuite) === record.keyId;
    } catch {
        return false;
    }
}

function deriveKey(passphrase: string, params: StoredKeyRecord['kdf']): Uint8Array {
    return scrypt(new TextEncoder().encode(passphrase), base64ToBytes(params.salt), {
        N: params.N,
        r: params.r,
        p: params.p,
        dkLen: params.dkLen,
    });
}
