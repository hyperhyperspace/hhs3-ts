// The keys rpack knows by name, and the stand-ins that sign in the scratch
// runtime that evaluates target-catalog.sql.
//
// A name for a key comes from one of three places, and nowhere else:
//
//   - the repository's publishers.json: every name its sources use;
//   - the developer's publishers.json, beside their keystore: their own names
//     for other people's keys;
//   - the keystore: the keys the developer holds, each by its label.
//
// Inside a repository its names come first, so that a source means the same
// keys for everyone who builds it. A name the repository gives to another key
// than the developer does is used as the repository has it, with a warning.
//
// In a trial run, rpack stage's first release, the keystore holds stand-ins
// under the labels of the keys they stand for. A name the keystore has then
// means its stand-in, and so does the id of the key the repository gives
// that name. That key is named as its stand-in is, too: a schema it signed,
// imported, has the name the source gives it.

import type { KeyId, OwnIdentity } from "@hhs3/crypto";
import { serializePublicKeyToBase64 } from "@hhs3/mvt";
import type { SourceKeyLabels } from "@hhs3/rdb_lang";
import { decodePublicKey, MemoryKeyVault, type KeyVault } from "@hhs3/rdb_runtime";

import type { Publishers } from "./project.js";

// Where a name for a key comes from.
export type KeyOrigin = 'project' | 'yours' | 'keystore';

// A public key as creators and rows carry it: base64 of the serialized key.
// It is empty for a key known by its id alone: one a publishers file names
// and the keystore does not hold. Such a key can stand in a name, and no more.
export type DevKey = { label: string; keyId: KeyId; publicKey: string; origin?: KeyOrigin };

const short = (keyId: string) => `#${keyId.slice(0, 8)}`;

export class KeyDirectory {
    // Every name, in the order they are looked up: the first one for a label
    // is what the label means, and the first one for a key is what it is called.
    private readonly entries: DevKey[] = [];
    private readonly byLabel = new Map<string, DevKey>();
    private readonly byKeyId = new Map<string, DevKey>();
    private readonly byPublicKey = new Map<string, DevKey>();
    // The keys the keystore holds, by id: the ones that can sign.
    private readonly heldById = new Map<string, DevKey>();
    // The keys the keystore holds stand-ins for, by their own id, each with
    // the id of its stand-in (see `of`'s `setAside`).
    private readonly standInIds = new Map<KeyId, KeyId>();
    // Names the repository gives to another key than the developer does.
    readonly warnings: string[] = [];

    constructor(keys: DevKey[]) {
        for (const key of keys) this.add(key);
    }

    private add(key: DevKey): void {
        // A label that already means another key here is not a name of this
        // one: the key is then called by another name, or by its id.
        const meaning = this.byLabel.get(key.label);
        if (meaning !== undefined && meaning.keyId !== key.keyId) return;
        this.entries.push(key);
        if (meaning === undefined) this.byLabel.set(key.label, key);
        if (!this.byKeyId.has(key.keyId)) this.byKeyId.set(key.keyId, key);
        if (key.publicKey !== '' && !this.byPublicKey.has(key.publicKey)) this.byPublicKey.set(key.publicKey, key);
    }

    // The keys of a keystore alone.
    static fromVault(vault: KeyVault): KeyDirectory {
        return KeyDirectory.of({ vault });
    }

    // The names a developer goes by outside a repository: their own names
    // for other people's keys (`mine`, beside the keystore), then the
    // keystore's labels. A name in `mine` that is also a label of the
    // keystore, for another key, is refused: both are the developer's to keep
    // apart.
    //
    // `setAside` are a repository's names that a keystore of stand-ins holds,
    // each with the id of the key the repository gives it. The name means the
    // stand-in, and so does that id. A key has one name in a publishers file,
    // so each id is set aside once.
    static of(parts: { vault?: KeyVault; mine?: Publishers; project?: Publishers; setAside?: Publishers }): KeyDirectory {
        const held: DevKey[] = (parts.vault?.list() ?? []).map((record) => ({
            label: record.label,
            keyId: record.keyId,
            publicKey: serializePublicKeyToBase64(decodePublicKey(record.publicKey)),
            origin: 'keystore',
        }));
        const heldById = new Map(held.map((key) => [key.keyId, key]));
        const heldByLabel = new Map(held.map((key) => [key.label, key]));

        const directory = new KeyDirectory([]);
        for (const key of held) directory.heldById.set(key.keyId, key);
        for (const [label, keyId] of Object.entries(parts.mine ?? {})) {
            const own = heldByLabel.get(label);
            if (own !== undefined && own.keyId !== keyId) {
                throw new Error(`your publishers call the key ${short(keyId)} '${label}', and '${label}' is a key in your keystore (${short(own.keyId)}): one of the two has to change`);
            }
            directory.add({ label, keyId, publicKey: heldById.get(keyId)?.publicKey ?? '', origin: 'yours' });
        }
        for (const key of held) directory.add(key);
        for (const [label, keyId] of Object.entries(parts.setAside ?? {})) {
            const standIn = heldByLabel.get(label);
            if (standIn !== undefined) directory.standInIds.set(keyId, standIn.keyId);
        }
        return parts.project !== undefined ? directory.inProject(parts.project) : directory;
    }

    // These names as a repository reads them: its own names first (`project`,
    // its publishers.json), so that its sources mean the same keys for
    // everyone who builds it. A name the repository gives to another key than
    // the developer does is the repository's there, with a warning.
    inProject(project: Publishers): KeyDirectory {
        const directory = new KeyDirectory([]);
        for (const [keyId, key] of this.heldById) directory.heldById.set(keyId, key);
        for (const [keyId, standIn] of this.standInIds) directory.standInIds.set(keyId, standIn);
        for (const [label, keyId] of Object.entries(project)) {
            directory.add({ label, keyId, publicKey: this.byKeyId.get(keyId)?.publicKey ?? this.heldById.get(keyId)?.publicKey ?? '', origin: 'project' });
            const yours = this.byLabel.get(label);
            if (yours !== undefined && yours.keyId !== keyId) {
                const where = yours.origin === 'keystore' ? 'your keystore' : 'your publishers';
                directory.warnings.push(`this project calls the key ${short(keyId)} '${label}', and in ${where} '${label}' is ${short(yours.keyId)}: here it is the project's`);
            }
        }
        for (const key of this.entries) directory.add(key);
        return directory;
    }

    // This directory, with the public keys in `known` for the keys it has by
    // their id alone: a release file carries the public key of each key that
    // signed in it.
    withPublicKeys(known: Map<string, string>): KeyDirectory {
        if (!this.entries.some((key) => key.publicKey === '' && known.has(key.keyId))) return this;
        const filled = new KeyDirectory(this.entries.map((key) => (key.publicKey === '' && known.has(key.keyId) ? { ...key, publicKey: known.get(key.keyId)! } : key)));
        for (const [keyId, key] of this.heldById) filled.heldById.set(keyId, key);
        for (const [keyId, standIn] of this.standInIds) filled.standInIds.set(keyId, standIn);
        filled.warnings.push(...this.warnings);
        return filled;
    }

    // One entry for each key, under the name it is called by here.
    keys(): DevKey[] {
        return [...this.byKeyId.values()];
    }

    // Every name, with the key it means here.
    names(): DevKey[] {
        return [...this.byLabel.values()];
    }

    get(label: string): DevKey | undefined {
        return this.byLabel.get(label);
    }

    byId(keyId: string): DevKey | undefined {
        return this.byKeyId.get(keyId);
    }

    // The keystore's record of a key, with the label it has there: what
    // unlocks it. Undefined for a key the developer does not hold.
    held(keyId: string): DevKey | undefined {
        return this.heldById.get(keyId);
    }

    // The keys known here by a stand-in, by their own id, each with the id
    // of its stand-in: what a `#prefix` of one of them means.
    standingIn(): ReadonlyMap<KeyId, KeyId> {
        return this.standInIds;
    }

    labels(): SourceKeyLabels {
        return {
            // In a trial run a key with a stand-in is named as its stand-in
            // is, as resolveKey takes its id to the stand-in.
            keyId: (keyId) => this.byKeyId.get(this.standInIds.get(keyId) ?? keyId)?.label,
            publicKey: (publicKey) => this.byPublicKey.get(publicKey)?.label,
        };
    }
}

// One stand-in per key, under the name the key is called by. `replace` maps
// every stand-in key id and public key to the real one. `aliases` are the
// other names of those keys, each with its stand-in's key id, and `unknown`
// the stand-in public keys of the keys known by their id alone, by name:
// nothing can be made of those. `standIn` is the stand-in's key id for a real
// one, for a name that gives its key by its id. In a trial run the
// directory's keys are stand-ins already (see KeyDirectory), and these stand
// in for them.
export type StandIns = {
    vault: MemoryKeyVault;
    passphrase: string;
    replace: Map<string, string>;
    aliases: [string, KeyId][];
    unknown: Map<string, string>;
    identity(label: string): OwnIdentity;
    standIn(keyId: KeyId): KeyId | undefined;
};

const STAND_IN_PASSPHRASE = 'stand-in';

export async function createStandIns(keys: KeyDirectory): Promise<StandIns> {
    const vault = new MemoryKeyVault();
    const replace = new Map<string, string>();
    const unknown = new Map<string, string>();
    const identities = new Map<string, OwnIdentity>();
    const byKeyId = new Map<string, OwnIdentity>();
    for (const key of keys.keys()) {
        const standIn = await vault.create(key.label, STAND_IN_PASSPHRASE);
        identities.set(key.label, standIn);
        byKeyId.set(key.keyId, standIn);
        replace.set(standIn.keyId, key.keyId);
        const standInPublic = serializePublicKeyToBase64(standIn.publicKey);
        if (key.publicKey !== '') replace.set(standInPublic, key.publicKey);
        else unknown.set(standInPublic, key.label);
    }
    const aliases: [string, KeyId][] = [];
    for (const name of keys.names()) {
        if (identities.has(name.label)) continue;
        const standIn = byKeyId.get(name.keyId)!;
        identities.set(name.label, standIn);
        aliases.push([name.label, standIn.keyId]);
    }
    return {
        vault,
        passphrase: STAND_IN_PASSPHRASE,
        replace,
        aliases,
        unknown,
        identity: (label) => {
            const identity = identities.get(label);
            if (identity === undefined) throw new Error(`no stand-in for '${label}'`);
            return identity;
        },
        standIn: (keyId) => byKeyId.get(keyId)?.keyId,
    };
}

// `value` with every string that is a stand-in key replaced by the real key.
export function replaceKeys<T>(value: T, replace: Map<string, string>): T {
    if (typeof value === 'string') return (replace.get(value) ?? value) as T;
    if (Array.isArray(value)) return value.map((v) => replaceKeys(v, replace)) as T;
    if (value instanceof Map) return new Map([...value].map(([k, v]) => [k, replaceKeys(v, replace)])) as T;
    if (typeof value === 'object' && value !== null) {
        return Object.fromEntries(Object.entries(value).map(([k, v]) => [k, replaceKeys(v, replace)])) as T;
    }
    return value;
}
