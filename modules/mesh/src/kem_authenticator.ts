// KEM-based authenticated key exchange over a raw Transport (Noise-like design).
// Uses a 3-message
// (1.5 round-trip) handshake with initiator identity protection: the initiator
// sends only a nonce and KEM preferences in Msg1, the responder proves its
// identity in Msg2, and the initiator reveals its own identity encrypted under
// the KEM-derived session key in Msg3. This ensures the initiator's identity
// is never exposed unless the responder proves possession of the expected key.
// All post-handshake traffic is encrypted with ChaCha20-Poly1305.

import type {
    PublicKey, KeyId, SigningSuite, KemName, SigningName,
    AeadSuite, KdfSuite, OwnIdentity,
} from '@hyper-hyper-space/hhs3_crypto';
import {
    serializePublicKey, deserializePublicKey, keyIdFromPublicKey,
    getSigningSuite, getKemSuite,
    sha256 as sha256Suite, chacha20Poly1305, hkdfSha256,
} from '@hyper-hyper-space/hhs3_crypto';
import type { Transport } from './transport.js';
import type { AuthenticatedChannel, PeerAuthenticator } from './authenticator.js';
import { TRACE_MESH, trace } from './trace.js';

// ---------------------------------------------------------------------------
// Configuration
// ---------------------------------------------------------------------------

export interface AuthenticatorConfig {
    localKey: OwnIdentity;
    signingName: SigningName;
    kemPrefs: KemName[];
}

// ---------------------------------------------------------------------------
// Binary field helpers
// ---------------------------------------------------------------------------

function writeFields(fields: Uint8Array[]): Uint8Array {
    let total = 4;
    for (const f of fields) total += 4 + f.length;
    const buf = new Uint8Array(total);
    const view = new DataView(buf.buffer);
    view.setUint32(0, fields.length, false);
    let off = 4;
    for (const f of fields) {
        view.setUint32(off, f.length, false);
        buf.set(f, off + 4);
        off += 4 + f.length;
    }
    return buf;
}

const MAX_HANDSHAKE_FIELDS = 8;
const MAX_HANDSHAKE_FIELD_BYTES = 16_384;
const MAX_KEM_PREF_JSON_BYTES = 512;
const MAX_KEM_PREF_ENTRIES = 8;
const MAX_KEM_PREF_NAME_LEN = 64;

function readFields(buf: Uint8Array): Uint8Array[] {
    if (buf.byteLength < 4) throw new Error('handshake message too short');
    const view = new DataView(buf.buffer, buf.byteOffset, buf.byteLength);
    const count = view.getUint32(0, false);
    if (count > MAX_HANDSHAKE_FIELDS) throw new Error(`handshake has too many fields (${count})`);
    const fields: Uint8Array[] = [];
    let off = 4;
    for (let i = 0; i < count; i++) {
        if (off + 4 > buf.byteLength) throw new Error('handshake message truncated');
        const len = view.getUint32(off, false);
        if (len > MAX_HANDSHAKE_FIELD_BYTES) throw new Error(`handshake field too large (${len})`);
        off += 4;
        if (off + len > buf.byteLength) throw new Error('handshake message truncated');
        fields.push(buf.slice(off, off + len));
        off += len;
    }
    if (off !== buf.byteLength) throw new Error('handshake message has trailing bytes');
    return fields;
}

function parseKemPrefList(jsonBytes: Uint8Array): string[] {
    if (jsonBytes.byteLength > MAX_KEM_PREF_JSON_BYTES) throw new Error('kem preference list too large');
    let value: unknown;
    try {
        value = JSON.parse(fromUtf8(jsonBytes));
    } catch {
        throw new Error('kem preferences are not valid JSON');
    }
    if (!Array.isArray(value)) throw new Error('kem preferences must be a JSON array');
    if (value.length === 0 || value.length > MAX_KEM_PREF_ENTRIES) throw new Error('kem preference count out of range');
    const prefs: string[] = [];
    for (const item of value) {
        if (typeof item !== 'string' || item.length === 0 || item.length > MAX_KEM_PREF_NAME_LEN) {
            throw new Error('each kem preference must be a non-empty string');
        }
        prefs.push(item);
    }
    return prefs;
}

function toUtf8(s: string): Uint8Array {
    return new TextEncoder().encode(s);
}

function fromUtf8(b: Uint8Array): string {
    return new TextDecoder().decode(b);
}

function concatBytes(...arrays: Uint8Array[]): Uint8Array {
    const total = arrays.reduce((s, a) => s + a.length, 0);
    const r = new Uint8Array(total);
    let off = 0;
    for (const a of arrays) { r.set(a, off); off += a.length; }
    return r;
}

function hashRaw(input: Uint8Array): Uint8Array {
    return sha256Suite.hash(input);
}

// ---------------------------------------------------------------------------
// Message queue: promise-based message reading during handshake
// ---------------------------------------------------------------------------

class MessageQueue {
    private queue: Uint8Array[] = [];
    private waiting: ((msg: Uint8Array) => void) | null = null;
    private errCb: ((err: Error) => void) | null = null;
    private done = false;

    constructor(transport: Transport) {
        transport.onMessage((msg) => {
            if (this.done) return;
            if (this.waiting) {
                const resolve = this.waiting;
                this.waiting = null;
                resolve(msg);
            } else {
                this.queue.push(msg);
            }
        });
        transport.onClose(() => {
            if (this.done) return;
            if (this.errCb) {
                this.errCb(new Error('transport closed during handshake'));
                this.errCb = null;
                this.waiting = null;
            }
        });
    }

    next(): Promise<Uint8Array> {
        if (this.queue.length > 0) {
            return Promise.resolve(this.queue.shift()!);
        }
        return new Promise<Uint8Array>((resolve, reject) => {
            this.waiting = resolve;
            this.errCb = reject;
        });
    }

    // Frames that arrived after the last handshake message, while the signature
    // check was still running. The caller must hand them to the encrypted channel.
    finish(): Uint8Array[] {
        this.done = true;
        const leftover = this.queue;
        this.queue = [];
        this.waiting = null;
        this.errCb = null;
        return leftover;
    }
}

// ---------------------------------------------------------------------------
// Encrypted channel wrapper
// ---------------------------------------------------------------------------

const NONCE_SIZE = 12;

function makeNonce(counter: number): Uint8Array {
    const nonce = new Uint8Array(NONCE_SIZE);
    const view = new DataView(nonce.buffer);
    view.setUint32(4, (counter >>> 0) & 0xFFFFFFFF, true);
    view.setUint32(8, Math.floor(counter / 0x100000000) & 0xFFFFFFFF, true);
    return nonce;
}

class EncryptedChannel implements AuthenticatedChannel {
    readonly remotePeer: PublicKey;
    readonly remoteKeyId: KeyId;

    private transport: Transport;
    private aead: AeadSuite;
    private sendKey: Uint8Array;
    private recvKey: Uint8Array;
    private sendCounter = 0;
    private recvCounter = 0;
    private messageCallbacks: ((msg: Uint8Array) => void)[] = [];
    private closeCallbacks: (() => void)[] = [];
    private pending: Uint8Array[] = [];
    private subscribed = false;
    private _closed = false;

    constructor(
        transport: Transport,
        remotePeer: PublicKey,
        remoteKeyId: KeyId,
        aead: AeadSuite,
        sendKey: Uint8Array,
        recvKey: Uint8Array,
        earlyCiphertext: Uint8Array[] = [],
    ) {
        this.transport = transport;
        this.remotePeer = remotePeer;
        this.remoteKeyId = remoteKeyId;
        this.aead = aead;
        this.sendKey = sendKey;
        this.recvKey = recvKey;

        for (const ct of earlyCiphertext) this.ingest(ct);

        transport.onMessage((ct) => this.ingest(ct));

        transport.onClose(() => {
            if (this._closed) return;
            this._closed = true;
            for (const cb of this.closeCallbacks) cb();
        });
    }

    get open(): boolean {
        return !this._closed && this.transport.open;
    }

    send(message: Uint8Array): void {
        if (!this.open) throw new Error('channel closed');
        const nonce = makeNonce(this.sendCounter++);
        const ct = this.aead.encrypt(message, this.sendKey, nonce);
        this.transport.send(ct);
    }

    close(): void {
        if (this._closed) return;
        this._closed = true;
        this.transport.close();
        for (const cb of this.closeCallbacks) cb();
    }

    onMessage(callback: (message: Uint8Array) => void): void {
        const first = !this.subscribed;
        this.subscribed = true;
        this.messageCallbacks.push(callback);
        if (!first) return;
        const buffered = this.pending;
        this.pending = [];
        for (const pt of buffered) callback(pt);
    }

    private ingest(ct: Uint8Array): void {
        if (this._closed) return;
        let pt: Uint8Array;
        try {
            const nonce = makeNonce(this.recvCounter++);
            pt = this.aead.decrypt(ct, this.recvKey, nonce);
        } catch {
            this.close();
            return;
        }
        if (!this.subscribed) {
            this.pending.push(pt);
            return;
        }
        for (const cb of this.messageCallbacks) cb(pt);
    }

    onClose(callback: () => void): void {
        this.closeCallbacks.push(callback);
    }
}

// ---------------------------------------------------------------------------
// KEM negotiation
// ---------------------------------------------------------------------------

function negotiate(initiatorPrefs: string[], responderPrefs: string[]): string | undefined {
    for (const pref of initiatorPrefs) {
        if (responderPrefs.includes(pref)) return pref;
    }
    return undefined;
}

// ---------------------------------------------------------------------------
// Handshake protocol labels
// ---------------------------------------------------------------------------

const LABEL_I2R = toUtf8('hhs3-auth-i2r');
const LABEL_R2I = toUtf8('hhs3-auth-r2i');
const LABEL_CONFIRM = toUtf8('hhs3-auth-confirm');

// ---------------------------------------------------------------------------
// Handshake implementation
// ---------------------------------------------------------------------------

const SESSION_NONCE_SIZE = 32;

async function handshakeAsInitiator(
    transport: Transport,
    queue: MessageQueue,
    localKey: { publicKey: PublicKey; secretKey: Uint8Array },
    signing: SigningSuite,
    kemPrefs: KemName[],
    kdf: KdfSuite,
    aead: AeadSuite,
    expectedRemote?: KeyId,
): Promise<AuthenticatedChannel> {

    // --- Msg1: [nonce, kem_prefs_json] --- anonymous, no identity
    // Yield once so that in paired async handshakes (e.g. tests with
    // synchronous in-memory transports) the responder has time to register
    // its message handler before we send.
    await Promise.resolve();

    const nonce = new Uint8Array(SESSION_NONCE_SIZE);
    globalThis.crypto.getRandomValues(nonce);
    const prefsJson = toUtf8(JSON.stringify(kemPrefs));

    const msg1 = writeFields([nonce, prefsJson]);
    const transcript1 = hashRaw(msg1);
    transport.send(msg1);

    // --- Msg2: [responder_pk, chosen_kem, eph_kem_pk, sig2] ---
    const msg2 = await queue.next();
    const msg2Fields = readFields(msg2);
    if (msg2Fields.length < 4) throw new Error('invalid msg2');

    const remotePk = deserializePublicKey(msg2Fields[0]);
    const chosenKemName = fromUtf8(msg2Fields[1]);
    const ephKemPk = msg2Fields[2];
    const sig2 = msg2Fields[3];

    if (expectedRemote !== undefined) {
        const remoteKeyId = keyIdFromPublicKey(remotePk, sha256Suite);
        if (remoteKeyId !== expectedRemote) {
            transport.close();
            throw new Error('unexpected remote peer identity');
        }
    }

    const remoteSigning = getSigningSuite(remotePk.suite);
    if (!remoteSigning) throw new Error(`unknown signing suite: ${remotePk.suite}`);

    const msg2PreSig = writeFields([msg2Fields[0], msg2Fields[1], msg2Fields[2]]);
    const transcript2 = hashRaw(concatBytes(transcript1, msg2PreSig));
    const sig2Valid = await remoteSigning.verify(transcript2, sig2, remotePk.key);
    if (!sig2Valid) throw new Error('msg2 signature verification failed');

    if (!kemPrefs.includes(chosenKemName as KemName)) {
        throw new Error(`responder chose unsupported KEM: ${chosenKemName}`);
    }
    const kem = getKemSuite(chosenKemName);
    if (!kem) throw new Error(`KEM suite not found: ${chosenKemName}`);

    // --- Msg3: [kem_ciphertext, encrypted_identity] ---
    const { ciphertext, sharedSecret } = await kem.encapsulate(ephKemPk);

    const transcript3 = hashRaw(concatBytes(transcript2, ciphertext));

    const i2rKey = kdf.deriveKey(sharedSecret, transcript3, LABEL_I2R, aead.keySize);
    const r2iKey = kdf.deriveKey(sharedSecret, transcript3, LABEL_R2I, aead.keySize);

    const localPkBytes = serializePublicKey(localKey.publicKey);
    const sig3 = await signing.sign(transcript3, localKey.secretKey);
    const identityPayload = writeFields([localPkBytes, sig3]);

    const identityNonce = new Uint8Array(aead.nonceSize);
    const encryptedIdentity = aead.encrypt(identityPayload, i2rKey, identityNonce);

    const msg3 = writeFields([ciphertext, encryptedIdentity]);
    transport.send(msg3);

    const remoteKeyId = keyIdFromPublicKey(remotePk, sha256Suite);
    return new EncryptedChannel(transport, remotePk, remoteKeyId, aead, i2rKey, r2iKey, queue.finish());
}

async function handshakeAsResponder(
    transport: Transport,
    queue: MessageQueue,
    localKey: { publicKey: PublicKey; secretKey: Uint8Array },
    signing: SigningSuite,
    kemPrefs: KemName[],
    kdf: KdfSuite,
    aead: AeadSuite,
): Promise<AuthenticatedChannel> {

    // --- Msg1: [nonce, kem_prefs_json] --- anonymous, no identity
    const msg1 = await queue.next();
    const msg1Fields = readFields(msg1);
    if (msg1Fields.length < 2) throw new Error('invalid msg1');

    const initiatorPrefs = parseKemPrefList(msg1Fields[1]);
    const transcript1 = hashRaw(msg1);

    const chosenKemName = negotiate(initiatorPrefs, kemPrefs as string[]);
    if (!chosenKemName) throw new Error('no common KEM suite');

    const kem = getKemSuite(chosenKemName);
    if (!kem) throw new Error(`KEM suite not found: ${chosenKemName}`);

    const ephKp = await kem.generateKeyPair();

    // --- Msg2: [responder_pk, chosen_kem, eph_kem_pk, sig2] ---
    const localPkBytes = serializePublicKey(localKey.publicKey);
    const chosenKemBytes = toUtf8(chosenKemName);

    const msg2PreSig = writeFields([localPkBytes, chosenKemBytes, ephKp.publicKey]);
    const transcript2 = hashRaw(concatBytes(transcript1, msg2PreSig));
    const sig2 = await signing.sign(transcript2, localKey.secretKey);

    const msg2 = writeFields([localPkBytes, chosenKemBytes, ephKp.publicKey, sig2]);
    transport.send(msg2);

    // --- Msg3: [kem_ciphertext, encrypted_identity] ---
    const msg3 = await queue.next();
    const msg3Fields = readFields(msg3);
    if (msg3Fields.length < 2) throw new Error('invalid msg3');

    const ciphertext = msg3Fields[0];
    const encryptedIdentity = msg3Fields[1];

    const sharedSecret = await kem.decapsulate(ciphertext, ephKp.secretKey);

    const transcript3 = hashRaw(concatBytes(transcript2, ciphertext));

    const i2rKey = kdf.deriveKey(sharedSecret, transcript3, LABEL_I2R, aead.keySize);
    const r2iKey = kdf.deriveKey(sharedSecret, transcript3, LABEL_R2I, aead.keySize);

    const identityNonce = new Uint8Array(aead.nonceSize);
    let identityPayload: Uint8Array;
    try {
        identityPayload = aead.decrypt(encryptedIdentity, i2rKey, identityNonce);
    } catch {
        throw new Error('failed to decrypt initiator identity');
    }

    const identityFields = readFields(identityPayload);
    if (identityFields.length < 2) throw new Error('invalid identity payload');

    const remotePk = deserializePublicKey(identityFields[0]);
    const sig3 = identityFields[1];

    const remoteSigning = getSigningSuite(remotePk.suite);
    if (!remoteSigning) throw new Error(`unknown signing suite: ${remotePk.suite}`);

    const sig3Valid = await remoteSigning.verify(transcript3, sig3, remotePk.key);
    if (!sig3Valid) throw new Error('initiator identity signature verification failed');

    const remoteKeyId = keyIdFromPublicKey(remotePk, sha256Suite);
    return new EncryptedChannel(transport, remotePk, remoteKeyId, aead, r2iKey, i2rKey, queue.finish());
}

// ---------------------------------------------------------------------------
// Factory
// ---------------------------------------------------------------------------

export function createAuthenticator(config: AuthenticatorConfig): PeerAuthenticator {
    const { localKey, signingName, kemPrefs } = config;

    const signing = getSigningSuite(signingName);
    if (!signing) throw new Error(`signing suite not found: ${signingName}`);
    if (kemPrefs.length === 0) throw new Error('kemPrefs must not be empty');
    for (const name of kemPrefs) {
        if (!getKemSuite(name)) throw new Error(`KEM suite not found: ${name}`);
    }

    const kdf = hkdfSha256;
    const aead = chacha20Poly1305;

    return {
        async authenticate(
            transport: Transport,
            role: 'initiator' | 'responder',
            expectedRemote?: KeyId,
        ): Promise<AuthenticatedChannel> {
            const started = Date.now();
            const queue = new MessageQueue(transport);
            try {
                const channel = role === 'initiator'
                    ? await handshakeAsInitiator(
                        transport, queue, localKey, signing, kemPrefs, kdf, aead, expectedRemote,
                    )
                    : await handshakeAsResponder(
                        transport, queue, localKey, signing, kemPrefs, kdf, aead,
                    );
                if (TRACE_MESH) {
                    trace('mesh.handshake ok', {
                        role,
                        remote: channel.remoteKeyId,
                        ms: Date.now() - started,
                    });
                }
                return channel;
            } catch (err) {
                if (TRACE_MESH) {
                    trace('mesh.handshake fail', {
                        role,
                        remote: expectedRemote,
                        ms: Date.now() - started,
                        err: err instanceof Error ? err.message : String(err),
                    });
                }
                throw err;
            }
        },
    };
}
