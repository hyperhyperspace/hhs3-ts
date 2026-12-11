// Names in a repository.
//
// The name of a schema or a catalog is a key and a path: `$mb:comms/chat`.
// The key is the one that signs it. In a repository a name is kept as text,
// the way its sources write it: the key by the name the repository's
// publishers.json has for it (`$mb`), and by its id when it has none
// (`#9c1f...`). publishers.json is committed, so the same text means the same
// key for everyone who builds the repository (see keys.ts for where a name
// for a key comes from).
//
// A path under one key is one name. Two keys may each have a name with the
// same path: a schema and a fork of it, which live in one schema object.

import { base64, type KeyId } from "@hhs3/crypto";
import { lex, type KeyRef, type SourceKeyLabels } from "@hhs3/rdb_lang";

import type { KeyDirectory } from "./keys.js";

export type Name = { key: KeyId; path: string };

// How a key is written before a path.
export function keyText(key: KeyId, labels: SourceKeyLabels): string {
    const label = labels.keyId?.(key);
    return label !== undefined ? `$${label}` : `#${key}`;
}

// A name as a source writes it.
export function nameText(name: Name, labels: SourceKeyLabels): string {
    return `${keyText(name.key, labels)}:${name.path}`;
}

// A name for showing: its key by its label, and with none by the start of its
// id. A source writes the whole id (see nameText): this is for reports.
export function shownName(name: Name, labels: SourceKeyLabels = {}): string {
    const label = labels.keyId?.(name.key);
    return `${label !== undefined ? `$${label}` : `#${name.key.slice(0, 8)}`}:${name.path}`;
}

// The path of a name written as text, and what stands before it.
export function pathOf(text: string): string {
    return text.slice(text.indexOf(':') + 1);
}

export function keyOf(text: string): string {
    return text.slice(0, text.indexOf(':'));
}

// A path as part of a file name: `comms/chat` is `comms_chat`.
export function flatPath(path: string): string {
    return path.split('/').join('_');
}

export class NameError extends Error {
    constructor(message: string) {
        super(message);
        this.name = 'NameError';
    }
}

// A key id written whole: the text of a hash, with or without the '#' a
// statement writes before it. Undefined for anything shorter, which can only
// be the start of one.
export function wholeKeyId(text: string): KeyId | undefined {
    const id = text.startsWith('#') ? text.slice(1) : text;
    if (!/^[A-Za-z0-9+/]+={0,2}$/.test(id) || id.length % 4 !== 0) return undefined;
    try {
        const raw = base64.toArrayBuffer(id);
        return raw.byteLength >= 20 && base64.fromArrayBuffer(raw) === id ? id : undefined;
    } catch {
        return undefined;
    }
}

// What a name's key can be looked up in.
export type NameKeys = {
    keys: KeyDirectory;
    // The key `$me` stands for: the repository's own.
    me?: KeyId;
    // Keys that need no label: a key written by the start of its id is one of
    // these, or one of the keystore's.
    known?: KeyId[];
};

// The key a `$label` or a `#keyid` before a path names.
export function resolveKey(key: KeyRef | string, where: NameKeys): KeyId {
    const written = typeof key === 'string' ? key : key.kind === 'variable' ? `$${key.name}` : `#${key.prefix}`;
    if (written.startsWith('$')) {
        const label = written.slice(1);
        if (label === 'me') {
            if (where.me === undefined) throw new NameError('$me has no value here: there is no key of your own to stand for');
            return where.me;
        }
        const found = where.keys.get(label);
        if (found === undefined) throw new NameError(`$${label} names no key here: it is not one of the project's publishers, nor one of yours, nor a key in your keystore`);
        return found.keyId;
    }
    const prefix = written.slice(1);
    // A key known here by a stand-in is the stand-in by its id too, so the two
    // ids are one key.
    const standingIn = where.keys.standingIn();
    const ids = [...(where.known ?? []), ...where.keys.keys().map((k) => k.keyId), ...standingIn.keys()];
    const candidates = new Set(ids.filter((id) => id.startsWith(prefix)).map((id) => standingIn.get(id) ?? id));
    if (candidates.size === 1) return [...candidates][0]!;
    throw new NameError(candidates.size === 0 ? `#${prefix} is the start of no key known here` : `#${prefix} is the start of ${candidates.size} keys: write more of it`);
}

// Reads a name written as text: `$label:path`, `#keyid:path`, or on a command
// line, where a shell would expand the `$`, `label:path`.
export function parseName(text: string, where: NameKeys): Name {
    const colon = text.indexOf(':');
    if (colon <= 0 || colon === text.length - 1) {
        throw new NameError(`'${text}' is not a name: a name says whose it is, as in $label:${text.replace(/^[$#]/, '')}`);
    }
    const before = text.slice(0, colon);
    const path = text.slice(colon + 1);
    const tokens = lex(`$k:${path}`);
    if (!tokens.ok || tokens.value.length !== 2 || tokens.value[0]!.kind !== 'name') throw new NameError(`'${path}' is not a path: its segments are names, with '/' between them`);
    const written = before.startsWith('$') || before.startsWith('#') ? before : `$${before}`;
    return { key: resolveKey(written, where), path };
}

// A name as a file name's start: `mb_comms_chat` for `$mb:comms/chat`, and the
// start of the key's id where it has no label.
export function fileStem(text: string): string {
    const key = keyOf(text);
    const owner = key.startsWith('$') ? key.slice(1) : key.slice(1, 9).replace(/[^A-Za-z0-9]/g, '_');
    return `${owner}_${flatPath(pathOf(text))}`;
}
