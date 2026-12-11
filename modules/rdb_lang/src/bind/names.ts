// The names of schemas and catalogs.
//
// A name is a key and a path: `$mb:comms/chat` is the path comms/chat under
// the key the keystore labels `mb`, `#9c1fQe2a:comms/chat` is the same with
// the key given by its id, and `$me:comms/chat` is under the selected
// identity. The key is the one that signs: a schema's create, a fork's
// entries, a catalog's releases. So a name cannot be taken: nothing is under
// a key that the key did not sign.
//
// The key is always written. A statement means the same whoever runs it, and
// a reference to someone else's schema reads as what it is. A word with no
// key in the place of a schema or a catalog is a session's alias for one, or
// its full id, and never its name.

import type { KeyId } from "@hhs3/crypto";
import type { RSchema, SchemaLine } from "@hhs3/rdb";

import type { KeyRef, NameOrHashRef, NameRef } from "../syntax/ast.js";
import type { LangBindContext } from "./context.js";

// Whose a name is: one key, or for `#9c1f:path`, the key whose id starts so.
// A key given by its id is looked for among the keys that have the path, and
// needs no entry in a keystore: most names are other people's.
export type NameOwner = { keyId: KeyId } | { prefix: string };

export function ownerMatches(owner: NameOwner | undefined, key: KeyId): boolean {
    if (owner === undefined) return true;
    return 'keyId' in owner ? owner.keyId === key : key.startsWith(owner.prefix);
}

// Whose name the `$label:` or `#keyid:` before a path says it is. It need not
// be a key that can sign here.
export async function resolveNameKey(key: KeyRef, context: LangBindContext): Promise<NameOwner> {
    if (key.kind === 'hash') return { prefix: key.prefix };
    if (key.name === 'me') {
        const selected = await context.currentAuthor();
        if (selected === undefined) throw new Error('$me has no value: no identity is selected');
        return { keyId: selected.keyId };
    }
    const value = await context.resolveVariable(key.name);
    if (typeof value === 'object' && value !== null && 'keyId' in value && typeof value.keyId === 'string') return { keyId: value.keyId };
    throw new Error(`$${key.name} is not a key`);
}

// The key a reference is under. Undefined for a hash, and for a word with no
// key, which is not a name.
export async function nameOwner(ref: NameOrHashRef, context: LangBindContext): Promise<NameOwner | undefined> {
    return ref.kind === 'name' && ref.key !== undefined ? resolveNameKey(ref.key, context) : undefined;
}

// A key as it is written before a path.
export function formatKey(key: KeyRef): string {
    return key.kind === 'variable' ? `$${key.name}` : `#${key.prefix}`;
}

// A name as it was written, or with its key by the start of its id.
export function formatName(path: string, key: KeyRef | KeyId): string {
    return `${typeof key === 'string' ? `#${key.slice(0, 8)}` : formatKey(key)}:${path}`;
}

// A schema, and the name it was found by.
export type NamedSchema = { schema: RSchema; line: SchemaLine };

// The schemas that have the name `owner`:`path`: the one that key created
// under the path, and any that holds the key's fork of it. With no owner,
// every name with that path, under any key.
export async function schemasNamed(candidates: Iterable<RSchema>, path: string, owner: NameOwner | undefined): Promise<NamedSchema[]> {
    const found: NamedSchema[] = [];
    for (const schema of candidates) {
        for (const line of await schema.getLines()) {
            if (line.name === path && ownerMatches(owner, line.author)) found.push({ schema, line });
        }
    }
    return found;
}

// The catalogs named `owner`:`path`. A catalog has one name: its author's.
export function catalogsNamed<C extends { getName(): string; getAuthor(): KeyId }>(
    candidates: Iterable<C>, path: string, owner: NameOwner | undefined,
): C[] {
    return [...candidates].filter((catalog) => catalog.getName() === path && ownerMatches(owner, catalog.getAuthor()));
}

// The one thing a name refers to. Otherwise an error: with none, it says
// which keys do have that path, and with several, it lists them.
export function oneNamed<T>(
    matches: T[], what: 'schema' | 'catalog', ref: NameRef, idOf: (match: T) => string, otherOwners: KeyId[],
): T {
    if (matches.length === 1) return matches[0]!;
    const written = ref.key === undefined ? ref.text : formatName(ref.text, ref.key);
    if (matches.length > 1) {
        throw new Error(`Ambiguous ${what} '${written}': ${matches.map((m) => `#${idOf(m).slice(0, 8)}`).join(', ')} (name it by hash)`);
    }
    throw new Error(`Unknown ${what} '${written}'${thereIs(ref.text, otherOwners)}`);
}

// What to say of a word with no key where a schema or a catalog is named:
// it is no alias here, and a name says whose it is.
export function unkeyedName(what: 'schema' | 'catalog', ref: NameRef, owners: KeyId[]): Error {
    return new Error(`Unknown ${what} '${ref.text}': a ${what}'s name says whose it is, as in $me:${ref.text}${thereIs(ref.text, owners)}`);
}

function thereIs(path: string, owners: KeyId[]): string {
    const names = [...new Set(owners)].map((key) => formatName(path, key));
    return names.length > 0 ? ` (there is ${names.join(', ')})` : '';
}
