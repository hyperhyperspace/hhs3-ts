// A developer's own names for other people's keys: publishers.json, beside
// their keystore. It goes where the keystore goes (--keystore, RDB_KEYSTORE,
// ~/.rdb), so every tool that knows which keystore it uses knows these names
// too. A repository has its own publishers.json, beside rpack.json, and
// inside one those names come first.

import { promises as fs } from "node:fs";
import { dirname, join } from "node:path";

import type { KeyVault } from "@hhs3/rdb_runtime";
import { formatPublishers, KeyDirectory, parsePublishers, PUBLISHERS_FILE, type Publishers } from "@hhs3/rpack";

import { locate } from "./locate.js";

export function yourPublishersPath(keystorePath: string): string {
    return join(dirname(keystorePath), PUBLISHERS_FILE);
}

async function readPublishersAt(path: string): Promise<Publishers | undefined> {
    let text: string;
    try {
        text = await fs.readFile(path, 'utf8');
    } catch (err) {
        if ((err as NodeJS.ErrnoException).code === 'ENOENT') return undefined;
        throw err;
    }
    return parsePublishers(text, path);
}

// The developer's publishers, or none when the file is not there.
export async function readYourPublishers(keystorePath: string): Promise<Publishers> {
    return (await readPublishersAt(yourPublishersPath(keystorePath))) ?? {};
}

// Written aside, then renamed, as a keystore is.
export async function writeYourPublishers(keystorePath: string, publishers: Publishers): Promise<void> {
    const path = yourPublishersPath(keystorePath);
    await fs.mkdir(dirname(path), { recursive: true });
    const aside = `${path}.${process.pid}.tmp`;
    await fs.writeFile(aside, formatPublishers(publishers), 'utf8');
    await fs.rename(aside, path);
}

// The names a tool goes by when it runs in `start`: the publishers of the
// rpack repository `start` is in, when it is in one, then the developer's own
// and their keystore's labels. A name the repository gives to another key
// than the developer does is the repository's there: the directory's
// `warnings` say so.
export async function namesAt(start: string, keystorePath: string, vault?: KeyVault): Promise<KeyDirectory> {
    const located = await locate(start);
    const project = located !== undefined ? await readPublishersAt(join(located.root, PUBLISHERS_FILE)) : undefined;
    return KeyDirectory.of({
        ...(vault !== undefined ? { vault } : {}),
        mine: await readYourPublishers(keystorePath),
        ...(project !== undefined ? { project } : {}),
    });
}
