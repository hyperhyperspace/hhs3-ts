// Where a schema is at a version, as tools show it: the schema's own line by
// its name and version, and a fork by its name, its version and what it is on.
// A name is a key and a path, and the key is written by its label where the
// reader has one, else by the start of its id.
//
//   $mb:comms/chat 1.2.2
//   $sb:comms/chat 1.2.3, on $mb:comms/chat 1.2.2

import type { B64Hash } from "@hhs3/crypto";
import type { Entry } from "@hhs3/dag";
import { json } from "@hhs3/json";
import { version, type Version } from "@hhs3/mvt";
import { compareSemver, isMergeBack, type RSchema, type SchemaContribution, type SchemaLine, type SchemaUpdatePayload } from "@hhs3/rdb";
import type { SourceKeyLabels } from "@hhs3/rdb_lang";

import { shownName } from "./names.js";

// What an entry is written on: its base, or with none, the entries below it.
function builtOn(entry: Entry): Version {
    const base = (entry.payload as { base?: json.Set }).base;
    return version(...json.fromSet(base ?? entry.header.prevEntryHashes));
}

// The versions the schema's own line is at, highest first. An entry with a
// base and no rules has a version of its own, and the schema is then at its
// base's: `{R, 1.3.0}`, with R back on 1.2.2, is at 1.3.0.
async function ownVersions(schema: RSchema, at: Version): Promise<string[]> {
    const dag = await schema.getScopedDag();
    const heads = new Set<B64Hash>();
    const pending = [...await dag.findMinimalCover(at)];
    while (pending.length > 0) {
        const hash = pending.pop()!;
        const entry = (await dag.loadEntry(hash))!;
        const payload = entry.payload as SchemaUpdatePayload;
        if (payload.action === 'schema-update' && isMergeBack(payload)) pending.push(...builtOn(entry));
        else heads.add(hash);
    }
    const versions: string[] = [];
    for (const hash of await dag.findMinimalCover(version(...heads))) {
        versions.push(((await dag.loadEntry(hash))!.payload as { version: string }).version);
    }
    return versions.sort(compareSemver).reverse();
}

// The fork a schema is on at a version: the highest live entry that is not on
// the schema's own line. Undefined on the schema's own line.
export async function forkAt(schema: RSchema, at: Version): Promise<SchemaContribution | undefined> {
    const view = await schema.getView(at, at);
    const own = (c: SchemaContribution) => c.name === view.getName() && c.author === view.getAuthor();
    return view.getContributions().filter((c) => !own(c)).pop();
}

// The name a version of a schema is on: the schema's own, or a fork's. For a
// fork, also what its entry is written on: the name of the version it builds on.
export async function nameAt(schema: RSchema, at: Version): Promise<{ line: SchemaLine; on?: { line: SchemaLine; at: Version } }> {
    const fork = await forkAt(schema, at);
    if (fork === undefined) return { line: { author: schema.getAuthor(), name: schema.getName() } };
    const entry = (await (await schema.getScopedDag()).loadEntry(fork.entry))!;
    const below = builtOn(entry);
    return { line: { author: fork.author, name: fork.name }, on: { line: (await nameAt(schema, below)).line, at: below } };
}

export async function describeSchemaAt(schema: RSchema, at: Version, labels: SourceKeyLabels = {}): Promise<string> {
    const fork = await forkAt(schema, at);
    if (fork === undefined) return `${shownName({ key: schema.getAuthor(), path: schema.getName() }, labels)} ${(await ownVersions(schema, at)).join(' + ')}`;
    const entry = (await (await schema.getScopedDag()).loadEntry(fork.entry))!;
    return `${shownName({ key: fork.author, path: fork.name }, labels)} ${fork.version}, on ${await describeSchemaAt(schema, builtOn(entry), labels)}`;
}
