// Inspect: what a release file holds, for a person to read.
//
// `verify` answers whether a file is good. `inspect` lists what is in it: the
// release it is, and for each schema it carries, every entry with its version,
// the line it is on (its name and its signer), and what it is to the versions
// the file ships: the released one, one it is built on, or one that an entry
// with a base discards. A version alone names no entry, since two lines of a
// schema number their entries apart: `mb/chat` 1.2.3 and `sb/chat` 1.2.3 can
// be two entries of one schema. The map from versions to hashes is these rows.
//
// The rows are read from the file. Whether an entry is in effect needs the
// schema resolved, so it is said only of a file that verifies.

import type { B64Hash } from "@hhs3/crypto";
import { version as versionOf } from "@hhs3/mvt";
import { liveEntryHashes, type RSchemaImpl } from "@hhs3/rdb";

import {
    checkAnyReleaseFile, isSchemaReleaseFile, parseAnyReleaseFile, releaseTag,
    type AnyReleaseFile, type ReleaseObject,
} from "./format.js";
import { installRelease, installSchemaRelease } from "./install.js";
import { shownName } from "./names.js";
import { describeSchemaAt } from "./schema_line.js";
import { headsOf, memoryReplica, type ReportOptions } from "./verify.js";

// An entry of a schema, as its payload states it.
export type InspectedEntry = {
    hash: B64Hash;
    version: string;
    // The line it is on: the fork's name, or the schema's, and who signed it.
    name: string;
    signer: string;
    create: boolean;
    rules: number;
    // The versions of its base, when it has one.
    base?: string[];
    note?: string;
    // Among the versions the file ships the schema at.
    head: boolean;
    // Not in effect at those versions: an entry with a base discards it.
    // Undefined when the file does not verify.
    discarded?: boolean;
};

export type InspectedSchema = {
    id: B64Hash;
    // The name it was created with, and its author.
    name: string;
    author: string;
    // Where the file ships it, as tools show it. Undefined when the file does not verify.
    line?: string;
    entries: InspectedEntry[];
};

// A release of a catalog.
export type InspectedRelease = { hash: B64Hash; version: string; note?: string; released: boolean };

export type InspectReport = {
    ok: boolean;
    problems: string[];
    kind?: 'catalog' | 'schema';
    name?: string;
    version?: string;
    release?: B64Hash;
    // A catalog file: the catalog's id, its author, who signs every release,
    // and its releases in the file's order.
    catalog?: { id: B64Hash; author: string; releases: InspectedRelease[] };
    schemas: InspectedSchema[];
};

type EntryFacts = { action?: string; version?: string; name?: string; author?: string; note?: string; migration?: unknown[]; base?: { [hash: string]: string } };

function inspectSchema(object: ReleaseObject): InspectedSchema {
    const create = object.create as EntryFacts;
    const created = String(create.name);
    const versions = new Map<B64Hash, string>([[object.id, String(create.version)]]);
    for (const entry of object.entries) versions.set(entry.hash, String((entry.payload as EntryFacts).version));
    const heads = new Set(headsOf(object));

    const row = (hash: B64Hash, facts: EntryFacts, isCreate: boolean): InspectedEntry => ({
        hash,
        version: String(facts.version),
        name: facts.name ?? created,
        signer: String(facts.author),
        create: isCreate,
        rules: facts.migration?.length ?? 0,
        ...(facts.base !== undefined ? { base: Object.keys(facts.base).map((h) => versions.get(h) ?? `#${releaseTag(h)}`) } : {}),
        ...(facts.note !== undefined ? { note: facts.note } : {}),
        head: heads.has(hash),
    });
    return {
        id: object.id,
        name: created,
        author: String(create.author),
        entries: [row(object.id, create, true), ...object.entries.map((entry) => row(entry.hash, entry.payload as EntryFacts, false))],
    };
}

export async function inspectRelease(input: string | AnyReleaseFile, options: ReportOptions = {}): Promise<InspectReport> {
    let file: AnyReleaseFile;
    try {
        file = typeof input === 'string' ? parseAnyReleaseFile(input) : checkAnyReleaseFile(input);
    } catch (err) {
        return { ok: false, problems: [err instanceof Error ? err.message : String(err)], schemas: [] };
    }

    const { manifest } = file;
    const schemaFile = isSchemaReleaseFile(file);
    const schemaObjects = schemaFile ? file.objects : file.objects.slice(0, -1);
    const report: InspectReport = {
        ok: true, problems: [],
        kind: schemaFile ? 'schema' : 'catalog',
        name: manifest.name, version: manifest.version, release: manifest.release,
        schemas: schemaObjects.map(inspectSchema),
    };
    if (!schemaFile) {
        const catalog = file.objects[file.objects.length - 1]!;
        const release = (hash: B64Hash, facts: EntryFacts): InspectedRelease => ({
            hash, version: String(facts.version),
            ...(facts.note !== undefined ? { note: facts.note } : {}),
            released: hash === manifest.release,
        });
        report.catalog = {
            id: catalog.id,
            author: String((catalog.create as EntryFacts).author),
            releases: [
                release(catalog.id, catalog.create as EntryFacts),
                ...catalog.entries.filter((e) => (e.payload as EntryFacts).action === 'release').map((e) => release(e.hash, e.payload as EntryFacts)),
            ],
        };
    }

    // Installing verifies the file. Then the schemas can say which entries are in effect.
    const ctx = memoryReplica();
    try {
        if (isSchemaReleaseFile(file)) await installSchemaRelease(ctx, file);
        else await installRelease(ctx, file);
        for (const [i, object] of schemaObjects.entries()) {
            const schema = (await ctx.getObject(object.id)) as unknown as RSchemaImpl;
            const at = versionOf(...headsOf(object));
            const live = liveEntryHashes(await schema.loadEntries(), at);
            const inspected = report.schemas[i]!;
            inspected.line = await describeSchemaAt(schema, at, options.labels ?? {});
            for (const entry of inspected.entries) entry.discarded = !live.has(entry.hash);
        }
    } catch (err) {
        report.ok = false;
        report.problems.push(err instanceof Error ? err.message : String(err));
    } finally {
        await ctx.destroy();
    }
    return report;
}

function table(rows: string[][]): string[] {
    const widths = rows[0]!.map((_, col) => Math.max(...rows.map((row) => row[col]!.length)));
    return rows.map((row) => `  ${row.map((cell, col) => cell.padEnd(widths[col]!)).join('  ').trimEnd()}`);
}

const short = (key: string) => `#${key.slice(0, 8)}`;

// An inspect report as text lines, for command-line tools. Names are shown
// with their keys: an entry's is under the key that signed it.
export function formatInspectReport(report: InspectReport, options: ReportOptions = {}): string[] {
    if (report.release === undefined) return report.problems.map((p) => `problem: ${p}`);
    const shown = (key: string, path: string) => shownName({ key, path }, options.labels);
    // A release's name is under the key that signed it: a catalog's author, or the signer of a schema's released entry.
    const releaseKey = report.catalog !== undefined
        ? report.catalog.author
        : report.schemas[0]?.entries.find((e) => e.hash === report.release)?.signer;
    const lines = [`release  ${releaseKey !== undefined ? shown(releaseKey, report.name ?? '') : report.name} ${report.version} #${report.release} (tag ${releaseTag(report.release)})`];

    if (report.catalog !== undefined) {
        lines.push(`catalog  #${report.catalog.id}, by ${short(report.catalog.author)}`);
        lines.push(...table(report.catalog.releases.map((r) => [
            r.version, releaseTag(r.hash),
            [r.released ? 'this release' : '', r.note !== undefined ? `"${r.note}"` : ''].filter((s) => s !== '').join(', '),
        ])));
    }
    for (const schema of report.schemas) {
        lines.push('', `schema   #${schema.id}, created as ${shown(schema.author, schema.name)}`);
        if (schema.line !== undefined) lines.push(`at       ${schema.line}`);
        lines.push(...table(schema.entries.map((e) => [
            e.version, shown(e.signer, e.name), releaseTag(e.hash),
            [
                e.create ? 'the create' : '',
                e.base !== undefined ? `base ${e.base.join(' + ')}` : '',
                e.base !== undefined && e.rules === 0 ? 'no rules' : '',
                e.discarded === true ? 'discarded' : '',
                e.head ? (report.kind === 'schema' ? 'this release' : 'pinned') : '',
                e.note !== undefined ? `"${e.note}"` : '',
            ].filter((s) => s !== '').join(', '),
        ])));
    }
    lines.push('', ...(report.ok ? ['ok'] : report.problems.map((p) => `problem: ${p}`)));
    return lines;
}
