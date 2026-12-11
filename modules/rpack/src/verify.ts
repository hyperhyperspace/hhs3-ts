// Verify: check a release file offline, with no keys.
//
// Checks the format, then installs the file into a fresh in-memory replica,
// which recomputes every hash, validates every entry (signatures included)
// and checks the manifest's claims against the installed catalog, or for a
// schema release, against the released entry. The replica hashes with
// SHA-256; a catalog declaring another hash algorithm isn't supported yet.

import type { B64Hash } from "@hhs3/crypto";
import { createBasicCrypto, HASH_SHA256 } from "@hhs3/crypto";
import { version, type RContext } from "@hhs3/mvt";
import {
    RBLOB_STORE_TYPE_ID, RCATALOG_TYPE_ID, RDB_TYPE_ID, RDEPLOY_GATE_TYPE_ID, RFILE_MAP_TYPE_ID, RSCHEMA_TYPE_ID, RTABLE_GROUP_TYPE_ID,
    rBlobStoreFactory, rCatalogFactory, rDbFactory, rDeployGateFactory, rFileMapFactory, rSchemaFactory, rTableGroupFactory,
    type RSchema,
} from "@hhs3/rdb";
import type { SourceKeyLabels } from "@hhs3/rdb_lang";
import { MemDagBackend, Replica } from "@hhs3/replica";

import {
    checkAnyReleaseFile, isSchemaReleaseFile, parseAnyReleaseFile, releaseTag,
    type AnyReleaseFile, type ReleaseFile, type ReleaseObject, type SchemaReleaseFile,
} from "./format.js";
import { installRelease, installSchemaRelease } from "./install.js";
import { shownName } from "./names.js";
import { describeSchemaAt } from "./schema_line.js";

export type VerifiedSchema = {
    id: B64Hash;
    name: string;
    versions: string[];     // the schema's versions at the heads the file ships
    // The key that created it: the schema's own name is under it.
    author: string;
    // Where it is there, as tools show it: `$sb:comms/chat 1.2.3, on $mb:comms/chat 1.2.2` for a fork.
    line: string;
    entries: number;        // entries shipped beyond the create
};

export type VerifySummary = {
    kind?: 'catalog' | 'schema';
    name: string;
    version: string;
    release: B64Hash;
    parents: B64Hash[];
    note?: string;
    // A schema release: the key that signed the released entry.
    signer?: string;
    schemas: VerifiedSchema[];
    // A catalog release: the catalog, and the key that created it and signs its releases.
    catalog: { id: B64Hash; author?: string; releases: number; declares: number };
};

export type VerifyReport = {
    ok: boolean;
    problems: string[];
    summary?: VerifySummary;
};

// A fresh in-memory replica with the Rdb types registered, hashing with
// SHA-256.
export function memoryReplica(): Replica {
    const crypto = createBasicCrypto();
    const hashSuite = crypto.hash(HASH_SHA256);
    const replica = new Replica({ crypto, hashSuite });
    replica.attachBackend('default', new MemDagBackend(hashSuite));
    replica.registerType(RDB_TYPE_ID, rDbFactory);
    replica.registerType(RSCHEMA_TYPE_ID, rSchemaFactory);
    replica.registerType(RCATALOG_TYPE_ID, rCatalogFactory);
    replica.registerType(RTABLE_GROUP_TYPE_ID, rTableGroupFactory);
    replica.registerType(RDEPLOY_GATE_TYPE_ID, rDeployGateFactory);
    replica.registerType(RBLOB_STORE_TYPE_ID, rBlobStoreFactory);
    replica.registerType(RFILE_MAP_TYPE_ID, rFileMapFactory);
    return replica;
}

// The entries of an object that no other entry of it builds on; the create
// when it ships no entries.
export function headsOf(object: ReleaseObject): B64Hash[] {
    if (object.entries.length === 0) return [object.id];
    const below = new Set<B64Hash>();
    for (const entry of object.entries) for (const prev of entry.prevs) below.add(prev);
    return object.entries.map((e) => e.hash).filter((h) => !below.has(h)).sort();
}

async function summarizeSchema(ctx: RContext, object: ReleaseObject, labels: SourceKeyLabels): Promise<VerifiedSchema> {
    const schema = (await ctx.getObject(object.id)) as unknown as RSchema;
    const at = version(...headsOf(object));
    const view = await schema.getView(at, at);
    return {
        id: object.id, name: schema.getName(), author: schema.getAuthor(), versions: view.getVersions(),
        line: await describeSchemaAt(schema, at, labels), entries: object.entries.length,
    };
}

async function summarize(ctx: RContext, file: ReleaseFile, labels: SourceKeyLabels): Promise<VerifySummary> {
    const schemas: VerifiedSchema[] = [];
    for (const object of file.objects.slice(0, -1)) schemas.push(await summarizeSchema(ctx, object, labels));
    const catalog = file.objects[file.objects.length - 1];
    const actions = catalog.entries.map((e) => (e.payload as { action?: unknown }).action);
    const { manifest } = file;
    const summary: VerifySummary = {
        name: manifest.name,
        version: manifest.version,
        release: manifest.release,
        parents: [...manifest.parents],
        schemas,
        catalog: {
            id: catalog.id,
            author: String((catalog.create as { author?: string }).author),
            releases: 1 + actions.filter((a) => a === 'release').length,
            declares: actions.filter((a) => a === 'declare').length,
        },
    };
    if (manifest.note !== undefined) summary.note = manifest.note;
    return summary;
}

// What a report is written for: `labels` are the reader's labels for keys, so
// that a name is shown as `$mb:comms/chat`. A key with none is shown by the
// start of its id.
export type ReportOptions = { labels?: SourceKeyLabels };

export async function verifyRelease(input: string | AnyReleaseFile, options: ReportOptions = {}): Promise<VerifyReport> {
    const labels = options.labels ?? {};
    let file: AnyReleaseFile;
    try {
        file = typeof input === 'string' ? parseAnyReleaseFile(input) : checkAnyReleaseFile(input);
    } catch (err) {
        return { ok: false, problems: [err instanceof Error ? err.message : String(err)] };
    }

    const ctx = memoryReplica();
    try {
        if (isSchemaReleaseFile(file)) {
            return { ok: true, problems: [], summary: await verifySchemaFile(ctx, file, labels) };
        }
        await installRelease(ctx, file);
        return { ok: true, problems: [], summary: await summarize(ctx, file, labels) };
    } catch (err) {
        return { ok: false, problems: [err instanceof Error ? err.message : String(err)] };
    } finally {
        await ctx.destroy();
    }
}

// Installing checks every entry's signature and the manifest's claims.
async function verifySchemaFile(ctx: RContext, file: SchemaReleaseFile, labels: SourceKeyLabels): Promise<VerifySummary> {
    const { manifest } = file;
    const installed = await installSchemaRelease(ctx, file);
    const summary: VerifySummary = {
        kind: 'schema',
        name: manifest.name,
        version: manifest.version,
        release: manifest.release,
        parents: [...manifest.parents],
        signer: installed.signer,
        schemas: [await summarizeSchema(ctx, file.objects[0]!, labels)],
        catalog: { id: '' as B64Hash, releases: 0, declares: 0 },
    };
    if (manifest.note !== undefined) summary.note = manifest.note;
    return summary;
}

// A verify report as text lines, for command-line tools.
export function formatVerifyReport(report: VerifyReport, options: ReportOptions = {}): string[] {
    if (!report.ok || report.summary === undefined) return report.problems.map((p) => `problem: ${p}`);
    const s = report.summary;
    // A release's name is under the key that signed it: a schema's signer, a catalog's author.
    const key = s.kind === 'schema' ? s.signer : s.catalog.author;
    const lines = [
        `release  ${key !== undefined ? shownName({ key, path: s.name }, options.labels) : s.name} ${s.version} #${s.release} (tag ${releaseTag(s.release)})`,
        `parents  ${s.parents.length === 0 ? '(genesis)' : s.parents.map((p) => `#${p}`).join(', ')}`,
    ];
    if (s.note !== undefined) lines.push(`note     ${s.note}`);
    if (s.signer !== undefined) lines.push(`signer   #${s.signer}`);
    const count = (n: number, one: string, many: string) => `${n} ${n === 1 ? one : many}`;
    if (s.kind !== 'schema') {
        lines.push(`catalog  #${s.catalog.id} by #${s.catalog.author}: ${count(s.catalog.releases, 'release', 'releases')}, ${count(s.catalog.declares, 'declare', 'declares')}`);
    }
    for (const schema of s.schemas) {
        lines.push(`schema   ${schema.line} #${schema.id}: ${count(schema.entries, 'entry', 'entries')} beyond the create`);
    }
    lines.push('ok');
    return lines;
}
