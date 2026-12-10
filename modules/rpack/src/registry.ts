// The .rpack registry: publishing schema and catalog releases, importing
// schema releases into a catalog repository's imports/ folder, resolving
// catalog releases for rhost, and the index of everything a registry holds.
//
// A name keeps what it was first published as. A catalog name keeps its
// catalog. A schema name keeps its schema and the key that signs its
// releases, which is the signer of its highest release: a release of another
// schema, or one signed by another key, is refused. `--force` takes it, which
// is how a schema moves to a new key. The index lists both.

import type { B64Hash } from "@hhs3/crypto";
import { compareSemver, isValidSchemaName, isValidSemver, type MigrationRule } from "@hhs3/rdb";
import { parseScript, renderIdent, renderLiteral } from "@hhs3/rdb_lang";

import {
    isSchemaReleaseFile, parseAnyReleaseFile, parseSchemaReleaseFile, releaseFileName, releaseName, releaseTag, serializeReleaseFile,
    type AnyReleaseFile, type ReleaseFile, type SchemaReleaseFile,
} from "./format.js";
import {
    CONFIG_FILE, IMPORTS_DIR, RELEASES_DIR, SOURCE_FILE, folderVersion, formatRpackConfig, parseRpackConfig, workPath,
    type RegistryReader, type RpackConfig, type RpackKind, type RpackProject,
} from "./project.js";
import { Released } from "./released.js";
import { maximalImportedVersions } from "./source.js";
import { verifyRelease } from "./verify.js";

export function registryPath(name: string): string {
    if (!isValidSchemaName(name)) {
        throw new Error(`invalid package name '${name}'`);
    }
    return name.split(':').join('/');
}

type StoredEntry = {
    path: string;
    fileName: string;
    text: string;
    file: AnyReleaseFile;
    releaseName: string;
};

async function readDirectoryReleases(project: RegistryReader, dir: string): Promise<StoredEntry[]> {
    const names = (await project.list(dir)).filter((n) => n.endsWith('.rpack')).sort();
    const out: StoredEntry[] = [];
    for (const fileName of names) {
        const path = `${dir}/${fileName}`;
        const text = await project.read(path);
        if (text === undefined) continue;
        const file = parseAnyReleaseFile(text);
        const m = file.manifest;
        out.push({
            path,
            fileName,
            text,
            file,
            releaseName: releaseName(m.name, m.version, m.release),
        });
    }
    return out;
}

// Who signed a schema release, with its file verified.
async function signerOf(path: string, file: SchemaReleaseFile): Promise<string> {
    const report = await verifyRelease(file);
    if (!report.ok) throw new Error(`${path} failed verification: ${report.problems.join('; ')}`);
    return report.summary!.signer!;
}

// The highest release among `entries`: by version, then by hash.
function highestOf(entries: StoredEntry[]): StoredEntry | undefined {
    return [...entries].sort((a, b) =>
        compareSemver(a.file.manifest.version, b.file.manifest.version)
        || (a.file.manifest.release < b.file.manifest.release ? -1 : a.file.manifest.release > b.file.manifest.release ? 1 : 0)).pop();
}

function matchSelector(entries: StoredEntry[], pkgName: string, selector: string): StoredEntry {
    let text = selector.endsWith('.rpack') ? selector.slice(0, -'.rpack'.length) : selector;
    const slash = text.lastIndexOf('/');
    if (slash !== -1) text = text.slice(slash + 1);
    if (text.startsWith('#')) {
        const prefix = text.slice(1);
        const matches = entries.filter((e) => e.file.manifest.release.startsWith(prefix));
        if (matches.length === 1) return matches[0];
        if (matches.length === 0) throw new Error(`no release of '${pkgName}' matches '${selector}'`);
        throw new Error(`'${selector}' matches several releases of '${pkgName}'`);
    }
    const sanitizedPrefix = `${pkgName.replace(/:/g, '_')}-`;
    if (text.startsWith(sanitizedPrefix)) text = text.slice(sanitizedPrefix.length);
    else if (text.startsWith(`${pkgName}-`)) text = text.slice(pkgName.length + 1);

    const dash = text.indexOf('-');
    const wantedVer = dash === -1 ? text : text.slice(0, dash);
    const tagPrefix = dash === -1 ? '' : text.slice(dash + 1);
    const matches = entries.filter((e) =>
        e.file.manifest.version === wantedVer
        && releaseTag(e.file.manifest.release).startsWith(tagPrefix));
    if (matches.length === 1) return matches[0];
    if (matches.length === 0) throw new Error(`no release of '${pkgName}' matches '${selector}'`);
    throw new Error(`'${selector}' matches several releases of '${pkgName}': ${matches.map((m) => `${m.file.manifest.version}-${releaseTag(m.file.manifest.release)}`).join(', ')}; add the tag`);
}

function pickHighestVersion(entries: StoredEntry[], pkgName: string): StoredEntry {
    const sorted = [...entries].sort((a, b) =>
        compareSemver(a.file.manifest.version, b.file.manifest.version)
        || (a.file.manifest.release < b.file.manifest.release ? -1 : a.file.manifest.release > b.file.manifest.release ? 1 : 0));
    const highest = sorted[sorted.length - 1]!;
    const sameHighest = sorted.filter((e) => e.file.manifest.version === highest.file.manifest.version);
    if (sameHighest.length > 1) {
        throw new Error(`several releases of '${pkgName}' have version ${highest.file.manifest.version}: ${sameHighest.map((m) => `${m.file.manifest.version}-${releaseTag(m.file.manifest.release)}`).join(', ')}; specify the version-tag`);
    }
    return highest;
}

export type RegistryOptions = {
    // Replace what the registry, or the catalog's lock, already holds.
    force?: boolean;
};

// The object a release is of: the catalog, or the schema.
function objectIdOf(file: AnyReleaseFile): B64Hash {
    return isSchemaReleaseFile(file) ? file.manifest.schema : file.manifest.catalog;
}

// Publishes one or all released versions of `project` into `registry`. Files
// already there stand in the way when they are of another catalog or schema
// under the name (a re-released first release starts one), or hold a version
// being published at another hash. A schema release also stands refused when
// it is signed by another key than the name's. All of that is refused, naming
// what is in the way, unless `force`: then the new files are written and the
// ones in the way are removed, in that order, so the registry never lacks a
// version it had. A name's signer is the signer of its highest release, so a
// higher version published with `force` moves the name to its key. The
// registry's index is rewritten last.
export async function publishToRegistry(
    project: RpackProject,
    registry: RpackProject,
    selector?: string,
    options: RegistryOptions = {},
): Promise<string[]> {
    const configText = await project.read(CONFIG_FILE);
    if (configText === undefined) {
        throw new Error(`There is no ${CONFIG_FILE} here; start a repository with rpack init`);
    }
    const config = parseRpackConfig(configText);
    const stored = await readDirectoryReleases(project, RELEASES_DIR);
    if (stored.length === 0) {
        throw new Error(`No releases in ${RELEASES_DIR}/ to publish`);
    }

    let toPublish: StoredEntry[];
    if (selector !== undefined) {
        toPublish = [matchSelector(stored, config.name, selector)];
    } else {
        const releasedNames = new Set(config.released.values());
        toPublish = stored.filter((s) => releasedNames.has(s.releaseName));
        if (toPublish.length === 0) toPublish = stored;
    }

    const expectedKind = config.kind === 'schema' ? 'schema' : 'catalog';
    for (const entry of toPublish) {
        const entryKind = isSchemaReleaseFile(entry.file) ? 'schema' : 'catalog';
        if (entryKind !== expectedKind) {
            throw new Error(`${entry.path} is a ${entryKind} release, but ${CONFIG_FILE} is a ${expectedKind} repository`);
        }
        const report = await verifyRelease(entry.file);
        if (!report.ok) {
            throw new Error(`${entry.path} failed verification: ${report.problems.join('; ')}`);
        }
    }

    const regDir = registryPath(config.name);
    const existing = await readDirectoryReleases(registry, regDir);
    for (const ex of existing) {
        const exKind = isSchemaReleaseFile(ex.file) ? 'schema' : 'catalog';
        if (exKind !== expectedKind) {
            throw new Error(`'${config.name}' in the registry is a ${exKind}, not a ${expectedKind}`);
        }
    }

    const objectId = objectIdOf(toPublish[0].file);
    const strangers = existing.filter((ex) => objectIdOf(ex.file) !== objectId);
    const clashes = existing.filter((ex) => !strangers.includes(ex)
        && toPublish.some((e) => e.file.manifest.version === ex.file.manifest.version && e.file.manifest.release !== ex.file.manifest.release));
    const paths = (entries: StoredEntry[]) => entries.map((e) => e.path).join(', ');
    if (options.force !== true) {
        if (strangers.length > 0) {
            throw new Error(`'${config.name}' in the registry is another ${expectedKind} (#${objectIdOf(strangers[0].file).slice(0, 8)}, not #${objectId.slice(0, 8)}), `
                + `in ${paths(strangers)}: rpack publish --force replaces ${strangers.length === 1 ? 'it' : 'them'}`);
        }
        if (clashes.length > 0) {
            const one = clashes.length === 1;
            throw new Error(`'${config.name}' ${clashes.map((e) => e.file.manifest.version).join(' and ')} ${one ? 'is' : 'are'} already in the registry `
                + `with a different hash (${paths(clashes)}): rpack publish --force replaces ${one ? 'it' : 'them'}`);
        }
    }

    // A schema name keeps the key that signs its releases: the signer of the
    // highest release the registry holds of it. The releases it does not hold
    // yet are checked against that key.
    let signerBefore: string | undefined;
    if (expectedKind === 'schema') {
        const kept = existing.filter((ex) => !strangers.includes(ex));
        const highest = highestOf(kept);
        signerBefore = highest === undefined ? undefined : await signerOf(highest.path, highest.file as SchemaReleaseFile);
        const held = new Set(kept.map((ex) => ex.file.manifest.release));
        for (const entry of toPublish) {
            if (signerBefore === undefined || held.has(entry.file.manifest.release)) continue;
            const signer = await signerOf(entry.path, entry.file as SchemaReleaseFile);
            if (signer !== signerBefore && options.force !== true) {
                throw new Error(`'${config.name}' in the registry is signed by #${signerBefore.slice(0, 8)}, and ${entry.file.manifest.version} `
                    + `is signed by #${signer.slice(0, 8)}: rpack publish --force takes the new signer`);
            }
        }
    }

    const lines: string[] = [];
    const written = new Set<string>();
    for (const entry of toPublish) {
        const m = entry.file.manifest;
        const outName = releaseFileName(m.name, m.version, m.release);
        const dest = `${regDir}/${outName}`;
        await registry.write(dest, serializeReleaseFile(entry.file));
        written.add(dest);
        lines.push(`published ${entry.releaseName} to ${dest}`);
    }
    const removed = [...strangers, ...clashes].filter((old) => !written.has(old.path));
    for (const old of removed) {
        await registry.remove(old.path);
        lines.push(`removed ${old.path} from the registry`);
    }
    const indexed = await writeRegistryIndex(registry);
    if (indexed.changed) lines.push(`updated ${REGISTRY_INDEX_FILE}`);
    for (const warning of indexed.warnings) lines.push(`Warning: ${warning}`);
    const signerNow = indexed.index.packages[config.name]?.signer;
    if (signerBefore !== undefined && signerNow !== undefined && signerNow !== signerBefore) {
        lines.push(`'${config.name}' in the registry is now signed by #${signerNow.slice(0, 8)}`);
    }
    if (removed.length > 0) {
        const one = removed.length === 1;
        lines.push('', `Warning: copies of the removed ${one ? 'file' : 'files'} that were already taken are not replaced.`);
        if (expectedKind === 'schema') {
            lines.push(`  A catalog that imported ${one ? 'it' : 'one'} keeps it until rpack import --force.`);
        } else {
            if (strangers.length > 0) lines.push("  Hosts of the removed catalog take none of the new one's releases.");
            if (clashes.length > 0) lines.push(`  A host that has ${one ? 'the removed release' : 'a removed release'} holds it next to the new one.`);
        }
    }
    return lines;
}

// The registry's index: every package and release in it, in one file at its
// root. A folder can be listed and a URL can't, so the index is what lets a
// registry be read over HTTP (see HttpRegistry). It is made from the release
// files and never the other way around: a reader still checks each file it
// takes.
export const REGISTRY_INDEX_FILE = 'index.json';
// 2: a schema package says which schema it is, and who signs it.
export const REGISTRY_INDEX_FORMAT = 2;

export type RegistryIndexRelease = {
    version: string;
    release: B64Hash;
    parents: B64Hash[];
    // The release file, relative to the registry. Always where the name,
    // version and hash place it: <name as folders>/<name>-<version>-<tag>.rpack.
    file: string;
    note?: string;
    // The tables of a schema at this release.
    tables?: string[];
    // The schemas a catalog release carries.
    schemas?: string[];
};

export type RegistryIndexPackage = {
    kind: RpackKind;
    // A catalog's id. Every release listed is of this catalog.
    catalog?: B64Hash;
    // A schema's id, and the key that signs its releases: the signer of the
    // highest one. Every release listed is of this schema.
    schema?: B64Hash;
    signer?: string;
    // By version, then by hash.
    releases: RegistryIndexRelease[];
};

export type RegistryIndex = {
    format: number;
    packages: { [name: string]: RegistryIndexPackage };
};

const NAME_SEGMENT = /^[a-zA-Z_][a-zA-Z0-9_]*$/;
// A valid name segment that is never a package folder.
const NOT_PACKAGES = new Set(['node_modules']);

function compareReleases(a: RegistryIndexRelease, b: RegistryIndexRelease): number {
    return compareSemver(a.version, b.version) || (a.release < b.release ? -1 : a.release > b.release ? 1 : 0);
}

// The tables of a schema at a release: the create's, then the tables the
// entries of the file add, drop and restore, in the file's order. A release
// file holds the entries at or below its release, each after the ones it is
// written on. This reads the file alone and resolves nothing: where two lines
// of the schema disagree, or an entry has a base, the installed schema decides.
function schemaTablesAt(file: SchemaReleaseFile): string[] {
    const object = file.objects[0];
    if (object === undefined) return [];
    const tables: string[] = [];
    const add = (name: unknown) => { if (typeof name === 'string' && !tables.includes(name)) tables.push(name); };
    for (const table of (object.create['tables'] ?? []) as { name?: unknown }[]) add(table.name);
    for (const entry of object.entries) {
        for (const rule of ((entry.payload as { migration?: MigrationRule[] }).migration ?? [])) {
            if (rule.rule === 'add-table') add(rule.def.name);
            if (rule.rule === 'restore-table') add(rule.table);
            if (rule.rule === 'drop-table' && tables.includes(rule.table)) tables.splice(tables.indexOf(rule.table), 1);
        }
    }
    return tables;
}

// Who a schema release file says signed its release. Read from the file, not
// verified: the index decides nothing, and a reader checks each file it takes.
function statedSigner(file: SchemaReleaseFile): string | undefined {
    const object = file.objects[0];
    const released = file.manifest.release === object?.id ? object.create : object?.entries.find((e) => e.hash === file.manifest.release)?.payload;
    const author = (released as { author?: unknown } | undefined)?.author;
    return typeof author === 'string' ? author : undefined;
}

function indexEntry(file: AnyReleaseFile, path: string): RegistryIndexRelease {
    const m = file.manifest;
    const entry: RegistryIndexRelease = { version: m.version, release: m.release, parents: [...m.parents], file: path };
    if (m.note !== undefined) entry.note = m.note;
    if (isSchemaReleaseFile(file)) {
        entry.tables = schemaTablesAt(file);
    } else {
        entry.schemas = file.objects
            .filter((object) => object.id !== file.manifest.catalog)
            .map((object) => object.create['name'])
            .filter((name): name is string => typeof name === 'string')
            .sort();
    }
    return entry;
}

// Reads every release file in `registry` and lists it by package. A file is
// listed only where its manifest places it; one that doesn't parse, sits
// elsewhere, or is of another kind, catalog or schema than the package's other
// files is left out, with a warning. A schema package also says who signs it:
// the signer of its highest release. The result depends only on the files:
// the same registry gives the same index.
export async function buildRegistryIndex(
    registry: RegistryReader,
): Promise<{ index: RegistryIndex; warnings: string[] }> {
    const found = new Map<string, RegistryIndexPackage>();
    // Who each schema release says signed it.
    const signers = new Map<RegistryIndexRelease, string | undefined>();
    const warnings: string[] = [];

    const visit = async (dir: string): Promise<void> => {
        const names = [...await registry.list(dir)].sort();
        for (const name of names) {
            const path = dir === '' ? name : `${dir}/${name}`;
            if (!name.endsWith('.rpack')) {
                if (NAME_SEGMENT.test(name) && !NOT_PACKAGES.has(name)) await visit(path);
                continue;
            }
            const text = await registry.read(path);
            if (text === undefined) continue;
            let file: AnyReleaseFile;
            try {
                file = parseAnyReleaseFile(text);
            } catch (err) {
                warnings.push(`${path} is not a release file (${err instanceof Error ? err.message : String(err)})`);
                continue;
            }
            const m = file.manifest;
            const expected = isValidSchemaName(m.name)
                ? `${registryPath(m.name)}/${releaseFileName(m.name, m.version, m.release)}`
                : undefined;
            if (expected !== path) {
                warnings.push(`${path} holds ${m.name} ${m.version}, which belongs at ${expected ?? 'no path: its name is not valid'}`);
                continue;
            }
            const kind: RpackKind = isSchemaReleaseFile(file) ? 'schema' : 'catalog';
            const id = objectIdOf(file);
            let pkg = found.get(m.name);
            if (pkg === undefined) {
                pkg = { kind, ...(kind === 'schema' ? { schema: id } : { catalog: id }), releases: [] };
                found.set(m.name, pkg);
            } else if (pkg.kind !== kind) {
                warnings.push(`${path} is a ${kind} release, but '${m.name}' is a ${pkg.kind}`);
                continue;
            } else if ((pkg.schema ?? pkg.catalog) !== id) {
                warnings.push(`${path} is of another ${kind} (#${id.slice(0, 8)}) than the other releases of '${m.name}' (#${(pkg.schema ?? pkg.catalog)!.slice(0, 8)})`);
                continue;
            }
            const entry = indexEntry(file, path);
            pkg.releases.push(entry);
            if (isSchemaReleaseFile(file)) signers.set(entry, statedSigner(file));
        }
    };
    await visit('');

    const packages: { [name: string]: RegistryIndexPackage } = {};
    for (const name of [...found.keys()].sort()) {
        const pkg = found.get(name)!;
        pkg.releases.sort(compareReleases);
        const signer = pkg.kind === 'schema' ? signers.get(pkg.releases[pkg.releases.length - 1]!) : undefined;
        if (signer !== undefined) pkg.signer = signer;
        packages[name] = pkg;
    }
    return { index: { format: REGISTRY_INDEX_FORMAT, packages }, warnings };
}

// The index as text: two-space JSON with a fixed key order and a trailing
// newline, so an unchanged registry gives the same bytes.
export function formatRegistryIndex(index: RegistryIndex): string {
    const packages: { [name: string]: unknown } = {};
    for (const name of Object.keys(index.packages).sort()) {
        const pkg = index.packages[name];
        packages[name] = {
            kind: pkg.kind,
            ...(pkg.catalog !== undefined ? { catalog: pkg.catalog } : {}),
            ...(pkg.schema !== undefined ? { schema: pkg.schema } : {}),
            ...(pkg.signer !== undefined ? { signer: pkg.signer } : {}),
            releases: [...pkg.releases].sort(compareReleases).map((r) => ({
                version: r.version,
                release: r.release,
                parents: r.parents,
                file: r.file,
                ...(r.note !== undefined ? { note: r.note } : {}),
                ...(r.tables !== undefined ? { tables: r.tables } : {}),
                ...(r.schemas !== undefined ? { schemas: r.schemas } : {}),
            })),
        };
    }
    return JSON.stringify({ format: index.format, packages }, null, 2) + '\n';
}

function isStringArray(value: unknown): value is string[] {
    return Array.isArray(value) && value.every((item) => typeof item === 'string');
}

function isPlainObject(value: unknown): value is { [key: string]: unknown } {
    return typeof value === 'object' && value !== null && !Array.isArray(value);
}

// Reads an index, refusing one that is malformed. Each `file` has to be the
// path its package, version and hash give, so an index can't send a reader
// anywhere else.
export function parseRegistryIndex(text: string): RegistryIndex {
    let value: unknown;
    try {
        value = JSON.parse(text);
    } catch (err) {
        throw new Error(`not a registry index: not valid JSON (${err instanceof Error ? err.message : String(err)})`);
    }
    if (!isPlainObject(value) || !isPlainObject(value['packages'])) throw new Error('not a registry index: it has no packages');
    if (value['format'] !== REGISTRY_INDEX_FORMAT) throw new Error(`unsupported registry index format ${JSON.stringify(value['format'])}`);

    const packages: { [name: string]: RegistryIndexPackage } = {};
    for (const [name, pkg] of Object.entries(value['packages'])) {
        if (!isValidSchemaName(name)) throw new Error(`registry index: invalid package name '${name}'`);
        if (!isPlainObject(pkg) || (pkg['kind'] !== 'schema' && pkg['kind'] !== 'catalog') || !Array.isArray(pkg['releases'])) {
            throw new Error(`registry index: package '${name}' is malformed`);
        }
        const kind: RpackKind = pkg['kind'];
        const catalog = pkg['catalog'];
        const schema = pkg['schema'];
        const signer = pkg['signer'];
        // a catalog names its catalog, and a schema its schema and, when a release says so, its signer
        if (kind === 'catalog'
            ? typeof catalog !== 'string' || schema !== undefined || signer !== undefined
            : catalog !== undefined || typeof schema !== 'string' || (signer !== undefined && typeof signer !== 'string')) {
            throw new Error(`registry index: package '${name}' is malformed`);
        }
        const releases: RegistryIndexRelease[] = [];
        for (const r of pkg['releases'] as unknown[]) {
            if (!isPlainObject(r) || typeof r['version'] !== 'string' || !isValidSemver(r['version']) || typeof r['release'] !== 'string'
                || !isStringArray(r['parents']) || typeof r['file'] !== 'string'
                || (r['note'] !== undefined && typeof r['note'] !== 'string')
                || (r['tables'] !== undefined && !isStringArray(r['tables']))
                || (r['schemas'] !== undefined && !isStringArray(r['schemas']))) {
                throw new Error(`registry index: a release of '${name}' is malformed`);
            }
            let expected: string;
            try {
                expected = `${registryPath(name)}/${releaseFileName(name, r['version'], r['release'])}`;
            } catch {
                throw new Error(`registry index: a release of '${name}' is malformed`);
            }
            if (r['file'] !== expected) {
                throw new Error(`registry index: ${name} ${r['version']} names the file '${r['file']}', not ${expected}`);
            }
            releases.push({
                version: r['version'],
                release: r['release'],
                parents: r['parents'],
                file: r['file'],
                ...(r['note'] !== undefined ? { note: r['note'] as string } : {}),
                ...(r['tables'] !== undefined ? { tables: r['tables'] as string[] } : {}),
                ...(r['schemas'] !== undefined ? { schemas: r['schemas'] as string[] } : {}),
            });
        }
        packages[name] = {
            kind,
            ...(typeof catalog === 'string' ? { catalog } : {}),
            ...(typeof schema === 'string' ? { schema } : {}),
            ...(typeof signer === 'string' ? { signer } : {}),
            releases,
        };
    }
    return { format: REGISTRY_INDEX_FORMAT, packages };
}

// Builds the index of `registry` and writes it at its root, unless the one
// there already says the same.
export async function writeRegistryIndex(
    registry: RpackProject,
): Promise<{ index: RegistryIndex; warnings: string[]; changed: boolean }> {
    const { index, warnings } = await buildRegistryIndex(registry);
    const text = formatRegistryIndex(index);
    const changed = (await registry.read(REGISTRY_INDEX_FILE)) !== text;
    if (changed) await registry.write(REGISTRY_INDEX_FILE, text);
    return { index, warnings, changed };
}

// Imports a schema release from `registry` into `project`'s `imports/`: the
// file is verified, which checks every signature in it, and copied, and
// `rpack.json` locks the schema's id, its signer and the released entry. Then
// `IMPORT SCHEMA` is inserted or updated in
// `work/<folderName>/target-catalog.sql`.
//
// Refused unless `force`: a name already locked to another schema or another
// signer, and a version locked at another entry (a re-released schema). With
// `force` the lock takes the new one. Another schema replaces every version
// of the old one, whose copies are removed.
export async function importSchemaFromRegistry(
    project: RpackProject,
    registry: RegistryReader,
    folderName: string,
    schemaName: string,
    versionSelector?: string,
    options: RegistryOptions = {},
): Promise<{ file: SchemaReleaseFile; lines: string[] }> {
    const configText = await project.read(CONFIG_FILE);
    if (configText === undefined) {
        throw new Error(`There is no ${CONFIG_FILE} here; start a catalog repository with rpack init`);
    }
    const config = parseRpackConfig(configText);
    if (config.kind === 'schema') {
        throw new Error('rpack import runs in a catalog repository, not a schema repository');
    }
    if (folderVersion(folderName) === undefined) {
        throw new Error(`${workPath(folderName)}/ is not a version folder`);
    }
    const sourcePath = workPath(folderName, SOURCE_FILE);
    const sourceText = await project.read(sourcePath);
    if (sourceText === undefined) {
        throw new Error(`There is no ${sourcePath}; start ${workPath(folderName)}/ with rpack new`);
    }

    const regDir = registryPath(schemaName);
    const entries = await readDirectoryReleases(registry, regDir);
    if (entries.length === 0) {
        throw new Error(`schema '${schemaName}' is not in the registry`);
    }
    for (const entry of entries) {
        if (!isSchemaReleaseFile(entry.file)) {
            throw new Error(`'${schemaName}' is a catalog, not a schema`);
        }
    }

    const chosen = versionSelector !== undefined
        ? matchSelector(entries, schemaName, versionSelector)
        : pickHighestVersion(entries, schemaName);
    const schemaFile = chosen.file as SchemaReleaseFile;
    const report = await verifyRelease(schemaFile);
    if (!report.ok) {
        throw new Error(`schema '${schemaName}' ${schemaFile.manifest.version} in the registry is invalid: ${report.problems.join('; ')}`);
    }
    const signer = report.summary!.signer!;

    // The lock is checked before anything is written, so a refused import
    // leaves imports/ as it was.
    const { name, version, release, schema } = schemaFile.manifest;
    const lock = config.imports?.[schemaName];
    const anotherSchema = lock !== undefined && lock.schema !== schema;
    const anotherSigner = lock !== undefined && !anotherSchema && lock.signer !== signer;
    if ((anotherSchema || anotherSigner) && options.force !== true) {
        throw new Error(`${CONFIG_FILE} holds ${schemaName} to schema #${lock!.schema.slice(0, 8)} signed by #${lock!.signer.slice(0, 8)}, `
            + `and ${version} in the registry is ${anotherSchema ? `another schema (#${schema.slice(0, 8)})` : `signed by #${signer.slice(0, 8)}`}: `
            + `rpack import --force takes it`);
    }
    const lockedEntry = anotherSchema ? undefined : lock?.versions[version];
    const lockedPath = lockedEntry !== undefined && lockedEntry !== release
        ? `${IMPORTS_DIR}/${releaseFileName(name, version, lockedEntry)}`
        : undefined;
    if (lockedPath !== undefined && options.force !== true) {
        throw new Error(`${CONFIG_FILE} already locks ${schemaName} ${version} at #${releaseTag(lockedEntry!)}, not #${releaseTag(release)}: `
            + `rpack import --force replaces the lock and ${lockedPath}`);
    }
    // Another schema under the name: none of the old one's versions go with it.
    const dropped = anotherSchema
        ? Object.entries(lock!.versions).map(([v, hash]) => `${IMPORTS_DIR}/${releaseFileName(name, v, hash)}`)
        : [];

    const importFileName = releaseFileName(name, version, release);
    const importPath = `${IMPORTS_DIR}/${importFileName}`;
    await project.write(importPath, serializeReleaseFile(schemaFile));

    if (config.imports === undefined) config.imports = {};
    config.imports[schemaName] = { schema, signer, versions: { ...(anotherSchema ? {} : lock?.versions), [version]: release } };
    await project.write(CONFIG_FILE, formatRpackConfig(config));
    for (const path of [...dropped, ...(lockedPath !== undefined ? [lockedPath] : [])]) {
        if (path !== importPath) await project.remove(path);
    }

    const updatedSource = await rewriteImportStatement(project, config, sourceText, schemaName, schemaFile);
    if (updatedSource !== sourceText) {
        await project.write(sourcePath, updatedSource);
    }

    const lines = [`imported ${schemaName} ${version} (${releaseTag(release)}) into ${importPath} and ${sourcePath}`];
    if (anotherSchema) {
        lines.push(`${schemaName} is now schema #${schema.slice(0, 8)}, signed by #${signer.slice(0, 8)}; removed ${dropped.join(', ')}`);
        lines.push(`Warning: the releases of ${config.name} hold the old schema. A release cannot replace a schema: this one starts under the new one only in a new catalog.`);
    } else if (anotherSigner) {
        lines.push(`${schemaName} is now signed by #${signer.slice(0, 8)}, not #${lock!.signer.slice(0, 8)}`);
    }
    if (lockedPath !== undefined) {
        lines.push(`replaced the lock at #${releaseTag(lockedEntry!)} and removed ${lockedPath}`, '');
        lines.push(...await staleImports(project, config, schemaFile));
        lines.push(`Warning: a release of ${config.name} made on the old ${schemaName} ${version} has to be re-released (rpack release --force), then published with --force.`);
    }
    return { file: schemaFile, lines };
}

// The version of every entry a schema release file holds, and the entry.
function versionsIn(file: SchemaReleaseFile): Map<string, B64Hash> {
    const object = file.objects[0]!;
    const versions = new Map<string, B64Hash>([[String(object.create['version']), object.id]]);
    for (const entry of object.entries) versions.set(String((entry.payload as { version?: unknown }).version), entry.hash);
    return versions;
}

// The other locked copies of a schema that were made on another history than
// `file`: they hold another entry for a version `file` has too. A warning each.
async function staleImports(project: RpackProject, config: RpackConfig, file: SchemaReleaseFile): Promise<string[]> {
    const { name, version } = file.manifest;
    const mine = versionsIn(file);
    const lines: string[] = [];
    for (const [other, hash] of Object.entries(config.imports?.[name]?.versions ?? {})) {
        if (other === version) continue;
        const path = `${IMPORTS_DIR}/${releaseFileName(name, other, hash)}`;
        const text = await project.read(path);
        if (text === undefined) continue;
        const differs = [...versionsIn(parseSchemaReleaseFile(text))].filter(([v, h]) => mine.has(v) && mine.get(v) !== h).map(([v]) => v);
        if (differs.length > 0) {
            lines.push(`Warning: ${path} was made on another ${differs.join(' and ')}: rpack import --force ${name} ${other} takes its new release.`);
        }
    }
    return lines;
}

async function rewriteImportStatement(
    project: RpackProject,
    config: RpackConfig,
    text: string,
    schemaName: string,
    file: SchemaReleaseFile,
): Promise<string> {
    const parsed = parseScript(text, { catalogVersionOptional: true });
    const existing = parsed.ok
        ? parsed.value.statements.flatMap((stmt) => stmt.kind === 'import-schema' && stmt.name === schemaName ? stmt.versions : [])
        : [];
    const versions = [...new Set([...existing, file.manifest.version])];
    const packs = [file];
    for (const version of existing) {
        if (version === file.manifest.version) continue;
        const hash = config.imports?.[schemaName]?.versions[version];
        if (hash === undefined) continue;
        const locked = await project.read(`${IMPORTS_DIR}/${releaseFileName(file.manifest.name, version, hash)}`);
        if (locked === undefined) continue;
        packs.push(parseSchemaReleaseFile(locked));
    }
    return upsertImportStatement(text, schemaName, maximalImportedVersions(packs, versions));
}

function upsertImportStatement(text: string, schemaName: string, versions: string[]): string {
    const listed = `VERSION ${versions.map((v) => renderLiteral(v)).join(', ')}`;
    const stmtText = `IMPORT SCHEMA ${renderIdent(schemaName)} ${listed};`;
    const parsed = parseScript(text, { catalogVersionOptional: true });
    if (parsed.ok) {
        for (const stmt of parsed.value.statements) {
            if (stmt.kind === 'import-schema' && stmt.name === schemaName) {
                return text.slice(0, stmt.versionsSpan.start) + listed + text.slice(stmt.versionsSpan.end);
            }
        }
        const firstSchemaOrCatalog = parsed.value.statements.find(
            (s) => s.kind === 'import-schema' || s.kind === 'create-schema' || s.kind === 'create-catalog',
        );
        if (firstSchemaOrCatalog !== undefined) {
            const lineStart = text.lastIndexOf('\n', firstSchemaOrCatalog.span.start - 1) + 1;
            return text.slice(0, lineStart) + `${stmtText}\n\n` + text.slice(lineStart);
        }
    }
    return `${stmtText}\n\n${text}`;
}

// Reads `imports/*.rpack` in a catalog repository, indexed by manifest (`name`
// and `name@version`), and verifies every entry against `config.imports`.
export async function readLockedImports(
    project: RpackProject,
    config: RpackConfig,
): Promise<Map<string, SchemaReleaseFile>> {
    const out = new Map<string, SchemaReleaseFile>();
    const names = (await project.list(IMPORTS_DIR)).filter((n) => n.endsWith('.rpack')).sort();
    const bySchema = new Map<string, SchemaReleaseFile[]>();

    for (const fileName of names) {
        const path = `${IMPORTS_DIR}/${fileName}`;
        const text = await project.read(path);
        if (text === undefined) continue;
        const file = parseSchemaReleaseFile(text);
        const { name, version, release } = file.manifest;
        const lock = config.imports?.[name];
        const lockedHash = lock?.versions[version];
        if (lock === undefined || lockedHash === undefined) {
            throw new Error(`${path}: ${name} ${version} is not locked in ${CONFIG_FILE}'s imports`);
        }
        if (lockedHash !== release) {
            throw new Error(`${path}: entry #${releaseTag(release)} does not match ${CONFIG_FILE}'s lock #${releaseTag(lockedHash)} for ${name} ${version}`);
        }
        if (lock.schema !== file.manifest.schema) {
            throw new Error(`${path}: it is a release of schema #${file.manifest.schema.slice(0, 8)}, and ${CONFIG_FILE} holds ${name} to #${lock.schema.slice(0, 8)}`);
        }
        const report = await verifyRelease(file);
        if (!report.ok) {
            throw new Error(`${path}: ${report.problems.join('; ')}`);
        }
        // A catalog names a schema one way: by the name it was created with.
        const created = report.summary!.schemas[0]!.name;
        if (created !== name) {
            throw new Error(`${path}: ${name} is a fork of ${created} released under a name of its own, which a catalog cannot import yet`);
        }
        out.set(`${name}@${version}`, file);
        const list = bySchema.get(name) ?? [];
        list.push(file);
        bySchema.set(name, list);
    }

    for (const [name, list] of bySchema) {
        const sorted = [...list].sort((a, b) => compareSemver(a.manifest.version, b.manifest.version));
        out.set(name, sorted[sorted.length - 1]!);
    }

    for (const [schema, lock] of Object.entries(config.imports ?? {})) {
        for (const [ver, expectedHash] of Object.entries(lock.versions)) {
            const loaded = out.get(`${schema}@${ver}`);
            if (loaded === undefined) {
                throw new Error(`${CONFIG_FILE} locks ${schema} ${ver} (#${releaseTag(expectedHash)}), which is missing from ${IMPORTS_DIR}/`);
            }
        }
    }

    return out;
}

export type ResolvedRegistryCatalog = {
    file: ReleaseFile;
    fileName: string;
    text: string;
};

// Resolves a catalog release in `registry` by name (and optional `version`
// selector). When `catalogId` and `afterRelease` are given (`rhost update --pull`),
// only releases of `catalogId` that strictly descend from `afterRelease` are
// considered, returning `undefined` when the registry has no newer descendant.
export async function resolveCatalogInRegistry(
    registry: RegistryReader,
    catalogName: string,
    options: { version?: string; catalogId?: B64Hash; afterRelease?: B64Hash; maxMajor?: number } = {},
): Promise<ResolvedRegistryCatalog | undefined> {
    const regDir = registryPath(catalogName);
    const entries = await readDirectoryReleases(registry, regDir);
    if (entries.length === 0) {
        if (options.afterRelease !== undefined) return undefined;
        throw new Error(`catalog '${catalogName}' is not in the registry`);
    }
    for (const entry of entries) {
        if (isSchemaReleaseFile(entry.file)) {
            throw new Error(`'${catalogName}' is a schema, not a catalog`);
        }
    }

    let candidates = entries;
    if (options.catalogId !== undefined) {
        candidates = candidates.filter((e) => !isSchemaReleaseFile(e.file) && e.file.manifest.catalog === options.catalogId);
    }
    if (options.maxMajor !== undefined) {
        candidates = candidates.filter((e) => {
            const major = Number(e.file.manifest.version.split('.')[0]);
            return Number.isSafeInteger(major) && major <= options.maxMajor!;
        });
    }

    if (options.afterRelease !== undefined) {
        if (candidates.length === 0) return undefined;
        const released = await Released.open(candidates.map((c) => c.file as ReleaseFile), catalogName);
        try {
            if (released.get(options.afterRelease) === undefined) return undefined;
            const descendants = new Set((await released.descendants(options.afterRelease)).map((d) => d.hash));
            candidates = candidates.filter((c) => descendants.has(c.file.manifest.release));
            if (candidates.length === 0) return undefined;
        } finally {
            await released.close();
        }
    }

    const chosen = options.version !== undefined
        ? matchSelector(candidates, catalogName, options.version)
        : pickHighestVersion(candidates, catalogName);
    const file = chosen.file as ReleaseFile;
    const report = await verifyRelease(file);
    if (!report.ok) {
        throw new Error(`catalog '${catalogName}' ${file.manifest.version} in the registry is invalid: ${report.problems.join('; ')}`);
    }
    return {
        file,
        fileName: releaseFileName(file.manifest.name, file.manifest.version, file.manifest.release),
        text: serializeReleaseFile(file),
    };
}
