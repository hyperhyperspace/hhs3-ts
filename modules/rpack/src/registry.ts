// The .rpack registry: publishing schema and catalog releases, importing
// schema releases into a catalog repository's imports/ folder, resolving
// catalog releases for rhost, and the index of everything a registry holds.
//
// A package is a name and the object it is a name of: the key that signs its
// releases, a path, and the id of its schema or catalog. A registry files it
// under all three:
//
//   <key id>/<path>/<object id>/<last segment>-<version>-<tag>.rpack
//
// with both ids in lowercase hex. A key's folder is its id, so there is
// nothing to take and nothing to be first at: publishing cannot collide with
// anyone, and nobody can publish under someone else's name, since a file that
// its folder's key did not sign is not listed. A key and a path may hold more
// than one object (a schema created twice, or forks of two schemas that share
// a path), and each has its folder. A fork is the same path under another
// key, with the id of the schema it forks.
//
// Names for keys are not here, and not in the packs: a registry files
// packages by key id, and whoever reads it shows a key by their own name for
// it (keys.ts), or by the start of its id.

import { base64, type B64Hash, type KeyId } from "@hhs3/crypto";
import { compareSemver, isValidSchemaName, isValidSemver, type MigrationRule } from "@hhs3/rdb";
import { parseScript, renderLiteral, type SourceKeyLabels } from "@hhs3/rdb_lang";

import {
    isSchemaReleaseFile, parseAnyReleaseFile, parseSchemaReleaseFile, releaseName, releaseTag, sanitizedReleasePrefix,
    serializeReleaseFile,
    type AnyReleaseFile, type ReleaseFile, type SchemaReleaseFile,
} from "./format.js";
import { fileStem, keyOf, pathOf, shownName, type Name } from "./names.js";
import {
    CONFIG_FILE, IMPORTS_DIR, PUBLISHERS_FILE, RELEASES_DIR, SCHEMA_SOURCE_FILE, SOURCE_FILE, folderVersion, readRepository, workPath, writeRepository,
    type RegistryReader, type RpackConfig, type RpackKind, type RpackProject,
} from "./project.js";
import { Released } from "./released.js";
import { maximalImportedVersions } from "./source.js";
import { verifyRelease } from "./verify.js";

// An id as a folder name: lowercase hex. Its base64 form has '/' and '+', and
// differs by case alone, which not every file system tells apart.
export function hexOf(id: string): string {
    const raw = new Uint8Array(base64.toArrayBuffer(id));
    return [...raw].map((b) => b.toString(16).padStart(2, '0')).join('');
}

// The id a folder's name stands for: hexOf, backwards. Undefined for a name
// that is not hex.
export function idOfHex(hex: string): string | undefined {
    if (!/^(?:[0-9a-f]{2})+$/.test(hex)) return undefined;
    const raw = new Uint8Array(hex.length / 2);
    for (let i = 0; i < raw.length; i++) raw[i] = parseInt(hex.slice(i * 2, i * 2 + 2), 16);
    return base64.fromArrayBuffer(raw.buffer);
}

// The keys a registry holds packages under: the folders at its root. A name
// that gives its key by the start of its id is looked up among them, so a
// package can be named with no label for its key.
export async function registryKeys(registry: RegistryReader): Promise<KeyId[]> {
    return (await registry.list('')).flatMap((name) => {
        const key = idOfHex(name);
        return key !== undefined && hexOf(key) === name ? [key] : [];
    });
}

// Where a registry files a package.
export type PackageRef = { key: KeyId; path: string; object: B64Hash };

export function nameDir(key: KeyId, path: string): string {
    if (!isValidSchemaName(path)) throw new Error(`invalid package path '${path}'`);
    return `${hexOf(key)}/${path}`;
}

export function packageDir(ref: PackageRef): string {
    return `${nameDir(ref.key, ref.path)}/${hexOf(ref.object)}`;
}

// The file of a release in its package's folder: `chat-1.2.2-91e03d12.rpack`.
export function registryFileName(path: string, version: string, release: B64Hash): string {
    return `${path.slice(path.lastIndexOf('/') + 1)}-${version}-${releaseTag(release)}.rpack`;
}

// A release file in imports/: `mb_comms_chat-1.2.2-91e03d12.rpack` for
// `$mb:comms/chat`, so it has the same name for everyone who builds the
// repository.
export function importFileName(name: string, version: string, release: B64Hash): string {
    return `${fileStem(name)}-${version}-${releaseTag(release)}.rpack`;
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
    // a file's name may stand for its version: in releases/, or in a registry
    const path = entries[0]?.file.manifest.name ?? pkgName;
    for (const prefix of [`${sanitizedReleasePrefix(path)}-`, `${path.slice(path.lastIndexOf('/') + 1)}-`]) {
        if (text.startsWith(prefix) && /^\d/.test(text.slice(prefix.length))) {
            text = text.slice(prefix.length);
            break;
        }
    }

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
        throw new Error(`several releases of '${pkgName}' have version ${highest.file.manifest.version}: ${sameHighest.map((m) => `${m.file.manifest.version}-${releaseTag(m.file.manifest.release)}`).join(', ')}; add the tag`);
    }
    return highest;
}

export type RegistryOptions = {
    // Replace what the registry, or the catalog's lock, already holds.
    force?: boolean;
    // Asks a yes-or-no question of whoever runs the command. An import under a
    // name the repository does not have yet asks before adding it to the
    // repository's publishers. With no one to ask, such an import is refused.
    confirm?: (question: string) => Promise<boolean>;
    // The names whoever runs the command has for keys: what a message shows a
    // key by. A key with none is shown by the start of its id.
    labels?: SourceKeyLabels;
};

// The object a release is of: the catalog, or the schema.
function objectIdOf(file: AnyReleaseFile): B64Hash {
    return isSchemaReleaseFile(file) ? file.manifest.schema : file.manifest.catalog;
}

// Who a release file says signed its release: for a schema, the signer of the
// released entry, and for a catalog, its author. Read from the file, not
// verified: where it matters, verifyRelease is asked.
function statedSigner(file: AnyReleaseFile): string | undefined {
    const object = isSchemaReleaseFile(file) ? file.objects[0] : file.objects[file.objects.length - 1];
    const released = isSchemaReleaseFile(file)
        ? (file.manifest.release === object?.id ? object.create : object?.entries.find((e) => e.hash === file.manifest.release)?.payload)
        : object?.create;
    const author = (released as { author?: unknown } | undefined)?.author;
    return typeof author === 'string' ? author : undefined;
}

// Where a release file belongs in a registry, as the file itself says.
function statedPlace(file: AnyReleaseFile): string | undefined {
    const signer = statedSigner(file);
    const m = file.manifest;
    if (signer === undefined || !isValidSchemaName(m.name)) return undefined;
    try {
        return `${packageDir({ key: signer, path: m.name, object: objectIdOf(file) })}/${registryFileName(m.name, m.version, m.release)}`;
    } catch {
        return undefined;
    }
}

// Who signed a release, with its file verified.
async function verifiedSigner(what: string, file: AnyReleaseFile): Promise<string> {
    const report = await verifyRelease(file);
    if (!report.ok) throw new Error(`${what} failed verification: ${report.problems.join('; ')}`);
    const signer = isSchemaReleaseFile(file) ? report.summary!.signer : report.summary!.catalog.author;
    if (signer === undefined) throw new Error(`${what} does not say who signed its release`);
    return signer;
}

// Publishes one or all released versions of `project` into `registry`, each
// under the key that signed it, its path, and the id of its object. Nothing
// there can be in the way but the same version of the same package at another
// hash, a re-release: that is refused unless `force`, which writes the new file
// and then removes the old one, so the registry never lacks a version it had.
// The registry's index is rewritten last.
export async function publishToRegistry(
    project: RpackProject,
    registry: RpackProject,
    selector?: string,
    options: RegistryOptions = {},
): Promise<string[]> {
    const config = await readRepository(project);
    if (config === undefined) {
        throw new Error(`There is no ${CONFIG_FILE} here; start a repository with rpack init`);
    }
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
    const planned: { entry: StoredEntry; dest: string; signer: string; clash?: StoredEntry }[] = [];
    // The names published to, each by its folder.
    const names = new Map<string, { key: string; path: string }>();
    for (const entry of toPublish) {
        const entryKind = isSchemaReleaseFile(entry.file) ? 'schema' : 'catalog';
        if (entryKind !== expectedKind) {
            throw new Error(`${entry.path} is a ${entryKind} release, but ${CONFIG_FILE} is a ${expectedKind} repository`);
        }
        const signer = await verifiedSigner(entry.path, entry.file);
        const m = entry.file.manifest;
        const dir = packageDir({ key: signer, path: m.name, object: objectIdOf(entry.file) });
        names.set(nameDir(signer, m.name), { key: signer, path: m.name });
        const clash = (await readDirectoryReleases(registry, dir)).find((ex) => ex.file.manifest.version === m.version && ex.file.manifest.release !== m.release);
        planned.push({ entry, dest: `${dir}/${registryFileName(m.name, m.version, m.release)}`, signer, ...(clash !== undefined ? { clash } : {}) });
    }
    const clashes = planned.flatMap((p) => (p.clash !== undefined ? [p.clash] : []));
    if (clashes.length > 0 && options.force !== true) {
        const one = clashes.length === 1;
        throw new Error(`'${config.name}' ${clashes.map((e) => e.file.manifest.version).join(' and ')} ${one ? 'is' : 'are'} already in the registry `
            + `with a different hash (${clashes.map((e) => e.path).join(', ')}): rpack publish --force replaces ${one ? 'it' : 'them'}`);
    }

    const lines: string[] = [];
    const written = new Set<string>();
    for (const { entry, dest, signer } of planned) {
        await registry.write(dest, serializeReleaseFile(entry.file));
        written.add(dest);
        const m = entry.file.manifest;
        lines.push(`published ${shownName({ key: signer, path: m.name }, options.labels)} ${m.version} to ${dest}`);
    }
    const removed = clashes.filter((old) => !written.has(old.path));
    for (const old of removed) {
        await registry.remove(old.path);
        lines.push(`removed ${old.path} from the registry`);
    }
    const indexed = await writeRegistryIndex(registry);
    if (indexed.changed) lines.push(`updated ${REGISTRY_INDEX_FILE}`);
    for (const warning of indexed.warnings) lines.push(`Warning: ${warning}`);
    // A name of several objects: whoever reads it has to say which.
    for (const { key, path } of names.values()) {
        const objects = indexed.index.packages.filter((pkg) => pkg.key === key && pkg.name === path && pkg.kind === expectedKind);
        if (objects.length < 2) continue;
        const listed = objects.map((pkg) => `#${pkg.object.slice(0, 8)} (${pkg.releases.map((r) => r.version).join(', ')})`);
        lines.push('', `Warning: the registry now holds ${objects.length} ${expectedKind}s named ${path} under the key #${key.slice(0, 8)}: ${listed.join(', ')}.`,
            `  Whoever reads the name has to say which, by the start of its id: #${key.slice(0, 8)}:${path}#${objects[0]!.object.slice(0, 8)}.`);
    }
    if (removed.length > 0) {
        const one = removed.length === 1;
        lines.push('', `Warning: copies of the removed ${one ? 'file' : 'files'} that were already taken are not replaced.`);
        if (expectedKind === 'schema') lines.push(`  A catalog that imported ${one ? 'it' : 'one'} keeps it until rpack import --force.`);
        else lines.push(`  A host that has ${one ? 'the removed release' : 'a removed release'} holds it next to the new one.`);
    }
    return lines;
}

// The registry's index: every package and release in it, in one file at its
// root. A folder can be listed and a URL can't, so the index is what lets a
// registry be read over HTTP (see HttpRegistry). It is made from the release
// files and never the other way around: a reader still checks each file it
// takes.
export const REGISTRY_INDEX_FILE = 'index.json';
// 3: packages are listed by the key that signs them, their path and their object.
export const REGISTRY_INDEX_FORMAT = 4;

export type RegistryIndexRelease = {
    version: string;
    release: B64Hash;
    parents: B64Hash[];
    // The release file, relative to the registry. Always where its package
    // and its version and hash place it.
    file: string;
    note?: string;
    // The tables of a schema at this release.
    tables?: string[];
    // The schemas a catalog release carries, each as its package is listed:
    // a path alone names no schema, since two keys can each have one.
    schemas?: RegistryIndexSchema[];
};

// A schema a catalog release carries: the key that created it, its path and
// its id. Its own package, if the registry has it, is listed the same way.
export type RegistryIndexSchema = {
    key: KeyId;
    name: string;
    object: B64Hash;
};

export type RegistryIndexPackage = {
    // The key that signs every release listed, the package's path, and the
    // id of the schema or the catalog they are all releases of.
    key: KeyId;
    name: string;
    kind: RpackKind;
    object: B64Hash;
    // By version, then by hash.
    releases: RegistryIndexRelease[];
};

export type RegistryIndex = {
    format: number;
    // By key, then path, then object.
    packages: RegistryIndexPackage[];
};

// A folder that may hold packages: a key's id or an object's in hex, or a
// segment of a path.
const FOLDER = /^[a-zA-Z0-9_]+$/;
const NOT_PACKAGES = new Set(['node_modules']);

function compareReleases(a: RegistryIndexRelease, b: RegistryIndexRelease): number {
    return compareSemver(a.version, b.version) || (a.release < b.release ? -1 : a.release > b.release ? 1 : 0);
}

function comparePackages(a: RegistryIndexPackage | RegistryIndexSchema, b: RegistryIndexPackage | RegistryIndexSchema): number {
    const order = (x: string, y: string) => (x < y ? -1 : x > y ? 1 : 0);
    return order(a.key, b.key) || order(a.name, b.name) || order(a.object, b.object);
}

// The tables of a schema at a release: the create's, then the tables the
// entries of the file add, drop and restore, in the file's order. A release
// file holds the entries at or below its release, each after the ones it is
// written on. This reads the file alone and resolves nothing: where two names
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

function indexEntry(file: AnyReleaseFile, path: string): RegistryIndexRelease {
    const m = file.manifest;
    const entry: RegistryIndexRelease = { version: m.version, release: m.release, parents: [...m.parents], file: path };
    if (m.note !== undefined) entry.note = m.note;
    if (isSchemaReleaseFile(file)) {
        entry.tables = schemaTablesAt(file);
    } else {
        // Ordered as packages are, so the same files give the same bytes.
        entry.schemas = file.objects
            .filter((object) => object.id !== file.manifest.catalog)
            .flatMap((object) => {
                const { author, name } = object.create as { author?: unknown; name?: unknown };
                return typeof author === 'string' && typeof name === 'string' ? [{ key: author, name, object: object.id }] : [];
            })
            .sort(comparePackages);
    }
    return entry;
}

// Reads every release file in `registry` and lists it by package. A file is
// listed only where it belongs: under the key that signed its release, its
// path and its object's id. One that doesn't parse or sits elsewhere is left
// out, with a warning, and so is one in another key's folder. The signer is
// read from the file and not checked: the index decides nothing, and a reader
// verifies each file it takes. The result depends only on the files: the same
// registry gives the same index.
export async function buildRegistryIndex(
    registry: RegistryReader,
): Promise<{ index: RegistryIndex; warnings: string[] }> {
    const found = new Map<string, RegistryIndexPackage>();
    const warnings: string[] = [];

    const visit = async (dir: string): Promise<void> => {
        const names = [...await registry.list(dir)].sort();
        for (const name of names) {
            const path = dir === '' ? name : `${dir}/${name}`;
            if (!name.endsWith('.rpack')) {
                if (FOLDER.test(name) && !NOT_PACKAGES.has(name)) await visit(path);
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
            const expected = statedPlace(file);
            if (expected !== path) {
                warnings.push(`${path} holds ${m.name} ${m.version}, which belongs at ${expected ?? 'no path: it does not say who signed it, or its name is not valid'}`);
                continue;
            }
            const pkg: RegistryIndexPackage = found.get(dir) ?? {
                key: statedSigner(file)!, name: m.name, kind: isSchemaReleaseFile(file) ? 'schema' : 'catalog', object: objectIdOf(file), releases: [],
            };
            pkg.releases.push(indexEntry(file, path));
            found.set(dir, pkg);
        }
    };
    await visit('');

    const packages = [...found.values()].sort(comparePackages);
    for (const pkg of packages) pkg.releases.sort(compareReleases);
    return { index: { format: REGISTRY_INDEX_FORMAT, packages }, warnings };
}

// The index as text: two-space JSON with a fixed key order and a trailing
// newline, so an unchanged registry gives the same bytes.
export function formatRegistryIndex(index: RegistryIndex): string {
    const packages = [...index.packages].sort(comparePackages).map((pkg) => ({
        key: pkg.key,
        name: pkg.name,
        kind: pkg.kind,
        object: pkg.object,
        releases: [...pkg.releases].sort(compareReleases).map((r) => ({
            version: r.version,
            release: r.release,
            parents: r.parents,
            file: r.file,
            ...(r.note !== undefined ? { note: r.note } : {}),
            ...(r.tables !== undefined ? { tables: r.tables } : {}),
            ...(r.schemas !== undefined ? { schemas: r.schemas.map((schema) => ({ key: schema.key, name: schema.name, object: schema.object })) } : {}),
        })),
    }));
    return JSON.stringify({ format: index.format, packages }, null, 2) + '\n';
}

function isStringArray(value: unknown): value is string[] {
    return Array.isArray(value) && value.every((v) => typeof v === 'string');
}

function isSchemaList(value: unknown): value is RegistryIndexSchema[] {
    return Array.isArray(value) && value.every((v) => isPlainObject(v) && typeof v['key'] === 'string'
        && typeof v['name'] === 'string' && isValidSchemaName(v['name']) && typeof v['object'] === 'string');
}

function isPlainObject(value: unknown): value is { [key: string]: unknown } {
    return typeof value === 'object' && value !== null && !Array.isArray(value);
}

// Reads an index, refusing one that is malformed or of another format. Each
// release has to name the file its package, version and hash place it at.
export function parseRegistryIndex(text: string): RegistryIndex {
    let value: unknown;
    try {
        value = JSON.parse(text);
    } catch (err) {
        throw new Error(`not a registry index: not valid JSON (${err instanceof Error ? err.message : String(err)})`);
    }
    if (!isPlainObject(value) || value['packages'] === undefined) throw new Error('not a registry index: it has no packages');
    if (value['format'] !== REGISTRY_INDEX_FORMAT) throw new Error(`unsupported registry index format ${JSON.stringify(value['format'])}`);
    if (!Array.isArray(value['packages'])) throw new Error('not a registry index: its packages are not a list');

    const packages: RegistryIndexPackage[] = [];
    for (const pkg of value['packages'] as unknown[]) {
        if (!isPlainObject(pkg) || typeof pkg['key'] !== 'string' || typeof pkg['name'] !== 'string' || !isValidSchemaName(pkg['name'])
            || typeof pkg['object'] !== 'string' || (pkg['kind'] !== 'schema' && pkg['kind'] !== 'catalog') || !Array.isArray(pkg['releases'])) {
            throw new Error(`registry index: package '${isPlainObject(pkg) ? String(pkg['name']) : '?'}' is malformed`);
        }
        const name = pkg['name'];
        let dir: string;
        try {
            dir = packageDir({ key: pkg['key'], path: name, object: pkg['object'] });
        } catch {
            throw new Error(`registry index: package '${name}' is malformed`);
        }
        const releases: RegistryIndexRelease[] = [];
        for (const r of pkg['releases'] as unknown[]) {
            if (!isPlainObject(r) || typeof r['version'] !== 'string' || !isValidSemver(r['version']) || typeof r['release'] !== 'string'
                || !isStringArray(r['parents']) || typeof r['file'] !== 'string'
                || (r['note'] !== undefined && typeof r['note'] !== 'string')
                || (r['tables'] !== undefined && !isStringArray(r['tables']))
                || (r['schemas'] !== undefined && !isSchemaList(r['schemas']))) {
                throw new Error(`registry index: a release of '${name}' is malformed`);
            }
            let expected: string;
            try {
                expected = `${dir}/${registryFileName(name, r['version'], r['release'])}`;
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
                ...(r['schemas'] !== undefined ? { schemas: (r['schemas'] as RegistryIndexSchema[]).map((schema) => ({ key: schema.key, name: schema.name, object: schema.object })) } : {}),
            });
        }
        packages.push({ key: pkg['key'], name, kind: pkg['kind'], object: pkg['object'], releases });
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

// The index of a registry: the one it serves (a registry read over HTTP has
// no other way to say what it holds), or the one its files make.
export async function indexOfRegistry(registry: RegistryReader): Promise<RegistryIndex> {
    const served = (registry as { index?: unknown }).index;
    if (typeof served === 'function') return (served as () => Promise<RegistryIndex>).call(registry);
    return (await buildRegistryIndex(registry)).index;
}

// One release of the package a name refers to, schema or catalog, as the
// registry holds it: its file's path there and its text. `version` is a
// version, or a version and the start of a tag (1.0.0-6e43) where several
// releases share it; without it, the highest version. The text is not
// checked here: whoever asked verifies it.
export async function readReleaseNamed(registry: RegistryReader, name: RegistryName, version?: string): Promise<{ path: string; text: string; kind: RpackKind }> {
    const index = await indexOfRegistry(registry);
    const found = index.packages.filter((pkg) => pkg.key === name.key && pkg.name === name.path && pkg.releases.length > 0
        && (name.object === undefined || pkg.object.startsWith(name.object)));
    if (found.length === 0) throw new Error(`'${name.text}' is not in the registry`);
    if (found.length > 1) {
        throw new Error(`'${name.text}' names ${found.length} packages in the registry: `
            + `${found.map((pkg) => `the ${pkg.kind} #${pkg.object.slice(0, 8)} (${pkg.releases.map((r) => r.version).join(', ')})`).join(', ')}; `
            + `add the start of an id, as in ${name.text}#${found[0]!.object.slice(0, 8)}`);
    }
    const pkg = found[0]!;
    let matches: RegistryIndexRelease[];
    if (version === undefined) {
        const highest = [...pkg.releases].sort(compareReleases).pop()!;
        matches = pkg.releases.filter((r) => r.version === highest.version);
    } else {
        matches = pkg.releases.filter((r) => r.version === version);
        const dash = version.lastIndexOf('-');
        if (matches.length === 0 && dash !== -1) {
            const tag = version.slice(dash + 1);
            matches = pkg.releases.filter((r) => r.version === version.slice(0, dash) && tag !== '' && releaseTag(r.release).startsWith(tag));
        }
        if (matches.length === 0) throw new Error(`the registry has no ${name.text} ${version}: it has ${pkg.releases.map((r) => r.version).join(', ')}`);
    }
    if (matches.length > 1) {
        throw new Error(`several releases of '${name.text}' have version ${matches[0]!.version}: ${matches.map((r) => `${r.version}-${releaseTag(r.release)}`).join(', ')}; add the tag`);
    }
    const text = await registry.read(matches[0]!.file);
    if (text === undefined) throw new Error(`the registry lists ${name.text} ${matches[0]!.version} at ${matches[0]!.file}, and the file is missing`);
    return { path: matches[0]!.file, text, kind: pkg.kind };
}

// The schemas a catalog release carries, as rpack list shows them: by name,
// in order, with the start of its id after a name two of them share, as for
// packages.
function schemasShown(schemas: RegistryIndexSchema[], labels: SourceKeyLabels): string[] {
    const shown = schemas.map((schema) => ({ schema, text: shownName({ key: schema.key, path: schema.name }, labels) }));
    return shown
        .map(({ schema, text }) => `${text}${shown.filter((other) => other.text === text).length > 1 ? `#${schema.object.slice(0, 8)}` : ''}`)
        .sort();
}

// What a registry holds, as lines, with every key shown by the name `labels`
// have for it, or by the start of its id.
//   - with nothing asked: its keys, and what each publishes;
//   - `key`: the packages of one key, each with its versions;
//   - `name`: the releases of one package.
export async function listRegistry(
    registry: RegistryReader,
    what: { key: KeyId } | { name: RegistryName } | undefined,
    labels: SourceKeyLabels = {},
): Promise<string[]> {
    const index = await indexOfRegistry(registry);
    const shownKey = (key: KeyId) => shownName({ key, path: '' }, labels).slice(0, -1);
    const table = (rows: string[][]): string[] => {
        const widths = rows[0]!.map((_, col) => Math.max(...rows.map((row) => row[col]!.length)));
        return rows.map((row) => row.map((cell, col) => cell.padEnd(widths[col]!)).join('  ').trimEnd());
    };

    if (what === undefined) {
        const keys = [...new Set(index.packages.map((pkg) => pkg.key))];
        if (keys.length === 0) return ['The registry holds no packages'];
        const rows = keys.map((key) => {
            const packages = index.packages.filter((pkg) => pkg.key === key);
            const paths = [...new Set(packages.map((pkg) => `${pkg.name} (${pkg.kind})`))];
            return [shownKey(key), `#${key}`, paths.join(', ')];
        });
        return table(rows.sort((a, b) => (a[0]! < b[0]! ? -1 : a[0]! > b[0]! ? 1 : 0)));
    }

    if ('key' in what) {
        const packages = index.packages.filter((pkg) => pkg.key === what.key);
        if (packages.length === 0) return [`The registry holds nothing of ${shownKey(what.key)}`];
        const several = (pkg: RegistryIndexPackage) => packages.filter((other) => other.name === pkg.name && other.kind === pkg.kind).length > 1;
        return table(packages.map((pkg) => [
            `${shownName({ key: pkg.key, path: pkg.name }, labels)}${several(pkg) ? `#${pkg.object.slice(0, 8)}` : ''}`,
            pkg.kind,
            [...pkg.releases].sort(compareReleases).map((r) => r.version).join(', '),
        ]));
    }

    const { name } = what;
    const packages = index.packages.filter((pkg) => pkg.key === name.key && pkg.name === name.path
        && (name.object === undefined || pkg.object.startsWith(name.object)));
    if (packages.length === 0) return [`The registry holds no ${name.text}`];
    const lines: string[] = [];
    for (const pkg of packages) {
        if (lines.length > 0) lines.push('');
        lines.push(`${shownName({ key: pkg.key, path: pkg.name }, labels)}  ${pkg.kind}  #${pkg.object}`);
        lines.push(...table([...pkg.releases].sort(compareReleases).map((r) => [
            `  ${r.version}`, releaseTag(r.release),
            [
                ...(r.note !== undefined ? [`"${r.note}"`] : []),
                ...(r.tables !== undefined ? [`tables: ${r.tables.join(', ')}`] : []),
                ...(r.schemas !== undefined ? [`schemas: ${schemasShown(r.schemas, labels).join(', ')}`] : []),
            ].join('  '),
        ])));
    }
    return lines;
}

// A name to find in a registry. `text` is how it reads to whoever asks, and
// `object` picks one object among several under the name, by the start of its
// id.
export type RegistryName = Name & { text: string; object?: string };

// The name a release file is under, for finding its package in a registry: the
// key that signed its release, and its path. The file is read, not verified.
export function nameOfRelease(file: AnyReleaseFile): RegistryName {
    const key = statedSigner(file);
    if (key === undefined) throw new Error(`${file.manifest.name} ${file.manifest.version} does not say who signed its release`);
    return { key, path: file.manifest.name, text: shownName({ key, path: file.manifest.name }) };
}

// The releases of the one package a name refers to. A name can be of several
// objects, and then the error lists them, for `object` to choose among.
async function releasesNamed(registry: RegistryReader, name: RegistryName, kind: RpackKind): Promise<StoredEntry[]> {
    const dir = nameDir(name.key, name.path);
    const packages: StoredEntry[][] = [];
    for (const child of [...await registry.list(dir)].sort()) {
        if (!/^[0-9a-f]+$/.test(child)) continue;
        const entries = await readDirectoryReleases(registry, `${dir}/${child}`);
        if (entries.length > 0) packages.push(entries);
    }
    // A schema and a catalog may have the same name: they are told apart by kind.
    const ofKind = packages.filter((entries) => entries.every((entry) => (isSchemaReleaseFile(entry.file) ? 'schema' : 'catalog') === kind));
    if (ofKind.length === 0 && packages.length > 0) throw new Error(`'${name.text}' is a ${kind === 'schema' ? 'catalog' : 'schema'}, not a ${kind}`);
    const matching = name.object === undefined ? ofKind : ofKind.filter((entries) => objectIdOf(entries[0]!.file).startsWith(name.object!));
    if (matching.length === 0) {
        throw new Error(ofKind.length === 0 ? `${kind} '${name.text}' is not in the registry` : `no ${kind} '${name.text}' in the registry has an id that starts with ${name.object}`);
    }
    if (matching.length > 1) {
        const listed = matching.map((entries) => `#${objectIdOf(entries[0]!.file).slice(0, 8)} (${entries.map((e) => e.file.manifest.version).join(', ')})`);
        throw new Error(`'${name.text}' names ${matching.length} ${kind}s in the registry: ${listed.join(', ')}; add the start of an id, as in ${name.text}#${objectIdOf(matching[0]![0]!.file).slice(0, 8)}`);
    }
    return matching[0]!;
}

// Imports a schema release from `registry` into `project`'s `imports/`: the
// file is verified, which checks every signature in it, and it has to be
// signed by the key its name is under. It is copied, and `rpack.json` locks the
// schema's id and the released entry under the name, and records the key the
// name's label stands for. Then `IMPORT SCHEMA` is inserted or updated in
// `work/<folderName>/target-catalog.sql`.
//
// Refused unless `force`: a name already locked to another schema, and a
// version locked at another entry (a re-released schema). With `force` the
// lock takes the new one. Another schema replaces every version of the old
// one, whose copies are removed.
export async function importSchemaFromRegistry(
    project: RpackProject,
    registry: RegistryReader,
    folderName: string,
    name: RegistryName,
    versionSelector?: string,
    options: RegistryOptions = {},
): Promise<{ file: SchemaReleaseFile; lines: string[] }> {
    const config = await readRepository(project);
    if (config === undefined) {
        throw new Error(`There is no ${CONFIG_FILE} here; start a catalog repository with rpack init`);
    }
    // A schema repository imports the one schema it releases a fork of.
    const forking = config.kind === 'schema';
    if (forking) {
        const other = Object.keys(config.imports ?? {}).find((imported) => imported !== name.text);
        if (other !== undefined) throw new Error(`this repository releases a fork of ${other}, and a fork is of one schema: ${name.text} is another`);
        if (name.path === config.name && config.publishers?.[config.key] === name.key) {
            throw new Error(`${name.text} is what this repository releases: a fork imports the schema it is of`);
        }
    }
    if (folderVersion(folderName) === undefined) {
        throw new Error(`${workPath(folderName)}/ is not a version folder`);
    }
    const sourcePath = workPath(folderName, forking ? SCHEMA_SOURCE_FILE : SOURCE_FILE);
    const sourceText = await project.read(sourcePath);
    if (sourceText === undefined) {
        throw new Error(`There is no ${sourcePath}; start ${workPath(folderName)}/ with rpack new`);
    }
    // A name the sources will use has to be one of the repository's: its own
    // key is, and any other is added once whoever imports says so.
    const label = keyOf(name.text).startsWith('$') ? keyOf(name.text).slice(1) : undefined;
    const adds = label !== undefined && config.publishers?.[label] === undefined;
    if (adds && label !== config.key) {
        const add = `rpack publisher add ${label}`;
        if (options.confirm === undefined) {
            throw new Error(`'${label}' is not one of this project's publishers, and the import needs it: ${add}`);
        }
        if (!await options.confirm(`Add ${label} (publisher of ${name.path}) to this project's publishers?`)) {
            throw new Error(`'${label}' was not added to this project's publishers, so ${name.text} is not imported (${add} adds it)`);
        }
    }

    const entries = await releasesNamed(registry, name, 'schema');
    const chosen = versionSelector !== undefined
        ? matchSelector(entries, name.text, versionSelector)
        : pickHighestVersion(entries, name.text);
    const schemaFile = chosen.file as SchemaReleaseFile;
    const signer = await verifiedSigner(`schema '${name.text}' ${schemaFile.manifest.version} in the registry`, schemaFile);
    if (signer !== name.key || schemaFile.manifest.name !== name.path) {
        throw new Error(`${chosen.path} is not a release of '${name.text}': it is ${schemaFile.manifest.name}, signed by #${signer.slice(0, 8)}`);
    }

    // The lock is checked before anything is written, so a refused import
    // leaves imports/ as it was.
    const { version, release, schema } = schemaFile.manifest;
    const lock = config.imports?.[name.text];
    const anotherSchema = lock !== undefined && lock.schema !== schema;
    if (anotherSchema && options.force !== true) {
        throw new Error(`${CONFIG_FILE} holds ${name.text} to schema #${lock!.schema.slice(0, 8)}, `
            + `and ${version} in the registry is another schema (#${schema.slice(0, 8)}): rpack import --force takes it`);
    }
    const lockedEntry = anotherSchema ? undefined : lock?.versions[version];
    const lockedPath = lockedEntry !== undefined && lockedEntry !== release
        ? `${IMPORTS_DIR}/${importFileName(name.text, version, lockedEntry)}`
        : undefined;
    if (lockedPath !== undefined && options.force !== true) {
        throw new Error(`${CONFIG_FILE} already locks ${name.text} ${version} at #${releaseTag(lockedEntry!)}, not #${releaseTag(release)}: `
            + `rpack import --force replaces the lock and ${lockedPath}`);
    }
    // Another schema under the name: none of the old one's versions go with it.
    const dropped = anotherSchema
        ? Object.entries(lock!.versions).map(([v, hash]) => `${IMPORTS_DIR}/${importFileName(name.text, v, hash)}`)
        : [];

    const importPath = `${IMPORTS_DIR}/${importFileName(name.text, version, release)}`;
    await project.write(importPath, serializeReleaseFile(schemaFile));

    if (config.imports === undefined) config.imports = {};
    config.imports[name.text] = { schema, versions: { ...(anotherSchema ? {} : lock?.versions), [version]: release } };
    if (adds) config.publishers = { ...config.publishers, [label!]: name.key };
    await writeRepository(project, config);
    for (const path of [...dropped, ...(lockedPath !== undefined ? [lockedPath] : [])]) {
        if (path !== importPath) await project.remove(path);
    }

    // A source that doesn't parse is left as it is: where its import is, if it has one, can't be told. The
    // lock and imports/ are written all the same, and a warning says what the source should list.
    const parsedSource = parseScript(sourceText, { catalogVersionOptional: true });
    const updatedSource = await rewriteImportStatement(project, config, sourceText, name.text, schemaFile);
    if (updatedSource !== sourceText) {
        await project.write(sourcePath, updatedSource);
    }

    const lines = [`imported ${name.text} ${version} (${releaseTag(release)}) into ${importPath}${parsedSource.ok ? ` and ${sourcePath}` : ''}`];
    if (adds) lines.push(`added ${label} (#${name.key.slice(0, 8)}) to ${PUBLISHERS_FILE}`);
    if (anotherSchema) {
        lines.push(`${name.text} is now schema #${schema.slice(0, 8)}; removed ${dropped.join(', ')}`);
        lines.push(`Warning: the releases of ${config.name} hold the old schema. A release cannot replace a schema: this one starts under the new one only in a new catalog.`);
    }
    if (lockedPath !== undefined) {
        lines.push(`replaced the lock at #${releaseTag(lockedEntry!)} and removed ${lockedPath}`, '');
        lines.push(...await staleImports(project, config, name.text, schemaFile));
        lines.push(`Warning: a release of ${config.name} made on the old ${name.text} ${version} has to be re-released (rpack release --force), then published with --force.`);
    }
    if (!parsedSource.ok) {
        const first = parsedSource.diagnostics[0];
        const at = first?.span !== undefined ? `${first.span.line}:${first.span.column}: ` : '';
        lines.push(`Warning: ${sourcePath} doesn't parse (${at}${first?.message ?? 'it has errors'}), so it wasn't changed: its IMPORT SCHEMA ${name.text} should list VERSION ${renderLiteral(version)}`);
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
async function staleImports(project: RpackProject, config: RpackConfig, name: string, file: SchemaReleaseFile): Promise<string[]> {
    const { version } = file.manifest;
    const mine = versionsIn(file);
    const lines: string[] = [];
    for (const [other, hash] of Object.entries(config.imports?.[name]?.versions ?? {})) {
        if (other === version) continue;
        const path = `${IMPORTS_DIR}/${importFileName(name, other, hash)}`;
        const text = await project.read(path);
        if (text === undefined) continue;
        const differs = [...versionsIn(parseSchemaReleaseFile(text))].filter(([v, h]) => mine.has(v) && mine.get(v) !== h).map(([v]) => v);
        if (differs.length > 0) {
            lines.push(`Warning: ${path} was made on another ${differs.join(' and ')}: rpack import --force '${name}' ${other} takes its new release.`);
        }
    }
    return lines;
}

// Whether an IMPORT SCHEMA statement of a source is the one for `name`, a
// name as rpack.json locks it. The statement may write the key another way:
// `$me` for the repository's own, another label rpack.json has for the same
// key, or the start of its id.
function importsName(
    statement: { name: string; nameKey?: { kind: 'variable'; name: string } | { kind: 'hash'; prefix: string } },
    name: string,
    config: RpackConfig,
): boolean {
    const key = statement.nameKey;
    if (key === undefined || statement.name !== pathOf(name)) return false;
    const wanted = keyOf(name);
    const wantedId = wanted.startsWith('#') ? wanted.slice(1) : config.publishers?.[wanted.slice(1)];
    if (key.kind === 'hash') return wantedId !== undefined && wantedId.startsWith(key.prefix);
    const label = key.name === 'me' ? config.key : key.name;
    if (wanted === `$${label}`) return true;
    const id = config.publishers?.[label];
    return id !== undefined && id === wantedId;
}

async function rewriteImportStatement(
    project: RpackProject,
    config: RpackConfig,
    text: string,
    name: string,
    file: SchemaReleaseFile,
): Promise<string> {
    const parsed = parseScript(text, { catalogVersionOptional: true });
    const existing = parsed.ok
        ? parsed.value.statements.flatMap((stmt) => stmt.kind === 'import-schema' && importsName(stmt, name, config) ? stmt.versions : [])
        : [];
    const versions = [...new Set([...existing, file.manifest.version])];
    const packs = [file];
    for (const version of existing) {
        if (version === file.manifest.version) continue;
        const hash = config.imports?.[name]?.versions[version];
        if (hash === undefined) continue;
        const locked = await project.read(`${IMPORTS_DIR}/${importFileName(name, version, hash)}`);
        if (locked === undefined) continue;
        packs.push(parseSchemaReleaseFile(locked));
    }
    return upsertImportStatement(text, name, maximalImportedVersions(packs, versions), config);
}

// `text` with the IMPORT SCHEMA of `name`, a name as rpack.json locks it,
// listing `versions`: the statement's versions replaced, or the statement
// inserted before the first schema or catalog, or at the top of a source that
// has none. A source that doesn't parse is returned as it is: where its import
// is, if it has one, can't be told.
export function upsertImportStatement(text: string, name: string, versions: string[], config: RpackConfig): string {
    const listed = `VERSION ${versions.map((v) => renderLiteral(v)).join(', ')}`;
    const stmtText = `IMPORT SCHEMA ${name} ${listed};`;
    const parsed = parseScript(text, { catalogVersionOptional: true });
    if (!parsed.ok) return text;
    for (const stmt of parsed.value.statements) {
        if (stmt.kind === 'import-schema' && importsName(stmt, name, config)) {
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
    return `${stmtText}\n\n${text}`;
}

// The key a locked name is under: the one the repository's publishers give
// its name, or the one in the name itself.
function lockedKey(config: RpackConfig, name: string): KeyId {
    const key = keyOf(name);
    if (key.startsWith('#')) return key.slice(1);
    const found = config.publishers?.[key.slice(1)];
    if (found === undefined) throw new Error(`${CONFIG_FILE} locks ${name}, and '${key.slice(1)}' is not in ${PUBLISHERS_FILE}, which has to say which key that is`);
    return found;
}

// Reads the release files `rpack.json` locks, from `imports/`, by name and by
// `name@version`, and checks each against its lock: the schema, the entry,
// every signature in the file, and that the key its name is under signed it.
export async function readLockedImports(
    project: RpackProject,
    config: RpackConfig,
): Promise<Map<string, SchemaReleaseFile>> {
    const out = new Map<string, SchemaReleaseFile>();
    const expected = new Set<string>();

    for (const [name, lock] of Object.entries(config.imports ?? {})) {
        const key = lockedKey(config, name);
        const list: SchemaReleaseFile[] = [];
        for (const [version, hash] of Object.entries(lock.versions)) {
            const fileName = importFileName(name, version, hash);
            const path = `${IMPORTS_DIR}/${fileName}`;
            expected.add(fileName);
            const text = await project.read(path);
            if (text === undefined) {
                throw new Error(`${CONFIG_FILE} locks ${name} ${version} (#${releaseTag(hash)}), which is missing from ${IMPORTS_DIR}/`);
            }
            const file = parseSchemaReleaseFile(text);
            if (file.manifest.release !== hash || file.manifest.version !== version) {
                throw new Error(`${path}: it holds ${file.manifest.version} #${releaseTag(file.manifest.release)}, and ${CONFIG_FILE} locks ${name} ${version} at #${releaseTag(hash)}`);
            }
            if (lock.schema !== file.manifest.schema) {
                throw new Error(`${path}: it is a release of schema #${file.manifest.schema.slice(0, 8)}, and ${CONFIG_FILE} holds ${name} to #${lock.schema.slice(0, 8)}`);
            }
            const signer = await verifiedSigner(path, file);
            if (signer !== key || file.manifest.name !== pathOf(name)) {
                throw new Error(`${path}: it is not a release of ${name}: it is ${file.manifest.name}, signed by #${signer.slice(0, 8)}`);
            }
            out.set(`${name}@${version}`, file);
            list.push(file);
        }
        if (list.length > 0) out.set(name, [...list].sort((a, b) => compareSemver(a.manifest.version, b.manifest.version)).pop()!);
    }

    for (const fileName of (await project.list(IMPORTS_DIR)).filter((n) => n.endsWith('.rpack')).sort()) {
        if (!expected.has(fileName)) throw new Error(`${IMPORTS_DIR}/${fileName} is not locked in ${CONFIG_FILE}'s imports`);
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
    name: RegistryName,
    options: { version?: string; catalogId?: B64Hash; afterRelease?: B64Hash; maxMajor?: number } = {},
): Promise<ResolvedRegistryCatalog | undefined> {
    let entries: StoredEntry[];
    try {
        entries = await releasesNamed(registry, { ...name, ...(options.catalogId !== undefined ? { object: options.catalogId } : {}) }, 'catalog');
    } catch (err) {
        if (options.afterRelease !== undefined && err instanceof Error && /is not in the registry|has an id that starts with/.test(err.message)) return undefined;
        throw err;
    }

    let candidates = entries;
    if (options.maxMajor !== undefined) {
        candidates = candidates.filter((e) => {
            const major = Number(e.file.manifest.version.split('.')[0]);
            return Number.isSafeInteger(major) && major <= options.maxMajor!;
        });
    }

    if (options.afterRelease !== undefined) {
        if (candidates.length === 0) return undefined;
        const released = await Released.open(candidates.map((c) => c.file as ReleaseFile), name.path);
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
        ? matchSelector(candidates, name.text, options.version)
        : pickHighestVersion(candidates, name.text);
    const file = chosen.file as ReleaseFile;
    const signer = await verifiedSigner(`catalog '${name.text}' ${file.manifest.version} in the registry`, file);
    if (signer !== name.key) throw new Error(`${chosen.path} is not a release of '${name.text}': its catalog's author is #${signer.slice(0, 8)}`);
    return {
        file,
        fileName: chosen.fileName,
        text: serializeReleaseFile(file),
    };
}
