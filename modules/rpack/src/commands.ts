// The rpack commands over a catalog repository: init, new, set base, status,
// build, release and log. Each version is prepared in its own work folder
// (work/<version>/); rpack.json maps the released folders to their releases.
// The CLI (rdb_tools) finds the folder, parses arguments and prints the lines.

import type { B64Hash, OwnIdentity } from "@hhs3/crypto";
import { compareSemver, isValidSemver } from "@hhs3/rdb";
import type { KeyVault } from "@hhs3/rdb_runtime";

import { hintReadOnlyFiles } from "./draft_hints.js";
import { formatDraft, formatForks, formatStatus, formatStatusError, formatUpgrade, signedBy, statusHeader, statusSummary, type RebuiltRelease, type ReleasePreview } from "./format_draft.js";
import { parseReleaseFile, parseSchemaReleaseFile, releaseName, releaseTag, type ReleaseFile, type SchemaReleaseFile } from "./format.js";
import { KeyDirectory } from "./keys.js";
import { modelDifferences, paramDifferences, tableDifferences } from "./model.js";
import { draftRelease, knownKeys, type ReleaseDraft } from "./draft.js";
import { formatForkReport } from "./fork.js";
import { NameError, nameText, parseName, resolveKey, wholeKeyId } from "./names.js";
import { produceRelease, type ProducedRelease } from "./produce.js";
import {
    BUILD_DIR, CONFIG_FILE, GITIGNORE, RELEASES_DIR, SCHEMA_GITIGNORE, SCHEMA_SOURCE_FILE, SOURCE_FILE, STAGING_FILE, TEST_DATA_FILE, UPDATE_FILE, UPGRADE_MANUAL_FILE, VERSION_FILE, WORK_DIR,
    PUBLISHERS_FILE, compareFolders, folderVersion, formatVersionFile, invalidPublisherName, invalidRepositoryName, parseVersionFile, readRepository, releasedPath, unknownKeyMessage, workPath, writeRepository,
    type Publishers, type RegistryReader, type RpackConfig, type RpackKind, type RpackProject, type VersionFile,
} from "./project.js";
import {
    REGISTRY_INDEX_FILE, importSchemaFromRegistry, publishToRegistry, readLockedImports, registryKeys, upsertImportStatement, writeRegistryIndex, type RegistryName, type RegistryOptions,
} from "./registry.js";
import { describeRelease, Released, sortReleases, type ReleaseInfo } from "./released.js";
import {
    draftForkRelease, draftSchemaRelease, formatSchemaDraft, formatSchemaReleasePreview, formatSchemaUpgrade, isForkSource, produceSchemaRelease, readForkSource, readSchemaSource, ReleasedSchemas,
    renderSchemaSource, schemaRereleaseWarning,
    type ProducedSchemaRelease, type RebuiltSchemaRelease, type SchemaReleaseDraft,
} from "./schema_pack.js";
import { formatWhere, isBlankSql, maximalImportedVersions, namerOf, publicKeysIn, readSource, SourceError, type Namer } from "./source.js";
import { stripCatalogVersion, synthesizeFork, writeForkRules, writeSource, WriteSourceError } from "./write_source.js";
import { lex, parseScript, renderLiteral, type AlterSchemaStatement, type ImportSchemaStatement } from "@hhs3/rdb_lang";

export class RpackError extends Error {
    constructor(message: string, readonly lines: string[] = []) {
        super(message);
        this.name = 'RpackError';
    }
}

export type RpackContext = {
    project: RpackProject;
    // The developer keystore: public records by label, and the release key.
    // A schema repository reads it only to release.
    vault?: KeyVault;
    // The developer's own names for other people's keys: the publishers file
    // beside their keystore.
    publishers?: Publishers;
    // The keystore holds stand-ins: keys made for a trial run, under the
    // labels of the keys they stand for (rpack stage signs a first release
    // with one). A name the keystore has then means the keystore's key,
    // whatever key the repository's publishers give it, and the id of the key
    // they give it means the keystore's key too.
    standIns?: boolean;
};

type Unlock = (label: string) => Promise<OwnIdentity>;

// A file in releases/, under the name its release has.
type Stored = { path: string; file: ReleaseFile };

type Repo = {
    config: RpackConfig;
    stored: Map<string, Stored>;
    released: Released;
    imports: Map<string, SchemaReleaseFile>;
    keys: KeyDirectory;
};

// A work folder: its version, version.json's base and note, and the release
// rpack.json says was made from it.
type Folder = {
    name: string;
    version: string;
    base: string[];
    note?: string;
    release?: ReleaseInfo;
};

// A folder's signed inputs.
type Inputs = { source: string; manual: string };

async function readConfig(project: RpackProject): Promise<RpackConfig> {
    let config: RpackConfig | undefined;
    try {
        config = await readRepository(project);
    } catch (err) {
        throw new RpackError(err instanceof Error ? err.message : String(err));
    }
    if (config === undefined) throw new RpackError(`There is no ${CONFIG_FILE} here; start a catalog repository with rpack init`);
    return config;
}

async function writeConfig(project: RpackProject, config: RpackConfig): Promise<void> {
    await writeRepository(project, config);
}

async function readStored(project: RpackProject): Promise<Map<string, Stored>> {
    const stored = new Map<string, Stored>();
    for (const name of (await project.list(RELEASES_DIR)).filter((n) => n.endsWith('.rpack')).sort()) {
        const path = `${RELEASES_DIR}/${name}`;
        let file: ReleaseFile;
        try {
            file = parseReleaseFile((await project.read(path))!);
        } catch (err) {
            throw new RpackError(`${path}: ${err instanceof Error ? err.message : String(err)}`);
        }
        const m = file.manifest;
        const release = releaseName(m.name, m.version, m.release);
        if (!stored.has(release)) stored.set(release, { path, file });
    }
    return stored;
}

// The names a repository's commands go by: the repository's publishers, then
// the developer's own, then the keystore's labels (see keys.ts). With
// stand-ins, a name the keystore has is set aside from the publishers: it
// means the stand-in, and so does the id the publishers give it.
function repoKeys(ctx: RpackContext, config: RpackConfig): KeyDirectory {
    try {
        const standIns = new Set(ctx.standIns === true ? (ctx.vault?.list() ?? []).map((record) => record.label) : []);
        const publishers = Object.entries(config.publishers ?? {});
        return KeyDirectory.of({
            ...(ctx.vault !== undefined ? { vault: ctx.vault } : {}),
            ...(ctx.publishers !== undefined ? { mine: ctx.publishers } : {}),
            project: Object.fromEntries(publishers.filter(([name]) => !standIns.has(name))),
            setAside: Object.fromEntries(publishers.filter(([name]) => standIns.has(name))),
        });
    } catch (err) {
        throw new RpackError(err instanceof Error ? err.message : String(err));
    }
}

// The keystore's label for the key that signs a repository's releases.
// rpack.json names the key as the repository does, the repository's
// publishers say which key that is, and the keystore may hold it under
// another label.
function signingLabel(keys: KeyDirectory, config: RpackConfig): string {
    const key = keys.get(config.key);
    if (key === undefined) throw new RpackError(unknownKeyMessage(config.key));
    const held = keys.held(key.keyId);
    if (held === undefined) {
        throw new RpackError(`${CONFIG_FILE}'s key '${config.key}' is the key #${key.keyId.slice(0, 8)}, which is not in your keystore: only whoever holds it signs this repository's releases`);
    }
    return held.label;
}

// What a command says of the names it went by: each one the repository gives
// to another key than the developer does.
function nameWarnings(keys: KeyDirectory): string[] {
    return keys.warnings.map((warning) => `Warning: ${warning}`);
}

// A name as a command line gives it, to look for in a registry. `config` is
// the repository the command runs in, when it runs in one: its key is `$me`.
// `known` are keys that need no label: the ones the registry has packages
// under (see registryKeys), so that `#9c1f:comms/chat` finds its key there.
export function registryName(text: string, keys: KeyDirectory, config?: RpackConfig, known: string[] = []): RegistryName {
    const colon = text.indexOf(':');
    const hash = text.lastIndexOf('#');
    const object = hash > colon && colon !== -1 ? text.slice(hash + 1) : undefined;
    const written = object === undefined ? text : text.slice(0, hash);
    const me = config === undefined ? undefined : keys.get(config.key)?.keyId;
    let name;
    try {
        name = parseName(written, { keys, ...(me !== undefined ? { me } : {}), known: [...Object.values(config?.publishers ?? {}), ...knownKeys(config?.imports), ...known] });
    } catch (err) {
        // A name nobody gave: say how one is given. Nothing suggests which key it should be.
        const message = err instanceof NameError ? err.message : '';
        const unknown = /^\$([A-Za-z_][A-Za-z0-9_]*) names no key here/.exec(message);
        if (unknown === null) throw err;
        const label = unknown[1]!;
        throw new NameError(`${message}. ${config !== undefined ? `rpack publisher add ${label} '#<key id>' names a key for this project, and ` : ''}`
            + `rkeys publisher add ${label} '<key id>' names one for you; rpack list shows the keys a registry holds`);
    }
    return { ...name, text: nameText(name, keys.labels()), ...(object !== undefined && object !== '' ? { object } : {}) };
}

async function openRepo(ctx: RpackContext): Promise<Repo> {
    const config = await readConfig(ctx.project);
    const stored = await readStored(ctx.project);
    let imports: Map<string, SchemaReleaseFile>;
    try {
        imports = await readLockedImports(ctx.project, config);
    } catch (err) {
        throw new RpackError(err instanceof Error ? err.message : String(err));
    }
    if (ctx.vault === undefined) throw new RpackError(`Catalog repository '${config.name}' requires a keystore`);
    // A key the repository names and the keystore lacks is known by its id.
    // Its public key is in what it signed: the repository's own releases, for
    // its own key, and the imports, for their publishers'.
    const keys = repoKeys(ctx, config).withPublicKeys(publicKeysIn([...[...stored.values()].map((s) => s.file), ...imports.values()]));
    const released = await Released.open([...stored.values()].map((s) => s.file), config.name, keys.labels());
    return { config, stored, released, imports, keys };
}

async function withRepo<T>(ctx: RpackContext, run: (repo: Repo) => Promise<T>): Promise<T> {
    const repo = await openRepo(ctx);
    try {
        return await run(repo);
    } finally {
        await repo.released.close();
    }
}

function tryResolve(released: Released, selector: string): ReleaseInfo | undefined {
    try {
        return released.resolve(selector);
    } catch {
        return undefined;
    }
}

function resolveSelector(released: Released, selector: string): ReleaseInfo {
    try {
        return released.resolve(selector);
    } catch (err) {
        throw new RpackError(err instanceof Error ? err.message : String(err));
    }
}

// The name a base entry stands for; an entry no release matches stays as written.
function canonicalName(released: Released, entry: string): string {
    return tryResolve(released, entry)?.name ?? entry;
}

function folderOf(config: RpackConfig, release: string): string | undefined {
    for (const [folder, name] of config.released) if (name === release) return folder;
    return undefined;
}

async function readFolder(ctx: RpackContext, repo: Repo, name: string): Promise<Folder> {
    const version = folderVersion(name);
    if (version === undefined) throw new RpackError(`${workPath(name)}/ is not a version folder: its name must be a version such as 1.2.0`);
    const path = workPath(name, VERSION_FILE);
    const text = await ctx.project.read(path);
    if (text === undefined) throw new RpackError(`There is no ${path}; rpack new ${version} starts ${workPath(name)}/`);
    const file = parseVersionFile(text, path);
    const folder: Folder = { name, version, ...file };
    const releaseName = repo.config.released.get(name);
    if (releaseName !== undefined) {
        const release = repo.released.releases().find((r) => r.name === releaseName);
        if (release === undefined) throw new RpackError(`${CONFIG_FILE} says ${workPath(name)}/ is released as ${releaseName}, which isn't in ${RELEASES_DIR}/`);
        folder.release = release;
    }
    return folder;
}

function resolveBase(released: Released, folder: { name: string; base: string[] }): ReleaseInfo[] {
    return folder.base.map((entry) => {
        const release = tryResolve(released, entry);
        if (release === undefined) throw new RpackError(`${workPath(folder.name, VERSION_FILE)} names ${entry}, which isn't in ${RELEASES_DIR}/`);
        return release;
    });
}

function describeBase(released: Released, entries: string[]): string {
    if (entries.length === 0) return 'None, this is the first release';
    return entries.map((entry) => {
        const release = tryResolve(released, entry);
        return release !== undefined ? describeRelease(release) : entry;
    }).join(' + ');
}

function describeParents(parents: ReleaseInfo[]): string {
    return parents.length === 0 ? 'the first release' : `after ${parents.map(describeRelease).join(' + ')}`;
}

function highestOf(releases: ReleaseInfo[]): ReleaseInfo {
    return sortReleases(releases)[releases.length - 1]!;
}

function parentKey(list: ReleaseInfo[]): string {
    return list.map((r) => r.hash).sort().join(',');
}

function checkVersion(version: string): void {
    if (!isValidSemver(version)) throw new RpackError(`'${version}' is not a version (major.minor.patch)`);
}

async function checkParents(released: Released, version: string, parents: ReleaseInfo[]): Promise<void> {
    const maximal = new Set(await released.maximal(parents.map((p) => p.hash)));
    for (const parent of parents) {
        if (!maximal.has(parent.hash)) throw new RpackError(`${describeRelease(parent)} is in the past of another release in the base`);
        if (compareSemver(version, parent.version) <= 0) throw new RpackError(`${version} is not above its parent ${describeRelease(parent)}`);
    }
    if (parents.length === 0 && released.releases().length > 0) {
        throw new RpackError(`No release is below ${version}; every release after the first has parents`);
    }
}

const skeleton = (name: string, key: string) => `-- The ${name} catalog as this version should leave it: CREATE SCHEMA
-- statements, then one CREATE CATALOG. Every name says whose it is: $${key} is
-- the key in rpack.json, which signs the releases. AT LATEST may be written on
-- a group; a hash or a version set may not. A catalog VERSION or NOTE may
-- appear when it agrees with the release. A schema VERSION is the version a
-- release that changes the schema gives it; without one, the schema takes the
-- release's.

CREATE SCHEMA $${key}:${name}/main AS (
  TABLE items (
    name string
  )
);

CREATE CATALOG $${key}:${name} AS (
  TABLEGROUP main USING SCHEMA $${key}:${name}/main
);
`;

const schemaSkeleton = (name: string, key: string) => `-- The ${name} reusable schema as this version should leave it: one
-- CREATE SCHEMA statement. Its name says whose it is: $${key} is the key in
-- rpack.json, which signs its releases.

CREATE SCHEMA $${key}:${name} AS (
  TABLE items (
    name string
  )
);
`;

// A fork's source, as rpack import leaves it in a schema repository: the
// import, and one rule as an example, on a table the imported schema has.
function forkSkeleton(imported: string, fork: string, file: SchemaReleaseFile): string {
    const tables = (file.objects[0]?.create['tables'] ?? []) as { name?: unknown }[];
    const table = tables.find((t) => typeof t.name === 'string')?.name as string | undefined;
    return `-- ${fork}, a fork of ${imported}: the schema it is of, and what it changes in
-- it. Each release puts these rules on the imported version, so a later
-- version of ${imported} is followed with rpack import.

IMPORT SCHEMA ${imported} VERSION ${file.manifest.version.includes("'") ? '' : `'${file.manifest.version}'`};

ALTER SCHEMA ${imported} FORK TO ${fork} AS (
  ADD COLUMN ${table ?? '<table>'}.note string NULL
);
`;
}

const EMPTY_STAGING = '{}\n';

// `key` is the keystore's label for the key that signs the repository's
// releases, and `keyId` that key's id, which the repository's publishers then
// record under the label: `$<key>` in its sources is that key for everyone.
export async function initProject(
    project: RpackProject,
    name: string,
    key: string,
    options: { kind?: RpackKind; keyId?: string } = {},
): Promise<string[]> {
    if (await project.read(CONFIG_FILE) !== undefined) throw new RpackError(`There is a ${CONFIG_FILE} here already`);
    // The name and the key are checked before anything is written.
    const invalidName = invalidRepositoryName(name, 'init');
    if (invalidName !== undefined) throw new RpackError(invalidName);
    if (key.length === 0) throw new RpackError('A repository needs a key: the keystore label of the key that signs its releases');
    const invalid = invalidPublisherName(key);
    if (invalid !== undefined) throw new RpackError(`The key's label cannot be written in a name: ${invalid}`);
    const kind: RpackKind = options.kind ?? 'catalog';
    const lines: string[] = [];
    if (await project.read('.gitignore') === undefined) {
        await project.write('.gitignore', kind === 'schema' ? SCHEMA_GITIGNORE : GITIGNORE);
        lines.push('Wrote .gitignore');
    }
    for (const dir of [RELEASES_DIR, WORK_DIR]) if ((await project.list(dir)).length === 0) await project.writeFolder(dir, {});
    await writeConfig(project, {
        ...(kind === 'schema' ? { kind: 'schema' } : {}), name, key,
        ...(options.keyId !== undefined ? { publishers: { [key]: options.keyId } } : {}),
        released: new Map(),
    });
    lines.push(`Wrote ${CONFIG_FILE}${options.keyId !== undefined ? ` and ${PUBLISHERS_FILE}` : ''}; next: rpack new 1.0.0`);
    return lines;
}

async function freshStagingText(project: RpackProject, config: RpackConfig, parents: ReleaseInfo[]): Promise<string> {
    if (parents.length === 0) return EMPTY_STAGING;
    const folder = folderOf(config, highestOf(parents).name);
    return (folder !== undefined ? await project.read(workPath(folder, STAGING_FILE)) : undefined) ?? EMPTY_STAGING;
}

async function collectParentImportVersions(
    project: RpackProject,
    config: RpackConfig,
    parents: ReleaseInfo[],
    imports: Map<string, SchemaReleaseFile>,
    keys: KeyDirectory,
): Promise<Map<string, string[]>> {
    const named = namerOf({ keys, ...(keys.get(config.key) !== undefined ? { me: keys.get(config.key)!.keyId } : {}), known: knownKeys(config.imports) }, SOURCE_FILE);
    const listed = new Map<string, string[]>();
    for (const p of parents) {
        const folder = folderOf(config, p.name);
        if (folder === undefined) continue;
        const text = await project.read(releasedPath(folder, SOURCE_FILE));
        if (text === undefined) continue;
        const parsed = parseScript(text, { catalogVersionOptional: true });
        if (!parsed.ok) continue;
        for (const stmt of parsed.value.statements) {
            if (stmt.kind !== 'import-schema') continue;
            let name: string;
            try {
                name = named(stmt.name, stmt.nameKey, stmt.span);
            } catch {
                continue;
            }
            const cur = listed.get(name) ?? [];
            for (const version of stmt.versions) if (!cur.includes(version)) cur.push(version);
            listed.set(name, cur);
        }
    }
    const out = new Map<string, string[]>();
    for (const [name, versions] of listed) {
        const packs = versions.flatMap((v) => imports.get(`${name}@${v}`) ?? []);
        out.set(name, maximalImportedVersions(packs, versions));
    }
    return out;
}

// A folder's files as a release of `parents` starts them: the parents' merged
// catalog, written over the highest parent's released source, the highest
// parent folder's staging config, and empty upgrade-manual.sql and
// test-data.sql. With no parents, the skeleton. A CREATE CATALOG VERSION that
// names a parent was right for that release and is wrong for this one, so it
// is dropped; the release supplies the version.
async function writeFresh(project: RpackProject, repo: Repo, folder: string, parents: ReleaseInfo[]): Promise<void> {
    const { config, released, imports, keys } = repo;
    const at = (file: string) => workPath(folder, file);
    let source: string;
    if (parents.length === 0) {
        source = skeleton(config.name, config.key);
    } else {
        const base = await released.base(parents.map((p) => p.hash));
        if (base.clashes.length > 0) throw new RpackError(`The base can't be written as one ${SOURCE_FILE}: ${base.clashes.join('; ')}`);
        const highestFolder = folderOf(config, highestOf(parents).name);
        const text = highestFolder !== undefined ? await project.read(releasedPath(highestFolder, SOURCE_FILE)) : undefined;
        const importedVersions = await collectParentImportVersions(project, config, parents, imports, keys);
        const written = await writeSource(text ?? '', base.model, keys, config.key, { imports, importedVersions, known: knownKeys(config.imports) });
        source = stripCatalogVersion(written, new Set(parents.map((p) => p.version))).text;
    }
    await project.write(at(SOURCE_FILE), source);
    await project.write(at(UPGRADE_MANUAL_FILE), '');
    await project.write(at(TEST_DATA_FILE), '');
    await project.write(at(STAGING_FILE), await freshStagingText(project, config, parents));
}

async function writeVersionFile(project: RpackProject, folder: string, file: VersionFile): Promise<void> {
    await project.write(workPath(folder, VERSION_FILE), formatVersionFile(file));
}

function noteOption(note: string | undefined): { note?: string } {
    return note !== undefined ? { note } : {};
}

// A folder's version.json with another base; the note stays.
function rebased(folder: { note?: string }, base: string[]): VersionFile {
    return { base, ...noteOption(folder.note) };
}

// How a folder differs from the fresh start of `current`. Empty when writing
// it fresh on another base would lose nothing.
async function workingDifferences(project: RpackProject, repo: Repo, folder: Folder, current: ReleaseInfo[]): Promise<string[]> {
    const { config, released, keys } = repo;
    const at = (file: string) => workPath(folder.name, file);
    const reasons: string[] = [];
    for (const file of [UPGRADE_MANUAL_FILE, TEST_DATA_FILE]) {
        if (!isBlankSql(await project.read(at(file)))) reasons.push(`${at(file)} isn't empty`);
    }
    const text = await project.read(at(SOURCE_FILE));
    if (current.length === 0) {
        if (!isBlankSql(text) && text !== skeleton(config.name, config.key)) reasons.push(`${at(SOURCE_FILE)} holds work no release has`);
    } else if (!isBlankSql(text)) {
        try {
            const model = (await readSource(text!, keys, config.key, SOURCE_FILE, { version: folder.version, imports: repo.imports, known: knownKeys(config.imports) })).model;
            const left = modelDifferences(model, (await released.base(current.map((r) => r.hash))).model);
            if (left.length > 0) {
                reasons.push(`${at(SOURCE_FILE)} differs from ${current.map(describeRelease).join(' + ')}: ${left.slice(0, 3).join('; ')}${left.length > 3 ? '; ...' : ''}`);
            }
        } catch (err) {
            if (err instanceof SourceError) reasons.push(`${at(SOURCE_FILE)} can't be read (${err.message})`);
            else throw err;
        }
    }
    if ((await project.read(at(STAGING_FILE)) ?? '') !== await freshStagingText(project, config, current)) {
        reasons.push(`${at(STAGING_FILE)} differs from the base's copy`);
    }
    return reasons;
}

export type NewResult = { folder: string; parents: ReleaseInfo[]; lines: string[] };

// Starts work/<version>/ on `base` (release selectors), or by default on the
// releases below the version that no other one below it includes.
export async function newVersion(ctx: RpackContext, version: string, options: { base?: string[] } = {}): Promise<NewResult> {
    checkVersion(version);
    const config = await readConfig(ctx.project);
    if (config.kind === 'schema') return newSchemaVersion(ctx, config, version, options);
    return withRepo(ctx, async (repo) => {
        const folder = version;
        const same = repo.released.releases().filter((r) => r.version === version);
        if (same.length > 0) throw new RpackError(`Release ${version} already exists (${same.map((r) => r.name).join(', ')})`);
        if ((await ctx.project.list(workPath(folder))).length > 0) throw new RpackError(`${workPath(folder)}/ already exists`);
        const parents = options.base !== undefined && options.base.length > 0
            ? options.base.map((s) => resolveSelector(repo.released, s))
            : await repo.released.defaultParents(version);
        await checkParents(repo.released, version, parents);
        await writeFresh(ctx.project, repo, folder, parents);
        await writeVersionFile(ctx.project, folder, { base: parents.map((p) => p.name) });
        return { folder, parents, lines: [`Created ${workPath(folder)}/ for ${repo.config.name} ${version}, ${describeParents(parents)}.`] };
    });
}

// Puts a folder on another base and writes it fresh there. Refuses over work
// unless `force`. A released folder then holds a pending re-release.
export async function setBase(ctx: RpackContext, folderName: string, selectors: string[], options: { force?: boolean } = {}): Promise<string[]> {
    if (selectors.length === 0) throw new RpackError('Set base needs at least one release');
    const config = await readConfig(ctx.project);
    if (config.kind === 'schema') return setSchemaBase(ctx, config, folderName, selectors, options);
    return withRepo(ctx, async (repo) => {
        const folder = await readFolder(ctx, repo, folderName);
        const parents = selectors.map((s) => resolveSelector(repo.released, s));
        await checkParents(repo.released, folder.version, parents);
        const describe = describeParents(parents);
        const currentNames = folder.base.map((entry) => canonicalName(repo.released, entry)).sort();
        if (currentNames.join(',') === parents.map((p) => p.name).sort().join(',')) {
            return [`${workPath(folder.name)}/ is already ${describe}`];
        }
        if (options.force !== true) {
            const reasons = await workingDifferences(ctx.project, repo, folder, resolveBase(repo.released, folder));
            if (reasons.length > 0) throw new RpackError(`${reasons[0]}; pass --force to start ${folder.name} over on the new base`);
        }
        await writeFresh(ctx.project, repo, folder.name, parents);
        await writeVersionFile(ctx.project, folder.name, rebased(folder, parents.map((p) => p.name)));
        const lines = [`${folder.version} is now ${describe}.`];
        if (folder.release !== undefined) lines.push(`${folder.name} is released as ${folder.release.name}: rpack release --force re-releases it on the new base`);
        return lines;
    });
}

// Where a folder's release is drafted: every release, or for a released
// folder, the release files without it and the releases built on it. That is
// what releases/ would hold after a re-release, so the old release doesn't
// count as the version already existing.
type Surface = { released: Released; replaced: ReleaseInfo[]; close(): Promise<void> };

async function surfaceFor(repo: Repo, folder: Folder): Promise<Surface> {
    if (folder.release === undefined) return { released: repo.released, replaced: [], close: async () => {} };
    const replaced = [folder.release, ...await repo.released.descendants(folder.release.hash)];
    const names = new Set(replaced.map((r) => r.name));
    const files = [...repo.stored].filter(([name]) => !names.has(name)).map(([, s]) => s.file);
    const scratch = await Released.open(files, repo.config.name, repo.keys.labels());
    return { released: scratch, replaced, close: () => scratch.close() };
}

async function withSurface<T>(repo: Repo, folder: Folder, run: (surface: Surface) => Promise<T>): Promise<T> {
    const surface = await surfaceFor(repo, folder);
    try {
        return await run(surface);
    } finally {
        await surface.close();
    }
}

async function readInputs(project: RpackProject, folder: string): Promise<Inputs> {
    const path = workPath(folder, SOURCE_FILE);
    const source = await project.read(path);
    if (source === undefined) throw new RpackError(`There is no ${path}`);
    return { source, manual: (await project.read(workPath(folder, UPGRADE_MANUAL_FILE))) ?? '' };
}

// A source's names are the repository's own: every `$name` in it is one of
// the repository's publishers, or its own key. A name that only the developer
// has would mean nothing, or another key, to whoever builds the repository
// next.
//
// A name the developer has for a key the repository names otherwise is
// refused with the repository's name for it: adding it as a publisher would
// give that key a second name, which publishers.json refuses.
function checkNames(config: RpackConfig, keys: KeyDirectory, file: string, text: string): void {
    const tokens = lex(text);
    if (!tokens.ok) return;     // the source's reader says what does not read
    const issues: { message: string; where: { file: string; line: number; column: number } }[] = [];
    const seen = new Set<string>();
    for (const token of tokens.value) {
        let name: string;
        if (token.kind === 'variable') name = token.text.slice(1);
        else if (token.kind === 'name' && token.text.startsWith('$')) name = token.text.slice(1, token.text.indexOf(':'));
        else continue;
        if (name === 'me' || name === 'author' || name === config.key || config.publishers?.[name] !== undefined || seen.has(name)) continue;
        seen.add(name);
        const known = keys.get(name);
        const repositorys = known !== undefined ? repositoryNameOf(config, keys, known.keyId) : undefined;
        issues.push({
            message: repositorys !== undefined
                ? `$${name} is your name for the key this project calls $${repositorys}: write $${repositorys}`
                : `$${name} is not one of this project's publishers: rpack publisher add ${name}`,
            where: { file, line: token.span.line, column: token.span.column },
        });
    }
    if (issues.length > 0) throw new SourceError(issues);
}

// The repository's own name for a key: rpack.json's key, or one of its
// publishers. Only these: the directory's name for a key the repository
// doesn't name is the developer's own.
function repositoryNameOf(config: RpackConfig, keys: KeyDirectory, keyId: string): string | undefined {
    if (keys.get(config.key)?.keyId === keyId) return config.key;
    return Object.entries(config.publishers ?? {}).find(([, id]) => id === keyId)?.[0];
}

async function draftOn(
    repo: Repo, released: Released, version: string, parents: ReleaseInfo[], inputs: Inputs, note: string | undefined,
): Promise<ReleaseDraft> {
    const { config, imports, keys } = repo;
    checkNames(config, keys, SOURCE_FILE, inputs.source);
    checkNames(config, keys, UPGRADE_MANUAL_FILE, inputs.manual);
    let source;
    try {
        source = await readSource(inputs.source, keys, config.key, SOURCE_FILE, { version, ...(note !== undefined ? { note } : {}), imports, known: knownKeys(config.imports) });
    } catch (err) {
        if (!(err instanceof SourceError) || parents.length === 0) throw err;
        const hinted = hintReadOnlyFiles(err.issues, await released.base(parents.map((p) => p.hash)));
        throw hinted === undefined ? err : new SourceError(hinted);
    }
    return draftRelease({
        catalog: config.name, version, parents, released, source, nextText: inputs.manual, signer: keys.get(config.key)!,
        ...(config.imports !== undefined ? { imports: config.imports } : {}), keys,
    });
}

// A released folder's draft makes the update its release was made with: the
// same parents, and the same update.sql.
async function sameUpdate(project: RpackProject, repo: Repo, folder: Folder, draft: ReleaseDraft): Promise<boolean> {
    if (folder.release === undefined || draft.refusals.length > 0) return false;
    if (parentKey(draft.parents) !== [...folder.release.parents].sort().join(',')) return false;
    return formatUpgrade(draft, repo.keys.labels()) === await project.read(releasedPath(folder.name, UPDATE_FILE));
}

// ...and, with the same note, still makes its release.
async function matchesRelease(project: RpackProject, repo: Repo, folder: Folder, draft: ReleaseDraft): Promise<boolean> {
    return folder.note === folder.release?.note && await sameUpdate(project, repo, folder, draft);
}

// A released folder's signed inputs, base or note, byte for byte, differ from
// what its release was made from.
async function editedSinceRelease(project: RpackProject, repo: Repo, folder: Folder): Promise<boolean> {
    if (folder.note !== folder.release!.note) return true;
    for (const file of [SOURCE_FILE, UPGRADE_MANUAL_FILE]) {
        const working = await project.read(workPath(folder.name, file));
        const signed = await project.read(releasedPath(folder.name, file));
        if ((working ?? '') !== (signed ?? '')) return true;
    }
    const base = folder.base.map((entry) => canonicalName(repo.released, entry)).sort().join(',');
    const parents = folder.release!.parents.map((h) => repo.released.get(h)?.name ?? h).sort().join(',');
    return base !== parents;
}

// Where assembly broke: a source location, or a message with none.
function assemblyDetail(err: unknown): string[] {
    return err instanceof SourceError
        ? err.issues.map((issue) => `${formatWhere(issue.where)}${issue.message}`)
        : [err instanceof Error ? err.message : String(err)];
}

function releasedLine(folder: Folder, matches?: boolean): string | undefined {
    if (folder.release === undefined) return undefined;
    return `Released as ${folder.release.name}${matches === false ? '; changed since release' : ''}`;
}

export type DraftResult = { draft: ReleaseDraft; lines: string[] };

// The folder's release, counted: catalog, version, base, the release made
// from it, then the draft's shape. A failure before the draft exists still
// carries the header and where the source broke.
export async function statusOf(ctx: RpackContext, folderName: string): Promise<DraftResult> {
    const config = await readConfig(ctx.project);
    if (config.kind === 'schema') return statusOfSchema(ctx, config, folderName) as unknown as Promise<DraftResult>;
    return withRepo(ctx, async (repo) => {
        const folder = await readFolder(ctx, repo, folderName);
        return withSurface(repo, folder, async (surface) => {
            let draft: ReleaseDraft;
            try {
                const parents = resolveBase(surface.released, folder);
                draft = await draftOn(repo, surface.released, folder.version, parents, await readInputs(ctx.project, folder.name), folder.note);
            } catch (err) {
                const base = describeBase(repo.released, folder.base);
                throw new RpackError('', formatStatusError('catalog', repo.config.name, folder.version, base, assemblyDetail(err), releasedLine(folder)));
            }
            const matches = folder.release !== undefined ? await matchesRelease(ctx.project, repo, folder, draft) : undefined;
            return { draft, lines: [...formatStatus(draft, releasedLine(folder, matches)), ...nameWarnings(repo.keys)] };
        });
    });
}

export type BuildResult = DraftResult & {
    // For a released folder: whether build/update.sql is the one it was released with.
    matches?: boolean;
};

// A build that refuses or fails writes no build/update.sql, so it removes the
// one an earlier build left: what is in build/ is always this build's. The line
// says so when there was one.
async function removeEarlierBuild(project: RpackProject, folder: string): Promise<string[]> {
    const path = workPath(folder, `${BUILD_DIR}/${UPDATE_FILE}`);
    if (await project.read(path) === undefined) return [];
    await project.remove(path);
    return [`Removed the earlier ${BUILD_DIR}/${UPDATE_FILE}`];
}

// Writes work/<version>/build/update.sql. A refusal writes nothing, removes
// any earlier build/update.sql, and returns the draft's refusals as the lines.
export async function buildVersion(ctx: RpackContext, folderName: string): Promise<BuildResult> {
    const config = await readConfig(ctx.project);
    if (config.kind === 'schema') return buildSchemaVersion(ctx, config, folderName) as unknown as Promise<BuildResult>;
    return withRepo(ctx, async (repo) => {
        const folder = await readFolder(ctx, repo, folderName);
        return withSurface(repo, folder, async (surface) => {
            let draft: ReleaseDraft;
            try {
                const parents = resolveBase(surface.released, folder);
                draft = await draftOn(repo, surface.released, folder.version, parents, await readInputs(ctx.project, folder.name), folder.note);
            } catch (err) {
                const removed = await removeEarlierBuild(ctx.project, folder.name);
                throw new RpackError('', [`Error assembling ${folder.version}`, ...assemblyDetail(err), ...removed]);
            }
            const labels = repo.keys.labels();
            if (draft.refusals.length > 0) {
                return { draft, lines: [...formatDraft(draft, labels), ...await removeEarlierBuild(ctx.project, folder.name)] };
            }
            await ctx.project.write(workPath(folder.name, `${BUILD_DIR}/${UPDATE_FILE}`), formatUpgrade(draft, labels));
            const lines = [`Generated ${BUILD_DIR}/${UPDATE_FILE}`];
            const result: BuildResult = { draft, lines };
            if (folder.release !== undefined) {
                const update = await sameUpdate(ctx.project, repo, folder, draft);
                result.matches = update && folder.note === folder.release.note;
                const name = folder.release.name;
                const again = `rpack release --force re-releases ${folder.version}`;
                lines.push(result.matches
                    ? `It is the update.sql ${name} was released with`
                    : update
                        ? `It is the update.sql ${name} was released with, but ${VERSION_FILE}'s note differs: ${again}`
                        : `It differs from the update.sql ${name} was released with: ${again}`);
            }
            lines.push(...formatForks(draft));
            if (draft.warnings.length > 0) {
                lines.push('', 'warnings');
                for (const warning of draft.warnings) lines.push(`  ${warning.message}`);
            }
            lines.push(...nameWarnings(repo.keys));
            return result;
        });
    });
}

export type FolderInfo = {
    folder: string;
    version: string;
    // version.json's base, by name.
    base: string[];
    release?: ReleaseInfo;
    // A released folder that still makes its release, so staging can replay
    // the release file instead of signing a new one.
    unchanged: boolean;
};

export async function describeFolder(ctx: RpackContext, folderName: string): Promise<FolderInfo> {
    return withRepo(ctx, async (repo) => {
        const folder = await readFolder(ctx, repo, folderName);
        const info: FolderInfo = {
            folder: folder.name,
            version: folder.version,
            base: folder.base.map((entry) => canonicalName(repo.released, entry)),
            unchanged: false,
        };
        if (folder.release === undefined) return info;
        info.release = folder.release;
        if (!await editedSinceRelease(ctx.project, repo, folder)) {
            info.unchanged = true;
            return info;
        }
        info.unchanged = await withSurface(repo, folder, async (surface) => {
            try {
                const parents = resolveBase(surface.released, folder);
                const draft = await draftOn(repo, surface.released, folder.version, parents, await readInputs(ctx.project, folder.name), folder.note);
                return await matchesRelease(ctx.project, repo, folder, draft);
            } catch {
                return false;
            }
        });
        return info;
    });
}

export type ProducedVersion = { produced: ProducedRelease; draft: ReleaseDraft };

// The folder's release, signed, without writing anything: staging keeps the
// file inside its own host folder. A released folder is signed as its
// re-release would be.
export async function produceVersion(ctx: RpackContext, folderName: string, unlock: Unlock): Promise<ProducedVersion> {
    return withRepo(ctx, async (repo) => {
        const folder = await readFolder(ctx, repo, folderName);
        return withSurface(repo, folder, async (surface) => {
            const parents = resolveBase(surface.released, folder);
            const draft = await draftOn(repo, surface.released, folder.version, parents, await readInputs(ctx.project, folder.name), folder.note);
            if (draft.refusals.length > 0) throw new RpackError('the release is refused', formatDraft(draft, repo.keys.labels()));
            const produced = await produceRelease(draft, surface.released, await unlock(signingLabel(repo.keys, repo.config)), noteOption(folder.note));
            return { produced, draft };
        });
    });
}

export type ReleaseOptions = {
    // Re-release a released folder.
    force?: boolean;
    // Shown what the release would do before anything is written; false aborts.
    confirm?: (preview: ReleasePreview) => Promise<boolean>;
    // Go ahead without `confirm`, even when a re-release rebuilds releases built on it.
    yes?: boolean;
};

export type ReleaseResult = {
    produced: ProducedRelease;
    draft: ReleaseDraft;
    // A re-release's dependents, made again on it, by version.
    rebuilt: ProducedRelease[];
    lines: string[];
};

async function writeReleased(project: RpackProject, folder: string, inputs: Inputs, upgrade: string): Promise<void> {
    await project.writeFolder(releasedPath(folder), {
        [SOURCE_FILE]: inputs.source,
        [UPGRADE_MANUAL_FILE]: inputs.manual,
        [UPDATE_FILE]: upgrade,
    });
}

// Signs the folder's release, with version.json's note, then writes
// releases/<name>.rpack, work/<version>/.released/ and rpack.json's entry, in
// that order. The working files are never written. A released folder needs
// `force`: see `rerelease`.
export async function releaseVersion(ctx: RpackContext, folderName: string, unlock?: Unlock, options: ReleaseOptions = {}): Promise<ReleaseResult> {
    const config = await readConfig(ctx.project);
    if (unlock === undefined) throw new RpackError('A release is signed: it requires a keystore unlock callback');
    if (config.kind === 'schema') return releaseSchemaVersion(ctx, config, folderName, unlock, options) as unknown as Promise<ReleaseResult>;
    return withRepo(ctx, async (repo) => {
        const folder = await readFolder(ctx, repo, folderName);
        if (folder.release !== undefined) {
            if (options.force !== true) {
                throw new RpackError(`${folder.name} is released as ${folder.release.name}; rpack release --force re-releases it, and rpack new <version> starts another version`);
            }
            return rerelease(ctx, repo, folder, unlock, options);
        }
        const { config, released, keys } = repo;
        const parents = resolveBase(released, folder);
        const inputs = await readInputs(ctx.project, folder.name);
        const draft = await draftOn(repo, released, folder.version, parents, inputs, folder.note);
        if (draft.refusals.length > 0) throw new RpackError('the release is refused', formatDraft(draft, keys.labels()));
        // The key is checked before the question: yes is never the answer to a release that can't be signed.
        const label = signingLabel(keys, config);
        const confirm = options.yes === true ? undefined : options.confirm;
        if (confirm !== undefined && !await confirm({ catalog: config.name, draft, rebuilt: [], repointed: [] })) throw new RpackError('aborted');
        const produced = await produceRelease(draft, released, await unlock(label), noteOption(folder.note));

        await ctx.project.write(`${RELEASES_DIR}/${produced.name}.rpack`, produced.text);
        await writeReleased(ctx.project, folder.name, inputs, formatUpgrade(draft, keys.labels()));
        config.released.set(folder.name, produced.name);
        await writeConfig(ctx.project, config);
        return {
            produced, draft, rebuilt: [],
            lines: [`released ${produced.name}: wrote ${RELEASES_DIR}/${produced.name}.rpack and ${releasedPath(folder.name)}/`, ...nameWarnings(keys)],
        };
    });
}

// The unreleased folders whose version.json names one of `replaced`, with the
// base by name: `canonical` gives the name a base entry stands for.
async function unreleasedOn(
    project: RpackProject, config: RpackConfig, canonical: (entry: string) => string, replaced: Set<string>,
): Promise<{ folder: string; file: VersionFile }[]> {
    const out: { folder: string; file: VersionFile }[] = [];
    for (const folder of await listFolders(project)) {
        if (config.released.has(folder)) continue;
        const file = await readVersionFile(project, folder);
        const base = file.base.map(canonical);
        if (base.some((name) => replaced.has(name))) out.push({ folder, file: { ...file, base } });
    }
    return out;
}

async function readVersionFile(project: RpackProject, folder: string): Promise<VersionFile> {
    const path = workPath(folder, VERSION_FILE);
    return parseVersionFile((await project.read(path))!, path);
}

// A repository's version folders under work/, in version order: the ones a
// command run at its root can name, where it needs one.
export async function listFolders(project: RpackProject): Promise<string[]> {
    const out: string[] = [];
    for (const name of await project.list(WORK_DIR)) {
        if (folderVersion(name) === undefined) continue;
        if (await project.read(workPath(name, VERSION_FILE)) === undefined) continue;
        out.push(name);
    }
    return out.sort(compareFolders);
}

type Made = { folder: string; replaces: ReleaseInfo; produced: ProducedRelease; draft: ReleaseDraft; inputs: Inputs; version: VersionFile };

// Replaces a released folder's release with one made from its working files.
// Everything is made in a scratch replica without the release and the
// releases built on it (its dependents): the new release first, then each
// dependent again, by version, from its own folder's working files and note on
// the remapped base. A dependent without a folder, or one that doesn't build,
// fails the whole re-release.
//
// A release's hash covers its signature, so only the signed releases tell
// what changed: the key is unlocked and all of them are made before anything
// is asked. When each has the hash of the release it replaces, nothing is
// replaced or asked, and each folder's .released/ is written, so the folders
// read as released again. Otherwise the preview is shown, and then, in order:
// the new release files, each folder's .released/, the dependents' and
// unreleased folders' version.json, rpack.json, and last the replaced release
// files are removed.
async function rerelease(ctx: RpackContext, repo: Repo, folder: Folder, unlock: Unlock, options: ReleaseOptions): Promise<ReleaseResult> {
    const { config, keys } = repo;
    const labels = keys.labels();
    const old = folder.release!;
    return withSurface(repo, folder, async (surface) => {
        const scratch = surface.released;
        const dependents = surface.replaced.slice(1);
        const folders = new Map<string, string>();
        for (const d of dependents) {
            const f = folderOf(config, d.name);
            if (f === undefined) throw new RpackError(`${d.name} is built on ${old.name} and has no work folder, so it can't be re-released on the new ${old.version}`);
            folders.set(d.name, f);
        }

        const inputs = await readInputs(ctx.project, folder.name);
        const draft = await draftOn(repo, scratch, folder.version, resolveBase(scratch, folder), inputs, folder.note);
        if (draft.refusals.length > 0) throw new RpackError('the re-release is refused', formatDraft(draft, labels));
        if (await matchesRelease(ctx.project, repo, folder, draft)) {
            throw new RpackError(`nothing to re-release: ${workPath(folder.name)}/ makes ${old.name} as it is`);
        }

        const confirm = options.yes === true ? undefined : options.confirm;
        if (dependents.length > 0 && confirm === undefined && options.yes !== true) {
            throw new RpackError(`Re-releasing ${folder.version} re-releases ${dependents.map((d) => d.version).join(', ')} too, built on it: `
                + 'run it on a terminal to review that, or pass --yes');
        }

        const key = await unlock(signingLabel(repo.keys, config));
        const produced = await produceRelease(draft, scratch, key, noteOption(folder.note));
        const renamed = new Map([[old.name, produced.name]]);
        const made: Made[] = [{ folder: folder.name, replaces: old, produced, draft, inputs, version: rebased(folder, folder.base) }];
        const rebuilt: RebuiltRelease[] = [];
        for (const d of dependents) {
            const dFolder = await readFolder(ctx, repo, folders.get(d.name)!);
            const base = dFolder.base.map((entry) => {
                const name = canonicalName(repo.released, entry);
                return renamed.get(name) ?? name;
            });
            const dInputs = await readInputs(ctx.project, dFolder.name);
            let dDraft: ReleaseDraft;
            try {
                dDraft = await draftOn(repo, scratch, dFolder.version, resolveBase(scratch, { name: dFolder.name, base }), dInputs, dFolder.note);
            } catch (err) {
                throw new RpackError(`${d.version} can't be re-released on the new ${old.version}; nothing was written`, [`Error assembling ${d.version}`, ...assemblyDetail(err)]);
            }
            if (dDraft.refusals.length > 0) {
                throw new RpackError(`${d.version} doesn't build on the new ${old.version}; nothing was written`, formatDraft(dDraft, labels));
            }
            const edited = await editedSinceRelease(ctx.project, repo, dFolder);
            const dProduced = await produceRelease(dDraft, scratch, key, noteOption(dFolder.note));
            renamed.set(d.name, dProduced.name);
            if (dProduced.hash !== d.hash) rebuilt.push({ folder: dFolder.name, replaces: d, draft: dDraft, edited });
            made.push({ folder: dFolder.name, replaces: d, produced: dProduced, draft: dDraft, inputs: dInputs, version: rebased(dFolder, base) });
        }

        const unchanged = (m: Made) => `${m.replaces.name} is unchanged: the re-release is the same release. Wrote ${releasedPath(m.folder)}/`;
        const changed = made.filter((m) => m.produced.hash !== m.replaces.hash);
        if (changed.length === 0) {
            for (const m of made) await writeReleased(ctx.project, m.folder, m.inputs, formatUpgrade(m.draft, labels));
            return { produced, draft, rebuilt: made.slice(1).map((m) => m.produced), lines: made.map(unchanged) };
        }

        const repointed = await unreleasedOn(ctx.project, config, (entry) => canonicalName(repo.released, entry), new Set(changed.map((m) => m.replaces.name)));
        const preview: ReleasePreview = {
            catalog: config.name, draft, replaces: old, rebuilt, repointed: repointed.map((u) => u.folder),
            ...(produced.hash === old.hash ? { same: true } : {}),
        };
        if (confirm !== undefined && !await confirm(preview)) throw new RpackError('aborted');

        for (const m of made) await ctx.project.write(`${RELEASES_DIR}/${m.produced.name}.rpack`, m.produced.text);
        for (const m of made) await writeReleased(ctx.project, m.folder, m.inputs, formatUpgrade(m.draft, labels));
        for (const m of made.slice(1)) await writeVersionFile(ctx.project, m.folder, m.version);
        for (const u of repointed) {
            await writeVersionFile(ctx.project, u.folder, { ...u.file, base: u.file.base.map((name) => renamed.get(name) ?? name) });
        }
        for (const m of made) config.released.set(m.folder, m.produced.name);
        await writeConfig(ctx.project, config);
        const removed: string[] = [];
        const kept = new Set(made.map((m) => m.produced.name));
        for (const r of surface.replaced) {
            const stored = repo.stored.get(r.name);
            if (stored === undefined || kept.has(r.name)) continue;
            await ctx.project.remove(stored.path);
            removed.push(stored.path);
        }

        const lines = [produced.hash === old.hash
            ? unchanged(made[0]!)
            : `re-released ${produced.name}: wrote ${RELEASES_DIR}/${produced.name}.rpack and ${releasedPath(folder.name)}/`];
        for (const m of made.slice(1)) {
            lines.push(m.produced.hash === m.replaces.hash ? unchanged(m) : `re-released ${m.produced.name} on it, from ${workPath(m.folder)}/`);
        }
        if (removed.length > 0) lines.push(`removed ${removed.join(', ')}`);
        for (const u of repointed) {
            lines.push(`${workPath(u.folder, VERSION_FILE)} now names the new releases; ${u.folder} was written against the old ${old.version}: check it`);
        }
        return { produced, draft, rebuilt: made.slice(1).map((m) => m.produced), lines };
    });
}

// The releases by version, each with its tag and parents, and the lower ones
// no higher release includes; then the unreleased work folders.
export async function logReleases(ctx: RpackContext): Promise<string[]> {
    const config = await readConfig(ctx.project);
    if (config.kind === 'schema') return logSchemaReleases(ctx, config);
    return withRepo(ctx, async (repo) => {
        const { config, released } = repo;
        const releases = released.releases();
        const folders = await listFolders(ctx.project);
        const versionOf = (hash: B64Hash) => released.get(hash)?.version ?? hash.slice(0, 8);
        const lines: string[] = [];
        const width = Math.max(4, ...releases.map((r) => r.version.length));
        const changed = new Map<string, string>();
        for (const name of folders) {
            const releaseName = config.released.get(name);
            if (releaseName === undefined) continue;
            const folder = await readFolder(ctx, repo, name);
            if (await editedSinceRelease(ctx.project, repo, folder)) changed.set(releaseName, name);
        }
        for (const release of releases) {
            const after = release.parents.length === 0 ? 'the first release' : `after ${release.parents.map(versionOf).join(' + ')}`;
            const higher = releases.filter((r) => compareSemver(r.version, release.version) > 0);
            let open = false;
            if (higher.length > 0) {
                open = true;
                for (const h of higher) if (await released.isBelow(release.hash, h.hash)) { open = false; break; }
            }
            const edited = changed.get(release.name);
            lines.push(`${release.version.padEnd(width)}  ${release.tag}  ${after}${release.note !== undefined ? `  "${release.note}"` : ''}`
                + `${open ? '  (no higher release includes it)' : ''}${edited !== undefined ? `  (${workPath(edited)}/ changed since release)` : ''}`);
        }
        for (const name of folders) {
            if (config.released.has(name)) continue;
            const { base } = await readVersionFile(ctx.project, name);
            const after = base.length === 0 ? 'the first release' : `after ${base.map((entry) => tryResolve(released, entry)?.version ?? entry).join(' + ')}`;
            lines.push(`${'work'.padEnd(width)}  ${name}  ${after}`);
        }
        if (lines.length === 0) lines.push('No releases or work folders yet; rpack new 1.0.0 starts one');
        return lines;
    });
}

// --- Schema repository ("kind": "schema") commands ---
//
// The same commands over a repository that releases one schema. Each release
// is an entry of the schema, signed with rpack.json's key.

type StoredSchema = { path: string; file: SchemaReleaseFile };

type SchemaRepo = {
    config: RpackConfig;
    stored: Map<string, StoredSchema>;
    released: ReleasedSchemas;
    // A fork's repository: the release files of the schema it imports, as
    // rpack.json locks them. Empty for a schema of the repository's own.
    imports: Map<string, SchemaReleaseFile>;
    keys: KeyDirectory;
};

// The release files a fork's repository imports, each once.
function upstreamOf(imports: Map<string, SchemaReleaseFile>): SchemaReleaseFile[] {
    return [...new Set(imports.values())];
}

async function readStoredSchemas(project: RpackProject): Promise<Map<string, StoredSchema>> {
    const stored = new Map<string, StoredSchema>();
    for (const name of (await project.list(RELEASES_DIR)).filter((n) => n.endsWith('.rpack')).sort()) {
        const path = `${RELEASES_DIR}/${name}`;
        let file: SchemaReleaseFile;
        try {
            file = parseSchemaReleaseFile((await project.read(path))!);
        } catch (err) {
            throw new RpackError(`${path}: ${err instanceof Error ? err.message : String(err)}`);
        }
        const m = file.manifest;
        const rel = releaseName(m.name, m.version, m.release);
        if (!stored.has(rel)) stored.set(rel, { path, file });
    }
    return stored;
}

async function openReleasedSchemas(files: SchemaReleaseFile[], name: string, upstream: SchemaReleaseFile[] = []): Promise<ReleasedSchemas> {
    try {
        return await ReleasedSchemas.open(files, name, upstream);
    } catch (err) {
        throw new RpackError(err instanceof Error ? err.message : String(err));
    }
}

async function withSchemaRepo<T>(ctx: RpackContext, config: RpackConfig, run: (repo: SchemaRepo) => Promise<T>): Promise<T> {
    const stored = await readStoredSchemas(ctx.project);
    let imports = new Map<string, SchemaReleaseFile>();
    if (Object.keys(config.imports ?? {}).length > 0) {
        try {
            imports = await readLockedImports(ctx.project, config);
        } catch (err) {
            throw new RpackError(err instanceof Error ? err.message : String(err));
        }
    }
    const keys = repoKeys(ctx, config).withPublicKeys(publicKeysIn([...[...stored.values()].map((s) => s.file), ...imports.values()]));
    const released = await openReleasedSchemas([...stored.values()].map((s) => s.file), config.name, upstreamOf(imports));
    try {
        return await run({ config, stored, released, imports, keys });
    } finally {
        await released.close();
    }
}

function tryResolveSchema(released: ReleasedSchemas, selector: string): ReleaseInfo | undefined {
    try {
        return released.resolve(selector);
    } catch {
        return undefined;
    }
}

function resolveSchemaSelector(released: ReleasedSchemas, selector: string): ReleaseInfo {
    try {
        return released.resolve(selector);
    } catch (err) {
        throw new RpackError(err instanceof Error ? err.message : String(err));
    }
}

// The name a base entry stands for; an entry no release matches stays as written.
function canonicalSchemaName(released: ReleasedSchemas, entry: string): string {
    return tryResolveSchema(released, entry)?.name ?? entry;
}

function resolveSchemaBase(released: ReleasedSchemas, folder: { name: string; base: string[] }): ReleaseInfo[] {
    return folder.base.map((entry) => {
        const release = tryResolveSchema(released, entry);
        if (release === undefined) throw new RpackError(`${workPath(folder.name, VERSION_FILE)} names ${entry}, which isn't in ${RELEASES_DIR}/`);
        return release;
    });
}

async function readSchemaFolder(ctx: RpackContext, repo: SchemaRepo, name: string): Promise<Folder> {
    const version = folderVersion(name);
    if (version === undefined) throw new RpackError(`${workPath(name)}/ is not a version folder: its name must be a version such as 1.2.0`);
    const path = workPath(name, VERSION_FILE);
    const text = await ctx.project.read(path);
    if (text === undefined) throw new RpackError(`There is no ${path}; rpack new ${version} starts ${workPath(name)}/`);
    const file = parseVersionFile(text, path);
    const folder: Folder = { name, version, ...file };
    const relName = repo.config.released.get(name);
    if (relName !== undefined) {
        const release = repo.released.releases().find((r) => r.name === relName);
        if (release === undefined) throw new RpackError(`${CONFIG_FILE} says ${workPath(name)}/ is released as ${relName}, which isn't in ${RELEASES_DIR}/`);
        folder.release = release;
    }
    return folder;
}

function checkSchemaParents(released: ReleasedSchemas, version: string, parents: ReleaseInfo[]): void {
    const maximal = new Set(released.maximal(parents.map((p) => p.hash)));
    for (const parent of parents) {
        if (!maximal.has(parent.hash)) throw new RpackError(`${describeRelease(parent)} is in the past of another release in the base`);
        if (compareSemver(version, parent.version) <= 0) throw new RpackError(`${version} is not above its parent ${describeRelease(parent)}`);
    }
    if (parents.length === 0 && released.releases().length > 0) {
        throw new RpackError(`No release is below ${version}; every release after the first has parents`);
    }
}

// The names a fork's source writes, as the repository has them.
function forkNamer(repo: SchemaRepo): Namer {
    const { config, keys } = repo;
    const me = keys.get(config.key)?.keyId;
    return namerOf({ keys, ...(me !== undefined ? { me } : {}), known: knownKeys(config.imports) }, SCHEMA_SOURCE_FILE);
}

// The target-schema.sql a fork's folder starts from on `parents`. A fork's
// source is its rules, which no release holds as text, so on one parent it is
// the source that parent was released with. On several it is made as a
// catalog's is (writeFresh): the highest parent's source, importing the
// highest of the versions the parents import, and with its rules written
// again from the parents' merged schema when they no longer give it
// (`rewritten`). A rule that is written again is the difference of two
// schemas, so a RESTORE is not: the merged schema holds no backfill value, and
// the build names the RESTORE that a column coming back needs.
async function forkSourceOn(project: RpackProject, repo: SchemaRepo, parents: ReleaseInfo[]): Promise<{ text: string; rewritten: boolean }> {
    const { config, released, imports } = repo;
    const sources = new Map<B64Hash, string>();
    for (const parent of parents) {
        const folder = folderOf(config, parent.name);
        const text = folder !== undefined ? await project.read(releasedPath(folder, SCHEMA_SOURCE_FILE)) : undefined;
        if (text === undefined) throw new RpackError(`${describeRelease(parent)} has no released ${SCHEMA_SOURCE_FILE} to start from: a fork's source is kept in its version folder`);
        sources.set(parent.hash, text);
    }
    const highest = highestOf(parents);
    const text = sources.get(highest.hash)!;
    if (parents.length === 1) return { text, rewritten: false };

    const statementsOf = (source: string) => {
        const parsed = parseScript(source, { catalogVersionOptional: true });
        return parsed.ok ? parsed.value.statements : [];
    };
    const importOf = (source: string) => statementsOf(source).find((s): s is ImportSchemaStatement => s.kind === 'import-schema');
    const statement = importOf(text);
    if (statement === undefined) throw new RpackError(`the released ${SCHEMA_SOURCE_FILE} of ${describeRelease(highest)} imports no schema`);
    const named = forkNamer(repo);
    const name = named(statement.name, statement.nameKey, statement.span);
    const listed: string[] = [];
    for (const source of sources.values()) {
        for (const version of importOf(source)?.versions ?? []) if (!listed.includes(version)) listed.push(version);
    }
    const versions = maximalImportedVersions(listed.flatMap((v) => imports.get(`${name}@${v}`) ?? []), listed);
    const start = upsertImportStatement(text, name, versions, config);

    const read = (source: string) => readForkSource(source, { name: config.name, key: config.key }, named, imports);
    const merged = await released.base(parents.map((p) => p.hash));
    const merge = parents.map(describeRelease).join(' + ');
    try {
        if (tableDifferences(config.name, (await read(start)).model.tables, merged.tables).length === 0) return { text: start, rewritten: false };
    } catch (err) {
        // rules that no longer apply on the imported versions are written again too
        if (!(err instanceof SourceError)) throw err;
    }

    // The rules again: what takes the imported versions to the merged schema.
    const upstream = await read(`IMPORT SCHEMA ${name} VERSION ${versions.map((v) => renderLiteral(v)).join(', ')};\n`).catch((err: unknown) => {
        if (!(err instanceof SourceError)) throw err;
        throw new RpackError(`The merge of ${merge} can't be written as one ${SCHEMA_SOURCE_FILE}: ${err.issues.map((issue) => issue.message).join('; ')}`);
    });
    let block: string;
    try {
        if (paramDifferences(config.name, upstream.model.params, merged.params).length > 0) {
            throw new WriteSourceError(`their merge changes the parameters of ${name}, which an ALTER SCHEMA cannot express`);
        }
        block = synthesizeFork(name, upstream.forkName, upstream.model.tables, merged.tables, upstream.model.params);
    } catch (err) {
        if (err instanceof WriteSourceError) throw new RpackError(`The merge of ${merge} can't be written as one ${SCHEMA_SOURCE_FILE}: ${err.message}`);
        throw err;
    }
    if (block.length === 0) {
        throw new RpackError(`The merge of ${merge} is ${name} as it is, and a fork states what it changes: there is no ${SCHEMA_SOURCE_FILE} to start from`);
    }
    const statements = statementsOf(start);
    const importing = statements.find((s): s is ImportSchemaStatement => s.kind === 'import-schema')!;
    const alters = statements.filter((s): s is AlterSchemaStatement => s.kind === 'alter-schema');
    const rewritten = writeForkRules(start, importing, alters, block);
    let left: string[];
    try {
        left = tableDifferences(config.name, (await read(rewritten)).model.tables, merged.tables);
    } catch (err) {
        if (!(err instanceof SourceError)) throw err;
        left = err.issues.map((issue) => issue.message);
    }
    if (left.length > 0) throw new RpackError(`the ${SCHEMA_SOURCE_FILE} written for the merge of ${merge} doesn't give it (a bug in rpack): ${left.join('; ')}`);
    return { text: rewritten, rewritten: true };
}

// Writes a folder's starting files on `parents`, and says how a fork's source
// was made when it was written again from the parents' merge.
async function writeSchemaFresh(project: RpackProject, repo: SchemaRepo, folder: string, parents: ReleaseInfo[]): Promise<string[]> {
    const { config, released } = repo;
    const at = (file: string) => workPath(folder, file);
    const lines: string[] = [];
    let source: string;
    if (parents.length === 0) source = schemaSkeleton(config.name, config.key);
    else if (released.forks) {
        const fresh = await forkSourceOn(project, repo, parents);
        source = fresh.text;
        if (fresh.rewritten) {
            lines.push(`${at(SCHEMA_SOURCE_FILE)} has the rules of ${describeRelease(highestOf(parents))} written again, to give the merge of ${parents.map(describeRelease).join(' + ')}`);
        }
    } else source = renderSchemaSource((await released.base(parents.map((p) => p.hash))).model, config.key);
    await project.write(at(SCHEMA_SOURCE_FILE), source);
    await project.write(at(UPGRADE_MANUAL_FILE), '');
    return lines;
}

async function newSchemaVersion(
    ctx: RpackContext,
    config: RpackConfig,
    version: string,
    options: { base?: string[] } = {},
): Promise<NewResult> {
    return withSchemaRepo(ctx, config, async (repo) => {
        const { released } = repo;
        if (await ctx.project.read(workPath(version, VERSION_FILE)) !== undefined) {
            throw new RpackError(`${workPath(version)}/ exists; work in it or remove it first`);
        }
        for (const r of released.releases()) {
            if (r.version === version) throw new RpackError(`${describeRelease(r)} is already released`);
        }
        const parents = options.base !== undefined && options.base.length > 0
            ? options.base.map((s) => resolveSchemaSelector(released, s))
            : released.defaultParents(version);
        checkSchemaParents(released, version, parents);
        await writeVersionFile(ctx.project, version, { base: parents.map((p) => p.name) });
        const fresh = await writeSchemaFresh(ctx.project, repo, version, parents);

        const lines = [`Started ${workPath(version)}/ (${describeParents(parents)})`, ...fresh];
        for (const lower of released.outside(version, parents.map((p) => p.hash))) {
            lines.push(`Warning: ${describeRelease(lower)} is below ${version} and not in its base; rpack set base can include it`);
        }
        lines.push(`Next: edit ${workPath(version, SCHEMA_SOURCE_FILE)}, then rpack build`);
        return { folder: version, parents, lines };
    });
}

async function setSchemaBase(
    ctx: RpackContext,
    config: RpackConfig,
    folderName: string,
    selectors: string[],
    options: { force?: boolean } = {},
): Promise<string[]> {
    return withSchemaRepo(ctx, config, async (repo) => {
        const { released } = repo;
        const folder = await readSchemaFolder(ctx, repo, folderName);
        const parents = selectors.map((s) => resolveSchemaSelector(released, s));
        checkSchemaParents(released, folder.version, parents);
        const current = folder.base.flatMap((entry) => {
            const r = tryResolveSchema(released, entry);
            return r !== undefined ? [r] : [];
        });
        if (parentKey(current) === parentKey(parents) && current.length === folder.base.length) {
            return [`${workPath(folder.name)}/ is already based on ${parents.map(describeRelease).join(' + ')}`];
        }
        if (!options.force) {
            const at = (file: string) => workPath(folder.name, file);
            const reasons: string[] = [];
            if (!isBlankSql(await ctx.project.read(at(UPGRADE_MANUAL_FILE)))) reasons.push(`${at(UPGRADE_MANUAL_FILE)} isn't empty`);
            const text = await ctx.project.read(at(SCHEMA_SOURCE_FILE));
            if (current.length === 0) {
                if (!isBlankSql(text) && text !== schemaSkeleton(config.name, config.key)) reasons.push(`${at(SCHEMA_SOURCE_FILE)} holds work no release has`);
            } else if (!isBlankSql(text) && released.forks) {
                // a fork's source is its rules: it is compared as text with the one rpack new writes on the current base
                const fresh = await forkSourceOn(ctx.project, repo, current).then((f) => f.text, () => undefined);
                if (text !== fresh) reasons.push(`${at(SCHEMA_SOURCE_FILE)} differs from ${current.map(describeRelease).join(' + ')}`);
            } else if (!isBlankSql(text)) {
                try {
                    const src = readSchemaSource(text!, config.name, config.key, SCHEMA_SOURCE_FILE, folder.version, repo.keys);
                    const base = await released.base(current.map((r) => r.hash));
                    const left = [...paramDifferences(config.name, src.model.params, base.params), ...tableDifferences(config.name, src.model.tables, base.tables)];
                    if (left.length > 0) reasons.push(`${at(SCHEMA_SOURCE_FILE)} differs from ${current.map(describeRelease).join(' + ')}`);
                } catch (err) {
                    reasons.push(`${at(SCHEMA_SOURCE_FILE)} has errors: ${err instanceof Error ? err.message : String(err)}`);
                }
            }
            if (reasons.length > 0) {
                throw new RpackError(`Refusing to overwrite ${workPath(folder.name)}/ (${reasons.join('; ')}); pass --force to replace it with the new base`);
            }
        }
        await writeVersionFile(ctx.project, folder.name, rebased(folder, parents.map((p) => p.name)));
        const fresh = await writeSchemaFresh(ctx.project, repo, folder.name, parents);
        return [`Rebased ${workPath(folder.name)}/ onto ${parents.map(describeRelease).join(' + ')}; ${workPath(folder.name, SCHEMA_SOURCE_FILE)} rewritten from the new base`, ...fresh];
    });
}

async function readSchemaInputs(project: RpackProject, folder: string): Promise<Inputs> {
    const sourcePath = workPath(folder, SCHEMA_SOURCE_FILE);
    const source = await project.read(sourcePath);
    if (source === undefined) throw new RpackError(`There is no ${sourcePath}`);
    const manual = (await project.read(workPath(folder, UPGRADE_MANUAL_FILE))) ?? '';
    return { source, manual };
}

// Where a schema folder's release is drafted: every release, or for a released
// folder, the release files without its own and the ones built on it, as
// `surfaceFor` has it for a catalog. `replaced` is those, the folder's first.
type SchemaSurface = { released: ReleasedSchemas; replaced: ReleaseInfo[] };

async function withSchemaSurface<T>(repo: SchemaRepo, folder: Folder, run: (surface: SchemaSurface) => Promise<T>): Promise<T> {
    if (folder.release === undefined) return run({ released: repo.released, replaced: [] });
    const replaced = [folder.release, ...repo.released.descendants(folder.release.hash)];
    const names = new Set(replaced.map((r) => r.name));
    const files = [...repo.stored].filter(([name]) => !names.has(name)).map(([, s]) => s.file);
    const scratch = await openReleasedSchemas(files, repo.config.name, upstreamOf(repo.imports));
    try {
        return await run({ released: scratch, replaced });
    } finally {
        await scratch.close();
    }
}

type SchemaAssembly = { draft: SchemaReleaseDraft; inputs: Inputs; lines: string[] };

// The release a folder's working files make among `released`.
async function assembleSchemaDraft(
    ctx: RpackContext, repo: SchemaRepo, released: ReleasedSchemas, folder: { name: string; version: string; base: string[] },
): Promise<SchemaAssembly> {
    // rpack.json's key names a key, as a catalog's source reader checks first. It
    // need not be in the keystore: only a release is signed.
    if (repo.keys.get(repo.config.key) === undefined) throw new SourceError([{ message: unknownKeyMessage(repo.config.key) }]);
    const parents = resolveSchemaBase(released, folder);
    checkSchemaParents(released, folder.version, parents);
    const inputs = await readSchemaInputs(ctx.project, folder.name);
    if (repo.released.forks || isForkSource(inputs.source)) {
        // A fork: the repository imports a schema, its source alters it, and the release is the fork's entry on it.
        const { config, keys } = repo;
        checkNames(config, keys, SCHEMA_SOURCE_FILE, inputs.source);
        const source = await readForkSource(inputs.source, { name: config.name, key: config.key }, forkNamer(repo), repo.imports);
        const draft = await draftForkRelease({
            schema: config.name, key: config.key, version: folder.version, parents, released, source, nextText: inputs.manual, labels: keys.labels(),
        });
        return { draft, inputs, lines: [...formatSchemaDraft(draft), ...nameWarnings(keys)] };
    }
    const source = readSchemaSource(inputs.source, repo.config.name, repo.config.key, SCHEMA_SOURCE_FILE, folder.version, repo.keys);
    const draft = await draftSchemaRelease({
        schema: repo.config.name,
        key: repo.config.key,
        version: folder.version,
        parents,
        released,
        source,
        nextText: inputs.manual,
    });
    const lines = formatSchemaDraft(draft);
    return { draft, inputs, lines };
}

// A released folder's draft still makes its release: the same parents, the
// same note, and the update.sql it was released with. (An entry is signed, so
// its hash is known only once it is made.)
async function makesSchemaRelease(project: RpackProject, folder: Folder, draft: SchemaReleaseDraft): Promise<boolean> {
    if (folder.release === undefined || draft.refusals.length > 0) return false;
    if (folder.note !== folder.release.note) return false;
    if (parentKey(draft.parents) !== [...folder.release.parents].sort().join(',')) return false;
    return formatSchemaUpgrade(draft) === await project.read(releasedPath(folder.name, UPDATE_FILE));
}

async function statusOfSchema(
    ctx: RpackContext,
    config: RpackConfig,
    folderName: string,
): Promise<{ draft: SchemaReleaseDraft; lines: string[] }> {
    return withSchemaRepo(ctx, config, async (repo) => {
        const folder = await readSchemaFolder(ctx, repo, folderName);
        const baseText = folder.base.length === 0 ? 'None, this is the first release' : folder.base.map((e) => {
            const r = tryResolveSchema(repo.released, e);
            return r !== undefined ? describeRelease(r) : e;
        }).join(' + ');
        return withSchemaSurface(repo, folder, async (surface) => {
            let draft: SchemaReleaseDraft;
            let lines: string[];
            try {
                ({ draft, lines } = await assembleSchemaDraft(ctx, repo, surface.released, folder));
            } catch (err) {
                throw new RpackError('', formatStatusError('schema', config.name, folder.version, baseText, assemblyDetail(err), releasedLine(folder)));
            }
            const matches = folder.release !== undefined ? await makesSchemaRelease(ctx.project, folder, draft) : undefined;
            return { draft, lines: [...statusHeader('schema', config.name, folder.version, baseText, releasedLine(folder, matches)), '', ...lines] };
        });
    });
}

async function buildSchemaVersion(
    ctx: RpackContext,
    config: RpackConfig,
    folderName: string,
): Promise<{ draft: SchemaReleaseDraft; matches?: boolean; lines: string[] }> {
    return withSchemaRepo(ctx, config, async (repo) => {
        const folder = await readSchemaFolder(ctx, repo, folderName);
        return withSchemaSurface(repo, folder, async (surface) => {
            let draft: SchemaReleaseDraft;
            let lines: string[];
            try {
                ({ draft, lines } = await assembleSchemaDraft(ctx, repo, surface.released, folder));
            } catch (err) {
                const removed = await removeEarlierBuild(ctx.project, folder.name);
                throw new RpackError('', [`Error assembling ${folder.version}`, ...assemblyDetail(err), ...removed]);
            }
            if (draft.refusals.length > 0) return { draft, lines: [...lines, ...await removeEarlierBuild(ctx.project, folder.name)] };
            // whether it is still the release is asked before build/ is written over
            const matches = folder.release !== undefined ? await makesSchemaRelease(ctx.project, folder, draft) : undefined;
            await ctx.project.write(workPath(folder.name, `${BUILD_DIR}/${UPDATE_FILE}`), formatSchemaUpgrade(draft));
            const result: { draft: SchemaReleaseDraft; matches?: boolean; lines: string[] } = { draft, lines: [`Generated ${BUILD_DIR}/${UPDATE_FILE}`] };
            // a fork's build says where the fork stands, and what the draft warns of, as a catalog's does
            if (draft.fork !== undefined) {
                if (draft.fork.report !== undefined) result.lines.push('', ...formatForkReport(draft.fork.report));
                if (draft.warnings.length > 0) result.lines.push('', 'warnings', ...draft.warnings.map((warning) => `  ${warning.message}`));
                result.lines.push(...nameWarnings(repo.keys));
            }
            if (folder.release !== undefined) {
                result.matches = matches!;
                result.lines.push(result.matches
                    ? `${workPath(folder.name)}/ still makes ${folder.release.name}`
                    : `${workPath(folder.name)}/ no longer makes ${folder.release.name}: rpack release --force re-releases ${folder.version}`);
            }
            return result;
        });
    });
}

async function writeSchemaReleased(project: RpackProject, folder: string, inputs: Inputs, updateSql: string): Promise<void> {
    await project.write(releasedPath(folder, SCHEMA_SOURCE_FILE), inputs.source);
    await project.write(releasedPath(folder, UPGRADE_MANUAL_FILE), inputs.manual);
    await project.write(releasedPath(folder, UPDATE_FILE), updateSql);
    await project.write(workPath(folder, `${BUILD_DIR}/${UPDATE_FILE}`), updateSql);
}

type SchemaReleaseResult = { produced: ProducedSchemaRelease; draft: SchemaReleaseDraft; rebuilt: ProducedSchemaRelease[]; lines: string[] };

// A release signed by another key than the schema's author is a fork of it:
// the same schema under another name, this key's.
function forkedLines(config: RpackConfig, produced: ProducedSchemaRelease[]): string[] {
    const forked = produced.filter((p) => p.forked);
    if (forked.length === 0) return [];
    return [
        '',
        `Warning: ${CONFIG_FILE}'s key '${config.key}' is not the author of the schema, so ${forked.map((p) => p.version).join(' and ')} `
            + `${forked.length === 1 ? 'is' : 'are'} released as $${config.key}:${config.name}, a fork of it.`,
        `  A registry holds it under this key, beside the author's releases: a catalog takes it with rpack import ${config.key}:${config.name}.`,
    ];
}

async function releaseSchemaVersion(
    ctx: RpackContext,
    config: RpackConfig,
    folderName: string,
    unlock: Unlock,
    options: ReleaseOptions = {},
): Promise<SchemaReleaseResult> {
    return withSchemaRepo(ctx, config, async (repo) => {
        const folder = await readSchemaFolder(ctx, repo, folderName);
        if (folder.release !== undefined) {
            if (options.force !== true) {
                throw new RpackError(`${folder.name} is released as ${folder.release.name}; rpack release --force re-releases it, and rpack new <version> starts another version`);
            }
            return rereleaseSchema(ctx, repo, folder, unlock, options);
        }
        let draft: SchemaReleaseDraft;
        let inputs: Inputs;
        let lines: string[];
        try {
            ({ draft, inputs, lines } = await assembleSchemaDraft(ctx, repo, repo.released, folder));
        } catch (err) {
            throw new RpackError('', [`Error assembling ${folder.version}`, ...assemblyDetail(err)]);
        }
        if (draft.refusals.length > 0) throw new RpackError('Release refused', lines);
        // As for a catalog: the key is checked, then whoever releases is asked, with the draft as status shows it
        // and the key that signs, and only then is the key unlocked. Every version of a schema is asked about.
        const keys = repoKeys(ctx, config);
        const label = signingLabel(keys, config);
        const confirm = options.yes === true ? undefined : options.confirm;
        if (confirm !== undefined) {
            const preview = { catalog: config.name, draft, rebuilt: [], repointed: [], lines: [...lines, '', signedBy(keys.get(config.key)!)] };
            if (!await confirm(preview as unknown as ReleasePreview)) throw new RpackError('aborted');
        }
        const produced = await produceSchemaRelease(draft, repo.released, await unlock(label), noteOption(folder.note));
        await ctx.project.write(`${RELEASES_DIR}/${produced.name}.rpack`, produced.text);
        await writeSchemaReleased(ctx.project, folder.name, inputs, formatSchemaUpgrade(draft));
        config.released.set(folder.name, produced.name);
        await writeConfig(ctx.project, config);
        return {
            produced,
            draft,
            rebuilt: [],
            lines: [`released ${produced.name}: wrote ${RELEASES_DIR}/${produced.name}.rpack and ${releasedPath(folder.name)}/`, ...forkedLines(config, [produced])],
        };
    });
}

// A released schema folder no longer makes its release, or can't be read.
async function schemaFolderChanged(ctx: RpackContext, repo: SchemaRepo, folder: Folder): Promise<boolean> {
    try {
        return await withSchemaSurface(repo, folder, async (surface) => {
            const { draft } = await assembleSchemaDraft(ctx, repo, surface.released, folder);
            return !await makesSchemaRelease(ctx.project, folder, draft);
        });
    } catch {
        return true;
    }
}

type MadeSchema = { folder: string; replaces: ReleaseInfo; produced: ProducedSchemaRelease; draft: SchemaReleaseDraft; inputs: Inputs; version: VersionFile };

// Replaces a released schema folder's release with one made from its working
// files, by the rules of a catalog's `rerelease`. Everything is made among the
// releases without the old one and the ones built on it (its dependents): the
// new release first, then each dependent again, by version, from its own
// folder's working files and note on the remapped base. A dependent without a
// folder, or one that doesn't build, fails the whole re-release.
//
// An entry's hash covers its signature, so the key is unlocked and every
// release is made before anything is written. When each has the hash of the
// release it replaces, nothing is replaced, and each folder's .released/ is
// written again. Otherwise, in order: the new release files, each folder's
// .released/, the dependents' and unreleased folders' version.json,
// rpack.json, and last the replaced release files are removed. The copies a
// registry or a catalog took stay as they are: the preview and the result say
// so.
async function rereleaseSchema(ctx: RpackContext, repo: SchemaRepo, folder: Folder, unlock: Unlock, options: ReleaseOptions): Promise<SchemaReleaseResult> {
    const { config } = repo;
    const old = folder.release!;
    return withSchemaSurface(repo, folder, async ({ released: scratch, replaced }) => {
        const dependents = replaced.slice(1);
        const folders = new Map<string, string>();
        for (const d of dependents) {
            const f = folderOf(config, d.name);
            if (f === undefined) throw new RpackError(`${d.name} is built on ${old.name} and has no work folder, so it can't be re-released on the new ${old.version}`);
            folders.set(d.name, f);
        }

        let own: SchemaAssembly;
        try {
            own = await assembleSchemaDraft(ctx, repo, scratch, folder);
        } catch (err) {
            throw new RpackError('', [`Error assembling ${folder.version}`, ...assemblyDetail(err)]);
        }
        if (own.draft.refusals.length > 0) throw new RpackError('the re-release is refused', own.lines);
        if (await makesSchemaRelease(ctx.project, folder, own.draft)) {
            throw new RpackError(`nothing to re-release: ${workPath(folder.name)}/ makes ${old.name} as it is`);
        }
        const confirm = options.yes === true ? undefined : options.confirm;
        if (dependents.length > 0 && confirm === undefined && options.yes !== true) {
            throw new RpackError(`Re-releasing ${folder.version} re-releases ${dependents.map((d) => d.version).join(', ')} too, built on it: `
                + 'run it on a terminal to review that, or pass --yes');
        }

        const key = await unlock(signingLabel(repoKeys(ctx, config), config));
        const produced = await produceSchemaRelease(own.draft, scratch, key, noteOption(folder.note));
        const renamed = new Map([[old.name, produced.name]]);
        const made: MadeSchema[] = [{ folder: folder.name, replaces: old, produced, draft: own.draft, inputs: own.inputs, version: rebased(folder, folder.base) }];
        const rebuilt: RebuiltSchemaRelease[] = [];
        for (const d of dependents) {
            const dFolder = await readSchemaFolder(ctx, repo, folders.get(d.name)!);
            const base = dFolder.base.map((entry) => {
                const name = canonicalSchemaName(repo.released, entry);
                return renamed.get(name) ?? name;
            });
            let next: SchemaAssembly;
            try {
                next = await assembleSchemaDraft(ctx, repo, scratch, { name: dFolder.name, version: dFolder.version, base });
            } catch (err) {
                throw new RpackError(`${d.version} can't be re-released on the new ${old.version}; nothing was written`, [`Error assembling ${d.version}`, ...assemblyDetail(err)]);
            }
            if (next.draft.refusals.length > 0) {
                throw new RpackError(`${d.version} doesn't build on the new ${old.version}; nothing was written`, next.lines);
            }
            const edited = await schemaFolderChanged(ctx, repo, dFolder);
            const dProduced = await produceSchemaRelease(next.draft, scratch, key, noteOption(dFolder.note));
            renamed.set(d.name, dProduced.name);
            if (dProduced.hash !== d.hash) rebuilt.push({ folder: dFolder.name, replaces: d, draft: next.draft, edited });
            made.push({ folder: dFolder.name, replaces: d, produced: dProduced, draft: next.draft, inputs: next.inputs, version: rebased(dFolder, base) });
        }

        const unchanged = (m: MadeSchema) => `${m.replaces.name} is unchanged: the re-release is the same release. Wrote ${releasedPath(m.folder)}/`;
        const changed = made.filter((m) => m.produced.hash !== m.replaces.hash);
        if (changed.length === 0) {
            for (const m of made) await writeSchemaReleased(ctx.project, m.folder, m.inputs, formatSchemaUpgrade(m.draft));
            return { produced, draft: own.draft, rebuilt: made.slice(1).map((m) => m.produced), lines: made.map(unchanged) };
        }

        const versionOf = new Map(changed.map((m) => [m.replaces.name, m.replaces.version]));
        const repointed = (await unreleasedOn(ctx.project, config, (entry) => canonicalSchemaName(repo.released, entry), new Set(versionOf.keys())))
            .map((u) => ({ ...u, versions: u.file.base.flatMap((name) => versionOf.get(name) ?? []) }));
        if (confirm !== undefined) {
            const lines = formatSchemaReleasePreview({ draft: own.draft, replaces: old, rebuilt, repointed });
            // The CLI asks from the catalog's preview: the name, the version and how many are rebuilt.
            const preview = { catalog: config.name, draft: own.draft, replaces: old, rebuilt, repointed: repointed.map((u) => u.folder), lines };
            if (!await confirm(preview as unknown as ReleasePreview)) throw new RpackError('aborted');
        }

        for (const m of made) await ctx.project.write(`${RELEASES_DIR}/${m.produced.name}.rpack`, m.produced.text);
        for (const m of made) await writeSchemaReleased(ctx.project, m.folder, m.inputs, formatSchemaUpgrade(m.draft));
        for (const m of made.slice(1)) await writeVersionFile(ctx.project, m.folder, m.version);
        for (const u of repointed) {
            await writeVersionFile(ctx.project, u.folder, { ...u.file, base: u.file.base.map((name) => renamed.get(name) ?? name) });
        }
        for (const m of made) config.released.set(m.folder, m.produced.name);
        await writeConfig(ctx.project, config);
        const removed: string[] = [];
        const kept = new Set(made.map((m) => m.produced.name));
        for (const r of replaced) {
            const stored = repo.stored.get(r.name);
            if (stored === undefined || kept.has(r.name)) continue;
            await ctx.project.remove(stored.path);
            removed.push(stored.path);
        }

        const lines = [produced.hash === old.hash
            ? unchanged(made[0]!)
            : `re-released ${produced.name}: wrote ${RELEASES_DIR}/${produced.name}.rpack and ${releasedPath(folder.name)}/`];
        for (const m of made.slice(1)) {
            lines.push(m.produced.hash === m.replaces.hash ? unchanged(m) : `re-released ${m.produced.name} on it, from ${workPath(m.folder)}/`);
        }
        if (removed.length > 0) lines.push(`removed ${removed.join(', ')}`);
        for (const u of repointed) {
            lines.push(`${workPath(u.folder, VERSION_FILE)} now names the new releases; ${u.folder} was written against the old ${u.versions.join(' + ')}: check it`);
        }
        lines.push('', ...schemaRereleaseWarning(changed.map((m) => m.replaces)), ...forkedLines(config, made.map((m) => m.produced)));
        return { produced, draft: own.draft, rebuilt: made.slice(1).map((m) => m.produced), lines };
    });
}

async function logSchemaReleases(ctx: RpackContext, config: RpackConfig): Promise<string[]> {
    return withSchemaRepo(ctx, config, async (repo) => {
        const { released } = repo;
        const releases = released.releases();
        const folders = await listFolders(ctx.project);
        const versionOf = (hash: B64Hash) => released.get(hash)?.version ?? hash.slice(0, 8);
        const lines: string[] = [];
        const width = Math.max(4, ...releases.map((r) => r.version.length));
        for (const release of releases) {
            const after = release.parents.length === 0 ? 'the first release' : `after ${release.parents.map(versionOf).join(' + ')}`;
            const higher = releases.filter((r) => compareSemver(r.version, release.version) > 0);
            const open = higher.length > 0 && !higher.some((h) => released.isBelow(release.hash, h.hash));
            lines.push(`${release.version.padEnd(width)}  ${release.tag}  ${after}${release.note !== undefined ? `  "${release.note}"` : ''}`
                + `${open ? '  (no higher release includes it)' : ''}`);
        }
        for (const name of folders) {
            if (config.released.has(name)) continue;
            const { base } = await readVersionFile(ctx.project, name);
            const after = base.length === 0 ? 'the first release' : `after ${base.map((entry) => tryResolveSchema(released, entry)?.version ?? entry).join(' + ')}`;
            lines.push(`${'work'.padEnd(width)}  ${name}  ${after}`);
        }
        if (lines.length === 0) lines.push('No releases or work folders yet; rpack new 1.0.0 starts one');
        return lines;
    });
}

// `force` replaces the registry's files that stand in the way: see `publishToRegistry`.
export async function publishRelease(
    project: RpackProject,
    registry: RpackProject,
    selector?: string,
    options: RegistryOptions = {},
): Promise<string[]> {
    try {
        return await publishToRegistry(project, registry, selector, options);
    } catch (err) {
        throw new RpackError(err instanceof Error ? err.message : String(err));
    }
}

// Rebuilds a registry's index from its release files: see `buildRegistryIndex`.
export async function indexRegistry(registry: RpackProject): Promise<string[]> {
    try {
        const { index, warnings, changed } = await writeRegistryIndex(registry);
        const packages = index.packages;
        const releases = packages.reduce((n, pkg) => n + pkg.releases.length, 0);
        const count = (n: number, what: string) => `${n} ${what}${n === 1 ? '' : 's'}`;
        const holds = `${count(packages.length, 'package')}, ${count(releases, 'release')}`;
        return [
            changed ? `wrote ${REGISTRY_INDEX_FILE}: ${holds}` : `${REGISTRY_INDEX_FILE} is up to date: ${holds}`,
            ...warnings.map((warning) => `Warning: ${warning}`),
        ];
    } catch (err) {
        throw new RpackError(err instanceof Error ? err.message : String(err));
    }
}

// `force` replaces a lock at another hash, and its copy: see `importSchemaFromRegistry`.
// `schemaName` is the schema's name as a command line takes it: `$mb:comms/chat`,
// `mb:comms/chat` (a shell would expand the `$`), or `#<key id>:comms/chat`,
// and after it `#<object id>` where a name is of several schemas. `keys` are
// the developer's own names: the keystore's and their publishers'. The
// repository's come first. A name the repository lacks is added to its
// publishers once `confirm` says so.
export async function importSchema(
    project: RpackProject,
    registry: RegistryReader,
    folderName: string,
    schemaName: string,
    versionSelector?: string,
    options: RegistryOptions & { keys?: KeyDirectory } = {},
): Promise<{ file: SchemaReleaseFile; lines: string[] }> {
    try {
        const config = await readConfig(project);
        const keys = (options.keys ?? new KeyDirectory([])).inProject(config.publishers ?? {});
        const name = registryName(schemaName, keys, config, await registryKeys(registry));
        const sourcePath = workPath(folderName, SCHEMA_SOURCE_FILE);
        const before = config.kind === 'schema' ? await project.read(sourcePath) : undefined;
        const imported = await importSchemaFromRegistry(project, registry, folderName, name, versionSelector, options);
        const lines = [...imported.lines];
        // A schema repository that imports a schema releases a fork of it. A
        // source nobody wrote yet is written as a fork's.
        if (config.kind === 'schema' && (isBlankSql(before) || before === schemaSkeleton(config.name, config.key))) {
            await project.write(sourcePath, forkSkeleton(name.text, `$${config.key}:${config.name}`, imported.file));
            lines.push(`${sourcePath} is now a fork's: edit its ALTER SCHEMA ${name.text} FORK TO $${config.key}:${config.name}, then rpack build`);
        }
        return { file: imported.file, lines: [...lines, ...nameWarnings(keys)] };
    } catch (err) {
        throw new RpackError(err instanceof Error ? err.message : String(err));
    }
}

// The developer's own names, as the publishers commands look a key up in them.
function ownKeys(ctx: RpackContext): KeyDirectory {
    try {
        return KeyDirectory.of({ ...(ctx.vault !== undefined ? { vault: ctx.vault } : {}), ...(ctx.publishers !== undefined ? { mine: ctx.publishers } : {}) });
    } catch (err) {
        throw new RpackError(err instanceof Error ? err.message : String(err));
    }
}

// Adds a name to the repository's publishers. With no `key`, the name is one
// the developer already has, in their own publishers or as a label of their
// keystore, and it is taken with its key. `key` is a key id, whole or by its
// start: a start is completed among the keys known here, the developer's, the
// repository's and `known` (the keys a registry has packages under).
export async function addPublisher(ctx: RpackContext, name: string, key?: string, options: { known?: string[] } = {}): Promise<string[]> {
    const config = await readConfig(ctx.project);
    const invalid = invalidPublisherName(name);
    if (invalid !== undefined) throw new RpackError(invalid);
    const mine = ownKeys(ctx);

    let keyId: string;
    if (key === undefined) {
        const found = mine.get(name);
        if (found === undefined) {
            throw new RpackError(`'${name}' is not one of your publishers, nor a key in your keystore: give its key id, as in rpack publisher add ${name} '#<key id>'`);
        }
        keyId = found.keyId;
    } else {
        const whole = wholeKeyId(key);
        if (whole !== undefined) keyId = whole;
        else {
            try {
                keyId = resolveKey(key.startsWith('#') ? key : `#${key}`, {
                    keys: mine, known: [...Object.values(config.publishers ?? {}), ...knownKeys(config.imports), ...(options.known ?? [])],
                });
            } catch (err) {
                throw new RpackError(`${err instanceof Error ? err.message : String(err)}: give the whole key id, or the start of one the registry has packages under`);
            }
        }
    }

    const publishers = config.publishers ?? {};
    const has = publishers[name];
    if (has === keyId) return [`${name} is already #${keyId.slice(0, 8)} in ${PUBLISHERS_FILE}`];
    if (has !== undefined) {
        throw new RpackError(`this project already calls the key #${has.slice(0, 8)} '${name}': its sources mean that key by it. rpack publisher remove ${name} takes the name away first`);
    }
    const other = Object.keys(publishers).find((n) => publishers[n] === keyId);
    if (other !== undefined) throw new RpackError(`the key #${keyId.slice(0, 8)} is already '${other}' in this project: a key has one name in ${PUBLISHERS_FILE}`);

    config.publishers = { ...publishers, [name]: keyId };
    await writeConfig(ctx.project, config);
    const lines = [`added ${name} (#${keyId.slice(0, 8)}) to ${PUBLISHERS_FILE}`];
    const yours = mine.get(name);
    if (yours !== undefined && yours.keyId !== keyId) {
        lines.push(`Warning: ${yours.origin === 'keystore' ? 'in your keystore' : 'in your publishers'} '${name}' is #${yours.keyId.slice(0, 8)}: in this project it is #${keyId.slice(0, 8)}`);
    }
    return lines;
}

// Takes a name out of the repository's publishers. A name its sources still
// rely on is kept: one an import is locked under, and the repository's own key.
export async function removePublisher(ctx: RpackContext, name: string): Promise<string[]> {
    const config = await readConfig(ctx.project);
    const publishers = { ...config.publishers };
    if (publishers[name] === undefined) throw new RpackError(`'${name}' is not one of this project's publishers`);
    const locked = Object.keys(config.imports ?? {}).filter((imported) => imported.startsWith(`$${name}:`));
    if (locked.length > 0) throw new RpackError(`'${name}' names the publisher of ${locked.join(', ')}, which this project imports: its sources would no longer say whose ${locked.length === 1 ? 'that is' : 'those are'}`);
    if (name === config.key) throw new RpackError(`'${name}' is this repository's own key, which signs its releases`);
    delete publishers[name];
    config.publishers = publishers;
    await writeConfig(ctx.project, config);
    return [`removed ${name} from ${PUBLISHERS_FILE}`];
}

// The repository's publishers, each with its key, and what the developer has
// of it: the key itself, or another name for it.
export async function listPublishers(ctx: RpackContext): Promise<string[]> {
    const config = await readConfig(ctx.project);
    const names = Object.keys(config.publishers ?? {}).sort();
    if (names.length === 0) return [`This project has no publishers; rpack publisher add <name> '#<key id>' names one`];
    const mine = ownKeys(ctx);
    const width = Math.max(...names.map((name) => name.length));
    const lines = names.map((name) => {
        const keyId = config.publishers![name]!;
        const held = mine.held(keyId);
        const yours = mine.byId(keyId);
        const notes = [
            ...(name === config.key ? ['signs this repository'] : []),
            ...(held !== undefined ? [`in your keystore${held.label !== name ? ` as ${held.label}` : ''}`] : []),
            ...(held === undefined && yours !== undefined && yours.label !== name ? [`yours as ${yours.label}`] : []),
        ];
        return `${name.padEnd(width)}  #${keyId}${notes.length > 0 ? `  (${notes.join(', ')})` : ''}`;
    });
    return [...lines, ...nameWarnings(mine.inProject(config.publishers ?? {}))];
}

