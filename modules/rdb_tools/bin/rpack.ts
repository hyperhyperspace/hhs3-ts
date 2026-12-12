#!/usr/bin/env node
// rpack: the developer's release tool for catalogs.
//
//   rpack [-C <dir>] [--keystore <path>] <command>
//     init [--schema] <name> [--key <label>]
//     new <version> [--base <release> [+ <release>]...]
//     set base <release> [+ <release>]... [--force]
//     import <schema> [<version>] [--registry <dir|url>] [--force]
//     status
//     build
//     stage [--passphrase-stdin]
//     release [--passphrase-stdin] [--force] [--yes]
//     publish [<version>] [--registry <dir>] [--force]
//     index [--registry <dir>]
//     log
//     verify <file>
//     inspect <file>
//     export <store.db> <catalog> [<version>] [--out <dir>]
//
// Commands run where they're started (or at -C): the catalog repository is the
// nearest folder up that holds rpack.json, and status, build, set base, stage
// and release work on the version folder (work/<version>/) they're started
// in. init makes the start folder a repository. Keys come from the developer
// keystore (~/.rdb/keys.json, RDB_KEYSTORE, or --keystore). `export` writes
// the release file of a release made by hand in the rdb REPL. `verify` says
// whether a release file is good, and `inspect` lists what is in it. `index` rebuilds
// a registry's index.json from its release files, in or out of a repository.
// A registry is a folder, or for `import` a URL one is served at.
//
// A schema or a catalog is named by a key and a path: `$mb:comms/chat`. On a
// command line the `$` may be left out, `mb:comms/chat`, since a shell would
// expand it. The key is written by the start of its id, `#9c1f:comms/chat`,
// or by a name: one of the repository's publishers (publishers.json, beside
// rpack.json, which `rpack publisher` manages), one of the developer's own
// (beside their keystore, which `rkeys publisher` manages), or the label of a
// key in the keystore. Nothing else names a key: a pack carries no names.

// First, before any better-sqlite3 code runs: refuses a Node it would crash on.
import "../src/node_floor.js";
import { access, mkdir, readFile, writeFile } from "node:fs/promises";
import { join, resolve } from "node:path";
import { stderr, stdin, stdout } from "node:process";

import { createBasicCrypto, HASH_SHA256, type B64Hash } from "@hhs3/crypto";
import { parseRef } from "@hhs3/rdb_lang";
import { chooseKey, defaultKeystorePath, KeyStore } from "@hhs3/rhost_node";
import {
    addPublisher, buildVersion, CONFIG_FILE, exportRelease, formatReleasePreview, formatVerifyReport, importSchema, indexRegistry, initProject, invalidRepositoryName, KeyDirectory,
    listFolders, listPublishers, listRegistry, logReleases, newVersion, readReleaseNamed, registryKeys, registryName, removePublisher, resolveKey,
    parseRpackConfig, publishRelease, releaseFileName, releaseTag, releaseVersion, RpackError, serializeReleaseFile, setBase, SourceError,
    statusOf, verifyRelease, inspectRelease, formatInspectReport, VERSION_FILE, WORK_DIR,
    type RpackConfig, type RpackContext,
} from "@hhs3/rpack";

import { ttyPrompter } from "../src/host/tty_prompter.js";
import { locate } from "../src/rpack/locate.js";
import { NodeProject } from "../src/rpack/node_project.js";
import { namesAt, readYourPublishers } from "../src/rpack/publishers_file.js";
import { registryFolder, registryReader, resolveRegistryLocation, type RegistryLocation } from "../src/rpack/registry_location.js";
import { stage as stageHost } from "../src/rpack/stage.js";
import { Workspace } from "../src/workspace/workspace.js";

const USAGE = [
    'Usage: rpack [-C <dir>] [--keystore <path>] <command>',
    '  init [--schema] <name> [--key <label>]',
    '  new <version> [--base <release> [+ <release>]...]',
    '  set base <release> [+ <release>]... [--force]',
    '  import <key>:<path>[#<schema id>] [<version>] [--registry <dir|url>] [--force] [--yes]',
    '  publisher add <name> [<key id>] [--registry <dir|url>]',
    '  publisher remove <name>',
    '  publisher list',
    '  status',
    '  build',
    '  stage [--passphrase-stdin]',
    '  release [--passphrase-stdin] [--force] [--yes]',
    '  publish [<version>] [--registry <dir>] [--force]',
    '  index [--registry <dir>]',
    '  log',
    '  list [<key> | <key>:<path>] [--registry <dir|url>]',
    '  verify (<file> | <key>:<path> [<version>] [--registry <dir|url>])',
    '  inspect (<file> | <key>:<path> [<version>] [--registry <dir|url>])',
    '  export <store.db> <catalog> [<version>] [--out <dir>]',
].join('\n');

class UsageError extends Error {}

type Parsed = { positional: string[]; values: Map<string, string[]>; switches: Set<string> };

function parseArgs(args: string[], valueFlags: string[], switchFlags: string[]): Parsed {
    const parsed: Parsed = { positional: [], values: new Map(), switches: new Set() };
    for (let i = 0; i < args.length; i++) {
        const arg = args[i]!;
        if (valueFlags.includes(arg)) {
            const value = args[i + 1];
            if (value === undefined || value.startsWith('--')) throw new UsageError(`${arg} requires a value`);
            parsed.values.set(arg, [...(parsed.values.get(arg) ?? []), value]);
            i += 1;
        } else if (switchFlags.includes(arg)) {
            parsed.switches.add(arg);
        } else if (arg.startsWith('--')) {
            throw new UsageError(`Unknown flag ${arg}`);
        } else {
            parsed.positional.push(arg);
        }
    }
    return parsed;
}

function single(parsed: Parsed, flag: string): string | undefined {
    const values = parsed.values.get(flag);
    if (values === undefined) return undefined;
    if (values.length > 1) throw new UsageError(`${flag} is given twice`);
    return values[0];
}

function noArguments(args: string[]): void {
    if (args.length > 0) throw new UsageError(`Unexpected argument '${args[0]}'`);
}

// `2.0.4 + 1.0.7`, as one argument or several. A #hash may hold a '+'.
function baseSelectors(args: string[]): string[] {
    return args
        .flatMap((arg) => arg.split(/\s+/))
        .flatMap((token) => (token.startsWith('#') ? [token] : token.split('+')))
        .filter((token) => token !== '');
}

function print(lines: string[], out: NodeJS.WritableStream = stdout): void {
    for (const line of lines) out.write(line + '\n');
}

type Global = { start: string; keystore: string };

async function openKeys(global: Global): Promise<KeyStore> {
    return KeyStore.open(global.keystore, createBasicCrypto().hash(HASH_SHA256));
}

// The names a report shows keys by: the repository's when the command runs in
// one, then the developer's. A report is still made with no keystore to read:
// a key with no name is shown by the start of its id.
async function keyLabels(global: Global): Promise<ReturnType<KeyDirectory['labels']>> {
    let vault: KeyStore | undefined;
    try {
        vault = await openKeys(global);
    } catch {
        vault = undefined;
    }
    try {
        return (await namesAt(global.start, global.keystore, vault)).labels();
    } catch {
        return {};
    }
}

async function repository(global: Global): Promise<{ root: string; folder?: string }> {
    const located = await locate(global.start);
    if (located === undefined) throw new RpackError(`There is no ${CONFIG_FILE} here or above; start a catalog repository with rpack init`);
    return located;
}

async function context(global: Global): Promise<RpackContext> {
    return { project: new NodeProject((await repository(global)).root), vault: await openKeys(global), publishers: await readYourPublishers(global.keystore) };
}

// The repository and the version folder a command runs in.
async function inFolder(global: Global, command: string): Promise<{ ctx: RpackContext; project: NodeProject; folder: string }> {
    const located = await repository(global);
    if (located.folder === undefined) {
        // Where the repository has folders, they are named. None is picked, even when there is one.
        const folders = (await listFolders(new NodeProject(located.root))).map((name) => `${WORK_DIR}/${name}`);
        const runs = `rpack ${command} runs inside a version folder`;
        if (folders.length === 1) throw new RpackError(`${runs}: cd ${folders[0]}, or pass -C ${folders[0]}`);
        const listed = folders.length > 1 ? `. The version folders are ${folders.join(', ')}.` : '';
        throw new RpackError(`${runs}: cd ${WORK_DIR}/<version>, or pass -C ${WORK_DIR}/<version>${listed}`);
    }
    const project = new NodeProject(located.root);
    return { ctx: { project, vault: await openKeys(global), publishers: await readYourPublishers(global.keystore) }, project, folder: located.folder };
}

async function readStdin(): Promise<string> {
    const chunks: Buffer[] = [];
    for await (const chunk of stdin) chunks.push(chunk as Buffer);
    return Buffer.concat(chunks).toString('utf8').replace(/\r?\n$/, '');
}

function unlocker(ctx: RpackContext, parsed: Parsed, prompter: ReturnType<typeof ttyPrompter>, command: string) {
    return async (label: string) => {
        if (ctx.vault === undefined) throw new RpackError(`rpack ${command} needs a keystore`);
        const passphrase = parsed.switches.has('--passphrase-stdin')
            ? await readStdin()
            : prompter.interactive
                ? await prompter.secret(`passphrase (${label}): `)
                : (() => { throw new RpackError(`rpack ${command} needs the passphrase of '${label}': run it on a terminal, or pass --passphrase-stdin`); })();
        return ctx.vault.unlock(label, passphrase);
    };
}

// The registry a command in the repository at `root` uses.
function registryOf(root: string, config: RpackConfig | undefined, explicitFlag: string | undefined): RegistryLocation {
    return resolveRegistryLocation(explicitFlag, config !== undefined ? { root, registry: config.registry } : undefined);
}

function warn(line: string): void {
    stderr.write(line + '\n');
}

async function readRepoConfig(project: NodeProject): Promise<RpackConfig | undefined> {
    const text = await project.read(CONFIG_FILE);
    return text !== undefined ? parseRpackConfig(text) : undefined;
}

async function initCommand(global: Global, args: string[]): Promise<number> {
    const parsed = parseArgs(args, ['--key'], ['--schema']);
    const [name, ...rest] = parsed.positional;
    if (name === undefined) throw new UsageError('Init needs a name');
    noArguments(rest);
    // The name is checked before a key is chosen, which may ask questions and make one.
    const invalidName = invalidRepositoryName(name, 'init');
    if (invalidName !== undefined) throw new RpackError(invalidName);
    // A schema repository is signed too: its key is the schema's author.
    const schema = parsed.switches.has('--schema');
    const keys = await openKeys(global);
    const prompter = ttyPrompter();
    try {
        const choice = await chooseKey(single(parsed, '--key'), keys, global.keystore, prompter,
            { command: 'rpack init', question: schema ? 'Which key signs the schema? It is its author.' : 'Which key signs the releases?' });
        let label: string;
        let keyId: string;
        if (choice.kind === 'existing') {
            label = choice.record.label;
            keyId = choice.record.keyId;
        } else {
            keyId = (await keys.create(choice.label, choice.passphrase)).keyId;
            label = choice.label;
        }
        // The repository's publishers record the key under its label, so `$<label>` in its sources is that key for everyone.
        print(await initProject(new NodeProject(global.start), name, label, { ...(schema ? { kind: 'schema' as const } : {}), keyId }));
        return 0;
    } finally {
        prompter.close();
    }
}

async function newCommand(global: Global, args: string[]): Promise<number> {
    const parsed = parseArgs(args, ['--base'], []);
    const [version, ...rest] = parsed.positional;
    if (version === undefined) throw new UsageError('New needs a version');
    const given = parsed.values.get('--base');
    if (given === undefined) noArguments(rest);
    const base = given !== undefined ? baseSelectors([...given, ...rest]) : [];
    print((await newVersion(await context(global), version, { base })).lines);
    return 0;
}

async function setCommand(global: Global, args: string[]): Promise<number> {
    const parsed = parseArgs(args, [], ['--force']);
    const [what, ...rest] = parsed.positional;
    if (what !== 'base') throw new UsageError(what === undefined ? 'Set needs what to set: base' : `Unknown setting '${what}'`);
    const selectors = baseSelectors(rest);
    if (selectors.length === 0) throw new UsageError('Set base needs a release');
    const { ctx, folder } = await inFolder(global, 'set base');
    print(await setBase(ctx, folder, selectors, { force: parsed.switches.has('--force') }));
    return 0;
}

async function statusCommand(global: Global, args: string[]): Promise<number> {
    noArguments(args);
    const { ctx, folder } = await inFolder(global, 'status');
    const { draft, lines } = await statusOf(ctx, folder);
    print(lines);
    return draft.refusals.length > 0 ? 1 : 0;
}

async function buildCommand(global: Global, args: string[]): Promise<number> {
    noArguments(args);
    const { ctx, folder } = await inFolder(global, 'build');
    const { draft, lines } = await buildVersion(ctx, folder);
    print(lines);
    return draft.refusals.length > 0 ? 1 : 0;
}

async function releaseCommand(global: Global, args: string[]): Promise<number> {
    if (args.includes('--note')) throw new RpackError(`A release's note is the "note" in its folder's ${VERSION_FILE}`);
    const parsed = parseArgs(args, [], ['--passphrase-stdin', '--force', '--yes']);
    noArguments(parsed.positional);
    const { ctx, folder } = await inFolder(global, 'release');
    const prompter = ttyPrompter();
    try {
        const result = await releaseVersion(ctx, folder, unlocker(ctx, parsed, prompter, 'release'), {
            force: parsed.switches.has('--force'),
            yes: parsed.switches.has('--yes'),
            ...(prompter.interactive ? {
                confirm: async (preview) => {
                    print([...formatReleasePreview(preview), '']);
                    const name = `${preview.catalog}-${preview.draft.version}`;
                    const n = preview.rebuilt.length;
                    const question = preview.replaces === undefined
                        ? `Release ${name}? y/n `
                        : `Re-release ${name}${n > 0 ? ` and the ${n} built on it` : ''}? y/n `;
                    const answer = (await prompter.ask(question)).toLowerCase();
                    return answer === 'y' || answer === 'yes';
                },
            } : {}),
        });
        print(result.lines);
        return 0;
    } finally {
        prompter.close();
    }
}

async function stageCommand(global: Global, args: string[]): Promise<number> {
    const parsed = parseArgs(args, [], ['--passphrase-stdin']);
    noArguments(parsed.positional);
    const { ctx, project, folder } = await inFolder(global, 'stage');
    const config = await readRepoConfig(project);
    if (config?.kind === 'schema') {
        throw new RpackError('rpack stage runs a catalog; a schema pack has no catalog or table groups to instantiate');
    }
    if (ctx.vault === undefined) throw new RpackError('rpack stage requires a keystore');
    const prompter = ttyPrompter();
    try {
        print(await stageHost(project, ctx.vault, folder, { unlock: unlocker(ctx, parsed, prompter, 'stage') }));
        return 0;
    } finally {
        prompter.close();
    }
}

async function publishCommand(global: Global, args: string[]): Promise<number> {
    const parsed = parseArgs(args, ['--registry'], ['--force']);
    const [selector, ...rest] = parsed.positional;
    noArguments(rest);
    const { root } = await repository(global);
    const project = new NodeProject(root);
    const config = await readRepoConfig(project);
    const regDir = registryFolder(registryOf(root, config, single(parsed, '--registry')), 'rpack publish');
    print(await publishRelease(project, new NodeProject(regDir), selector, { force: parsed.switches.has('--force'), labels: await keyLabels(global) }));
    return 0;
}

// Works outside a repository too: then the registry is the flag's, the
// environment's, or the default one.
async function indexCommand(global: Global, args: string[]): Promise<number> {
    const parsed = parseArgs(args, ['--registry'], []);
    noArguments(parsed.positional);
    const located = await locate(global.start);
    const config = located !== undefined ? await readRepoConfig(new NodeProject(located.root)) : undefined;
    const regDir = registryFolder(registryOf(located?.root ?? global.start, config, single(parsed, '--registry')), 'rpack index');
    try {
        await access(regDir);
    } catch {
        throw new RpackError(`There is no registry at ${regDir}`);
    }
    print(await indexRegistry(new NodeProject(regDir)));
    return 0;
}

// The repository's own names for keys: `rpack publisher add <name> [<key id>]`,
// `remove <name>`, `list`. With no key id, `add` takes a name the developer
// already has, with its key.
async function publisherCommand(global: Global, args: string[]): Promise<number> {
    const parsed = parseArgs(args, ['--registry'], []);
    const [action, name, key, ...rest] = parsed.positional;
    const ctx = await context(global);
    if (action === 'list') {
        if (name !== undefined) throw new UsageError(`Unexpected argument '${name}'`);
        print(await listPublishers(ctx));
        return 0;
    }
    if (action !== 'add' && action !== 'remove') {
        throw new UsageError(action === undefined ? 'Publisher needs what to do: add, remove or list' : `Unknown action '${action}'`);
    }
    if (name === undefined) throw new UsageError(`Publisher ${action} needs a name`);
    if (action === 'remove') {
        if (key !== undefined) throw new UsageError(`Unexpected argument '${key}'`);
        print(await removePublisher(ctx, name));
        return 0;
    }
    noArguments(rest);
    // The start of a key id is completed among the keys the registry has
    // packages under, where there is one to read.
    let known: string[] = [];
    if (key !== undefined) {
        const located = await repository(global);
        const config = await readRepoConfig(new NodeProject(located.root));
        try {
            known = await registryKeys(registryReader(registryOf(located.root, config, single(parsed, '--registry')), warn));
        } catch (err) {
            if (single(parsed, '--registry') !== undefined) throw err;
        }
    }
    print(await addPublisher(ctx, name, key, { known }));
    return 0;
}

async function importCommand(global: Global, args: string[]): Promise<number> {
    const parsed = parseArgs(args, ['--registry'], ['--force', '--yes']);
    const [schemaName, versionSelector, ...rest] = parsed.positional;
    if (schemaName === undefined) throw new UsageError("Import needs a schema's name, as in mb:comms/chat");
    noArguments(rest);
    const { ctx, project, folder } = await inFolder(global, 'import');
    const located = await repository(global);
    const config = await readRepoConfig(project);
    const registry = registryReader(registryOf(located.root, config, single(parsed, '--registry')), warn);
    // The key in the name is one the repository or the developer has a name
    // for, or is given by the start of its id. A name the repository lacks is
    // added to its publishers once whoever runs the command says so.
    const keys = KeyDirectory.of({ ...(ctx.vault !== undefined ? { vault: ctx.vault } : {}), ...(ctx.publishers !== undefined ? { mine: ctx.publishers } : {}) });
    const prompter = ttyPrompter();
    try {
        const confirm = parsed.switches.has('--yes')
            ? async () => true
            : prompter.interactive
                ? async (question: string) => /^y(es)?$/i.test(await prompter.ask(`${question} y/n `))
                : undefined;
        const res = await importSchema(project, registry, folder, schemaName, versionSelector, {
            force: parsed.switches.has('--force'), keys, ...(confirm !== undefined ? { confirm } : {}),
        });
        print(res.lines);
        return 0;
    } finally {
        prompter.close();
    }
}

async function logCommand(global: Global, args: string[]): Promise<number> {
    noArguments(args);
    print(await logReleases(await context(global)));
    return 0;
}

// The names a command that reads a registry goes by, and the registry it
// reads: the repository's, when it runs in one, and the developer's own.
// These commands run outside a repository too.
async function registryAndNames(global: Global, flag: string | undefined) {
    const located = await locate(global.start);
    const config = located !== undefined ? await readRepoConfig(new NodeProject(located.root)) : undefined;
    const registry = registryReader(registryOf(located?.root ?? global.start, config, flag), warn);
    let vault: KeyStore | undefined;
    try {
        vault = await openKeys(global);
    } catch {
        vault = undefined;
    }
    const keys = await namesAt(global.start, global.keystore, vault);
    return { registry, keys, config };
}

// What a registry holds: its keys, the packages of one key, or the releases
// of one package. A key is shown by the name the reader has for it.
async function listCommand(global: Global, args: string[]): Promise<number> {
    const parsed = parseArgs(args, ['--registry'], []);
    const [what, ...rest] = parsed.positional;
    noArguments(rest);
    const { registry, keys, config } = await registryAndNames(global, single(parsed, '--registry'));
    const labels = keys.labels();
    if (what === undefined) {
        print(await listRegistry(registry, undefined, labels));
        return 0;
    }
    const known = await registryKeys(registry);
    if (what.includes(':')) {
        print(await listRegistry(registry, { name: registryName(what, keys, config, known) }, labels));
        return 0;
    }
    // a key alone: by a name, or by the start of its id
    let key: string;
    try {
        key = resolveKey(what.startsWith('#') || what.startsWith('$') ? what : `$${what}`, { keys, known });
    } catch (err) {
        throw new RpackError(err instanceof Error ? err.message : String(err));
    }
    print(await listRegistry(registry, { key }, labels));
    return 0;
}

// The release file a command is given: a file, or a name and a version, which
// is looked up in the registry.
async function releaseText(global: Global, args: string[], command: string): Promise<string> {
    const parsed = parseArgs(args, ['--registry'], []);
    const [target, version, ...rest] = parsed.positional;
    if (target === undefined) throw new UsageError(`${command} needs a file, or a name and a version`);
    noArguments(rest);
    let onDisk = true;
    try {
        await access(target);
    } catch {
        onDisk = false;
    }
    if (onDisk) {
        if (version !== undefined) throw new UsageError(`Unexpected argument '${version}': ${target} is a file`);
        return readFile(target, 'utf8');
    }
    if (!target.includes(':')) throw new RpackError(`There is no file ${target}, and it is not a name: a name says whose it is, as in mb:comms/chat`);
    const { registry, keys, config } = await registryAndNames(global, single(parsed, '--registry'));
    try {
        return (await readReleaseNamed(registry, registryName(target, keys, config, await registryKeys(registry)), version)).text;
    } catch (err) {
        throw new RpackError(err instanceof Error ? err.message : String(err));
    }
}

async function verifyCommand(global: Global, args: string[]): Promise<number> {
    const text = await releaseText(global, args, 'Verify');
    const labels = await keyLabels(global);
    const report = await verifyRelease(text, { labels });
    print(formatVerifyReport(report, { labels }), report.ok ? stdout : stderr);
    return report.ok ? 0 : 1;
}

// What a release file holds: its release, and every entry of each schema in
// it with its version and its name, which says who signed it. It verifies the
// file too, and fails as `verify` does, after listing what it could read.
async function inspectCommand(global: Global, args: string[]): Promise<number> {
    const text = await releaseText(global, args, 'Inspect');
    const labels = await keyLabels(global);
    const report = await inspectRelease(text, { labels });
    print(formatInspectReport(report, { labels }), report.ok ? stdout : stderr);
    return report.ok ? 0 : 1;
}

async function exportCommand(args: string[]): Promise<number> {
    const parsed = parseArgs(args, ['--out'], []);
    const outDir = single(parsed, '--out') ?? 'releases';
    const [storePath, catalogName, selector, ...rest] = parsed.positional;
    if (storePath === undefined || catalogName === undefined) throw new UsageError('Export needs a store and a catalog');
    noArguments(rest);

    // Workspace.open would create a missing store; exporting from one is a mistake.
    try {
        await access(storePath);
    } catch {
        stderr.write(`No store at '${storePath}'\n`);
        return 1;
    }

    const workspace = await Workspace.open({ path: storePath });
    try {
        const root = await workspace.roots.resolveCatalog(parseRef(catalogName.includes(':') && !/^[$#]/.test(catalogName) ? `$${catalogName}` : catalogName));
        if (root.catalog === undefined) throw new Error(`catalog '${catalogName}' is not loaded`);
        const catalog = root.catalog;
        const index = await catalog.getIndex();
        const frontier = await (await catalog.getScopedDag()).getFrontier();

        let candidates: B64Hash[];
        if (selector === undefined) {
            candidates = index.maximalReleasesAt(frontier);
        } else if (selector.startsWith('#')) {
            candidates = index.releasesAt(frontier).filter((h) => h.startsWith(selector.slice(1)));
        } else {
            const m = /^(\d+\.\d+\.\d+)(?:-([0-9a-f]+))?$/.exec(selector);
            if (m === null) throw new Error(`'${selector}' is not a version, version-tag or #hash`);
            candidates = index.findReleasesByVersion(m[1], frontier);
            if (m[2] !== undefined) candidates = candidates.filter((h) => releaseTag(h).startsWith(m[2]));
        }

        const label = (h: B64Hash) => `${index.releaseState(h).version}-${releaseTag(h)}`;
        if (candidates.length === 0) {
            stderr.write(`No release of '${catalog.getName()}' matches ${selector === undefined ? 'the frontier' : `'${selector}'`}\n`);
            return 1;
        }
        if (candidates.length > 1) {
            stderr.write(`Several releases match; name one: ${candidates.map(label).join(', ')}\n`);
            return 1;
        }

        const release = candidates[0];
        const file = await exportRelease(workspace.replica, root.id, release);
        await mkdir(outDir, { recursive: true });
        const path = join(outDir, releaseFileName(file.manifest.name, file.manifest.version, release));
        await writeFile(path, serializeReleaseFile(file));
        stdout.write(`wrote ${path}\n`);
        return 0;
    } finally {
        await workspace.close();
    }
}

async function main(): Promise<void> {
    const argv = process.argv.slice(2);
    const global: Global = { start: process.cwd(), keystore: defaultKeystorePath() };
    while (argv[0] === '-C' || argv[0] === '--keystore') {
        const value = argv[1];
        if (value === undefined) throw new UsageError(`${argv[0]} requires a value`);
        if (argv[0] === '-C') global.start = resolve(value);
        else global.keystore = resolve(value);
        argv.splice(0, 2);
    }
    const [command, ...args] = argv;
    if (command === 'init') process.exitCode = await initCommand(global, args);
    else if (command === 'new') process.exitCode = await newCommand(global, args);
    else if (command === 'set') process.exitCode = await setCommand(global, args);
    else if (command === 'import') process.exitCode = await importCommand(global, args);
    else if (command === 'publisher') process.exitCode = await publisherCommand(global, args);
    else if (command === 'status') process.exitCode = await statusCommand(global, args);
    else if (command === 'build') process.exitCode = await buildCommand(global, args);
    else if (command === 'release') process.exitCode = await releaseCommand(global, args);
    else if (command === 'publish') process.exitCode = await publishCommand(global, args);
    else if (command === 'index') process.exitCode = await indexCommand(global, args);
    else if (command === 'stage') process.exitCode = await stageCommand(global, args);
    else if (command === 'log') process.exitCode = await logCommand(global, args);
    else if (command === 'list') process.exitCode = await listCommand(global, args);
    else if (command === 'verify') process.exitCode = await verifyCommand(global, args);
    else if (command === 'inspect') process.exitCode = await inspectCommand(global, args);
    else if (command === 'export') process.exitCode = await exportCommand(args);
    else throw new UsageError(command === undefined ? 'A command is required' : `Unknown command '${command}'`);
}

main().catch((e) => {
    if (e instanceof UsageError) {
        stderr.write((e.message.length > 0 ? e.message : 'Error') + '\n');
        stderr.write(USAGE + '\n');
    } else if (e instanceof RpackError) {
        print(e.lines, stderr);
        if (e.message.length > 0) stderr.write(e.message + '\n');
    } else if (e instanceof SourceError) {
        stderr.write(e.message + '\n');
    } else {
        stderr.write((e instanceof Error ? e.message : String(e)) + '\n');
    }
    process.exitCode = 1;
});
