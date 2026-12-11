#!/usr/bin/env node
// rkeys: the keys in a keystore file, without a workspace.
//
//   rkeys [--keystore <path>] <command>
//     list
//     create <label> [--passphrase-stdin]
//     export <label>... [--out <file>]
//     import <file|-> [<label>...]
//
// The keystore is ~/.rdb/keys.json (RDB_KEYSTORE, RDB_HOME), or --keystore.
// An export is a keystore file holding the chosen records, still encrypted:
// it works as --keystore, and import takes any keystore file, a host's
// keys.json too. Neither asks for a passphrase.

// First, before any better-sqlite3 code runs: refuses a Node it would crash on.
import "../src/node_floor.js";
import { promises as fs } from "node:fs";
import { resolve } from "node:path";
import { stderr, stdin, stdout } from "node:process";

import { createBasicCrypto, HASH_SHA256 } from "@hhs3/crypto";
import {
    formatKeystoreFile, KeyImportError, parseKeystoreFile, resolveKeyRef, type KeyImport, type StoredKeyRecord,
} from "@hhs3/rdb_runtime";
import { defaultKeystorePath, KeyStore } from "@hhs3/rhost_node";

import { invalidPublisherName, wholeKeyId } from "@hhs3/rpack";

import { ttyPrompter } from "../src/host/tty_prompter.js";
import { readYourPublishers, writeYourPublishers, yourPublishersPath } from "../src/rpack/publishers_file.js";

const USAGE = [
    'Usage: rkeys [--keystore <path>] <command>',
    '  list',
    '  create <label> [--passphrase-stdin]',
    '  export <label>... [--out <file>]',
    '  import <file|-> [<label>...]',
    '  publisher add <name> <key id>',
    '  publisher remove <name>',
    '  publisher list',
].join('\n');

const hashSuite = createBasicCrypto().hash(HASH_SHA256);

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

function print(line: string, out: NodeJS.WritableStream = stdout): void {
    out.write(line + '\n');
}

async function readStdin(): Promise<string> {
    const chunks: Buffer[] = [];
    for await (const chunk of stdin) chunks.push(chunk as Buffer);
    return Buffer.concat(chunks).toString('utf8').replace(/\r?\n$/, '');
}

// `--keystore <path>` may come before or after the command.
function takeKeystore(argv: string[]): string {
    const at = argv.indexOf('--keystore');
    if (at < 0) return defaultKeystorePath();
    const path = argv[at + 1];
    if (path === undefined || path.startsWith('--')) throw new UsageError('--keystore requires a path');
    argv.splice(at, 2);
    if (argv.includes('--keystore')) throw new UsageError('--keystore is given twice');
    return resolve(path);
}

type Store = { keys: KeyStore; path: string };

async function listCommand(store: Store, args: string[]): Promise<number> {
    noArguments(parseArgs(args, [], []).positional);
    const keys = store.keys.list();
    const width = Math.max(0, ...keys.map((key) => key.label.length));
    for (const key of keys) print(`${key.label.padEnd(width)}  ${key.keyId}`);
    return 0;
}

async function newPassphrase(label: string, fromStdin: boolean): Promise<string> {
    if (fromStdin) return readStdin();
    const prompter = ttyPrompter();
    try {
        if (!prompter.interactive) {
            throw new Error(`Rkeys create needs a passphrase for '${label}': run it on a terminal, or pass --passphrase-stdin`);
        }
        for (;;) {
            const passphrase = await prompter.secret(`passphrase (${label}): `);
            const repeat = await prompter.secret(`repeat (${label}): `);
            if (passphrase === repeat) return passphrase;
            prompter.say('passphrases do not match');
        }
    } finally {
        prompter.close();
    }
}

async function createCommand(store: Store, args: string[]): Promise<number> {
    const parsed = parseArgs(args, [], ['--passphrase-stdin']);
    const [label, ...rest] = parsed.positional;
    if (label === undefined) throw new UsageError('Create needs a label');
    noArguments(rest);
    if (store.keys.list().some((key) => key.label === label)) {
        throw new Error(`Key label '${label}' already exists in ${store.path}`);
    }
    const passphrase = await newPassphrase(label, parsed.switches.has('--passphrase-stdin'));
    const identity = await store.keys.create(label, passphrase);
    print(`created ${label} ${identity.keyId}`);
    return 0;
}

async function exportCommand(store: Store, args: string[]): Promise<number> {
    const parsed = parseArgs(args, ['--out'], []);
    if (parsed.positional.length === 0) throw new UsageError('Export needs a key label');
    const records: StoredKeyRecord[] = [];
    for (const ref of parsed.positional) {
        const record = store.keys.resolveRecord(ref);
        if (!records.some((held) => held.keyId === record.keyId)) records.push(record);
    }
    const text = formatKeystoreFile(records);

    const out = single(parsed, '--out');
    if (out === undefined) {
        stdout.write(text);
        return 0;
    }
    try {
        await fs.writeFile(out, text, { mode: 0o600, flag: 'wx' });
    } catch (e) {
        if ((e as NodeJS.ErrnoException).code === 'EEXIST') throw new Error(`${out} already exists`);
        throw e;
    }
    print(`wrote ${out}`);
    return 0;
}

// The records `refs` name, by label or key id prefix, as KeyStore resolves them.
function pick(records: StoredKeyRecord[], refs: string[], source: string): StoredKeyRecord[] {
    const picked: StoredKeyRecord[] = [];
    for (const ref of refs) {
        let record: StoredKeyRecord;
        try {
            record = resolveKeyRef(records, ref);
        } catch (e) {
            throw new Error(`${(e as Error).message} in ${source}`);
        }
        if (!picked.includes(record)) picked.push(record);
    }
    return picked;
}

// The keystore checks every record before writing any (planKeyImport).
async function importCommand(store: Store, args: string[]): Promise<number> {
    const parsed = parseArgs(args, [], []);
    const [file, ...refs] = parsed.positional;
    if (file === undefined) throw new UsageError('Import needs a keystore file, or - for stdin');
    const source = file === '-' ? 'stdin' : file;
    const records = parseKeystoreFile(file === '-' ? await readStdin() : await fs.readFile(file, 'utf8'), source);
    const picked = refs.length === 0 ? records : pick(records, refs, source);

    let imports: KeyImport[];
    try {
        imports = await store.keys.importRecords(picked);
    } catch (e) {
        if (!(e instanceof KeyImportError)) throw e;
        for (const problem of e.problems) print(problem, stderr);
        print(`Nothing was imported into ${store.path}`, stderr);
        return 1;
    }
    for (const { label, present } of imports) print(present ? `${label} already present` : `imported ${label}`);
    return 0;
}

// The developer's own names for other people's keys, kept beside the
// keystore: `$<name>:path` then means that key wherever these keys are used,
// outside a repository that says otherwise. A key the keystore holds needs no
// entry: its label is its name.
async function publisherCommand(store: Store, args: string[]): Promise<number> {
    const [action, name, key, ...rest] = parseArgs(args, [], []).positional;
    const publishers = await readYourPublishers(store.path);
    if (action === 'list') {
        if (name !== undefined) throw new UsageError(`Unexpected argument '${name}'`);
        const names = Object.keys(publishers).sort();
        const width = Math.max(0, ...names.map((n) => n.length));
        for (const n of names) print(`${n.padEnd(width)}  ${publishers[n]}`);
        return 0;
    }
    if (action !== 'add' && action !== 'remove') {
        throw new UsageError(action === undefined ? 'Publisher needs what to do: add, remove or list' : `Unknown action '${action}'`);
    }
    if (name === undefined) throw new UsageError(`Publisher ${action} needs a name`);
    if (action === 'remove') {
        if (key !== undefined) throw new UsageError(`Unexpected argument '${key}'`);
        if (publishers[name] === undefined) throw new Error(`'${name}' is not one of your publishers`);
        delete publishers[name];
        await writeYourPublishers(store.path, publishers);
        print(`removed ${name} from ${yourPublishersPath(store.path)}`);
        return 0;
    }
    if (key === undefined) throw new UsageError('Publisher add needs the key id the name stands for');
    noArguments(rest);
    const invalid = invalidPublisherName(name);
    if (invalid !== undefined) throw new Error(invalid);
    const keyId = wholeKeyId(key);
    if (keyId === undefined) throw new Error(`'${key}' is not a whole key id: a name is for one key, so its id is given in full`);
    const held = store.keys.list();
    const sameLabel = held.find((record) => record.label === name);
    if (sameLabel !== undefined) throw new Error(`'${name}' is a key in your keystore (#${sameLabel.keyId.slice(0, 8)}): its label is its name`);
    const sameKey = held.find((record) => record.keyId === keyId);
    if (sameKey !== undefined) throw new Error(`#${keyId.slice(0, 8)} is a key in your keystore, '${sameKey.label}': its label is its name`);
    if (publishers[name] === keyId) {
        print(`${name} is already #${keyId.slice(0, 8)}`);
        return 0;
    }
    if (publishers[name] !== undefined) throw new Error(`'${name}' is already #${publishers[name]!.slice(0, 8)}: rkeys publisher remove ${name} takes the name away first`);
    const other = Object.keys(publishers).find((n) => publishers[n] === keyId);
    if (other !== undefined) throw new Error(`#${keyId.slice(0, 8)} is already '${other}': a key has one name`);
    await writeYourPublishers(store.path, { ...publishers, [name]: keyId });
    print(`added ${name} (#${keyId.slice(0, 8)}) to ${yourPublishersPath(store.path)}`);
    return 0;
}

async function main(): Promise<void> {
    const argv = process.argv.slice(2);
    const path = takeKeystore(argv);
    const [command, ...args] = argv;
    if (command === undefined) throw new UsageError('A command is required');
    const store: Store = { keys: await KeyStore.open(path, hashSuite), path };
    if (command === 'list') process.exitCode = await listCommand(store, args);
    else if (command === 'create') process.exitCode = await createCommand(store, args);
    else if (command === 'export') process.exitCode = await exportCommand(store, args);
    else if (command === 'import') process.exitCode = await importCommand(store, args);
    else if (command === 'publisher') process.exitCode = await publisherCommand(store, args);
    else throw new UsageError(`Unknown command '${command}'`);
}

main().catch((e) => {
    if (e instanceof UsageError) {
        stderr.write(e.message + '\n');
        stderr.write(USAGE + '\n');
    } else {
        stderr.write((e instanceof Error ? e.message : String(e)) + '\n');
    }
    process.exitCode = 1;
});
