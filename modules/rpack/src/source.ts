// Reading a catalog repository's sources.
//
// target-catalog.sql is the desired state: CREATE SCHEMA and IMPORT SCHEMA
// statements, and one CREATE CATALOG. Every schema and the catalog are written
// by name, a key and a path ($dev:editor), and the model keeps each name as
// text (see names.ts). AT LATEST may be written on a group; a hash or a
// version set may not. A catalog VERSION or NOTE may be written when it
// agrees with the release. A schema may state its own VERSION, which
// the release honors; otherwise, while the file is evaluated, it is created at
// the catalog's version. rpack checks those forms, then evaluates the text in
// a scratch runtime where each developer key is a stand-in that can sign, and
// reads the model back from the created payloads, with every stand-in replaced
// by the real key. The signed release still supplies its own version and
// signature.
//
// An imported schema is not created: the release files in imports/ are
// installed as they are, with the entries their author signed. An ALTER SCHEMA
// on an import makes the catalog's fork of it, which FORK TO names: another
// name, under the catalog's key, in the same schema object. A group says which
// of the two it runs. The fork's rules are applied on top of the imported
// versions here, to know the tables its groups get. A RESTORE among them
// changes nothing here: it says that what an earlier release of the fork had
// dropped is to come back, and the release decides whether anything does.
//
// upgrade-manual.sql holds the explicit first steps of the next release: ALTER
// SCHEMA statements on schemas of its parents, compiled against the parents'
// views the way the binder compiles an ALTER SCHEMA.

import type { OwnIdentity } from "@hhs3/crypto";
import { version as versionOf, type Version } from "@hhs3/mvt";
import {
    applyMigrationRules, catalogGroupHash,
    type CreateRCatalogPayload, type CreateRSchemaPayload, type MigrationRule, type Restorable, type RSchema, type RSchemaImpl, type RSchemaView,
    type SchemaParamDecl, type TableDef,
} from "@hhs3/rdb";
import {
    buildAlterColumnsOf, compileMigrationRules, compileSchemaParamDecls, parseScript,
    type AlterSchemaStatement, type AstScript, type AstStatement, type ImportSchemaStatement, type KeyRef, type LangDiagnostic, type MigrationRuleExpr,
    type NameOwner, type SchemaParamDeclExpr, type TextSpan, type VersionExpr,
} from "@hhs3/rdb_lang";
import { LanguageError, RdbRuntime } from "@hhs3/rdb_runtime";
import type { Replica } from "@hhs3/replica";

import { holdsEntry, type SchemaReleaseFile } from "./format.js";
import { installSchemaRelease } from "./install.js";
import { createStandIns, replaceKeys, type KeyDirectory } from "./keys.js";
import {
    filesModelOf, groupModelOf, paramsOf, tablesOf,
    type CatalogModel, type FilesModel, type GroupModel, type SchemaModel, type SourceRule,
} from "./model.js";
import { keyOf, nameText, NameError, pathOf, resolveKey, type NameKeys } from "./names.js";
import { SOURCE_FILE, unknownKeyMessage, UPGRADE_MANUAL_FILE } from "./project.js";
import { subjectKey, type Subject } from "./subject.js";

export type Where = { file: string; line: number; column: number };

export type SourceIssue = { message: string; where?: Where };

export function formatWhere(where: Where | undefined): string {
    return where === undefined ? '' : `${where.file}:${where.line}:${where.column}: `;
}

export class SourceError extends Error {
    constructor(readonly issues: SourceIssue[]) {
        super(issues.map((i) => `${formatWhere(i.where)}${i.message}`).join('\n'));
        this.name = 'SourceError';
    }
}

function whereOf(file: string, span: TextSpan | undefined): Where | undefined {
    return span === undefined ? undefined : { file, line: span.line, column: span.column };
}

function issuesOf(file: string, diagnostics: LangDiagnostic[]): SourceIssue[] {
    return diagnostics.map((d) => ({ message: d.message, ...(d.span !== undefined ? { where: whereOf(file, d.span) } : {}) }));
}

// Where a source file has a subject, for messages. A table's setting is
// found at its table, and a group's param at its group.
export type Locator = (subject: Subject) => Where | undefined;

// The locator of a file whose units, each a subject's, are at `units`, by
// subjectKey.
export function unitLocator(file: string, units: Map<string, TextSpan>): Locator {
    return (subject) => whereOf(file, units.get(subjectKey(unitOf(subject))));
}

// The unit a subject is found at.
function unitOf(subject: Subject): Subject {
    if (subject.kind === 'table-setting') return { kind: 'table', schema: subject.schema, table: subject.table };
    if (subject.kind === 'group-param') return { kind: 'group', group: subject.group };
    return subject;
}

export type ReadSource = {
    text: string;
    script: AstScript;
    model: CatalogModel;
    // Every stand-in key id and public key, which nothing produced may contain.
    standIns: string[];
    // Schema name -> the VERSION its CREATE SCHEMA states. A schema that
    // states none is absent.
    schemaVersions: Map<string, string>;
    locate: Locator;
    // The repository's text for a name a statement of the source writes.
    named: Namer;
};

// The version a source's CREATE CATALOG evaluates at when the statement omits
// VERSION and no release version is expected. The model has no version.
const SOURCE_CATALOG_VERSION = '0.0.1';

// What a stated catalog clause is compared to. An omitted field is not a
// mismatch: version and note are supplied by the release, and BY by the signer.
export type SourceExpect = {
    version?: string;
    note?: string;
    // The release files in imports/, by `<name>@<version>`, with names as
    // rpack.json locks them.
    imports?: Map<string, SchemaReleaseFile>;
    // Keys that names may give by their id: the ones rpack.json knows.
    known?: string[];
};

// Turns the name a statement writes into the repository's text for it. It
// throws a SourceError where the key is missing or is not known.
export type Namer = (path: string, key: KeyRef | undefined, span: TextSpan) => string;

export function namerOf(where: NameKeys, file: string): Namer {
    const labels = where.keys.labels();
    return (path, key, span) => {
        if (key === undefined) throw new SourceError([{ message: `'${path}' has no key: a name says whose it is, as in $me:${path}`, where: whereOf(file, span) }]);
        try {
            return nameText({ key: resolveKey(key, where), path }, labels);
        } catch (err) {
            if (!(err instanceof NameError)) throw err;
            throw new SourceError([{ message: err.message, where: whereOf(file, span) }]);
        }
    };
}

// The public key of each key that signed in a set of release files, by key
// id: every create and every entry carries its author's.
export function publicKeysIn(packs: Iterable<{ objects: { create: unknown; entries: { payload: unknown }[] }[] }>): Map<string, string> {
    const known = new Map<string, string>();
    const take = (payload: unknown) => {
        const { author, authorKey } = (payload ?? {}) as { author?: unknown; authorKey?: unknown };
        if (typeof author === 'string' && typeof authorKey === 'string') known.set(author, authorKey);
    };
    for (const pack of packs) {
        for (const object of pack.objects) {
            take(object.create);
            for (const entry of object.entries) take(entry.payload);
        }
    }
    return known;
}

export async function readSource(
    text: string, names: KeyDirectory, signer: string, file = SOURCE_FILE, expect: SourceExpect = {},
): Promise<ReadSource> {
    const parsed = parseScript(text, { catalogVersionOptional: true });
    if (!parsed.ok) throw new SourceError(issuesOf(file, parsed.diagnostics));
    const script = parsed.value;
    // A key named by a publishers file is known by its id alone. The imports
    // have the public key of every key that signed in them.
    const keys = names.withPublicKeys(publicKeysIn(expect.imports?.values() ?? []));
    // An unknown release key is reported first: every other check assumes it.
    const own = keys.get(signer);
    if (own === undefined) {
        throw new SourceError([{ message: unknownKeyMessage(signer) }]);
    }
    const nameKeys: NameKeys = { keys, me: own.keyId, known: expect.known ?? [] };
    const named = namerOf(nameKeys, file);
    const labels = keys.labels();
    checkSourceForms(script, file, named, nameText({ key: own.keyId, path: '' }, labels).slice(0, -1), expect);

    const standIns = await createStandIns(keys);
    const runtime = await RdbRuntime.openMemory({ keyVault: standIns.vault });
    try {
        // A stand-in is under the name its key is called by here, and the
        // key's other names are aliases of it, so that every name the source
        // may write means the same key there.
        for (const [alias, standIn] of standIns.aliases) runtime.session.aliases.set('key', alias, standIn);
        const ownLabel = keys.byId(own.keyId)!.label;
        const standInIdentity = await runtime.session.unlockKey(ownLabel, standIns.passphrase);
        runtime.session.selectAuthor(ownLabel);

        // In the scratch runtime a key is its stand-in. The name a statement
        // there resolves, as the repository writes it.
        const scratchName = (path: string, owner: NameOwner): string | undefined => {
            try {
                const key = 'keyId' in owner ? standIns.replace.get(owner.keyId) ?? owner.keyId : resolveKey(`#${owner.prefix}`, nameKeys);
                return nameText({ key, path }, labels);
            } catch {
                return undefined;
            }
        };

        const schemas = new Map<string, SchemaModel>();
        // The schemas the source names without creating them, and where its
        // groups pin each: an import, and the fork the source makes of it.
        const pinned = new Map<string, { schemaId: string; schema: RSchema; at: Version }>();

        for (const statement of script.statements) {
            if (statement.kind !== 'import-schema') continue;
            const name = named(statement.name, statement.nameKey, statement.span);
            const alters = script.statements.filter((s): s is AlterSchemaStatement =>
                s.kind === 'alter-schema' && s.schema.kind === 'name' && named(s.schema.text, s.schema.key, s.span) === name);
            const forkName = alters.length > 0 ? named(alters[0]!.fork!, alters[0]!.forkKey, alters[0]!.span) : undefined;
            const read = await readImport(runtime.workspace.replica, name, statement, alters, forkName, expect.imports, standInIdentity, file);
            schemas.set(name, read.model);
            pinned.set(name, read.pin);
            if (read.fork !== undefined) {
                schemas.set(read.fork.model.name, read.fork.model);
                pinned.set(read.fork.model.name, read.fork.pin);
            }
        }

        const catalogVersion = expect.version ?? SOURCE_CATALOG_VERSION;
        let run;
        try {
            run = await runtime.execute(textForEval(text, script), {
                source: {
                    catalogVersion,
                    schemaVersion: schemaStampOf(script, catalogVersion),
                    schemas: (path, owner) => {
                        const name = scratchName(path, owner);
                        return name === undefined ? undefined : pinned.get(name);
                    },
                    // A name that gives its key by its id, the repository's own
                    // included, is under that key's stand-in here.
                    key: (prefix) => {
                        try {
                            return standIns.standIn(resolveKey(`#${prefix}`, nameKeys));
                        } catch (err) {
                            if (err instanceof NameError) return undefined;
                            throw err;
                        }
                    },
                },
            });
        } catch (err) {
            // A key is a stand-in there: a message that names one by the start
            // of its id says the label instead.
            const byLabel = (message: string) => keys.keys().reduce(
                (text, key) => text.split(`#${standIns.identity(key.label).keyId.slice(0, 8)}:`).join(`$${key.label}:`), message);
            const issues = err instanceof LanguageError
                ? issuesOf(file, err.diagnostics).map(explainLabel)
                : [{ message: messageOf(err) }];
            throw new SourceError(issues.map((issue) => ({ ...issue, message: byLabel(issue.message) })));
        }

        let catalog: CreateRCatalogPayload | undefined;
        for (const item of run.results) {
            const result = item.result;
            if (result.kind !== 'create-plan') continue;
            if (result.plan.kind === 'create-schema') {
                const payload = result.plan.payload as CreateRSchemaPayload;
                const name = nameText({ key: standIns.replace.get(payload.author) ?? payload.author, path: payload.name }, labels);
                schemas.set(name, schemaModelOf(payload, name));
            } else if (result.plan.kind === 'create-catalog') {
                catalog = result.plan.payload as CreateRCatalogPayload;
            }
        }
        if (catalog === undefined) throw new SourceError([{ message: `${file} has no CREATE CATALOG` }]);

        // A group keeps the name the source gives its schema: a schema object
        // may be there under two, and the definition has only its id.
        const schemaOfGroup = new Map<string, string>();
        for (const statement of script.statements) {
            if (statement.kind !== 'create-catalog') continue;
            for (const group of statement.groups) {
                if (group.schema.kind !== 'name') throw new SourceError([{ message: `TABLEGROUP ${group.name}: name the schema, not its hash`, where: whereOf(file, group.span) }]);
                schemaOfGroup.set(group.name, named(group.schema.text, group.schema.key, group.span));
            }
        }

        const defNames = new Map((catalog.add ?? []).map((def) => [catalogGroupHash(def), def.name]));
        const groups = new Map<string, GroupModel>();
        for (const def of catalog.add ?? []) {
            groups.set(def.name, groupModelOf(def, schemaOfGroup.get(def.name)!, (hash) => defNames.get(hash)!));
        }
        const files = new Map<string, FilesModel>();
        for (const def of catalog.files ?? []) files.set(def.name, filesModelOf(def, (hash) => defNames.get(hash)!));

        // A public key that is not known here cannot be written into a release.
        const written = JSON.stringify(catalog);
        for (const [standInKey, label] of standIns.unknown) {
            if (written.includes(standInKey)) {
                throw new SourceError([{ message: `the catalog writes the public key of $${label}, which is not known here: it is known for a key in your keystore, and for one that signed an import` }]);
            }
        }

        const model: CatalogModel = {
            name: catalog.name,
            author: catalog.author,
            ...(catalog.seed !== undefined ? { seed: catalog.seed } : {}),
            ...(catalog.hashAlgorithm !== undefined ? { hashAlgorithm: catalog.hashAlgorithm } : {}),
            params: new Map((catalog.params ?? []).map((p) => [p.name, p])),
            schemas,
            groups,
            files,
        };
        return {
            text,
            script,
            model: replaceKeys(model, standIns.replace),
            standIns: [...standIns.replace.keys(), ...standIns.unknown.keys()],
            schemaVersions: statedSchemaVersions(script, named),
            locate: locatorOf(script, file, named),
            named,
        };
    } finally {
        await runtime.close();
    }
}

// What an IMPORT SCHEMA and the ALTER SCHEMA statements on it come to: the
// import as its release files have it, and with ALTER SCHEMA statements, the
// catalog's fork of it. Each has its model, and where the catalog's groups pin
// it while the source is evaluated.
type ReadName = { model: SchemaModel; pin: { schemaId: string; schema: RSchema; at: Version } };
type ReadImport = ReadName & { fork?: ReadName };

// Installs the release file of each listed version, as it is, and applies the
// fork's rules on top of them, signed by a stand-in.
export async function readImport(
    replica: Replica,
    name: string,
    statement: ImportSchemaStatement,
    alters: AlterSchemaStatement[],
    forkName: string | undefined,
    imports: Map<string, SchemaReleaseFile> | undefined,
    standIn: OwnIdentity,
    file: string,
): Promise<ReadImport> {
    const where = whereOf(file, statement.span);
    const refuse = (message: string, at = where): never => { throw new SourceError([{ message, where: at }]); };

    const packs = statement.versions.map((version) => {
        const pack = imports?.get(`${name}@${version}`);
        return pack ?? refuse(`imported schema '${name}' version '${version}' is not in imports/ (run rpack import '${name}' ${version})`);
    });
    const schemaId = packs[0]!.manifest.schema;
    if (packs.some((pack) => pack.manifest.schema !== schemaId)) refuse(`imported versions of '${name}' are not releases of one schema`);
    for (const pack of packs) await installSchemaRelease(replica, pack);
    const schema = (await replica.getObject(schemaId)) as unknown as RSchemaImpl;

    // A release file holds everything below its release.
    for (const pack of packs) {
        const later = packs.find((other) => other !== pack && holdsEntry(other, pack.manifest.release));
        if (later !== undefined) {
            refuse(`imported versions of '${name}' are not concurrent: '${pack.manifest.version}' is in the past of '${later.manifest.version}' (keep only '${later.manifest.version}')`);
        }
    }

    const heads = versionOf(...packs.map((pack) => pack.manifest.release));
    const upstream = await schema.getView(heads, heads);
    const origin = { tables: tablesOf(upstream), params: paramsOf(upstream) };
    const versions = [...statement.versions];
    const imported: ReadImport = {
        model: {
            name, author: upstream.getAuthor(), params: origin.params, tables: origin.tables,
            origin: { kind: 'imported', versions, packs },
        },
        pin: { schemaId, schema, at: heads },
    };
    if (forkName === undefined) return imported;

    const rules = forkRules(name, alters, upstream, file);
    const applied = applyMigrationRules(new Map(origin.tables), rules.map((r) => r.rule), undefined, restoredFrom(upstream));
    if (!applied.ok) refuse(columnResetHint(`ALTER SCHEMA ${name}: ${applied.reason}`, origin.tables), rules[applied.index]?.where);

    let at = heads;
    const changes = rules.filter((r) => !isRestore(r.rule));
    if (changes.length > 0) {
        const preview = await schema.previewUpdate(changes.map((r) => r.rule), { at });
        if (preview.refused !== undefined) refuse(`ALTER SCHEMA ${name}: ${preview.refused}`, changes[0]!.where);
        at = versionOf(await schema.updateSchema(changes.map((r) => r.rule), standIn, { at, name: pathOf(forkName) }));
    }
    const view = await schema.getView(at, at);
    imported.fork = {
        model: {
            name: forkName, author: upstream.getAuthor(), of: name, params: paramsOf(view), tables: tablesOf(view),
            origin: { kind: 'fork', versions, packs, upstream: origin, rules },
        },
        pin: { schemaId, schema, at },
    };
    return imported;
}

export function isRestore(rule: MigrationRule): boolean {
    return rule.rule === 'restore-table' || rule.rule === 'restore-column';
}

// The listed versions without those in the past of another one listed.
export function maximalImportedVersions(packs: SchemaReleaseFile[], versions: string[]): string[] {
    const byVersion = new Map(packs.map((pack) => [pack.manifest.version, pack]));
    return versions.filter((version) => {
        const pack = byVersion.get(version);
        if (pack === undefined) return true;
        return !versions.some((other) => {
            const later = byVersion.get(other);
            return other !== version && later !== undefined && later.manifest.release !== pack.manifest.release && holdsEntry(later, pack.manifest.release);
        });
    });
}

// What a RESTORE in a fork's source brings back: the imported versions' own
// table or column.
function restoredFrom(upstream: RSchemaView): Restorable {
    return {
        table: (name) => upstream.getTable(name),
        column: (table, column) => upstream.getTable(table)?.columns[column],
    };
}

// The rules of the ALTER SCHEMA statements on an import, in file order,
// compiled against the imported versions.
function forkRules(name: string, alters: AlterSchemaStatement[], upstream: RSchemaView, file: string): SourceRule[] {
    const exprs = alters.flatMap((alter) => alter.rules);
    if (exprs.length === 0) return [];
    const paramNames = new Set(upstream.getParams().map((p) => p.name));
    const restorable = restoredFrom(upstream);
    let compiled: MigrationRule[];
    try {
        compiled = compileMigrationRules(exprs, buildAlterColumnsOf(upstream, exprs, restorable), paramNames.size > 0 ? paramNames : undefined, restorable);
    } catch (err) {
        throw new SourceError([{ message: `ALTER SCHEMA ${name}: ${messageOf(err)}`, where: whereOf(file, alters[0]!.span) }]);
    }
    return compiled.map((rule, i) => ({ rule, where: whereOf(file, exprs[i]!.span)! }));
}

function schemaModelOf(payload: CreateRSchemaPayload, name: string): SchemaModel {
    return {
        name,
        author: payload.author,
        ...(payload.hashAlgorithm !== undefined ? { hashAlgorithm: payload.hashAlgorithm } : {}),
        params: new Map<string, SchemaParamDecl>((payload.params ?? []).map((p) => [p.name, p])),
        tables: new Map<string, TableDef>(payload.tables.map((t) => [t.name, t])),
        origin: { kind: 'inline' },
    };
}

const COLUMN_EXISTS = /column '([^']+)\.([^']+)' already exists/;

// An ADD COLUMN over a column the imported versions have: say how to reset it.
function columnResetHint(message: string, upstream: Map<string, TableDef>): string {
    const match = COLUMN_EXISTS.exec(message);
    if (match === null) return message;
    const table = match[1]!;
    const column = match[2]!;
    if (upstream.get(table)?.columns[column] === undefined) return message;
    return `${message} (precede ADD COLUMN ${table}.${column} with DROP COLUMN ${table}.${column}, or remove the ADD COLUMN if upstream newly adopted a column the fork already had)`;
}

function explainLabel(issue: SourceIssue): SourceIssue {
    // a label in a value, or after BY; a key given by its id is not a label,
    // and its message stands as it is
    const match = /Unknown variable '\$([^']+)'/.exec(issue.message) ?? /Unknown key '([^'#][^']*)'/.exec(issue.message);
    if (match === null) return issue;
    return { ...issue, message: `$${match[1]} names no key here: it is not one of the project's publishers, nor one of yours, nor a key in your keystore` };
}

function messageOf(err: unknown): string {
    return err instanceof Error ? err.message : String(err);
}

// The text the scratch runtime evaluates. Both edits keep every other
// character where it was, so its diagnostics point into the file.
//   - A BY of a CREATE is dropped: checkSourceForms has it name the key the
//     name is under, which is the key that signs.
//   - The ALTER SCHEMA statements are blanked: they are on imports, and
//     readImport has applied them.
function textForEval(text: string, script: AstScript): string {
    let out = text;
    const blank = (start: number, end: number) => {
        out = out.slice(0, start) + out.slice(start, end).replace(/[^\n]/g, ' ') + out.slice(end);
    };
    for (const statement of script.statements) {
        if (statement.kind === 'alter-schema') {
            const semicolon = /^\s*;/.exec(text.slice(statement.span.end));
            blank(statement.span.start, statement.span.end + (semicolon?.[0].length ?? 0));
        }
        if ((statement.kind !== 'create-catalog' && statement.kind !== 'create-schema') || statement.author === undefined) continue;
        const author = statement.author;
        let start = author.span.start;
        while (start > 0 && /\s/.test(text[start - 1] ?? '')) start -= 1;
        if (text.slice(start - 2, start).toUpperCase() !== 'BY') continue;
        blank(start - 2, author.span.end);
    }
    return out;
}

// The version CREATE CATALOG is bound with: its VERSION, or the default. A
// CREATE SCHEMA with no VERSION is created at this, so resolution sees the
// catalog semver; a stated one is kept. Schemas are bound before the catalog,
// so it is taken from the parsed statement.
function schemaStampOf(script: AstScript, fallback: string): string {
    for (const statement of script.statements) {
        if (statement.kind === 'create-catalog') return statement.version ?? fallback;
    }
    return fallback;
}

function statedSchemaVersions(script: AstScript, named: Namer): Map<string, string> {
    const out = new Map<string, string>();
    for (const statement of script.statements) {
        if (statement.kind === 'create-schema' && statement.version !== undefined) out.set(named(statement.name, statement.nameKey, statement.span), statement.version);
    }
    return out;
}

// `own` is rpack.json's key, as names write it: `$dev`.
function checkSourceForms(script: AstScript, file: string, named: Namer, own: string, expect: SourceExpect): void {
    const issues: SourceIssue[] = [];
    const at = (span: TextSpan) => whereOf(file, span);
    const names = new Set<string>();
    const inlineNames = new Set<string>();
    const importedNames = new Set<string>();
    // Import -> the name its ALTER SCHEMA statements fork it to.
    const forkNames = new Map<string, string>();
    // A BY is allowed where it says what the name already does: rpack.json's key.
    const checkBy = (author: KeyRef | { kind: 'nobody' } | undefined, span: TextSpan) => {
        if (author === undefined) return;
        const written = author.kind === 'nobody' ? 'NOBODY' : author.kind === 'variable' ? `$${author.name}` : `#${author.prefix}`;
        const key = author.kind === 'nobody' ? undefined : keyOf(named('by', author, span));
        if (key !== own) issues.push({ message: `BY ${written} does not match rpack.json's key '${own.slice(1)}'`, where: at(span) });
    };
    let catalogs = 0;
    for (const statement of script.statements) {
        if (statement.kind === 'create-schema' || statement.kind === 'import-schema') {
            if (catalogs > 0) issues.push({ message: 'schemas come before the CREATE CATALOG', where: at(statement.span) });
            const name = named(statement.name, statement.nameKey, statement.span);
            if (names.has(name)) issues.push({ message: `schema ${name} is defined twice`, where: at(statement.span) });
            names.add(name);
            if (statement.kind === 'create-schema') {
                inlineNames.add(name);
                // The release creates the schema, with the key that signs it.
                if (keyOf(name) !== own) {
                    issues.push({ message: `CREATE SCHEMA ${name}: the release creates the schema with rpack.json's key, so its name is under ${own}`, where: at(statement.span) });
                }
                checkBy(statement.author, statement.span);
            } else {
                importedNames.add(name);
            }
        } else if (statement.kind === 'create-catalog') {
            catalogs += 1;
            if (catalogs > 1) issues.push({ message: `${file} holds one CREATE CATALOG`, where: at(statement.span) });
            if (expect.version !== undefined && statement.version !== undefined && statement.version !== expect.version) {
                issues.push({
                    message: `CREATE CATALOG: VERSION '${statement.version}' does not match the release version '${expect.version}'`,
                    where: at(statement.span),
                });
            }
            if (expect.note !== undefined && statement.note !== undefined && statement.note !== expect.note) {
                issues.push({
                    message: `NOTE '${statement.note}' does not match version.json's note '${expect.note}'`,
                    where: at(statement.span),
                });
            }
            // A catalog is under the key that releases it.
            const name = named(statement.name, statement.nameKey, statement.span);
            if (keyOf(name) !== own) {
                issues.push({ message: `CREATE CATALOG ${name}: the catalog is released with rpack.json's key, so its name is under ${own}`, where: at(statement.span) });
            }
            checkBy(statement.author, statement.span);
            for (const group of statement.groups) {
                if (group.schemaVersion !== undefined && group.schemaVersion.kind !== 'latest') {
                    issues.push({
                        message: `TABLEGROUP ${group.name}: remove ${describeAt(group.schemaVersion)}; the release pins each group's schema`,
                        where: at(group.span),
                    });
                }
            }
        } else if (statement.kind === 'alter-schema') {
            if (catalogs > 0) issues.push({ message: 'schemas come before the CREATE CATALOG', where: at(statement.span) });
            if (statement.schema.kind !== 'name') {
                issues.push({ message: 'name the schema, not its hash', where: at(statement.span) });
                continue;
            }
            const name = named(statement.schema.text, statement.schema.key, statement.span);
            if (inlineNames.has(name)) {
                issues.push({
                    message: `schema ${name} is defined inline in ${file}; edit its CREATE SCHEMA statement directly (or put migration resets in ${UPGRADE_MANUAL_FILE})`,
                    where: at(statement.span),
                });
            } else if (!importedNames.has(name)) {
                issues.push({
                    message: `ALTER SCHEMA ${name} is only permitted on a schema imported earlier in ${file}`,
                    where: at(statement.span),
                });
            } else {
                // A catalog never extends an imported schema's own name: what it
                // changes is a fork, another name in the same schema object,
                // under the key that signs the release.
                if (statement.fork === undefined) {
                    issues.push({ message: `ALTER SCHEMA ${name} changes an imported schema, which makes a fork of it: add FORK TO ${own}:${pathOf(name)}, the name the fork goes by`, where: at(statement.span) });
                } else {
                    const fork = named(statement.fork, statement.forkKey, statement.span);
                    const known = forkNames.get(name);
                    if (keyOf(fork) !== own) {
                        issues.push({ message: `ALTER SCHEMA ${name} FORK TO ${fork}: the fork is signed with rpack.json's key, so its name is under ${own}`, where: at(statement.span) });
                    } else if (fork === name) {
                        issues.push({ message: `ALTER SCHEMA ${name} FORK TO ${fork}: that is the import's own name, and a fork under the same key takes another path`, where: at(statement.span) });
                    } else if (known !== undefined && known !== fork) {
                        issues.push({ message: `ALTER SCHEMA ${name}: FORK TO ${fork} and FORK TO ${known} name two forks, and the catalog has one fork of ${name}`, where: at(statement.span) });
                    } else if (known === undefined && names.has(fork)) {
                        issues.push({ message: `schema ${fork} is defined twice`, where: at(statement.span) });
                    } else {
                        forkNames.set(name, fork);
                        names.add(fork);
                    }
                }
                if (statement.version !== undefined) issues.push({ message: 'remove VERSION; the release gives the fork the next version above the imported ones', where: at(statement.span) });
                if (statement.params !== undefined && statement.params.length > 0) issues.push({ message: 'remove PARAMS; a fork written from here cannot declare schema parameters', where: at(statement.span) });
                if (statement.note !== undefined) issues.push({ message: 'remove NOTE; the catalog release supplies it', where: at(statement.span) });
                if (statement.author !== undefined) issues.push({ message: "remove BY; the key in the fork's name signs it", where: at(statement.span) });
                if (statement.at !== undefined) issues.push({ message: 'remove AT; the fork is written on the imported versions', where: at(statement.span) });
                if (statement.base !== undefined) issues.push({ message: 'remove BASE; the fork is written on the imported versions', where: at(statement.span) });
            }
        } else {
            issues.push({
                message: `${statementLabel(statement)} does not belong in ${file}; it holds CREATE SCHEMA or IMPORT SCHEMA statements, ALTER SCHEMA on an import, and one CREATE CATALOG`,
                where: at(statement.span),
            });
        }
    }
    if (catalogs === 0 && issues.length === 0) issues.push({ message: `${file} has no CREATE CATALOG` });
    if (issues.length > 0) throw new SourceError(issues);
}

function describeAt(version: VersionExpr): string {
    if (version.kind === 'latest') return 'AT LATEST';
    if (version.kind === 'hash') return `AT #${version.hash.prefix}`;
    const members = version.members.map((member) => member.kind === 'hash' ? `#${member.prefix}` : member.text);
    return `AT {${members.join(', ')}}`;
}

function statementLabel(statement: AstStatement): string {
    switch (statement.kind) {
        case 'create-database': return `CREATE DATABASE ${statement.name}`;
        case 'create-schema': return 'CREATE SCHEMA';
        case 'import-schema': return 'IMPORT SCHEMA';
        case 'create-catalog': return 'CREATE CATALOG';
        case 'alter-catalog': return 'ALTER CATALOG';
        case 'update-catalog': return 'UPDATE CATALOG';
        case 'use-database': return 'USE DATABASE';
        case 'alter-schema': return 'ALTER SCHEMA';
        case 'update-ref': return 'UPDATE REF';
        case 'insert': return 'INSERT';
        case 'update': return 'UPDATE';
        case 'delete': return 'DELETE';
        case 'bundle': return 'BUNDLE';
        case 'set-view': return 'SET VIEW';
        case 'select': return 'SELECT';
        case 'log': return 'LOG';
        case 'put-file': return 'PUT';
        case 'get-file': return 'GET';
        case 'list-files': return 'LIST';
    }
}

function locatorOf(script: AstScript, file: string, named: Namer): Locator {
    const units = new Map<string, TextSpan>();
    const unit = (subject: Subject, span: TextSpan) => units.set(subjectKey(subject), span);
    for (const statement of script.statements) {
        if (statement.kind === 'create-schema') {
            const schema = named(statement.name, statement.nameKey, statement.span);
            unit({ kind: 'schema', schema }, statement.span);
            for (const p of statement.params ?? []) unit({ kind: 'schema-param', schema, param: p.name }, p.span);
            for (const table of statement.tables) {
                unit({ kind: 'table', schema, table: table.name }, table.span);
                for (const column of table.columns) unit({ kind: 'column', schema, table: table.name, column: column.name }, column.span);
            }
        } else if (statement.kind === 'import-schema') {
            unit({ kind: 'schema', schema: named(statement.name, statement.nameKey, statement.span) }, statement.span);
        } else if (statement.kind === 'alter-schema' && statement.fork !== undefined) {
            // the catalog's fork of an import is where its first ALTER SCHEMA is
            const fork = subjectKey({ kind: 'schema', schema: named(statement.fork, statement.forkKey, statement.span) });
            if (!units.has(fork)) units.set(fork, statement.span);
        } else if (statement.kind === 'create-catalog') {
            unit({ kind: 'catalog' }, statement.span);
            for (const group of statement.groups) unit({ kind: 'group', group: group.name }, group.span);
            for (const files of statement.files) unit({ kind: 'files', files: files.name }, files.span);
            for (const param of statement.params) unit({ kind: 'param', param: param.name }, param.span);
        }
    }
    return unitLocator(file, units);
}

// A hand-written rule, with where upgrade-manual.sql has it.
export type HandRule = { rule: MigrationRule; where: Where };

export type ReadNext = {
    // Schema name -> its rules, in file order.
    rules: Map<string, HandRule[]>;
};

// A schema as the release's parents have it: its view there, and what a
// RESTORE would bring back.
export type NextParent = { view: RSchemaView; restorable?: Restorable };

// `parents` gives each schema of the release's parents by name.
export function readNext(
    text: string,
    parents: (schema: string) => NextParent | undefined,
    named: Namer,
    file = UPGRADE_MANUAL_FILE,
    extraParams?: (schema: string) => Set<string> | undefined,
): ReadNext {
    const parsed = parseScript(text);
    if (!parsed.ok) throw new SourceError(issuesOf(file, parsed.diagnostics));

    const issues: SourceIssue[] = [];
    const exprs = new Map<string, MigrationRuleExpr[]>();
    const declaredParams = new Map<string, SchemaParamDeclExpr[]>();
    for (const statement of parsed.value.statements) {
        const where = whereOf(file, statement.span);
        if (statement.kind !== 'alter-schema') {
            issues.push({ message: `${file} holds only ALTER SCHEMA statements`, where });
            continue;
        }
        if (statement.schema.kind !== 'name') { issues.push({ message: 'name the schema, not its hash', where }); continue; }
        const name = named(statement.schema.text, statement.schema.key, statement.span);
        if (statement.version !== undefined) issues.push({ message: 'remove VERSION; the release supplies it', where });
        if (statement.author !== undefined) issues.push({ message: "remove BY; the release is signed with rpack.json's key", where });
        if (statement.at !== undefined) issues.push({ message: "remove AT; the rules apply at the release's parents", where });
        if (statement.note !== undefined) issues.push({ message: "remove NOTE; the note in version.json sets it", where });
        if (statement.fork !== undefined || statement.base !== undefined) {
            issues.push({ message: `remove FORK TO and BASE; a fork of an imported schema is stated in ${SOURCE_FILE}`, where });
        }
        if (parents(name) === undefined) {
            issues.push({ message: `schema ${name} is not in the release's parents; a new schema is created from ${SOURCE_FILE} alone`, where });
            continue;
        }
        if (statement.params !== undefined && statement.params.length > 0) {
            declaredParams.set(name, [...(declaredParams.get(name) ?? []), ...statement.params]);
        }
        exprs.set(name, [...(exprs.get(name) ?? []), ...statement.rules]);
    }
    if (issues.length > 0) throw new SourceError(issues);

    const rules = new Map<string, HandRule[]>();
    for (const [name, list] of exprs) {
        const { view, restorable } = parents(name)!;
        const paramSet = new Set<string>(view.getParams().map((p) => p.name));
        for (const p of extraParams?.(name) ?? []) paramSet.add(p);
        for (const p of compileSchemaParamDecls(declaredParams.get(name), true)) paramSet.add(p.name);
        let compiled: MigrationRule[];
        try {
            compiled = compileMigrationRules(list, buildAlterColumnsOf(view, list, restorable), paramSet.size > 0 ? paramSet : undefined, restorable);
        } catch (err) {
            throw new SourceError([{ message: `ALTER SCHEMA ${name}: ${messageOf(err)}`, where: whereOf(file, list[0]?.span) }]);
        }
        rules.set(name, compiled.map((rule, i) => ({ rule, where: whereOf(file, list[i]!.span)! })));
    }
    return { rules };
}

// Whether a -next file holds anything but whitespace and comments.
export function isBlankSql(text: string | undefined): boolean {
    if (text === undefined) return true;
    return text.split('\n').every((line) => {
        const trimmed = line.trim();
        return trimmed.length === 0 || trimmed.startsWith('--');
    });
}
