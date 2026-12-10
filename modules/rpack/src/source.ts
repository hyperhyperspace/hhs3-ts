// Reading a catalog repository's sources.
//
// target-catalog.sql is the desired state: CREATE SCHEMA and IMPORT SCHEMA
// statements, and one CREATE CATALOG. AT LATEST may be written on a group; a
// hash or a version set may not. A catalog VERSION, NOTE, or BY may be written
// when it agrees with the release. A schema may state its own VERSION, which
// the release honors; otherwise, while the file is evaluated, it is created at
// the catalog's version. rpack checks those forms, then evaluates the text in
// a scratch runtime where each developer key is a stand-in that can sign, and
// reads the model back from the created payloads, with every stand-in replaced
// by the real key. The signed release still supplies its own version and
// signature.
//
// An imported schema is not created: the release files in imports/ are
// installed as they are, with the entries their author signed. An ALTER SCHEMA
// on an import states how the catalog's fork of it differs from the imported
// versions, and names the fork with FORK TO. Its rules are applied on top of
// them here, to know the tables the catalog's groups get. A RESTORE among them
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
    type AlterSchemaStatement, type AstScript, type AstStatement, type AuthorExpr, type ImportSchemaStatement, type LangDiagnostic, type MigrationRuleExpr,
    type SchemaParamDeclExpr, type TextSpan, type VersionExpr,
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
import { SOURCE_FILE, UPGRADE_MANUAL_FILE } from "./project.js";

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

// Positions of the units of target-catalog.sql, for messages.
export type Locator = (unit: string) => Where | undefined;

export const unitKey = {
    schema: (schema: string) => `schema ${schema}`,
    schemaParam: (schema: string, param: string) => `schema-param ${schema} ${param}`,
    table: (schema: string, table: string) => `table ${schema} ${table}`,
    column: (schema: string, table: string, column: string) => `column ${schema} ${table} ${column}`,
    group: (group: string) => `group ${group}`,
    files: (files: string) => `files ${files}`,
    param: (param: string) => `param ${param}`,
    catalog: () => 'catalog',
};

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
};

// The version a source's CREATE CATALOG evaluates at when the statement omits
// VERSION and no release version is expected. The model has no version.
const SOURCE_CATALOG_VERSION = '0.0.1';

// What a stated catalog clause is compared to. An omitted field is not a
// mismatch: version and note are supplied by the release, and BY by the signer.
export type SourceExpect = {
    version?: string;
    note?: string;
    imports?: Map<string, SchemaReleaseFile>;
};

export async function readSource(
    text: string, keys: KeyDirectory, signer: string, file = SOURCE_FILE, expect: SourceExpect = {},
): Promise<ReadSource> {
    const parsed = parseScript(text, { catalogVersionOptional: true });
    if (!parsed.ok) throw new SourceError(issuesOf(file, parsed.diagnostics));
    const script = parsed.value;
    checkSourceForms(script, file, signer, keys, expect);

    if (keys.get(signer) === undefined) {
        throw new SourceError([{ message: `rpack.json's key '${signer}' is not in your keystore` }]);
    }
    const standIns = await createStandIns(keys);
    const runtime = await RdbRuntime.openMemory({ keyVault: standIns.vault });
    try {
        // Every stand-in is unlocked, not the release key's alone: a schema may
        // name its author with BY, and reading the source signs in that key's stead.
        for (const key of keys.keys()) {
            if (key.label !== signer) await runtime.session.unlockKey(key.label, standIns.passphrase);
        }
        const standInIdentity = await runtime.session.unlockKey(signer, standIns.passphrase);
        runtime.session.selectAuthor(signer);

        const schemas = new Map<string, SchemaModel>();
        const imported = new Map<string, { schemaId: string; schema: RSchema; at: Version }>();

        for (const statement of script.statements) {
            if (statement.kind !== 'import-schema') continue;
            const alters = script.statements.filter((s): s is AlterSchemaStatement =>
                s.kind === 'alter-schema' && s.schema.kind === 'name' && s.schema.text === statement.name);
            const read = await readImport(runtime.workspace.replica, statement, alters, expect.imports, standInIdentity, file);
            schemas.set(statement.name, read.model);
            imported.set(statement.name, read.pin);
        }

        const catalogVersion = expect.version ?? SOURCE_CATALOG_VERSION;
        let run;
        try {
            run = await runtime.execute(textForEval(text, script), {
                source: {
                    catalogVersion,
                    schemaVersion: schemaStampOf(script, catalogVersion),
                    imports: (name) => imported.get(name),
                },
            });
        } catch (err) {
            const issues = err instanceof LanguageError
                ? issuesOf(file, err.diagnostics).map(explainLabel)
                : [{ message: messageOf(err) }];
            throw new SourceError(issues);
        }

        let catalog: CreateRCatalogPayload | undefined;
        for (const item of run.results) {
            const result = item.result;
            if (result.kind !== 'create-plan') continue;
            if (result.plan.kind === 'create-schema') {
                const payload = result.plan.payload as CreateRSchemaPayload;
                schemas.set(payload.name, schemaModelOf(payload));
            } else if (result.plan.kind === 'create-catalog') {
                catalog = result.plan.payload as CreateRCatalogPayload;
            }
        }
        if (catalog === undefined) throw new SourceError([{ message: `${file} has no CREATE CATALOG` }]);

        const defNames = new Map((catalog.add ?? []).map((def) => [catalogGroupHash(def), def.name]));
        const groups = new Map<string, GroupModel>();
        for (const def of catalog.add ?? []) {
            const schema = (await runtime.workspace.replica.getObject(def.schemaRef)) as unknown as RSchema;
            groups.set(def.name, groupModelOf(def, schema.getName(), (hash) => defNames.get(hash)!));
        }
        const files = new Map<string, FilesModel>();
        for (const def of catalog.files ?? []) files.set(def.name, filesModelOf(def, (hash) => defNames.get(hash)!));

        const model: CatalogModel = {
            name: catalog.name,
            creators: catalog.creators,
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
            standIns: [...standIns.replace.keys()],
            schemaVersions: statedSchemaVersions(script),
            locate: locatorOf(script, file),
        };
    } finally {
        await runtime.close();
    }
}

// What an IMPORT SCHEMA and the ALTER SCHEMA statements on it come to: the
// schema's model, and where the catalog's groups pin it while the source is
// evaluated.
type ReadImport = { model: SchemaModel; pin: { schemaId: string; schema: RSchema; at: Version } };

// Installs the release file of each listed version, as it is, and applies the
// fork's rules on top of them, signed by a stand-in.
async function readImport(
    replica: Replica,
    statement: ImportSchemaStatement,
    alters: AlterSchemaStatement[],
    imports: Map<string, SchemaReleaseFile> | undefined,
    standIn: OwnIdentity,
    file: string,
): Promise<ReadImport> {
    const name = statement.name;
    const where = whereOf(file, statement.span);
    const refuse = (message: string, at = where): never => { throw new SourceError([{ message, where: at }]); };

    const packs = statement.versions.map((version) => {
        const pack = imports?.get(`${name}@${version}`);
        return pack ?? refuse(`imported schema '${name}' version '${version}' is not in imports/ (run rpack import ${name} ${version})`);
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

    const rules = forkRules(name, alters, upstream, file);
    const applied = applyMigrationRules(new Map(origin.tables), rules.map((r) => r.rule), undefined, restoredFrom(upstream));
    if (!applied.ok) refuse(columnResetHint(`ALTER SCHEMA ${name}: ${applied.reason}`, origin.tables), rules[applied.index]?.where);

    let at = heads;
    const changes = rules.filter((r) => !isRestore(r.rule));
    if (changes.length > 0) {
        const preview = await schema.previewUpdate(changes.map((r) => r.rule), { at });
        if (preview.refused !== undefined) refuse(`ALTER SCHEMA ${name}: ${preview.refused}`, changes[0]!.where);
        at = versionOf(await schema.updateSchema(changes.map((r) => r.rule), standIn, { at }));
    }
    const view = await schema.getView(at, at);

    const model: SchemaModel = {
        name,
        author: upstream.getAuthor(),
        ...(alters.length > 0 ? { fork: alters[0]!.fork! } : {}),
        params: paramsOf(view),
        tables: tablesOf(view),
        origin: { kind: 'imported', versions: [...statement.versions], packs, upstream: origin, rules },
    };
    return { model, pin: { schemaId, schema, at } };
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

function schemaModelOf(payload: CreateRSchemaPayload): SchemaModel {
    return {
        name: payload.name,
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
    // a label in a value (`CREATORS ($x)`), or after BY
    const match = /Unknown variable '\$([^']+)'/.exec(issue.message) ?? /Unknown key '([^']+)'/.exec(issue.message);
    if (match === null) return issue;
    return { ...issue, message: `$${match[1]} is not a key in your keystore (${SOURCE_FILE} names keys by their keystore labels)` };
}

function messageOf(err: unknown): string {
    return err instanceof Error ? err.message : String(err);
}

// The text the scratch runtime evaluates. Both edits keep every other
// character where it was, so its diagnostics point into the file.
//   - A catalog BY that matches the signer is dropped. The scratch runtime
//     signs with a stand-in under the signer's label, and a #prefix of the
//     real key id does not resolve there. The selected author is that stand-in.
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
        if (statement.kind !== 'create-catalog' || statement.author === undefined) continue;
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

function statedSchemaVersions(script: AstScript): Map<string, string> {
    const out = new Map<string, string>();
    for (const statement of script.statements) {
        if (statement.kind === 'create-schema' && statement.version !== undefined) out.set(statement.name, statement.version);
    }
    return out;
}

function checkSourceForms(script: AstScript, file: string, signer: string, keys: KeyDirectory, expect: SourceExpect): void {
    const issues: SourceIssue[] = [];
    const at = (span: TextSpan) => whereOf(file, span);
    const names = new Set<string>();
    const inlineNames = new Set<string>();
    const importedNames = new Set<string>();
    // Imported schema -> the name its ALTER SCHEMA statements fork it to.
    const forkNames = new Map<string, string>();
    let catalogs = 0;
    for (const statement of script.statements) {
        if (statement.kind === 'create-schema' || statement.kind === 'import-schema') {
            if (catalogs > 0) issues.push({ message: 'schemas come before the CREATE CATALOG', where: at(statement.span) });
            if (names.has(statement.name)) issues.push({ message: `schema ${statement.name} is defined twice`, where: at(statement.span) });
            names.add(statement.name);
            if (statement.kind === 'create-schema') inlineNames.add(statement.name);
            else importedNames.add(statement.name);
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
            if (statement.author !== undefined && !byMatches(statement.author, signer, keys)) {
                issues.push({
                    message: `${describeBy(statement.author)} does not match rpack.json's key '${signer}'`,
                    where: at(statement.span),
                });
            }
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
            } else if (inlineNames.has(statement.schema.text)) {
                issues.push({
                    message: `schema ${statement.schema.text} is defined inline in ${file}; edit its CREATE SCHEMA statement directly (or put migration resets in ${UPGRADE_MANUAL_FILE})`,
                    where: at(statement.span),
                });
            } else if (!importedNames.has(statement.schema.text)) {
                issues.push({
                    message: `ALTER SCHEMA ${statement.schema.text} is only permitted on a schema imported earlier in ${file}`,
                    where: at(statement.span),
                });
            } else {
                // A catalog never extends an imported schema's own line: what it
                // changes is a fork, whatever key signs the release.
                const name = statement.schema.text;
                const fork = forkNames.get(name);
                if (statement.fork === undefined) {
                    issues.push({ message: `ALTER SCHEMA ${name} changes an imported schema, which makes a fork of it: add FORK TO <name>, the name the fork goes by`, where: at(statement.span) });
                } else if (fork !== undefined && fork !== statement.fork) {
                    issues.push({ message: `ALTER SCHEMA ${name}: FORK TO ${statement.fork} and FORK TO ${fork} name two forks, and the catalog has ${name} on one`, where: at(statement.span) });
                } else {
                    forkNames.set(name, statement.fork);
                }
                if (statement.version !== undefined) issues.push({ message: 'remove VERSION; the release gives the fork the next version above the imported ones', where: at(statement.span) });
                if (statement.params !== undefined && statement.params.length > 0) issues.push({ message: 'remove PARAMS; a fork written from here cannot declare schema parameters', where: at(statement.span) });
                if (statement.note !== undefined) issues.push({ message: 'remove NOTE; the catalog release supplies it', where: at(statement.span) });
                if (statement.author !== undefined) issues.push({ message: "remove BY; the release is signed with rpack.json's key", where: at(statement.span) });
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

function byMatches(author: AuthorExpr, signer: string, keys: KeyDirectory): boolean {
    if (author.kind === 'nobody') return false;
    if (author.kind === 'variable') return author.name === signer;
    const matches = keys.keys().filter((key) => key.keyId.startsWith(author.prefix));
    return matches.length === 1 && matches[0]!.label === signer;
}

function describeBy(author: AuthorExpr): string {
    if (author.kind === 'nobody') return 'BY NOBODY';
    if (author.kind === 'variable') return `BY $${author.name}`;
    return `BY #${author.prefix}`;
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

function locatorOf(script: AstScript, file: string): Locator {
    const units = new Map<string, TextSpan>();
    for (const statement of script.statements) {
        if (statement.kind === 'create-schema') {
            units.set(unitKey.schema(statement.name), statement.span);
            for (const p of statement.params ?? []) units.set(unitKey.schemaParam(statement.name, p.name), p.span);
            for (const table of statement.tables) {
                units.set(unitKey.table(statement.name, table.name), table.span);
                for (const column of table.columns) units.set(unitKey.column(statement.name, table.name, column.name), column.span);
            }
        } else if (statement.kind === 'import-schema') {
            units.set(unitKey.schema(statement.name), statement.span);
        } else if (statement.kind === 'create-catalog') {
            units.set(unitKey.catalog(), statement.span);
            for (const group of statement.groups) units.set(unitKey.group(group.name), group.span);
            for (const files of statement.files) units.set(unitKey.files(files.name), files.span);
            for (const param of statement.params) units.set(unitKey.param(param.name), param.span);
        }
    }
    return (unit) => whereOf(file, units.get(unit));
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
        const name = statement.schema.text;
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
