// Drafting a release: from the parents' merged state, through
// upgrade-manual.sql, to target-catalog.sql. Pure and keyless: the draft is
// what `rpack build` writes and what `rpack release` signs.

import type { B64Hash } from "@hhs3/crypto";
import { version as versionOf } from "@hhs3/mvt";
import {
    compareSemver, isValidSemver, parseSemver,
    type CatalogParamDecl, type RSchemaImpl, type SchemaParamDecl,
} from "@hhs3/rdb";

import { diffCatalog, type CatalogChange, type Pin } from "./catalog_diff.js";
import { planImport, type ForkReport } from "./fork.js";
import type { DevKey, KeyDirectory } from "./keys.js";
import type { CatalogModel, FilesModel, GroupModel, SchemaModel, SourceRule } from "./model.js";
import { describeRelease, type BaseState, type Released, type ReleaseInfo } from "./released.js";
import { SOURCE_FILE, UPGRADE_MANUAL_FILE, type RpackImportsLock } from "./project.js";
import { diffSchema, previewSchemaUpdate, tablesAfterHandRules, type SchemaItem } from "./schema_diff.js";
import type { Refusal, Warning } from "./subject.js";
import { describeItem, withFileHint } from "./draft_hints.js";
import { isBlankSql, namerOf, readNext, SourceError, type ReadSource, type Where } from "./source.js";

export type DraftRule = SourceRule;

// What a release signs for a schema. `version` is the VERSION
// target-catalog.sql states for the schema, or the release's own.
export type SchemaStep =
    | { kind: 'create'; schema: SchemaModel; version: string }
    | {
        kind: 'update';
        schema: string;
        rules: DraftRule[];
        params?: SchemaParamDecl[];
        version: string;
        // An entry on an imported schema (see fork.ts). `schema` is the name
        // it is planned for: the fork's, or for a merge back the import's.
        // `of` is the import, `fork` the fork's name (absent for a merge
        // back), then where the entry is written, its base, and what that
        // base is, for showing.
        imported?: { of: string; fork?: string; at: B64Hash[]; base?: B64Hash[]; on: string };
        // The schema's items, for an update of a schema of the catalog's own.
        // An entry on an imported schema has none.
        items?: SchemaItem[];
    };

export type ReleaseDraft = {
    catalog: string;
    version: string;
    parents: ReleaseInfo[];
    first: boolean;
    signer: DevKey;
    schemas: SchemaStep[];
    pins: Map<string, Pin>;
    // New groups, each after the groups it binds; every group for the first
    // release, in target-catalog.sql's order.
    add: GroupModel[];
    // New FILES, by name; every FILES for the first release, in source order.
    addFiles: FilesModel[];
    changes: CatalogChange[];
    params: CatalogParamDecl[];
    warnings: Warning[];
    refusals: Refusal[];
    // Where each fork of an imported schema stands against what it is on.
    forks: ForkReport[];
    desired: CatalogModel;
    base?: BaseState;
    standIns: string[];
};

export type DraftInputs = {
    catalog: string;
    version: string;
    parents: ReleaseInfo[];
    released: Released;
    source: ReadSource;
    nextText: string | undefined;
    signer: DevKey;
    imports?: RpackImportsLock;
    // For the names upgrade-manual.sql writes. Without it, a name's key is
    // the release key or one given by its id.
    keys?: KeyDirectory;
};

export class DraftError extends Error {
    constructor(message: string) {
        super(message);
        this.name = 'DraftError';
    }
}

// A schema of the catalog's own that the parents don't have: it is created,
// signed by the release key.
function addNewSchema(plan: ReleaseDraft, schema: SchemaModel, version: string): void {
    // A release signs the schemas it creates, so their names are under its key.
    if (schema.author !== undefined && schema.author !== plan.signer.keyId) {
        plan.refusals.push({ message: `schema ${schema.name}: its name is under another key than the release key '${plan.signer.label}', which signs the schemas a release creates` });
        return;
    }
    plan.schemas.push({ kind: 'create', schema, version });
    plan.pins.set(schema.name, { kind: 'create' });
}

// Plans one name of an imported schema: the import, or the catalog's fork of
// it. Its entries are installed in the released replica as their author
// signed them, and the release pins them, or writes an entry on them (see
// fork.ts). `pinned` is where the parents have the groups that run the name.
async function placeImport(plan: ReleaseDraft, released: Released, wanted: SchemaModel, pinned: B64Hash[], breaking: Map<string, string[]>): Promise<void> {
    if (wanted.origin === undefined || wanted.origin.kind === 'inline') return;
    const name = wanted.name;
    await released.import(wanted.origin.packs);
    const object = (await released.ctx.getObject(wanted.origin.packs[0]!.manifest.schema)) as unknown as RSchemaImpl;

    const placed = await planImport(object, wanted, pinned, released.keyLabels());
    plan.refusals.push(...placed.refusals);
    plan.warnings.push(...placed.warnings);
    if (placed.report !== undefined) plan.forks.push(placed.report);
    if (placed.refusals.length > 0) return;
    if (placed.lost.length > 0) breaking.set(name, placed.lost);

    if (placed.entry === undefined) {
        plan.pins.set(name, { kind: 'entries', entries: placed.position });
        return;
    }
    const { rules, version, ...imported } = placed.entry;
    plan.schemas.push({ kind: 'update', schema: name, rules, version, imported: { of: wanted.of ?? name, ...imported } });
    plan.pins.set(name, { kind: 'update' });
}

export async function draftRelease(inputs: DraftInputs): Promise<ReleaseDraft> {
    const { version, parents, released, source, signer } = inputs;
    const desired = source.model;
    const plan: ReleaseDraft = {
        catalog: inputs.catalog,
        version,
        parents,
        first: parents.length === 0,
        signer,
        schemas: [],
        pins: new Map(),
        add: [],
        addFiles: [],
        changes: [],
        params: [],
        warnings: [],
        refusals: [],
        forks: [],
        desired,
        standIns: source.standIns,
    };
    const refuse = (message: string, extra: { hint?: string; where?: Where } = {}) => plan.refusals.push({ message, ...extra });
    const schemaVersion = (name: string) => source.schemaVersions.get(name) ?? version;

    if (!isValidSemver(version)) refuse(`'${version}' is not a version (major.minor.patch)`);
    for (const parent of parents) {
        if (isValidSemver(version) && compareSemver(version, parent.version) <= 0) {
            refuse(`${version} is not above its parent ${describeRelease(parent)}`);
        }
    }
    const same = released.releases().filter((r) => r.version === version);
    if (same.length > 0) refuse(`release ${version} already exists (${same.map((r) => r.tag).join(', ')})`);
    if (desired.name !== inputs.catalog) {
        refuse(`${SOURCE_FILE} creates catalog '${desired.name}', but rpack.json names '${inputs.catalog}'`, { ...at(source.locate({ kind: 'catalog' })) });
    }
    if (plan.first && released.releases().length > 0) {
        refuse(`every release after the first has parents, and no release is below ${version}`);
    }
    if (plan.refusals.length > 0) return plan;

    const breaking = new Map<string, string[]>();

    if (plan.first) {
        if (!isBlankSql(inputs.nextText)) refuse(`${UPGRADE_MANUAL_FILE} alters the parents, and the first release has none: leave it empty`);
        const used = usedNames(desired);
        for (const schema of desired.schemas.values()) {
            if (!used.groups.has(schema.name)) {
                // an import that only the catalog's fork of it is written on needs no pin
                if (!used.forked.has(schema.name)) refuse(`schema ${schema.name} is used by no group, so no release can ship it`, { ...at(source.locate({ kind: 'schema', schema: schema.name })) });
                continue;
            }
            if (schema.origin === undefined || schema.origin.kind === 'inline') addNewSchema(plan, schema, schemaVersion(schema.name));
            else await placeImport(plan, released, schema, [], breaking);
        }
        plan.add = [...desired.groups.values()];
        plan.addFiles = [...desired.files.values()];
        plan.params = [...desired.params.values()];
        return plan;
    }

    const base = await released.base(parents.map((p) => p.hash));
    plan.base = base;

    // What a RESTORE in upgrade-manual.sql would bring back, by schema.
    const restorable = new Map<string, Awaited<ReturnType<RSchemaImpl['getRestorable']>>>();
    for (const [name, schema] of base.schemas) restorable.set(name, await schema.object.getRestorable(versionOf(...schema.at)));

    // upgrade-manual.sql names schemas as target-catalog.sql does
    const named = inputs.keys !== undefined
        ? namerOf({ keys: inputs.keys, me: signer.keyId, known: knownKeys(inputs.imports) }, UPGRADE_MANUAL_FILE)
        : (() => { throw new DraftError('a release after the first needs the keystore, to read the names in upgrade-manual.sql'); });

    let hand;
    try {
        hand = readNext(
            inputs.nextText ?? '',
            (name) => {
                const schema = base.schemas.get(name);
                return schema === undefined ? undefined : { view: schema.view, restorable: restorable.get(name)! };
            },
            named,
            UPGRADE_MANUAL_FILE,
            (name) => {
                const p = desired.schemas.get(name)?.params;
                return p !== undefined ? new Set(p.keys()) : undefined;
            },
        );
    } catch (err) {
        if (!(err instanceof SourceError)) throw err;
        for (const issue of err.issues) refuse(issue.message, { ...at(issue.where) });
        return plan;
    }

    // The parents' pin of the groups that run `name` in the source: where its
    // release starts from. A group that moves from one name of a schema to
    // another brings the pin it had, so that its schema never moves back.
    const objectOf = (schema: SchemaModel): B64Hash | undefined =>
        schema.origin !== undefined && schema.origin.kind !== 'inline' ? schema.origin.packs[0]!.manifest.schema : base.schemas.get(schema.name)?.id;
    const pinnedFor = (name: string): B64Hash[] => {
        const object = objectOf(desired.schemas.get(name)!);
        const hashes = new Set<B64Hash>();
        for (const group of desired.groups.values()) {
            if (group.schema !== name) continue;
            const before = base.groups.get(group.name);
            // A group the parents have on another schema brings no pin: its
            // entries are another object's, and the catalog diff refuses the move.
            if (before === undefined || base.schemas.get(before.model.schema)?.id !== object) continue;
            for (const pin of before.pins) for (const hash of pin.version) hashes.add(hash);
        }
        return [...hashes].sort();
    };
    const used = usedNames(desired);

    // The imports, and the catalog's forks of them: each name is planned on its own.
    for (const wanted of [...desired.schemas.values()].sort((a, b) => (a.name < b.name ? -1 : a.name > b.name ? 1 : 0))) {
        if (wanted.origin === undefined || wanted.origin.kind === 'inline') continue;
        const name = wanted.name;
        const where = at(source.locate({ kind: 'schema', schema: name }));
        const importName = wanted.of ?? name;
        const before = base.schemas.get(name);
        const handRules = hand.rules.get(name) ?? [];
        if (inputs.imports?.[importName] === undefined) {
            refuse(`schema ${importName} is imported in ${SOURCE_FILE} but is not locked in rpack.json`, where);
        } else if (before !== undefined && wanted.origin.packs[0]!.manifest.schema !== before.id) {
            refuse(`schema ${name}: the import is another schema (#${wanted.origin.packs[0]!.manifest.schema.slice(0, 8)}) than the one the parents have under that name `
                + `(#${before.id.slice(0, 8)}), and a schema can't be replaced`, where);
        } else if (handRules.length > 0) {
            refuse(`schema ${name} is imported: what the catalog changes in it is stated in ${SOURCE_FILE}, in ALTER SCHEMA ${importName} FORK TO <name>`, { ...at(handRules[0]!.where) });
        } else if (used.groups.has(name)) {
            await placeImport(plan, released, wanted, pinnedFor(name), breaking);
        }
    }

    for (const [name, baseSchema] of [...base.schemas].sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0))) {
        const wanted = desired.schemas.get(name);
        if (wanted === undefined) {
            // A name may go while its schema stays under another: a fork that
            // merged back, or an import that only a fork was written on.
            if ([...desired.schemas.values()].some((other) => objectOf(other) === baseSchema.id)) continue;
            const users = [...base.groups.values()].filter((g) => g.model.schema === name).map((g) => g.model.name);
            refuse(`schema ${name} is missing from ${SOURCE_FILE}${users.length > 0 ? ` (group ${users.join(', ')} uses it)` : ''}; schemas can't be removed`);
            continue;
        }
        if (wanted.origin !== undefined && wanted.origin.kind !== 'inline') continue;
        const where = at(source.locate({ kind: 'schema', schema: name }));
        const handRules = hand.rules.get(name) ?? [];

        if (inputs.imports?.[name] !== undefined || baseSchema.of !== undefined) {
            refuse(`schema ${name} was imported; keep IMPORT SCHEMA, and state what the catalog changes in it with ALTER SCHEMA ${baseSchema.of ?? name} FORK TO <name> in ${SOURCE_FILE}`, where);
            continue;
        }
        if (wanted.author !== undefined && wanted.author !== baseSchema.author) {
            refuse(`schema ${name}: its author (BY) differs from its parents', and a schema's author can't change`, where);
            continue;
        }
        if (wanted.hashAlgorithm !== baseSchema.hashAlgorithm) {
            refuse(`schema ${name}: its HASH ALGORITHM differs from its parents'`, where);
            continue;
        }

        // Every refusal of the schema at once: its params' and its tables'.
        const diff = diffSchema(name, baseSchema, wanted, { handRules, restorable: restorable.get(name), locate: source.locate });
        if (diff.refusals.length > 0) {
            const hints = { alterName: name, sourceFile: SOURCE_FILE, working: tablesAfterHandRules(baseSchema, wanted, handRules, restorable.get(name)), desired: wanted.tables };
            plan.refusals.push(...diff.refusals.map((refusal) => withFileHint(refusal, hints)));
            continue;
        }

        const update = diff.update!;
        const stated = source.schemaVersions.get(name);
        const current = baseSchema.view.getVersions();
        // asked before the preview: an unchanged schema's VERSION is one it has
        if (update.rules.length === 0 && update.params.length === 0) {
            if (stated !== undefined && !current.includes(stated)) {
                refuse(`schema ${name}: VERSION '${stated}' but nothing in it changes (it is at ${current.join(', ')}); a version needs a change`, where);
                continue;
            }
            plan.pins.set(name, { kind: 'entries', entries: baseSchema.at });
            continue;
        }

        const stepVersion = stated ?? version;
        const below = current.filter((v) => compareSemver(stepVersion, v) <= 0);
        if (below.length > 0) {
            if (stated !== undefined) {
                refuse(`schema ${name}: VERSION '${stated}' is not above ${below.join(', ')}; raise it`, where);
            } else {
                for (const v of below) refuse(`schema ${name} is already at version ${v}, which ${version} isn't above`, where);
            }
            continue;
        }
        // The update as the schema would take it: what it refuses is refused here.
        const step = await previewSchemaUpdate(diff, { object: baseSchema.object, at: versionOf(...baseSchema.at), version: stepVersion });
        if (step.kind !== 'ready') {
            if (step.kind === 'refused') plan.refusals.push(...step.refusals.map((refusal) => ({ ...refusal, ...where })));
            continue;
        }
        // An update signed by another key than the schema's author would be a
        // fork, under another name: the source states those with FORK TO.
        if (baseSchema.view.getAuthor() !== signer.keyId) {
            refuse(`schema ${name}: the release key '${signer.label}' is not its author, so it cannot extend that name`, where);
            continue;
        }
        plan.schemas.push({
            kind: 'update',
            schema: name,
            rules: update.rules,
            ...(update.params.length > 0 ? { params: update.params } : {}),
            version: stepVersion,
            items: diff.items,
        });
        plan.pins.set(name, { kind: 'update' });
        // each breaking item once, by what the update does to it
        const lost = diff.items.filter((item) => item.breaking);
        if (lost.length > 0) breaking.set(name, lost.map(describeItem));
    }

    for (const schema of desired.schemas.values()) {
        if (base.schemas.has(schema.name) || (schema.origin !== undefined && schema.origin.kind !== 'inline')) continue;
        addNewSchema(plan, schema, schemaVersion(schema.name));
    }

    const catalogDiff = diffCatalog(base, desired, plan.pins, source.locate, version, (name) => {
        const schema = desired.schemas.get(name);
        return schema === undefined ? undefined : objectOf(schema);
    });
    plan.refusals.push(...catalogDiff.refusals.map((refusal) => withFileHint(refusal)));
    plan.add = catalogDiff.add;
    plan.addFiles = catalogDiff.addFiles;
    plan.changes = catalogDiff.changes;
    plan.params = catalogDiff.params;

    const highest = parents.reduce((a, b) => (compareSemver(a.version, b.version) >= 0 ? a : b));
    const major = (v: string) => parseSemver(v)?.major ?? 0;
    if (major(version) <= major(highest.version)) {
        for (const [schema, lost] of breaking) {
            plan.warnings.push({ message: `${schema} ${lost.join(', ')}, and ${version} is not a major bump from ${highest.version}` });
        }
    }
    plan.warnings.push(...catalogDiff.warnings);
    for (const param of plan.params) plan.warnings.push({ message: `:${param.name} is new: deploying ${version} needs a value for it` });
    for (const lower of await released.outside(version, parents.map((p) => p.hash))) {
        const including = await released.maximal([...parents.map((p) => p.hash), lower.hash]);
        const selectors = including.map((h) => released.get(h)!.version).join(' + ');
        plan.warnings.push({
            message: `${describeRelease(lower)} is below ${version} and not in its past: an instance running it would run it alongside ${version}`
                + ` (\`rpack set base ${selectors}\` includes it)`,
        });
    }

    const nothing = plan.schemas.length === 0 && plan.add.length === 0 && plan.addFiles.length === 0
        && plan.changes.length === 0 && plan.params.length === 0;
    if (plan.refusals.length === 0 && parents.length === 1 && nothing) {
        refuse(`nothing to release: ${SOURCE_FILE} and ${UPGRADE_MANUAL_FILE} describe ${describeRelease(parents[0])} as it is`);
    }
    return plan;
}

// The names the groups of a catalog run, and the imports a fork of the
// catalog's is written on.
function usedNames(model: CatalogModel): { groups: Set<string>; forked: Set<string> } {
    return {
        groups: new Set([...model.groups.values()].map((g) => g.schema)),
        forked: new Set([...model.schemas.values()].flatMap((s) => (s.of !== undefined ? [s.of] : []))),
    };
}

// The keys rpack.json's lock gives by their id: an import locked as
// `#<key id>:path` is under a key the keystore need not have.
export function knownKeys(imports: RpackImportsLock | undefined): string[] {
    return Object.keys(imports ?? {}).filter((name) => name.startsWith('#')).map((name) => name.slice(1, name.indexOf(':')));
}

function at(where: Where | undefined): { where?: Where } {
    return where === undefined ? {} : { where };
}
