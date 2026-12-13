// The catalog diff: what a release adds to the catalog on top of its parents'
// merged state, given the pin each schema gets.
//
//   - groups match by name: a new group is added after the groups it binds; a
//     missing or changed group is refused (definitions are immutable);
//   - FILES match by name the same way: a new one is added, a changed one is
//     refused. The desired model lists only writable FILES: a missing one is
//     refused while it still fits its group's schema in the release, and
//     otherwise becomes read-only (a warning) and stays in the catalog. A
//     read-only FILES listed again, unchanged, is writable again;
//   - a group whose version in any parent differs from its schema's pin gets
//     a change, which covers every group the parents disagree on;
//   - new params are declared; a removed or retyped param is refused.
//
// Every refusal and warning has a code and a subject, and names no file: a
// caller adds the hint that says how to edit its own sources.

import type { B64Hash } from "@hhs3/crypto";
import type { json } from "@hhs3/json";
import { collectExistsAtoms, filesSchemaReason, splitTableRef, versionKey, type CatalogParamDecl, type TableDef } from "@hhs3/rdb";

import {
    filesDifferences, filesKey, groupDifferences, literalKey, orderByBindings, type CatalogModel, type FilesModel, type GroupModel,
} from "./model.js";
import type { BaseState } from "./released.js";
import type { DiffRefusal, DiffWarning, Subject } from "./subject.js";
import type { Locator, Where } from "./source.js";

// The version a release gives a schema: its own update, the create of a new
// schema, or existing entries (the minimal cover of the parents' pins).
export type Pin =
    | { kind: 'update' }
    | { kind: 'create' }
    | { kind: 'entries'; entries: B64Hash[] };

export type CatalogChange = {
    group: string;
    schema: string;
    params?: { [name: string]: json.Literal };
};

export type CatalogDiff = {
    add: GroupModel[];
    addFiles: FilesModel[];
    changes: CatalogChange[];
    params: CatalogParamDecl[];
    warnings: DiffWarning[];
    refusals: DiffRefusal[];
};

function at(where: Where | undefined): { where?: Where } {
    return where === undefined ? {} : { where };
}

// `objectOf` gives the schema object a name of the source is a name of. A
// group's schema can't change, and it may still move from one name of its
// schema to another: from an import to the catalog's fork of it, or back.
export function diffCatalog(
    base: BaseState, desired: CatalogModel, pins: Map<string, Pin>, locate: Locator, version: string,
    objectOf: (name: string) => B64Hash | undefined = () => undefined,
): CatalogDiff {
    const refusals: DiffRefusal[] = [];
    const catalog: Subject = { kind: 'catalog' };
    const catalogAt = at(locate(catalog));
    const current = base.model;

    if (desired.name !== current.name) {
        refusals.push({ code: 'catalog-name-changed', subject: catalog, message: `the catalog is named '${desired.name}', but the releases are of '${current.name}'`, ...catalogAt });
    }
    if (desired.author !== current.author) {
        refusals.push({
            code: 'catalog-author-changed',
            subject: catalog,
            message: `the releases are of a catalog that key #${current.author.slice(0, 8)} created, and only its author releases a catalog`,
            ...catalogAt,
        });
    }
    if (desired.seed !== current.seed) refusals.push({ code: 'catalog-seed-changed', subject: catalog, message: "the catalog's SEED differs from its first release's", ...catalogAt });
    if (desired.hashAlgorithm !== current.hashAlgorithm) {
        refusals.push({ code: 'catalog-hash-algorithm-changed', subject: catalog, message: "the catalog's HASH ALGORITHM differs from its first release's", ...catalogAt });
    }
    for (const clash of base.clashes) refusals.push({ code: 'parents-clash', subject: catalog, message: `the parents can't be written as one catalog: ${clash}` });

    const params: CatalogParamDecl[] = [];
    for (const [name, decl] of current.params) {
        const subject: Subject = { kind: 'param', param: name };
        const wanted = desired.params.get(name);
        // a removed param is not in the source: it is placed at the catalog
        if (wanted === undefined) refusals.push({ code: 'param-removed', subject, message: `param :${name} is removed, and params can't be removed`, ...catalogAt });
        else if (wanted.type !== decl.type) {
            refusals.push({ code: 'param-retyped', subject, message: `param :${name} changes type from ${decl.type} to ${wanted.type}, which a param can't do`, ...at(locate(subject)) });
        }
    }
    for (const [name, decl] of desired.params) if (!current.params.has(name)) params.push(decl);

    for (const [name, group] of current.groups) {
        const subject: Subject = { kind: 'group', group: name };
        const wanted = desired.groups.get(name);
        if (wanted === undefined) {
            refusals.push({ code: 'group-removed', subject, message: `group ${name} is removed, and groups can't be removed`, ...catalogAt });
            continue;
        }
        const sameObject = base.schemas.get(group.schema)?.id !== undefined && base.schemas.get(group.schema)?.id === objectOf(wanted.schema);
        const fields = groupDifferences(group, wanted).filter((field) => !(field === 'schema' && sameObject));
        if (fields.length > 0) {
            refusals.push({
                code: 'group-redefined',
                subject,
                message: `group ${name}: its ${fields.join(', ')} change, and a group's definition can't`,
                hint: 'a different definition needs a new group, with a new name',
                ...at(locate(subject)),
            });
        }
    }

    const warnings: DiffWarning[] = [];
    for (const [name, files] of current.files) {
        const subject: Subject = { kind: 'files', files: name };
        const wanted = desired.files.get(name);
        if (wanted === undefined) {
            const misfit = filesMisfit(files, desired);
            if (misfit !== undefined) {
                warnings.push({
                    code: 'files-becomes-read-only',
                    subject,
                    message: `FILES ${name} becomes read-only in ${version}: ${misfit}; it stays in the catalog, and a new FILES can take its place`,
                });
                continue;
            }
            refusals.push({ code: 'files-removed', subject, message: `FILES ${name} is removed, and FILES can't be removed`, ...catalogAt });
            continue;
        }
        const fields = filesDifferences(files, wanted);
        if (fields.length > 0) {
            refusals.push({
                code: 'files-redefined',
                subject,
                message: `FILES ${name}: its ${fields.join(', ')} change, and FILES definitions are immutable, use a new name`,
                hint: 'a different definition needs a new FILES, with a new name',
                ...at(locate(subject)),
            });
        }
    }

    const used = new Set([...desired.groups.values()].map((g) => g.schema));
    // an import that only the catalog's fork of it is written on needs no group
    for (const schema of desired.schemas.values()) if (schema.of !== undefined) used.add(schema.of);
    for (const name of desired.schemas.keys()) {
        if (!used.has(name)) {
            const subject: Subject = { kind: 'schema', schema: name };
            refusals.push({ code: 'schema-unused', subject, message: `schema ${name} is used by no group, so no release can ship it`, ...at(locate(subject)) });
        }
    }

    const fresh = [...desired.groups.values()].filter((g) => !current.groups.has(g.name));
    const add = orderByBindings(fresh, new Set(current.groups.keys()));
    const addFiles: FilesModel[] = [];
    for (const files of [...desired.files.values()].sort((x, y) => (x.name < y.name ? -1 : x.name > y.name ? 1 : 0))) {
        if (current.files.has(files.name)) continue;
        const readOnly = base.files.get(files.name);
        if (readOnly === undefined) { addFiles.push(files); continue; }
        if (filesKey(readOnly.model) !== filesKey(files)) {
            const subject: Subject = { kind: 'files', files: files.name };
            refusals.push({
                code: 'files-read-only-redefined',
                subject,
                message: `FILES ${files.name} is read-only in the parents, and its definition can't change`,
                hint: 'a different definition needs a new FILES, with a new name',
                ...at(locate(subject)),
            });
        }
    }

    const changes: CatalogChange[] = [];
    for (const [name, group] of [...base.groups].sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0))) {
        // the name the group runs now, which may be another name of its schema
        const schemaName = desired.groups.get(name)?.schema ?? group.model.schema;
        const pin = pins.get(schemaName);
        if (pin === undefined) continue;
        const moves = pin.kind !== 'entries' || group.pins.some((p) => versionKey(p.version) !== versionKey(pin.entries));
        const wanted = desired.groups.get(name);
        const wantedSchema = desired.schemas.get(schemaName);
        const baseSchema = base.schemas.get(group.model.schema);
        const groupAt = at(locate({ kind: 'group', group: name }));

        const changeParams: { [name: string]: json.Literal } = {};
        if (wanted !== undefined && wantedSchema !== undefined && baseSchema !== undefined) {
            for (const [paramName, decl] of [...(wantedSchema.params ?? new Map()).entries()].sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0))) {
                const baseExplicit = group.params[paramName];
                const baseDefault = baseSchema.params.get(paramName)?.default;
                const baseEff = baseExplicit ?? baseDefault;
                const wantedExplicit = wanted.params?.[paramName];
                const wantedEff = wantedExplicit ?? decl.default;

                if (wantedExplicit === undefined) {
                    if (baseExplicit !== undefined && (decl.default === undefined || literalKey(baseExplicit) !== literalKey(decl.default))) {
                        refusals.push({
                            code: 'group-param-removed',
                            subject: { kind: 'group-param', group: name, param: paramName },
                            message: `group ${name}: param :${paramName} is removed from WITH PARAMS; a param value can't be removed`,
                            hint: "to return to the schema's default, write the default's value",
                            ...groupAt,
                        });
                    }
                    continue;
                }
                if (baseEff === undefined || literalKey(wantedEff!) !== literalKey(baseEff)) {
                    changeParams[paramName] = wantedExplicit;
                }
            }
        }

        const hasParamChanges = Object.keys(changeParams).length > 0;
        if (hasParamChanges && !moves) {
            refusals.push({
                code: 'group-params-without-move',
                subject: { kind: 'group', group: name },
                message: `the params of ${name} changed, but its schema version did not; values only change with a version move`,
                hint: 'move the group to a schema version that changes something',
                ...groupAt,
            });
            continue;
        }

        if (moves) {
            changes.push({
                group: name,
                schema: schemaName,
                ...(hasParamChanges ? { params: changeParams } : {}),
            });
            if (wanted !== undefined && wantedSchema !== undefined && baseSchema !== undefined) {
                const priorRefs = qualifiedRefsOf(baseSchema.tables);
                for (const ref of qualifiedRefsOf(wantedSchema.tables)) {
                    if (priorRefs.has(ref)) continue;
                    const [alias, table] = splitTableRef(ref);
                    if (alias === undefined) continue;
                    if (wanted.tableMaps?.[alias]?.[table] === undefined) {
                        const boundGroup = wanted.bindings?.[alias] ?? alias;
                        warnings.push({
                            code: 'reference-without-table-map',
                            subject: { kind: 'group', group: name },
                            message: `group ${name}: new schema reference ${alias}.${table} binds to ${boundGroup}.${table} by name without a table mapping`,
                        });
                    }
                }
            }
        }
    }

    return { add, addFiles, changes, params, warnings, refusals };
}

function qualifiedRefsOf(tables: Map<string, TableDef>): Set<string> {
    const out = new Set<string>();
    for (const def of tables.values()) {
        for (const target of Object.values(def.fks ?? {})) {
            if (target.includes('.')) out.add(target);
        }
        for (const r of def.restrictions ?? []) {
            for (const atom of collectExistsAtoms(r.rule)) {
                if (atom.table.includes('.')) out.add(atom.table);
            }
        }
    }
    return out;
}

// Why a FILES doesn't fit its group's schema in `model`, when it doesn't.
function filesMisfit(files: FilesModel, model: CatalogModel): string | undefined {
    const schema = model.groups.get(files.group)?.schema;
    const tables = schema === undefined ? undefined : model.schemas.get(schema)?.tables;
    if (tables === undefined) return undefined;
    return filesSchemaReason(files, schema!, (t) => tables.get(t));
}
