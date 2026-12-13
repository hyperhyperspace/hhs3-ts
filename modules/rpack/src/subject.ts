// What a diff's refusal or warning is about: an item of a schema, or a part
// of a catalog, named as the model names it. A subject says nothing of which
// schema object or catalog object the model is of, and a name is not enough
// to tell: a caller that holds several results keeps each one with an id of
// its own.

import type { Where } from "./source.js";

// A table's settings: its foreign keys, its restrictions (its ALLOW ... IF
// rules), its concurrent deletes and its identity provider.
export type TableSetting = 'fks' | 'restrictions' | 'concurrent-deletes' | 'id-provider';

export type Subject =
    | { kind: 'catalog' }
    | { kind: 'param'; param: string }                          // a catalog's param
    | { kind: 'group'; group: string }
    | { kind: 'group-param'; group: string; param: string }     // a value in a group's WITH PARAMS
    | { kind: 'files'; files: string }
    | { kind: 'schema'; schema: string }
    | { kind: 'schema-param'; schema: string; param: string }
    | { kind: 'table'; schema: string; table: string }
    | { kind: 'table-setting'; schema: string; table: string; setting: TableSetting }
    | { kind: 'column'; schema: string; table: string; column: string };

// A string that is equal for equal subjects and for no others, whatever the
// names hold: an editor's names can hold a space, or be empty, while they are
// typed.
export function subjectKey(subject: Subject): string {
    switch (subject.kind) {
        case 'catalog': return JSON.stringify([subject.kind]);
        case 'param': return JSON.stringify([subject.kind, subject.param]);
        case 'group': return JSON.stringify([subject.kind, subject.group]);
        case 'group-param': return JSON.stringify([subject.kind, subject.group, subject.param]);
        case 'files': return JSON.stringify([subject.kind, subject.files]);
        case 'schema': return JSON.stringify([subject.kind, subject.schema]);
        case 'schema-param': return JSON.stringify([subject.kind, subject.schema, subject.param]);
        case 'table': return JSON.stringify([subject.kind, subject.schema, subject.table]);
        case 'table-setting': return JSON.stringify([subject.kind, subject.schema, subject.table, subject.setting]);
        case 'column': return JSON.stringify([subject.kind, subject.schema, subject.table, subject.column]);
    }
}

// Which rule refused.
export type RefusalCode =
    // a schema's items
    | 'schema-param-removed'
    | 'schema-param-redefined'
    | 'schema-param-needs-default'
    | 'schema-param-refused'    // rdb refuses a new param, as the write would
    | 'table-id-provider-changed'
    | 'column-redefined'
    | 'column-needs-default'
    | 'reset-only-column'
    | 'reset-id-provider-column'
    | 'reset-refused'           // rdb refuses a rule that a reset wrote
    | 'rule-refused'            // rdb refuses a rule that the table diff wrote
    | 'hand-rule-refused'       // rdb refuses one of the hand rules, which run first
    | 'update-refused'          // the schema object refuses the update
    // a catalog
    | 'catalog-name-changed'
    | 'catalog-author-changed'
    | 'catalog-seed-changed'
    | 'catalog-hash-algorithm-changed'
    | 'parents-clash'
    | 'param-removed'
    | 'param-retyped'
    | 'group-removed'
    | 'group-redefined'
    | 'files-removed'
    | 'files-redefined'
    | 'schema-unused'
    | 'files-read-only-redefined'
    | 'group-param-removed'
    | 'group-params-without-move';

export type WarningCode = 'files-becomes-read-only' | 'reference-without-table-map';

// Why there is no release, or no update. A hint, when there is one, says
// what to do about it, and `where` is a place in a source file. A draft's
// own refusals, about files, versions and keys, are plain ones.
export type Refusal = { message: string; hint?: string; where?: Where };

// A refusal a diff makes: it always says which rule refused, and about what.
export type DiffRefusal = Refusal & { code: RefusalCode; subject: Subject };

export type Warning = { message: string };

// A warning a diff makes, with its code and its subject.
export type DiffWarning = Warning & { code: WarningCode; subject: Subject };
