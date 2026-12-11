import type { TextSpan } from "../diagnostics.js";

export type TokenKind =
    | 'identifier'
    | 'keyword'
    | 'variable'
    | 'param'
    | 'hash'
    // `$label:path` or `#keyid:path`: the name of a schema or a catalog,
    // with the key it is under.
    | 'name'
    | 'string'
    | 'number'
    | 'operator'
    | 'punctuation'
    | 'eof';

export type Token = {
    kind: TokenKind;
    text: string;
    upper: string;
    span: TextSpan;
    value?: string | number | boolean | null;
    // Set on identifiers written with a "quoted" part; `text` is unquoted.
    // Contextual keywords (LENGTH, ESCAPE, type names) never match these.
    quoted?: true;
};

export const KEYWORDS = new Set([
    'ADD',
    'ALL',
    'ALLOW',
    'ALTER',
    'AND',
    'AS',
    'ASC',
    'AT',
    'AUTO',
    'BIGINT',
    'BIND',
    'BOOLEAN',
    'BUNDLE',
    'BY',
    'BYTES',
    'CATALOG',
    'COLUMN',
    'CONCURRENT',
    'CREATE',
    'CREATORS',
    'DATABASE',
    'DECIMAL',
    'DEFAULT',
    'DELETE',
    'DELETES',
    'DEPLOY',
    'DESC',
    'DROP',
    'EXISTS',
    'EXPLAIN',
    'FALSE',
    'FLOAT',
    'FROM',
    'FKS',
    'IDENTITY',
    'IF',
    'INSERT',
    'INTEGER',
    'IS',
    'INTO',
    'JSON',
    'LATEST',
    'LIKE',
    'LIMIT',
    'LOG',
    'MAX',
    'MIN',
    'NO',
    'NOBODY',
    'NOT',
    'NOTE',
    'NULL',
    'OFFSET',
    'ON',
    'OR',
    'ORDER',
    'PARAMS',
    'PROVIDER',
    'PUB',
    'READONLY',
    'REFERENCES',
    'REF',
    'RULES',
    'ROWS',
    'SCHEMA',
    'SEED',
    'SELECT',
    'SET',
    'STRING',
    'TABLE',
    'TABLEGROUP',
    'TO',
    'TRUE',
    'UPDATE',
    'USE',
    'USING',
    'VALUES',
    'VERSION',
    'VIEW',
    'WHERE',
    'WITH',
]);

export const PHASE2_KEYWORDS = new Set([
    'ALTER',
    'BUNDLE',
    'DELETE',
    'UPDATE',
]);
