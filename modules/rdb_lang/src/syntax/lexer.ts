import { DiagnosticBag, err, ok, Result, spanFromOffsets } from "../diagnostics.js";
import { KEYWORDS, Token } from "./tokens.js";

function isIdentStart(ch: string): boolean {
    return /[A-Za-z_]/.test(ch);
}

function isIdentPart(ch: string): boolean {
    return /[A-Za-z0-9_]/.test(ch);
}

function isHashPart(ch: string): boolean {
    return /[A-Za-z0-9_+/=-]/.test(ch);
}

// A path follows a key: a ':' and then an identifier.
function startsPath(source: string, i: number): boolean {
    return source[i] === ':' && isIdentStart(source[i + 1] ?? '');
}

// Where the path that starts at `i` ends: identifiers separated by '/'.
function endOfPath(source: string, i: number): number {
    while (true) {
        while (i < source.length && isIdentPart(source[i])) i += 1;
        if (source[i] !== '/' || !isIdentStart(source[i + 1] ?? '')) return i;
        i += 1;
    }
}

// What to write in place of `owner:name`, the form a name had before its
// owner became a key.
function oldNameMessage(owner: string, rest: string): string {
    const path = rest.split(':').join('/');
    return `'${owner}:${rest}' is not a name. A path is written with '/', ${owner}/${path}, and the key it is under goes before ':', $${owner}:${path}`;
}

// Backslash escapes in '...' strings. A backslash before any other character
// is literal, so LIKE patterns like '100\%' keep their backslash.
const STRING_ESCAPES = new Map([['n', '\n'], ['r', '\r'], ['t', '\t'], ['\\', '\\']]);

function token(source: string, kind: Token['kind'], text: string, start: number, end: number, value?: Token['value']): Token {
    const t: Token = {
        kind,
        text,
        upper: text.toUpperCase(),
        span: spanFromOffsets(source, start, end),
    };
    if (value !== undefined) t.value = value;
    return t;
}

export function lex(source: string): Result<Token[]> {
    const diagnostics = new DiagnosticBag();
    const tokens: Token[] = [];
    let i = 0;

    const push = (kind: Token['kind'], text: string, start: number, end: number, value?: Token['value']) => {
        tokens.push(token(source, kind, text, start, end, value));
    };

    while (i < source.length) {
        const ch = source[i];

        if (/\s/.test(ch)) {
            i += 1;
            continue;
        }

        const start = i;

        if (ch === '-' && source[i + 1] === '-') {
            i += 2;
            while (i < source.length && source[i] !== '\n') i += 1;
            continue;
        }

        if (ch === '/' && source[i + 1] === '*') {
            i += 2;
            while (i < source.length && !(source[i] === '*' && source[i + 1] === '/')) i += 1;
            if (i >= source.length) {
                diagnostics.add('LEX_UNEXPECTED_CHAR', 'Unterminated block comment', spanFromOffsets(source, start, i));
            } else {
                i += 2;
            }
            continue;
        }

        // An identifier is one or more parts, each bare or "quoted" ("" escapes
        // a quote), separated by '.' (group.table) or by '/' (the path of a
        // schema or a catalog: comms/chat). Token text is the unquoted name, and
        // any quoted part makes the token an identifier even if it spells a
        // keyword: `t."identity"` is the column t.identity.
        if (isIdentStart(ch) || ch === '"') {
            let text = '';
            let quoted = false;
            while (true) {
                if (source[i] === '"') {
                    const partStart = i;
                    i += 1;
                    let part = '';
                    let closed = false;
                    while (i < source.length) {
                        if (source[i] === '"') {
                            if (source[i + 1] === '"') {
                                part += '"';
                                i += 2;
                                continue;
                            }
                            i += 1;
                            closed = true;
                            break;
                        }
                        part += source[i];
                        i += 1;
                    }
                    if (!closed) {
                        diagnostics.add('LEX_UNEXPECTED_CHAR', 'Unterminated quoted identifier', spanFromOffsets(source, partStart, i));
                    } else if (part === '' || /[.:/]/.test(part)) {
                        diagnostics.add('LEX_UNEXPECTED_CHAR', "A quoted identifier must be non-empty and cannot contain '.', ':' or '/'", spanFromOffsets(source, partStart, i));
                    }
                    text += part;
                    quoted = true;
                } else {
                    const partStart = i;
                    i += 1;
                    while (i < source.length && isIdentPart(source[i])) i += 1;
                    text += source.substring(partStart, i);
                }
                const sep = source[i];
                const next = source[i + 1] ?? '';
                if ((sep === '.' || sep === '/') && (isIdentStart(next) || next === '"')) {
                    text += sep;
                    i += 1;
                    continue;
                }
                // `owner:name` was a name once. The owner is a key now, and the
                // rest is a path.
                if (sep === ':' && isIdentStart(next)) {
                    let end = i + 1;
                    while (end < source.length && (isIdentPart(source[end]) || source[end] === ':')) end += 1;
                    diagnostics.add('LEX_UNEXPECTED_CHAR', oldNameMessage(text, source.substring(i + 1, end)), spanFromOffsets(source, start, end));
                    i = end;
                }
                break;
            }
            if (quoted) {
                tokens.push({ ...token(source, 'identifier', text, start, i), quoted: true });
                continue;
            }
            const upper = text.toUpperCase();
            if (upper === 'TRUE') push('keyword', text, start, i, true);
            else if (upper === 'FALSE') push('keyword', text, start, i, false);
            else if (upper === 'NULL') push('keyword', text, start, i, null);
            else push(KEYWORDS.has(upper) ? 'keyword' : 'identifier', text, start, i);
            continue;
        }

        if (ch === '$') {
            i += 1;
            if (i >= source.length || !isIdentStart(source[i])) {
                diagnostics.add('LEX_UNEXPECTED_CHAR', "Expected variable name after '$'", spanFromOffsets(source, start, i));
                continue;
            }
            while (i < source.length && isIdentPart(source[i])) i += 1;
            // `$mb:comms/chat`: the key is not a value here, it says whose the path is.
            if (startsPath(source, i)) {
                i = endOfPath(source, i + 1);
                push('name', source.substring(start, i), start, i);
                continue;
            }
            if (source[i] === '.' && i + 1 < source.length && isIdentStart(source[i + 1])) {
                i += 2;
                while (i < source.length && isIdentPart(source[i])) i += 1;
            }
            push('variable', source.substring(start, i), start, i);
            continue;
        }

        if (ch === ':' && i + 1 < source.length && isIdentStart(source[i + 1])) {
            i += 1;
            while (i < source.length && isIdentPart(source[i])) i += 1;
            push('param', source.substring(start, i), start, i);
            continue;
        }

        if (ch === '#') {
            i += 1;
            if (i >= source.length || !isHashPart(source[i])) {
                diagnostics.add('LEX_UNEXPECTED_CHAR', "Expected hash prefix after '#'", spanFromOffsets(source, start, i));
                continue;
            }
            while (i < source.length && isHashPart(source[i])) i += 1;
            // `#9c1fQe2a:comms/chat`: a name under a key given by its id.
            if (startsPath(source, i)) {
                i = endOfPath(source, i + 1);
                push('name', source.substring(start, i), start, i);
                continue;
            }
            push('hash', source.substring(start, i), start, i);
            continue;
        }

        if (ch === "'") {
            i += 1;
            let value = '';
            let closed = false;
            while (i < source.length) {
                if (source[i] === "'") {
                    if (source[i + 1] === "'") {
                        value += "'";
                        i += 2;
                        continue;
                    }
                    i += 1;
                    closed = true;
                    break;
                }
                if (source[i] === '\\') {
                    const escaped = STRING_ESCAPES.get(source[i + 1] ?? '');
                    if (escaped !== undefined) {
                        value += escaped;
                        i += 2;
                        continue;
                    }
                }
                value += source[i];
                i += 1;
            }
            if (!closed) {
                diagnostics.add('LEX_UNEXPECTED_CHAR', 'Unterminated string literal', spanFromOffsets(source, start, i));
            }
            push('string', source.substring(start, i), start, i, value);
            continue;
        }

        // Numbers are unsigned; a leading '-' is the unary minus operator.
        if (/[0-9]/.test(ch)) {
            i += 1;
            while (i < source.length && /[0-9]/.test(source[i])) i += 1;
            if (source[i] === '.' && /[0-9]/.test(source[i + 1] ?? '')) {
                i += 1;
                while (i < source.length && /[0-9]/.test(source[i])) i += 1;
            }
            if ((source[i] === 'e' || source[i] === 'E')
                && (/[0-9]/.test(source[i + 1] ?? '') || (/[+-]/.test(source[i + 1] ?? '') && /[0-9]/.test(source[i + 2] ?? '')))) {
                i += 2;
                while (i < source.length && /[0-9]/.test(source[i])) i += 1;
            }
            const text = source.substring(start, i);
            push('number', text, start, i, Number(text));
            continue;
        }

        const two = source.substring(i, i + 2);
        if (['=>', '!=', '<=', '>=', '<>'].includes(two)) {
            i += 2;
            push('operator', two === '<>' ? '!=' : two, start, i);
            continue;
        }

        if (['=', '<', '>', '*', '+', '-'].includes(ch)) {
            i += 1;
            push('operator', ch, start, i);
            continue;
        }

        if (['(', ')', '{', '}', '[', ']', ',', ';'].includes(ch)) {
            i += 1;
            push('punctuation', ch, start, i);
            continue;
        }

        diagnostics.add('LEX_UNEXPECTED_CHAR', `Unexpected character '${ch}'`, spanFromOffsets(source, start, start + 1));
        i += 1;
    }

    push('eof', '', source.length, source.length);
    return diagnostics.hasErrors() ? err(diagnostics.all()) : ok(tokens);
}
