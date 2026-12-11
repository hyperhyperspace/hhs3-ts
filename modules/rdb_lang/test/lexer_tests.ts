import { assertEquals, assertTrue } from "@hhs3/util/dist/test.js";

import { lex } from "../src/syntax/lexer.js";

export const lexerTests = {
    title: '[RDB_LANG:LEX] Lexer',
    tests: [
        {
            name: '[LEX01] tokenizes phase 1 names, hashes, variables, strings and separators',
            invoke: async () => {
                const result = lex("SELECT name FROM shop.products WHERE sku = 'A''1' AT {#abc, #def};");
                assertTrue(result.ok, 'lexing should succeed');
                if (!result.ok) return;
                const texts = result.value.map((t) => t.text).filter((t) => t !== '');
                assertEquals(texts.join('|'), "SELECT|name|FROM|shop.products|WHERE|sku|=|'A''1'|AT|{|#abc|,|#def|}|;", 'token text sequence');
                const stringToken = result.value.find((t) => t.kind === 'string');
                assertEquals(stringToken?.value, "A'1", 'SQL string escaping');
            },
        },
        {
            name: '[LEX02] tokenizes qualified column identifiers in EXISTS WHERE',
            invoke: async () => {
                const result = lex('EXISTS (users.identities WHERE users.identities.keyId = profiles.keyId)');
                assertTrue(result.ok, 'lexing should succeed');
                if (!result.ok) return;
                const identifiers = result.value.filter((t) => t.kind === 'identifier').map((t) => t.text);
                assertTrue(identifiers.includes('users.identities.keyId'), 'qualified exists column token');
                assertTrue(identifiers.includes('profiles.keyId'), 'qualified gated column token');
            },
        },
        {
            name: '[LEX03] tokenizes arithmetic operators, unsigned numbers with exponents, and -- comments',
            invoke: async () => {
                const result = lex('a+1*b-2.5e-3 >= -1E+2 -- trailing\n<=');
                assertTrue(result.ok, 'lexing should succeed');
                if (!result.ok) return;
                const tokens = result.value.filter((t) => t.text !== '');
                assertEquals(tokens.map((t) => t.text).join('|'), 'a|+|1|*|b|-|2.5e-3|>=|-|1E+2|<=', 'token text sequence');
                const numbers = tokens.filter((t) => t.kind === 'number').map((t) => t.value);
                assertEquals(JSON.stringify(numbers), JSON.stringify([1, 0.0025, 100]), 'number values are unsigned');
            },
        },
        {
            name: '[LEX04] double-quoted identifier parts escape keywords',
            invoke: async () => {
                const result = lex('"identity" users."identity"."table" "a""b" "NOT" NOT');
                assertTrue(result.ok, 'lexing should succeed');
                if (!result.ok) return;
                const tokens = result.value.filter((t) => t.kind !== 'eof');
                assertEquals(tokens.map((t) => `${t.kind}:${t.text}`).join('|'),
                    'identifier:identity|identifier:users.identity.table|identifier:a"b|identifier:NOT|keyword:NOT',
                    'quoted parts lex to unquoted identifier text');
                assertTrue(tokens.slice(0, 4).every((t) => t.quoted === true), 'quoted tokens are flagged');
                assertTrue(tokens[4].quoted === undefined, 'bare keyword is not flagged');

                for (const bad of ['"unterminated', '""', '"a.b"', '"s:t"']) {
                    assertTrue(!lex(bad).ok, `${bad} should not lex`);
                }
            },
        },
        {
            name: "[LEX05] strings decode \\n, \\r, \\t and \\\\; other backslashes and '' are kept",
            invoke: async () => {
                const valueOf = (source: string): unknown => {
                    const result = lex(source);
                    assertTrue(result.ok, `${source} should lex`);
                    return result.ok ? result.value.find((t) => t.kind === 'string')?.value : undefined;
                };
                assertEquals(valueOf("'wachu\\n'"), 'wachu\n', '\\n is a line feed');
                assertEquals(valueOf("'a\\rb\\tc'"), 'a\rb\tc', '\\r and \\t');
                assertEquals(valueOf("'a\\\\b'"), 'a\\b', '\\\\ is one backslash');
                assertEquals(valueOf("'a\\\\nb'"), 'a\\nb', '\\\\n is a backslash and an n');
                assertEquals(valueOf("'100\\%'"), '100\\%', 'a backslash before another character is kept');
                assertEquals(valueOf("'a\\'"), 'a\\', 'a backslash before the closing quote is kept');
                assertEquals(valueOf("'it''s'"), "it's", "'' is one quote");
                assertEquals(valueOf("'line\nbreak'"), 'line\nbreak', 'a raw newline is kept');

                const result = lex("'x\\ny' ;");
                assertTrue(result.ok, 'lexing should succeed');
                if (result.ok) assertEquals(result.value[0].text, "'x\\ny'", 'token text is the raw source');
            },
        },
        {
            name: '[LEX06] a name is a path, with the key it is under before a colon',
            invoke: async () => {
                const kinds = (source: string): string => {
                    const result = lex(source);
                    if (!result.ok) throw new Error(`${source} should lex: ${result.diagnostics[0].message}`);
                    return result.value.filter((t) => t.kind !== 'eof').map((t) => `${t.kind}:${t.text}`).join('|');
                };
                assertEquals(kinds('comms/chat'), 'identifier:comms/chat', 'a path is one identifier');
                assertEquals(kinds('$mb:comms/chat'), 'name:$mb:comms/chat', 'a key by its label and a path are one name');
                assertEquals(kinds('#9c1fQe2a:comms/chat'), 'name:#9c1fQe2a:comms/chat', 'and so are a key by its id and a path');
                assertEquals(kinds('$mb:chat;'), 'name:$mb:chat|punctuation:;', 'a name ends where its path does');
                assertEquals(kinds('BY $mb AS'), 'keyword:BY|variable:$mb|keyword:AS', 'a key on its own is still a value');
                assertEquals(kinds('(:admin = $admin, :mod = #9c1f)'),
                    'punctuation:(|param::admin|operator:=|variable:$admin|punctuation:,|param::mod|operator:=|hash:#9c1f|punctuation:)',
                    'params and values around them are unchanged');
                assertEquals(kinds('a /* note */ b'), 'identifier:a|identifier:b', "a '/' that opens a comment is not a path");
                assertEquals(kinds('comms/"table"'), 'identifier:comms/table', 'a quoted segment');

                const old = lex('CREATE SCHEMA hhs:user AS ();');
                assertTrue(!old.ok, 'owner:name no longer lexes');
                if (!old.ok) {
                    assertTrue(old.diagnostics[0].message.includes("hhs/user") && old.diagnostics[0].message.includes('$hhs:user'),
                        `the diagnostic shows both ways to write it: ${old.diagnostics[0].message}`);
                }
            },
        },
    ],
};
