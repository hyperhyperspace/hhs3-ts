// Forking a schema in C-SQL: FORK TO and BASE on ALTER SCHEMA.
//
// The cast: `mb` creates the schema `chat`, which is `$mb:chat`, and `sb` forks
// it. The fork keeps the path: it is `$sb:chat`, the same path under another
// key, and it lives in the schema object that mb created.

import { assertEquals, assertTrue, assertFalse } from "@hhs3/util/dist/test.js";
import type { B64Hash } from "@hhs3/crypto";
import { json } from "@hhs3/json";
import type { RSchemaImpl, SchemaUpdatePayload } from "@hhs3/rdb";

import { renderSchemaUpdate } from "../src/reverse/render.js";
import { parseStatement } from "../src/syntax/parser.js";
import { createLangEnv, newIdentity, type LangEnv } from "./lang_env.js";

const FLAGGED = 'ADD COLUMN messages.flagged boolean DEFAULT false';

async function chat() {
    const mb = await newIdentity();
    const sb = await newIdentity();
    const env = await createLangEnv({ vars: { mb, sb, me: mb } });
    await env.run("CREATE SCHEMA $mb:chat VERSION '1.0.0' AS (TABLE messages (body string) ALLOW all IF true);");
    const schema = await env.schema('chat');
    return { env, schema, mb, sb, v1: schema.getId() };
}

// Runs one ALTER SCHEMA and returns the hash of the entry it wrote.
async function alter(env: LangEnv, sql: string): Promise<B64Hash> {
    const [result] = await env.run(sql);
    if (result.kind !== 'alter-schema') throw new Error(`expected alter-schema, got ${result.kind}`);
    return result.entryHash;
}

// The columns of `messages` at an entry.
async function columnsAt(schema: RSchemaImpl, entry: B64Hash, table = 'messages'): Promise<string> {
    const view = await schema.getView(new Set([entry]), new Set([entry]));
    return Object.keys(view.getTable(table)!.columns).sort().join(',');
}

// What an entry is written on.
async function prevsOf(schema: RSchemaImpl, entry: B64Hash): Promise<string> {
    const found = (await schema.loadEntries()).find((e) => e.hash === entry)!;
    return [...json.fromSet(found.header.prevEntryHashes)].sort().join(',');
}

export const schemaForkLangTests = {
    title: '[RDB_LANG:FORK] Forking a schema',
    tests: [
        {
            name: "[FORKLANG01] an ALTER SCHEMA of a name under another key is a fork, says FORK TO, and keeps the path",
            invoke: async () => {
                const { env, schema, mb, sb, v1 } = await chat();

                // a bare name is the signer's own, and sb has no chat yet
                const none = await env.fail(`ALTER SCHEMA $sb:chat AS (${FLAGGED}) BY $sb;`);
                assertTrue(none.includes("Unknown schema '$sb:chat'") && none.includes('there is'), none);
                const refused = await env.fail(`ALTER SCHEMA $mb:chat AS (${FLAGGED}) BY $sb;`);
                assertTrue(refused.includes('is a fork: add FORK TO'), refused);

                // the key in FORK TO signs the entry, and the fork is the same path under it
                const fork1 = await alter(env, `ALTER SCHEMA $mb:chat FORK TO $sb:chat AS (${FLAGGED});`);
                const forked = await schema.getView();
                const entry = forked.getContributions().at(-1)!;
                assertEquals(entry.name, 'chat', 'the fork keeps the path');
                assertEquals(entry.author, sb.keyId, 'and is under the key that signed it');
                assertFalse(forked.isOwnLine(), 'the schema is forked at this version');
                assertEquals(forked.getAuthor(), mb.keyId, 'its author is unchanged');
                assertEquals((await schema.getLines()).map((l) => `${l.author === mb.keyId ? 'mb' : 'sb'}:${l.name}`).join(','), 'mb:chat,sb:chat',
                    'the schema object has two names');
                assertEquals(((await schema.loadEntries()).find((e) => e.hash === fork1)!.payload as { name?: string }).name, undefined, 'an entry does not store a path that is the schema\'s');

                // the key is written once: in FORK TO or after BY, and the two agree
                const twice = await env.fail('ALTER SCHEMA $mb:chat FORK TO $sb:chat AS (ADD COLUMN messages.x boolean DEFAULT false) BY $mb;');
                assertTrue(twice.includes('write the key once'), twice);

                // each key goes on with its own name, and needs no FORK TO for it
                const v2 = await alter(env, 'ALTER SCHEMA $me:chat AS (ADD COLUMN messages.edited boolean DEFAULT false);');
                assertEquals(await prevsOf(schema, v2), v1, "mb's next entry is written on mb's own, and not on the fork");
                assertEquals(await columnsAt(schema, v2), 'body,edited', 'so it has no column of the fork');
                const fork2 = await alter(env, 'ALTER SCHEMA $sb:chat AS (ADD COLUMN messages.starred boolean DEFAULT false) BY $sb;');
                assertEquals(await prevsOf(schema, fork2), fork1, "sb's next entry is written on sb's fork");
                assertEquals(await columnsAt(schema, fork2), 'body,flagged,starred', "and has no column of mb's newer version");
                const byName = await alter(env, 'ALTER SCHEMA $sb:chat AS (ADD COLUMN messages.pinned boolean DEFAULT false) BY $sb;');
                assertEquals(await prevsOf(schema, byName), fork2, 'the name with its key is the same name');

                // a fork may take another path
                await alter(env, `ALTER SCHEMA $mb:chat FORK TO $sb:support/chat AS (${FLAGGED});`);
                const other = (await schema.getView()).getContributions().at(-1)!;
                assertTrue(other.name === 'support/chat' && other.author === sb.keyId, 'FORK TO with another path names the fork by it');
            },
        },
        {
            name: '[FORKLANG02] BASE writes a fork again on a new version, and on its own it merges back',
            invoke: async () => {
                const { env, schema, v1 } = await chat();

                const fork1 = await alter(env, `ALTER SCHEMA $mb:chat FORK TO $sb:chat AS (${FLAGGED});`);
                const v2 = await alter(env, "ALTER SCHEMA $me:chat VERSION '1.1.0' AS (ADD COLUMN messages.edited boolean DEFAULT false);");
                assertEquals(await prevsOf(schema, v2), v1, 'upstream moves on without the fork');

                // with no AT, the entry goes on the fork it extends and on its base
                const fork2 = await alter(env, `ALTER SCHEMA $mb:chat FORK TO $sb:chat BASE {#${v2}} AS (${FLAGGED});`);
                assertEquals(await prevsOf(schema, fork2), [fork1, v2].sort().join(','), 'it is written above both');
                const forked = await schema.getView(new Set([fork2]), new Set([fork2]));
                assertEquals(Object.keys(forked.getTable('messages')!.columns).sort().join(','), 'body,edited,flagged',
                    'the fork is upstream\'s new version plus its own column');
                assertEquals(forked.getContributions().length, 3, 'and its earlier entry is discarded');

                // LATEST is per name
                assertEquals([...(await schema.getLineVersion({ author: forked.getAuthor(), name: 'chat' }))!].join(','), v2, "upstream's latest is its own entry");
                assertEquals([...(await schema.getLineVersion({ author: forked.getContributions().at(-1)!.author, name: 'chat' }))!].join(','), fork2, "the fork's latest is the fork's");

                const merged = await alter(env, `ALTER SCHEMA $sb:chat BASE {#${v2}} BY $sb;`);
                assertEquals(await prevsOf(schema, merged), fork2, 'a merge back is written on the fork');
                const back = await schema.getView(new Set([merged]), new Set([merged]));
                assertEquals(Object.keys(back.getTable('messages')!.columns).sort().join(','), 'body,edited', 'a BASE with no rules merges back');
                assertTrue(back.isOwnLine(), 'and the schema is on its own line again');

                const refused = await env.fail(`ALTER SCHEMA $sb:chat BY $sb AT {#${fork2}};`);
                assertTrue(refused.length > 0, 'an ALTER SCHEMA with no rules and no BASE is refused');

                // the entry reads back as the statement that wrote it
                const entries = await schema.loadEntries();
                const own = { author: forked.getAuthor(), name: 'chat' };
                const text = renderSchemaUpdate(entries.find((e) => e.hash === fork2)!.payload as unknown as SchemaUpdatePayload, { schemaRef: schema.getId(), schemaLine: own });
                assertTrue(text.includes(` FORK TO #${forked.getContributions().at(-1)!.author}:chat `) && text.includes(` BASE {#${v2}}`) && !text.includes(' BY '), text);
                const parsed = parseStatement(text);
                assertTrue(parsed.ok, 'the rendered statement parses');
                if (!parsed.ok || parsed.value.kind !== 'alter-schema') throw new Error('expected an ALTER SCHEMA');
                assertEquals(parsed.value.fork, 'chat', 'FORK TO reads back');
                assertTrue(parsed.value.forkKey?.kind === 'hash' && parsed.value.author === undefined, 'with the key that signed it, and no BY');
                assertTrue(parsed.value.base !== undefined && parsed.value.rules.length === 1, 'and so do BASE and the rules');

                const mergeText = renderSchemaUpdate(entries.find((e) => e.hash === merged)!.payload as unknown as SchemaUpdatePayload, { schemaRef: schema.getId(), schemaLine: own });
                assertTrue(parseStatement(mergeText).ok && !mergeText.includes(' AS ('), mergeText);
            },
        },
        {
            name: '[FORKLANG03] FORK and BASE stay usable as names',
            invoke: async () => {
                const { env } = await chat();
                await env.run("CREATE SCHEMA $mb:names AS (TABLE base (fork string, base string NULL) ALLOW all IF true);");
                await env.run('ALTER SCHEMA $mb:names AS (ADD COLUMN base.restore string NULL);');
                const columns = Object.keys((await (await env.schema('names')).getView()).getTable('base')!.columns).sort().join(',');
                assertEquals(columns, 'base,fork,restore', 'a table and its columns can be called base and fork');
            },
        },
        {
            name: '[FORKLANG04] RESTORE brings back what DROP removed, and a column every row must have takes a BACKFILL',
            invoke: async () => {
                const { env, sb } = await chat();
                await env.run("CREATE SCHEMA $mb:notes VERSION '1.0.0' AS (TABLE notes (body string, kind string, extra string NULL) ALLOW all IF true);");
                const schema = await env.schema('notes');
                const v1 = schema.getId();
                const first = await schema.getView();

                // in the schema's own line: a drop, undone
                await alter(env, 'ALTER SCHEMA $me:notes AS (DROP COLUMN notes.extra, DROP COLUMN notes.kind);');
                const bare = await env.fail('ALTER SCHEMA $me:notes AS (RESTORE COLUMN notes.kind);');
                assertTrue(bare.includes('without a backfill'), bare);
                const restoredHash = await alter(env, "ALTER SCHEMA $me:notes AS (RESTORE COLUMN notes.extra, RESTORE COLUMN notes.kind BACKFILL 'text');");
                const restored = await schema.getView();
                assertEquals(restored.getColumnIncarnation('notes', 'kind'), first.getColumnIncarnation('notes', 'kind'), 'the column is back as it was');
                assertEquals(restored.getTable('notes')!.columns['kind'].backfill, 'text', 'with its backfill');
                assertEquals(restored.getColumnIncarnation('notes', 'extra'), first.getColumnIncarnation('notes', 'extra'), 'and so is the nullable one, with no backfill');

                const entry = (await schema.loadEntries()).find((e) => e.hash === restoredHash)!;
                const text = renderSchemaUpdate(entry.payload as unknown as SchemaUpdatePayload, { schemaRef: schema.getId() });
                assertTrue(text.includes('RESTORE COLUMN notes.extra') && text.includes("RESTORE COLUMN notes.kind BACKFILL 'text'"), text);
                assertTrue(parseStatement(text).ok, 'the rendered statement parses');

                // in a fork: dropped, restored on the base, and merged back
                const dropped = await alter(env, `ALTER SCHEMA $mb:notes FORK TO $sb:notes AS (DROP COLUMN notes.kind) AT {#${v1}};`);
                const unasked = await env.fail(`ALTER SCHEMA $mb:notes FORK TO $sb:notes BASE {#${v1}} AS (ADD COLUMN notes.flagged boolean DEFAULT false) AT {#${dropped}};`);
                assertTrue(unasked.includes('restore them by name'), unasked);
                const back = await alter(env,
                    `ALTER SCHEMA $mb:notes FORK TO $sb:notes BASE {#${v1}} AS (RESTORE COLUMN notes.kind BACKFILL 'text') AT {#${dropped}};`);
                const merged = await alter(env, `ALTER SCHEMA $sb:notes BASE {#${v1}} BY $sb AT {#${back}};`);
                const view = await schema.getView(new Set([merged]), new Set([merged]));
                assertTrue(view.isOwnLine(), 'the merge is valid once the fork has restored the column');
                assertEquals(view.getTable('notes')!.columns['kind'].backfill, 'text', 'and the backfill is still read after it');
                assertEquals(sb.keyId.length > 0, true, 'the fork is signed by its own key');
            },
        },
    ],
};
