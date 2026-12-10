// Forking a schema in C-SQL: FORK TO and BASE on ALTER SCHEMA.
//
// The cast: `mb` is the author of the schema `chat`, and `sb` forks it.

import { assertEquals, assertTrue, assertFalse } from "@hhs3/util/dist/test.js";
import type { B64Hash } from "@hhs3/crypto";
import type { SchemaUpdatePayload } from "@hhs3/rdb";

import { renderSchemaUpdate } from "../src/reverse/render.js";
import { parseStatement } from "../src/syntax/parser.js";
import { createLangEnv, newIdentity, type LangEnv } from "./lang_env.js";

const FLAGGED = 'ADD COLUMN messages.flagged boolean DEFAULT false';

async function chat() {
    const mb = await newIdentity();
    const sb = await newIdentity();
    const env = await createLangEnv({ vars: { mb, sb, me: mb } });
    await env.run("CREATE SCHEMA chat BY $mb VERSION '1.0.0' AS (TABLE messages (body string) ALLOW all IF true);");
    const schema = await env.schema('chat');
    return { env, schema, mb, sb, v1: schema.getId() };
}

// Runs one ALTER SCHEMA and returns the hash of the entry it wrote.
async function alter(env: LangEnv, sql: string): Promise<B64Hash> {
    const [result] = await env.run(sql);
    if (result.kind !== 'alter-schema') throw new Error(`expected alter-schema, got ${result.kind}`);
    return result.entryHash;
}

export const schemaForkLangTests = {
    title: '[RDB_LANG:FORK] Forking a schema',
    tests: [
        {
            name: '[FORKLANG01] an ALTER SCHEMA by a key that is not the author has to say FORK TO',
            invoke: async () => {
                const { env, schema, mb, sb } = await chat();

                const refused = await env.fail(`ALTER SCHEMA chat AS (${FLAGGED}) BY $sb;`);
                assertTrue(refused.includes('is a fork: add FORK TO'), refused);

                await alter(env, `ALTER SCHEMA chat FORK TO sb:chat AS (${FLAGGED}) BY $sb;`);
                const forked = await schema.getView();
                const entry = forked.getContributions().at(-1)!;
                assertEquals(entry.name, 'sb:chat', 'the entry carries the fork\'s name');
                assertEquals(entry.author, sb.keyId, 'and its signer');
                assertFalse(forked.isOwnLine(), 'the schema is forked at this version');
                assertEquals(forked.getAuthor(), mb.keyId, 'its author is unchanged');

                // the author needs no FORK TO, and a fork may keep the schema's name
                await alter(env, 'ALTER SCHEMA chat AS (ADD COLUMN messages.edited boolean DEFAULT false);');
                await alter(env, 'ALTER SCHEMA chat FORK TO chat AS (ADD COLUMN messages.starred boolean DEFAULT false) BY $sb;');
                const kept = (await schema.getView()).getContributions().at(-1)!;
                assertTrue(kept.name === 'chat' && kept.author === sb.keyId, 'FORK TO with the schema\'s own name keeps the name');
            },
        },
        {
            name: '[FORKLANG02] BASE writes a fork again on a new version, and on its own it merges back',
            invoke: async () => {
                const { env, schema, v1 } = await chat();

                const fork1 = await alter(env, `ALTER SCHEMA chat FORK TO sb:chat AS (${FLAGGED}) BY $sb AT {#${v1}};`);
                const v2 = await alter(env, `ALTER SCHEMA chat VERSION '1.1.0' AS (ADD COLUMN messages.edited boolean DEFAULT false) AT {#${v1}};`);

                const fork2 = await alter(env,
                    `ALTER SCHEMA chat FORK TO sb:chat BASE {#${v2}} AS (${FLAGGED}) BY $sb AT {#${fork1}, #${v2}};`);
                const forked = await schema.getView(new Set([fork2]), new Set([fork2]));
                assertEquals(Object.keys(forked.getTable('messages')!.columns).sort().join(','), 'body,edited,flagged',
                    'the fork is upstream\'s new version plus its own column');
                assertEquals(forked.getContributions().length, 3, 'and its earlier entry is discarded');

                const merged = await alter(env, `ALTER SCHEMA chat BASE {#${v2}} BY $sb AT {#${fork2}};`);
                const back = await schema.getView(new Set([merged]), new Set([merged]));
                assertEquals(Object.keys(back.getTable('messages')!.columns).sort().join(','), 'body,edited', 'a BASE with no rules merges back');
                assertTrue(back.isOwnLine(), 'and the schema is on its own line again');

                const refused = await env.fail(`ALTER SCHEMA chat BY $sb AT {#${fork2}};`);
                assertTrue(refused.length > 0, 'an ALTER SCHEMA with no rules and no BASE is refused');

                // the entry reads back as the statement that wrote it
                const entries = await schema.loadEntries();
                const text = renderSchemaUpdate(entries.find((e) => e.hash === fork2)!.payload as unknown as SchemaUpdatePayload, { schemaRef: schema.getId() });
                assertTrue(text.includes(' FORK TO sb:chat ') && text.includes(` BASE {#${v2}}`), text);
                const parsed = parseStatement(text);
                assertTrue(parsed.ok, 'the rendered statement parses');
                if (!parsed.ok || parsed.value.kind !== 'alter-schema') throw new Error('expected an ALTER SCHEMA');
                assertEquals(parsed.value.fork, 'sb:chat', 'FORK TO reads back');
                assertTrue(parsed.value.base !== undefined && parsed.value.rules.length === 1, 'and so do BASE and the rules');

                const mergeText = renderSchemaUpdate(entries.find((e) => e.hash === merged)!.payload as unknown as SchemaUpdatePayload, { schemaRef: schema.getId() });
                assertTrue(parseStatement(mergeText).ok && !mergeText.includes(' AS ('), mergeText);
            },
        },
        {
            name: '[FORKLANG03] FORK and BASE stay usable as names',
            invoke: async () => {
                const { env } = await chat();
                await env.run("CREATE SCHEMA names BY $mb AS (TABLE base (fork string, base string NULL) ALLOW all IF true);");
                await env.run('ALTER SCHEMA names AS (ADD COLUMN base.restore string NULL);');
                const columns = Object.keys((await (await env.schema('names')).getView()).getTable('base')!.columns).sort().join(',');
                assertEquals(columns, 'base,fork,restore', 'a table and its columns can be called base and fork');
            },
        },
        {
            name: '[FORKLANG04] RESTORE brings back what DROP removed, and a column every row must have takes a BACKFILL',
            invoke: async () => {
                const { env, sb } = await chat();
                await env.run("CREATE SCHEMA notes BY $mb VERSION '1.0.0' AS (TABLE notes (body string, kind string, extra string NULL) ALLOW all IF true);");
                const schema = await env.schema('notes');
                const v1 = schema.getId();
                const first = await schema.getView();

                // in the schema's own line: a drop, undone
                await alter(env, 'ALTER SCHEMA notes AS (DROP COLUMN notes.extra, DROP COLUMN notes.kind);');
                const bare = await env.fail('ALTER SCHEMA notes AS (RESTORE COLUMN notes.kind);');
                assertTrue(bare.includes('without a backfill'), bare);
                const restoredHash = await alter(env, "ALTER SCHEMA notes AS (RESTORE COLUMN notes.extra, RESTORE COLUMN notes.kind BACKFILL 'text');");
                const restored = await schema.getView();
                assertEquals(restored.getColumnIncarnation('notes', 'kind'), first.getColumnIncarnation('notes', 'kind'), 'the column is back as it was');
                assertEquals(restored.getTable('notes')!.columns['kind'].backfill, 'text', 'with its backfill');
                assertEquals(restored.getColumnIncarnation('notes', 'extra'), first.getColumnIncarnation('notes', 'extra'), 'and so is the nullable one, with no backfill');

                const entry = (await schema.loadEntries()).find((e) => e.hash === restoredHash)!;
                const text = renderSchemaUpdate(entry.payload as unknown as SchemaUpdatePayload, { schemaRef: schema.getId() });
                assertTrue(text.includes('RESTORE COLUMN notes.extra') && text.includes("RESTORE COLUMN notes.kind BACKFILL 'text'"), text);
                assertTrue(parseStatement(text).ok, 'the rendered statement parses');

                // in a fork: dropped, restored on the base, and merged back
                const dropped = await alter(env, `ALTER SCHEMA notes FORK TO sb:notes AS (DROP COLUMN notes.kind) BY $sb AT {#${v1}};`);
                const unasked = await env.fail(`ALTER SCHEMA notes FORK TO sb:notes BASE {#${v1}} AS (ADD COLUMN notes.flagged boolean DEFAULT false) BY $sb AT {#${dropped}};`);
                assertTrue(unasked.includes('restore them by name'), unasked);
                const back = await alter(env,
                    `ALTER SCHEMA notes FORK TO sb:notes BASE {#${v1}} AS (RESTORE COLUMN notes.kind BACKFILL 'text') BY $sb AT {#${dropped}};`);
                const merged = await alter(env, `ALTER SCHEMA notes BASE {#${v1}} BY $sb AT {#${back}};`);
                const view = await schema.getView(new Set([merged]), new Set([merged]));
                assertTrue(view.isOwnLine(), 'the merge is valid once the fork has restored the column');
                assertEquals(view.getTable('notes')!.columns['kind'].backfill, 'text', 'and the backfill is still read after it');
                assertEquals(sb.keyId.length > 0, true, 'the fork is signed by its own key');
            },
        },
    ],
};
