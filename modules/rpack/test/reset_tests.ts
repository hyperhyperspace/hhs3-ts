// Resets allowed by item: which ones rpack writes, the rules it writes for
// them, what rdb makes of those rules, and what a deploy of them does to the
// rows of a database.

import { applyMigrationRules, type ColumnDef, type MigrationRule, type RSchemaImpl, type TableDef } from "@hhs3/rdb";
import { parseScript, renderMigrationRule } from "@hhs3/rdb_lang";
import { RdbRuntime } from "@hhs3/rdb_runtime";
import { assertEquals, assertTrue } from "@hhs3/util/dist/test.js";

import { tableDifferences, tablesOf } from "../src/model.js";
import { withFileHint } from "../src/draft_hints.js";
import { diffSchema, previewSchemaUpdate, type SchemaDiff, type SchemaItem } from "../src/schema_diff.js";
import { resetRules, type ResetRule, type Resets } from "../src/schema_reset.js";
import { subjectKey, type Subject } from "../src/subject.js";
import { synthesizeFork } from "../src/write_source.js";
import { PASSPHRASE, devKeys, scratchSchema } from "./fixtures.js";

const kinds = (rules: MigrationRule[]) => rules.map((r) => `${r.rule} ${'table' in r ? r.table : r.def.name}${'column' in r ? `.${r.column}` : ''}`).join(', ');
const itemOf = (diff: SchemaDiff, subject: Subject) => diff.items.find((i) => subjectKey(i.subject) === subjectKey(subject));
const rulesOf = (item: SchemaItem | undefined) => kinds((item?.rules ?? []).map((r) => r.rule));
const updateOf = (diff: SchemaDiff) => kinds((diff.update?.rules ?? []).map((r) => r.rule));
const column = (schema: string, table: string, name: string): Subject => ({ kind: 'column', schema, table, column: name });
const table = (schema: string, name: string): Subject => ({ kind: 'table', schema, table: name });

// `tables`, with the column `name` of `table` defined as `def`.
function redefine(tables: Map<string, TableDef>, table: string, name: string, def: ColumnDef): Map<string, TableDef> {
    const t = tables.get(table)!;
    return new Map(tables).set(table, { ...t, columns: { ...t.columns, [name]: def } });
}

const SHOP = `CREATE SCHEMA $dev:shop AS (
  TABLE customers (name string PUB),
  TABLE orders (
    customer string REFERENCES customers,
    memo string NULL READONLY,
    kind string PUB,
    total integer NULL
  ) ALLOW update IF orders.memo = 'x',
  TABLE lines (qty integer) ALLOW insert IF EXISTS (orders WHERE orders.kind = 'k'),
  TABLE solo (v string),
  TABLE ids (keyId string PUB READONLY, publicKey string PUB READONLY, label string NULL) IDENTITY PROVIDER,
  TABLE pay (a string REFERENCES customers, b string REFERENCES customers, c string NULL),
  TABLE pair (a integer, b integer),
  TABLE x (yId string NULL REFERENCES y, v string),
  TABLE y (xId string NULL REFERENCES x, w string)
);`;

async function shopSchema() {
    const dev = await devKeys();
    const shop = await scratchSchema(dev.vault, SHOP, 'shop');
    // the diff of `desired` from the schema, allowing `mayReset`, is taken by the schema object, and leaves `desired`
    const ready = async (diff: SchemaDiff, desired: Map<string, TableDef>, what: string) => {
        assertEquals(diff.refusals.map((r) => r.message).join('; '), '', `${what}: no refusal`);
        const step = await previewSchemaUpdate(diff, { object: shop.object, at: shop.at, version: '1.0.0' });
        assertTrue(step.kind === 'ready', `${what}: the schema takes the update: ${JSON.stringify(step)}`);
        if (step.kind === 'ready') assertEquals(tableDifferences('shop', tablesOf(step.view), desired).join('; '), '', `${what}: it leaves the desired tables`);
    };
    return { shop, base: shop.tables, ready };
}

export const resetTests = [
    {
        name: '[RPACK64] a reset allowed by item, one at a time: rpack writes it only where it would refuse, clears first what names the item, and rdb takes the update',
        invoke: async () => {
            const { shop, base, ready } = await shopSchema();
            try {
                const orders = base.get('orders')!;

                // a column with a foreign key
                const nullable = redefine(base, 'orders', 'customer', { ...orders.columns['customer']!, nullable: true });
                const fk = diffSchema('shop', { tables: base }, { tables: nullable }, { mayReset: [column('shop', 'orders', 'customer')] });
                assertEquals(fk.refusals.map((r) => r.message).join('; '), '', 'the reset is written, and rdb takes its rules');
                const customer = itemOf(fk, column('shop', 'orders', 'customer'))!;
                assertTrue(customer.status === 'reset' && customer.breaking, `the column is reset, and that is breaking: ${JSON.stringify(customer)}`);
                assertEquals(rulesOf(customer), 'set-fks orders, drop-column orders.customer, add-column orders.customer, set-fks orders',
                    'its foreign key is cleared before the drop and put back after the add, all under the column');
                const fks = itemOf(fk, { kind: 'table-setting', schema: 'shop', table: 'orders', setting: 'fks' })!;
                assertTrue(fks.status === 'unchanged' && fks.rules.length === 0 && !fks.breaking, 'the foreign keys, which do not change, are no change of their own');
                await ready(fk, nullable, 'a column with a foreign key');

                // a column that its table's restriction reads
                const memoed = redefine(base, 'orders', 'memo', { ...orders.columns['memo']!, default: 'y' });
                const own = diffSchema('shop', { tables: base }, { tables: memoed }, { mayReset: [column('shop', 'orders', 'memo')] });
                assertEquals(rulesOf(itemOf(own, column('shop', 'orders', 'memo'))), 'set-restrictions orders, drop-column orders.memo, add-column orders.memo, set-restrictions orders',
                    'the restriction that reads the column is cleared, and put back');
                await ready(own, memoed, 'a column its table reads');

                // a column that another table's EXISTS reads
                const kinded = redefine(base, 'orders', 'kind', { ...orders.columns['kind']!, default: 'k' });
                const other = diffSchema('shop', { tables: base }, { tables: kinded }, { mayReset: [column('shop', 'orders', 'kind')] });
                assertEquals(rulesOf(itemOf(other, column('shop', 'orders', 'kind'))), 'set-restrictions lines, drop-column orders.kind, add-column orders.kind, set-restrictions lines',
                    "another table's EXISTS over the column is cleared, and put back");
                await ready(other, kinded, "a column another table's EXISTS reads");

                // a table that foreign keys name, with something in it refused
                const renamed = redefine(base, 'customers', 'name', { type: 'integer', pub: true });
                const named = diffSchema('shop', { tables: base }, { tables: renamed }, { mayReset: [table('shop', 'customers')] });
                const customers = itemOf(named, table('shop', 'customers'))!;
                assertTrue(customers.status === 'reset' && customers.breaking, `the table is reset: ${JSON.stringify(customers)}`);
                assertEquals(rulesOf(customers), 'set-fks orders, set-fks pay, drop-table customers, add-table customers, set-fks orders, set-fks pay',
                    'the foreign keys that name it are cleared first and put back, under the table');
                await ready(named, renamed, 'a table that foreign keys name');

                // a table that an EXISTS names
                const totalled = redefine(base, 'orders', 'total', { type: 'string', nullable: true });
                const exists = diffSchema('shop', { tables: base }, { tables: totalled }, { mayReset: [table('shop', 'orders')] });
                assertEquals(rulesOf(itemOf(exists, table('shop', 'orders'))), 'set-restrictions lines, drop-table orders, add-table orders, set-restrictions lines',
                    'the EXISTS that names it is cleared first, and put back');
                await ready(exists, totalled, 'a table an EXISTS names');

                // three resets that are refused where they stand, with no rule
                const solo = diffSchema('shop', { tables: base }, { tables: redefine(base, 'solo', 'v', { type: 'integer' }) }, { mayReset: [column('shop', 'solo', 'v')] });
                const v = itemOf(solo, column('shop', 'solo', 'v'))!;
                assertTrue(v.refusal?.code === 'reset-only-column' && v.refusal.hint === 'reset the table' && v.rules.length === 0,
                    `a table's only column can't be reset: ${JSON.stringify(v)}`);
                assertEquals(solo.refusals.length, 1, 'that refusal takes the place of the redefinition');
                const ids = base.get('ids')!;
                const provider = diffSchema('shop', { tables: base }, { tables: redefine(base, 'ids', 'publicKey', { ...ids.columns['publicKey']!, constraints: { maxLength: 64 } }) },
                    { mayReset: [column('shop', 'ids', 'publicKey')] });
                assertEquals(itemOf(provider, column('shop', 'ids', 'publicKey'))?.refusal?.code, 'reset-id-provider-column', "nor a column the table's identity provider names");
                const required = diffSchema('shop', { tables: base }, { tables: redefine(base, 'orders', 'memo', { type: 'string' }) }, { mayReset: [column('shop', 'orders', 'memo')] });
                assertTrue(itemOf(required, column('shop', 'orders', 'memo'))?.refusal?.code === 'column-needs-default' && required.update === undefined,
                    'nor a column into a definition every row must have, with no default');

                // allowing is not ordering
                const idle = diffSchema('shop', { tables: base }, { tables: base }, { mayReset: [column('shop', 'orders', 'memo'), table('shop', 'orders')] });
                assertTrue(idle.update !== undefined && idle.update.rules.length === 0, 'an allowed reset of an item that does not change writes nothing');

                // a developer's own drop still runs
                const drop = diffSchema('shop', { tables: base }, { tables: base }, { handRules: [{ rule: { rule: 'drop-column', table: 'orders', column: 'total' } }] });
                assertTrue(itemOf(drop, column('shop', 'orders', 'total'))?.status === 'reset' && updateOf(drop) === 'drop-column orders.total, add-column orders.total',
                    `a hand DROP of an unchanged column runs: ${updateOf(drop)}`);

                // the schema a subject names is not read
                const elsewhere = diffSchema('shop', { tables: base }, { tables: nullable }, { mayReset: [column('old/shop', 'orders', 'customer'), column('shop', 'orders', 'customer')] });
                assertEquals(updateOf(elsewhere), updateOf(fk), 'a subject under another name of the schema still resets, and two of one column reset it once');
                assertTrue(elsewhere.items.every((i) => i.subject.kind === 'schema-param' || ('schema' in i.subject && i.subject.schema === 'shop')), "the items carry the diff's own name");
            } finally {
                await shop.close();
            }
        },
    },
    {
        name: '[RPACK65] resets together: every column of a table, the smallest reset that is allowed, one clearing rule for two resets, and rdb judging what they leave',
        invoke: async () => {
            const { shop, base, ready } = await shopSchema();
            try {
                // every column of a two-column table, in one update
                const strings = redefine(redefine(base, 'pair', 'a', { type: 'string', nullable: true }), 'pair', 'b', { type: 'string', nullable: true });
                const pair = diffSchema('shop', { tables: base }, { tables: strings }, { mayReset: [column('shop', 'pair', 'a'), column('shop', 'pair', 'b')] });
                assertEquals(updateOf(pair), 'drop-column pair.a, add-column pair.a, drop-column pair.b, add-column pair.b', 'each add right after its drop: the table never has no column');
                await ready(pair, strings, 'every column of a table');

                // a column and its table both allowed: the column's reset is enough
                const orders = base.get('orders')!;
                const nullable = redefine(base, 'orders', 'customer', { ...orders.columns['customer']!, nullable: true });
                const enough = diffSchema('shop', { tables: base }, { tables: nullable }, { mayReset: [column('shop', 'orders', 'customer'), table('shop', 'orders')] });
                assertEquals(updateOf(enough), 'set-fks orders, drop-column orders.customer, add-column orders.customer, set-fks orders', 'the smallest reset that is allowed runs');

                // with something else in the table refused, the table's reset takes their place
                const worse = redefine(nullable, 'orders', 'total', { type: 'string', nullable: true });
                const whole = diffSchema('shop', { tables: base }, { tables: worse }, { mayReset: [column('shop', 'orders', 'customer'), table('shop', 'orders')] });
                assertEquals(updateOf(whole), 'set-restrictions lines, drop-table orders, add-table orders, set-restrictions lines', 'only the table has rules');
                await ready(whole, worse, "a table's reset in place of its column's");

                // two columns of one table with a foreign key each
                const pay = base.get('pay')!;
                const payBoth = redefine(redefine(base, 'pay', 'a', { ...pay.columns['a']!, nullable: true }), 'pay', 'b', { ...pay.columns['b']!, nullable: true });
                const two = diffSchema('shop', { tables: base }, { tables: payBoth }, { mayReset: [column('shop', 'pay', 'a'), column('shop', 'pay', 'b')] });
                assertEquals(rulesOf(itemOf(two, column('shop', 'pay', 'a'))), 'set-fks pay, drop-column pay.a, add-column pay.a, set-fks pay',
                    'one clearing rule, and one rule that puts both back, under the first column');
                assertEquals(rulesOf(itemOf(two, column('shop', 'pay', 'b'))), 'drop-column pay.b, add-column pay.b', 'the second column has its drop and its add');
                await ready(two, payBoth, 'two columns with a foreign key each');

                // a reset whose desired table drops the column's foreign key
                const unkeyed = new Map(nullable).set('orders', { ...nullable.get('orders')!, fks: {} });
                const dropped = diffSchema('shop', { tables: base }, { tables: unkeyed }, { mayReset: [column('shop', 'orders', 'customer')] });
                const fks = itemOf(dropped, { kind: 'table-setting', schema: 'shop', table: 'orders', setting: 'fks' })!;
                assertTrue(fks.status === 'changed' && fks.breaking && fks.rules.length === 0, `the setting is changed and breaking, with no rule under it: ${JSON.stringify(fks)}`);
                await ready(dropped, unkeyed, 'a reset that drops a foreign key');

                // a reset that leaves a restriction reading a column that is no longer PUB
                const hidden = redefine(base, 'orders', 'kind', { type: 'string', nullable: true });
                const unread = diffSchema('shop', { tables: base }, { tables: hidden }, { mayReset: [column('shop', 'orders', 'kind')] });
                const kind = itemOf(unread, column('shop', 'orders', 'kind'))!;
                assertTrue(kind.refusal?.code === 'rule-refused' && kind.refusal.message.includes('is not a pub column') && unread.update === undefined,
                    `rdb refuses the rule that puts the EXISTS back, on the column: ${JSON.stringify(unread.refusals)}`);

                // two reset tables that reference each other
                const retyped = redefine(redefine(base, 'x', 'v', { type: 'integer', nullable: true }), 'y', 'w', { type: 'integer', nullable: true });
                const cycle = diffSchema('shop', { tables: base }, { tables: retyped }, { mayReset: [table('shop', 'x'), table('shop', 'y')] });
                assertEquals(rulesOf(itemOf(cycle, table('shop', 'x'))), 'set-fks y, drop-table x, add-table x, set-fks x',
                    "x clears y's reference to it, and its own foreign keys come back with it");
                assertEquals(rulesOf(itemOf(cycle, table('shop', 'y'))), 'set-fks x, drop-table y, add-table y, set-fks y', 'and y the other way round');
                await ready(cycle, retyped, 'two tables on a cycle');
            } finally {
                await shop.close();
            }
        },
    },
    {
        name: "[RPACK66] a reset deployed: a table's reset keeps the rows that pointed at it, in its group and in another; a column's reset keeps every row and empties the column, and so does a reset of every column of a table",
        invoke: async () => {
            const dev = await devKeys();
            const runtime = await RdbRuntime.openMemory({ keyVault: dev.vault, refAutoUpdate: 'auto' });
            try {
                await runtime.session.unlockKey('dev', PASSPHRASE);
                runtime.session.selectAuthor('dev');
                await runtime.execute(`
CREATE SCHEMA $dev:users_s AS (
  TABLE people (name string PUB) ALLOW all IF true,
  TABLE badges (person string NULL REFERENCES people, label string) ALLOW all IF true
);
CREATE SCHEMA $dev:docs_s AS (
  TABLE posts (author string NULL REFERENCES users.people, title string) ALLOW all IF true,
  TABLE items (a integer, b integer) ALLOW all IF true
);
CREATE CATALOG $dev:cat VERSION '1.0.0' AS (
  TABLEGROUP users USING SCHEMA $dev:users_s,
  TABLEGROUP docs USING SCHEMA $dev:docs_s BIND users => users
);
CREATE DATABASE db USING CATALOG $dev:cat;
INSERT INTO users.people (name) VALUES ('Ada');
`);
                type Row = { rowId?: string; id?: string; values: { [column: string]: unknown } };
                const rows = async (sql: string): Promise<Row[]> => {
                    const out = await runtime.execute(sql);
                    return (out.results[out.results.length - 1]!.result as unknown as { rows: Row[] }).rows;
                };
                const idOf = (row: Row) => row.rowId ?? row.id;
                const schemaOf = async (path: string) => {
                    const span = { start: 0, end: 0, line: 1, column: 1 };
                    const root = await runtime.workspace.roots.resolveSchema({ kind: 'name', text: path, parts: [path], key: { kind: 'variable', name: 'dev', span }, span });
                    const object = root.schema as unknown as RSchemaImpl;
                    const at = await (await object.getScopedDag()).getFrontier();
                    return tablesOf(await object.getView(at, at));
                };
                // the update as a schema entry, the catalog release that moves the group to it, and its deploy
                const release = async (path: string, diff: SchemaDiff, version: string, group: string) => {
                    assertEquals(diff.refusals.map((r) => r.message).join('; '), '', `${path} ${version}: the diff refuses nothing`);
                    await runtime.execute(`ALTER SCHEMA $dev:${path} AS (\n  ${diff.update!.rules.map((r) => renderMigrationRule(r.rule)).join(',\n  ')}\n);`);
                    await runtime.execute(`ALTER CATALOG $dev:cat VERSION '${version}' AS (UPDATE SCHEMA $dev:${path} TO LATEST ON ${group});`);
                    await runtime.execute(`UPDATE CATALOG $dev:cat TO '${version}' ON db;`);
                };

                const ada = idOf((await rows('SELECT name FROM users.people;'))[0]!);
                await runtime.execute(`INSERT INTO users.badges (person, label) VALUES ('${ada}', 'first');
INSERT INTO docs.posts (author, title) VALUES ('${ada}', 'by Ada');
INSERT INTO docs.posts (title) VALUES ('by nobody');
INSERT INTO docs.items (a, b) VALUES (1, 2);`);

                // a table's reset: people, which a table of its group and a table of another group point at
                const users = await schemaOf('users_s');
                const people = diffSchema('users_s', { tables: users }, { tables: redefine(users, 'people', 'name', { type: 'string', pub: true, default: '' }) },
                    { mayReset: [table('users_s', 'people')] });
                assertEquals(updateOf(people), 'set-fks badges, drop-table people, add-table people, set-fks badges', 'the reset clears the foreign key of its group that names it');
                await release('users_s', people, '2.0.0', 'users');
                assertEquals((await rows('SELECT name FROM users.people;')).length, 0, 'the reset table is empty');
                assertEquals((await rows('SELECT label FROM users.badges;')).length, 1, 'the row of its group that pointed at it stays');
                assertEquals((await rows('SELECT title FROM docs.posts;')).length, 2, 'the rows of another group that pointed at it stay');
                let refused: unknown;
                try {
                    await runtime.execute(`INSERT INTO docs.posts (author, title) VALUES ('${ada}', 'late');`);
                } catch (err) {
                    refused = err;
                }
                assertTrue(refused !== undefined && String(refused instanceof Error ? refused.message : refused).includes('non-live'),
                    `a new row can't name a row of the table before its reset: ${String(refused)}`);
                await runtime.execute("INSERT INTO users.people (name) VALUES ('Bob');");
                const bob = idOf((await rows('SELECT name FROM users.people;'))[0]!);
                await runtime.execute(`INSERT INTO docs.posts (author, title) VALUES ('${bob}', 'by Bob');`);
                assertEquals((await rows('SELECT title FROM docs.posts;')).length, 3, 'and can name one added after it');

                // a column's reset, and a reset of every column of a table
                const docs = await schemaOf('docs_s');
                const nullable = { type: 'string' as const, nullable: true };
                const wanted = redefine(redefine(redefine(docs, 'posts', 'title', nullable), 'items', 'a', nullable), 'items', 'b', nullable);
                const columns = diffSchema('docs_s', { tables: docs }, { tables: wanted },
                    { mayReset: [column('docs_s', 'posts', 'title'), column('docs_s', 'items', 'a'), column('docs_s', 'items', 'b')] });
                await release('docs_s', columns, '3.0.0', 'docs');
                const posts = await rows('SELECT title FROM docs.posts;');
                assertTrue(posts.length === 3 && posts.every((p) => p.values['title'] == null), `every row stays, and the reset column is empty: ${JSON.stringify(posts)}`);
                const items = await rows('SELECT a, b FROM docs.items;');
                assertTrue(items.length === 1 && items[0]!.values['a'] == null && items[0]!.values['b'] == null, `the row stays, with no values: ${JSON.stringify(items)}`);
            } finally {
                await runtime.close();
            }
        },
    },
    {
        name: "[RPACK71] resetRules takes any list of resets: an item listed twice is reset once, and a column of a table that is reset is left to its table's reset",
        invoke: async () => {
            const { shop, base } = await shopSchema();
            try {
                const orders = base.get('orders')!;
                const desired = redefine(base, 'orders', 'customer', { ...orders.columns['customer']!, nullable: true });
                const rules = (resets: Resets) => resetRules('shop', base, desired, resets);
                const same = (a: ResetRule[], b: ResetRule[], what: string) => assertEquals(JSON.stringify(a), JSON.stringify(b), what);
                const customer = { table: 'orders', column: 'customer' };
                same(rules({ columns: [customer, { ...customer }], tables: [] }), rules({ columns: [customer], tables: [] }), 'a column listed twice is reset once');
                same(rules({ columns: [], tables: ['customers', 'customers'] }), rules({ columns: [], tables: ['customers'] }), 'a table listed twice is reset once');
                same(rules({ columns: [customer], tables: ['orders'] }), rules({ columns: [], tables: ['orders'] }), "a column of a reset table is left to its table's reset");
                for (const [what, resets] of [['a column twice', { columns: [customer, customer], tables: [] }], ['a table twice, and one of its columns', { columns: [customer], tables: ['orders', 'orders'] }]] as const) {
                    const applied = applyMigrationRules(structuredClone(base), rules({ columns: [...resets.columns], tables: [...resets.tables] }).map((r) => r.rule));
                    assertTrue(applied.ok, `${what}: rdb takes the rules: ${JSON.stringify(applied)}`);
                }
            } finally {
                await shop.close();
            }
        },
    },
    {
        name: '[RPACK72] a table named like a keyword: the reset hint and the fork writer quote its name, and both print an empty SET ALLOW RULES as ()',
        invoke: async () => {
            const dev = await devKeys();
            const kw = await scratchSchema(dev.vault, `CREATE SCHEMA $dev:kw AS (\n  TABLE "order" (memo string NULL READONLY, v string) ALLOW update IF "order".memo = 'x'\n);`, 'kw');
            try {
                const order = kw.tables.get('order')!;
                const desired = redefine(kw.tables, 'order', 'memo', { ...order.columns['memo']!, default: 'y' });
                const refusal = diffSchema('$dev:kw', { tables: kw.tables }, { tables: desired }).refusals.find((r) => r.code === 'column-redefined');
                assertTrue(refusal !== undefined, 'the column is refused');
                const hint = withFileHint(refusal!, { alterName: '$dev:kw', sourceFile: 'target-catalog.sql', working: kw.tables, desired }).hint ?? '';
                assertTrue(hint.includes('\n    SET ALLOW RULES "order" (),\n    DROP COLUMN "order".memo\n'), `the hint quotes the table:\n${hint}`);
                const statement = hint.slice(hint.indexOf('ALTER SCHEMA'));
                const parsed = parseScript(statement);
                assertTrue(parsed.ok && parsed.value.statements.length === 1, `the hint's statement parses:\n${statement}\n${JSON.stringify(parsed)}`);

                const fork = synthesizeFork('$alice:kw', '$dev:kw', kw.tables, desired);
                assertTrue(fork.includes('\n  SET ALLOW RULES "order" (),\n'), `the fork writer prints the same rule:\n${fork}`);
                const forkParsed = parseScript(fork);
                assertTrue(forkParsed.ok && forkParsed.value.statements.length === 1, `the fork parses:\n${fork}\n${JSON.stringify(forkParsed)}`);
            } finally {
                await kw.close();
            }
        },
    },
];
