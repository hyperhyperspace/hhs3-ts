import "./styles.css";

import editorSchemaSql from "../../rdb/examples/editor.sql?raw";
import { mountRepl } from "./app.js";
import { DirectReplClient } from "./direct_client.js";
import type { ReplInteractions } from "./protocol.js";

const client = new DirectReplClient();

if (new URLSearchParams(location.search).has('smoke')) {
    void runSmoke(client);
} else {
    void mountRepl(client, [{ id: 'editor', sql: editorSchemaSql }]);
}

async function runSmoke(activeClient: DirectReplClient): Promise<void> {
    const output: string[] = [];
    const confirmations: Array<{ title: string; detail: string }> = [];
    const confirmationAnswers: boolean[] = [];
    const interactions: ReplInteractions = {
        requestPassphrase: async () => 'browser-smoke',
        requestConfirmation: async (prompt) => {
            confirmations.push(prompt);
            return confirmationAnswers.shift() ?? true;
        },
        onProgress: (line) => output.push(line),
    };

    try {
        await activeClient.start();
        assertSuccess(await activeClient.execute('\\key create alice', interactions), 'create key');
        assertSuccess(await activeClient.execute('\\author alice', interactions), 'select author');
        const setup = await activeClient.execute(`
CREATE SCHEMA $me:shop AS (
  TABLE products (
    sku string PUB READONLY,
    name string
  )
);
CREATE CATALOG $me:shop_catalog VERSION '1.0.0' AS (
  TABLEGROUP shop_prod USING SCHEMA $me:shop
);
CREATE DATABASE shop_db USING CATALOG $me:shop_catalog;
INSERT INTO shop_prod.products (sku, name) VALUES ('A', 'Widget');
SELECT sku, name FROM shop_prod.products;
`, interactions);
        assertSuccess(setup, 'setup and select');
        if (!`${output.join('\n')}\n${setup.output}`.includes('Widget')) {
            throw new Error('select output did not contain Widget');
        }

        assertSuccess(await activeClient.execute('\\output json', interactions), 'JSON mode');
        const json = await activeClient.execute('SELECT sku, name FROM shop_prod.products;', interactions);
        assertSuccess(json, 'JSON select');
        if (!json.output.includes('Widget')) throw new Error('JSON output did not contain Widget');

        const invalid = await activeClient.execute('SELECT FROM;', interactions);
        if (invalid.exitCode !== 2) throw new Error(`expected diagnostic exit code 2, received ${invalid.exitCode}`);

        assertSuccess(await activeClient.execute(`
CREATE SCHEMA $me:web_auth AS (
  TABLE caps (
    label string PUB,
    grantee string PUB
  ) ALLOW insert IF EXISTS (caps AS c
      WHERE c.label = 'manager' AND c.grantee = $author)
);
CREATE CATALOG $me:web_auth_catalog VERSION '1.0.0' PARAMS (:manager identity) AS (
  TABLEGROUP web_auth_g USING SCHEMA $me:web_auth
    WITH ROWS (
      caps (label='manager', grantee=:manager)
    )
);
CREATE DATABASE web_auth_db USING CATALOG $me:web_auth_catalog WITH PARAMS (:manager = $me);
`, interactions), 'create gated table');
        assertSuccess(await activeClient.execute('\\author nobody', interactions), 'clear author');

        confirmationAnswers.push(false);
        const declinedPromptIndex = confirmations.length;
        const declined = await activeClient.execute(
            "INSERT INTO web_auth_g.caps (label, grantee) VALUES ('writer', 'carl');",
            interactions,
        );
        if (declined.exitCode !== 2 || !declined.output.includes('hint: BY $alice')) {
            throw new Error(`declined sign-and-retry did not return its author hint: ${declined.output}`);
        }
        assertSignRetryPrompt(confirmations, declinedPromptIndex, '$alice');

        confirmationAnswers.push(true);
        const acceptedPromptIndex = confirmations.length;
        assertSuccess(await activeClient.execute(
            "INSERT INTO web_auth_g.caps (label, grantee) VALUES ('writer', 'dana');",
            interactions,
        ), 'accepted sign-and-retry');
        assertSignRetryPrompt(confirmations, acceptedPromptIndex, '$alice');

        await activeClient.reset();
        const keysAfterReset = await activeClient.execute('\\keys', interactions);
        assertSuccess(keysAfterReset, 'keys after reset');
        if (keysAfterReset.output.includes('alice')) throw new Error('ephemeral key survived reset');

        if (await activeClient.hasKey('admin')) throw new Error('admin key existed before schema load');
        assertSuccess(await activeClient.execute('\\key create admin', interactions), 'create admin key');
        if (!await activeClient.hasKey('admin')) throw new Error('admin key was not created');
        assertSuccess(await activeClient.execute('\\author admin', interactions), 'select admin author');
        assertSuccess(await activeClient.execute(editorSchemaSql, interactions), 'load editor schema');

        document.body.dataset.smoke = 'passed';
        document.body.replaceChildren(resultNode('Browser smoke passed'));
    } catch (error) {
        document.body.dataset.smoke = 'failed';
        document.body.replaceChildren(resultNode(`Browser smoke failed: ${errorMessage(error)}`));
        console.error(error);
    } finally {
        await activeClient.close();
    }
}

function assertSuccess(result: { exitCode: number; output: string }, operation: string): void {
    if (result.exitCode !== 0) {
        throw new Error(`${operation} failed (${result.exitCode}): ${result.output}`);
    }
}

function assertSignRetryPrompt(
    confirmations: Array<{ title: string; detail: string }>,
    index: number,
    authorLabel: string,
): void {
    if (confirmations.length !== index + 1) {
        throw new Error(`expected one sign-and-retry prompt, received ${confirmations.length - index}`);
    }
    const prompt = confirmations[index]!;
    if (!prompt.title.includes('Sign and retry') || !prompt.title.includes(authorLabel)) {
        throw new Error(`unexpected sign-and-retry prompt: ${prompt.title}`);
    }
}

function resultNode(text: string): HTMLPreElement {
    const pre = document.createElement('pre');
    pre.id = 'smoke-result';
    pre.textContent = text;
    return pre;
}

function errorMessage(error: unknown): string {
    return error instanceof Error ? error.message : String(error);
}
