import type { B64Hash } from "@hyper-hyper-space/hhs3_crypto";
import type { Version } from "@hyper-hyper-space/hhs3_mvt";
import {
    MemoryKeyVault,
    openMemWorkspace,
} from "@hyper-hyper-space/hhs3_rdb_runtime";
import {
    MemoryTarget,
    type BidirectionalTarget,
    type CapturedBatch,
    type IngestSettle,
    type OpEvent,
    type OpEventQuery,
    type RowAction,
    type SchemaAction,
    type StoredOpEvent,
    type ProjectedRow,
    type SingleTableQueryPlan,
    type TargetCommitEvent,
    type TargetCommitListener,
    type SyncMapping,
    type CapturedChangeId,
    type ChangeRecord,
} from "@hyper-hyper-space/hhs3_rdb_adapter";
import {
    KEM_X25519_HKDF,
    SIGNING_ED25519,
} from "@hyper-hyper-space/hhs3_crypto";
import {
    Mesh,
    MemTransportProvider,
    StaticDiscovery,
    createAuthenticator,
    type NetworkAddress,
    type PeerDiscovery,
    type PeerInfo,
    type TopicId,
    type Transport,
    type TransportProvider,
} from "@hyper-hyper-space/hhs3_mesh";
import { MemoryDirectory } from "@hyper-hyper-space/hhs3_rdb_projection";
import {
    ReplSession,
    formatRows,
    promptForSession,
    renderStatementOutput,
    runCommand,
    runLanguageText,
    stopAllProjections,
    stopAllSyncs,
} from "../src/index.js";
import type { SyncMeshFactory } from "@hyper-hyper-space/hhs3_rhost";
import { runProjectParseTests } from "./project_parse_tests.js";
import { runSyncParseTests } from "./sync_parse_tests.js";

function assert(condition: unknown, message: string): asserts condition {
    if (!condition) throw new Error(message);
}

function startedProjectId(output: string): number {
    const match = /started projection (\d+)/.exec(output);
    assert(match !== null, `expected started projection id (got: ${JSON.stringify(output)})`);
    return Number(match[1]);
}

function assertEqual(actual: unknown, expected: unknown, message: string): void {
    assert(actual === expected, `${message}: expected ${String(expected)}, got ${String(actual)}`);
}

async function waitFor(predicate: () => boolean, timeoutMs = 2000): Promise<boolean> {
    const start = Date.now();
    while (Date.now() - start < timeoutMs) {
        if (predicate()) return true;
        await new Promise((resolve) => setTimeout(resolve, 10));
    }
    return predicate();
}

// A BidirectionalTarget wrapping a MemoryTarget whose apply() throws from a
// chosen call onward. Delegates everything else, so the projection's ingest /
// checkpoint paths behave normally; only materialization fails. Used to prove a
// thrown failure during initial vs reactive sync reaches session.onProjectionError.
class FlakyTarget implements BidirectionalTarget {
    private applyCalls = 0;
    constructor(private readonly inner: MemoryTarget, private readonly failFromCall: number) {}

    async apply(
        groupId: B64Hash, schemaActions: SchemaAction[], rowActions: RowAction[],
        checkpoint: Version, events?: OpEvent[], expectFrom?: Version | null,
    ): Promise<void> {
        this.applyCalls += 1;
        if (this.applyCalls >= this.failFromCall) {
            throw new Error(`simulated apply failure (call ${this.applyCalls})`);
        }
        await this.inner.apply(groupId, schemaActions, rowActions, checkpoint, events, expectFrom);
    }

    getCheckpoint(groupId: B64Hash): Promise<Version | undefined> {
        return this.inner.getCheckpoint(groupId);
    }

    hasPendingChanges(): Promise<boolean> {
        return this.inner.hasPendingChanges();
    }

    writeRecord(id: CapturedChangeId, record: ChangeRecord): Promise<void> {
        return this.inner.writeRecord(id, record);
    }

    recordEndObserve(groupId: B64Hash, hash: B64Hash): Promise<void> {
        return this.inner.recordEndObserve(groupId, hash);
    }

    getEndObserves(groupId: B64Hash): Promise<B64Hash[]> {
        return this.inner.getEndObserves(groupId);
    }

    drainChanges(): Promise<CapturedBatch> {
        return this.inner.drainChanges();
    }

    resolveRow(table: string, localId: number): Promise<SyncMapping | undefined> {
        return this.inner.resolveRow(table, localId);
    }


    commitIngest(settle: IngestSettle): Promise<void> {
        return this.inner.commitIngest(settle);
    }

    drainOpEvents(opts?: OpEventQuery | number): Promise<StoredOpEvent[]> {
        return this.inner.drainOpEvents(opts);
    }

    // Queries and commits, which the projection's op events go through.
    executeQuery(plan: SingleTableQueryPlan): Promise<ProjectedRow[]> {
        return this.inner.executeQuery(plan);
    }

    addCommitListener(listener: TargetCommitListener): void {
        this.inner.addCommitListener(listener);
    }

    removeCommitListener(listener: TargetCommitListener): void {
        this.inner.removeCommitListener(listener);
    }

    notifyExternalCommit(commit: TargetCommitEvent): void {
        this.inner.notifyExternalCommit(commit);
    }
}

// Exercises the new projection-notice wiring end to end through the portable
// command surface: reactive throws -> onProjectionError, a failed initial
// materialization -> failed \project start, and ingest rejections ->
// "projection warning:" (hook + command output). Self-contained workspace.
async function runProjectionNoticeTests(): Promise<void> {
    const workspace = await openMemWorkspace();
    const keyVault = new MemoryKeyVault(workspace.replica.getHashSuite());
    const session = new ReplSession({ workspace, keyVault });
    session.enableReplDefaults();

    const notices: string[] = [];
    session.onProjectionError = (message) => { notices.push(message); };

    try {
        await runCommand(session, '\\key create alice', undefined, { requestPassphrase: async () => 'correct horse' });
        await runCommand(session, '\\author alice');

        // --- Scenario A: a reactive sync throw reaches onProjectionError ---
        const setupA = await runCommand(session, `
CREATE SCHEMA flaky_a CREATORS ($me) AS ( TABLE items (label string) ALLOW all IF true );
CREATE CATALOG flaky_a_catalog VERSION '1.0.0' AS ( TABLEGROUP flaky_a_g USING SCHEMA flaky_a );
CREATE DATABASE flaky_a_db USING CATALOG flaky_a_catalog;
`);
        assertEqual(setupA.exitCode, 0, 'scenario A setup');

        // Succeed the initial materialization (call 1), fail every reactive apply.
        session.projectionTargetFactory = async () => new FlakyTarget(new MemoryTarget({ captureChanges: true }), 2);
        const startA = await runCommand(session, '\\project start flaky_a_db as alice to :memory:');
        assert(startA.exitCode === 0 && startA.output.includes('started projection'), 'scenario A start succeeds');
        const idA = startedProjectId(startA.output);

        const beforeA = notices.length;
        const insertA = await runCommand(session, "INSERT INTO flaky_a_g.items (label) VALUES ('x');");
        assertEqual(insertA.exitCode, 0, 'scenario A insert accepted by rdb');
        const gotErrorA = await waitFor(() => notices.slice(beforeA).some((m) => m.startsWith('projection error:')));
        assert(gotErrorA, `scenario A reactive throw surfaced (got: ${JSON.stringify(notices)})`);

        const statusA = await runCommand(session, '\\project status');
        assert(statusA.output.includes('simulated apply failure'), 'scenario A error shows on \\project status');
        await runCommand(session, `\\project stop ${idA}`);

        // --- Scenario B: a throw during the initial materialization fails start ---
        const setupB = await runCommand(session, `
CREATE SCHEMA flaky_b CREATORS ($me) AS ( TABLE items (label string) ALLOW all IF true );
CREATE CATALOG flaky_b_catalog VERSION '1.0.0' AS ( TABLEGROUP flaky_b_g USING SCHEMA flaky_b );
CREATE DATABASE flaky_b_db USING CATALOG flaky_b_catalog;
`);
        assertEqual(setupB.exitCode, 0, 'scenario B setup');

        // Fail the very first apply (the awaited initial materialization).
        session.projectionTargetFactory = async () => new FlakyTarget(new MemoryTarget({ captureChanges: true }), 1);
        const startB = await runCommand(session, '\\project start flaky_b_db as alice to :memory:');
        assert(startB.exitCode !== 0, 'scenario B start fails when initial materialization throws');
        assert(startB.output.includes('simulated apply failure'), 'scenario B start reports the real error');
        const statusB = await runCommand(session, '\\project status');
        assertEqual(statusB.output, '(no active projections)', 'scenario B leaves no active projection');

        // --- Scenario C: an ingest rejection surfaces as a projection warning ---
        const setupC = await runCommand(session, `
CREATE SCHEMA blog CREATORS ($me) AS (
  TABLE posts (title string) ALLOW all IF true,
  TABLE comments (body string, post string REFERENCES posts) ALLOW all IF true
);
CREATE CATALOG blog_catalog VERSION '1.0.0' AS ( TABLEGROUP blog_g USING SCHEMA blog );
CREATE DATABASE blog_db USING CATALOG blog_catalog;
`);
        assertEqual(setupC.exitCode, 0, 'scenario C setup');

        let captured: MemoryTarget | undefined;
        session.projectionTargetFactory = async () => { captured = new MemoryTarget({ captureChanges: true }); return captured; };
        const startC = await runCommand(session, '\\project start blog_db as alice to :memory:');
        assert(startC.exitCode === 0 && captured !== undefined, `scenario C start succeeds (${startC.output})`);
        const idC = startedProjectId(startC.output);
        // Tables are group-qualified in the shared projection (`<group>_<table>`).
        const commentsTable = captured!.listTables().find((t) => t.endsWith('_comments'));
        assert(commentsTable !== undefined, `scenario C materialized comments (tables: ${captured!.listTables().join(', ')})`);

        // A local edit that inserts a comment pointing at a non-existent post
        // (dangling FK): ingestion rejects it (never throws). The MemoryTarget
        // fires its change signal inline, driving one reactive cycle.
        const beforeC = notices.length;
        captured!.localInsert(commentsTable, { body: 'orphan', post_id: 99 });
        const gotWarningC = await waitFor(() => notices.slice(beforeC).some((m) => m.startsWith('projection warning:')));
        assert(gotWarningC, `scenario C ingest rejection surfaced as a warning (got: ${JSON.stringify(notices)})`);

        // The command-output path: a fresh dangling insert drained by an
        // immediate \project update (which wins the db lock before the 50ms
        // debounced reactive cycle can consume the outbox).
        captured!.localInsert(commentsTable, { body: 'orphan2', post_id: 98 });
        const syncC = await runCommand(session, `\\project update ${idC}`);
        assert(syncC.exitCode === 0, 'scenario C explicit update succeeds despite rejects');
        assert(syncC.output.includes('projection warning:'), `scenario C update output includes the reject warning (got: ${JSON.stringify(syncC.output)})`);
        await runCommand(session, `\\project stop ${idC}`);
    } finally {
        await stopAllProjections(session);
        await stopAllSyncs(session);
        await workspace.close();
    }
}

async function main(): Promise<void> {
    const workspace = await openMemWorkspace();
    const keyVault = new MemoryKeyVault(workspace.replica.getHashSuite());
    const session = new ReplSession({
        workspace,
        keyVault,
        projectionTargetFactory: async () => new MemoryTarget({ captureChanges: true }),
    });

    try {
        assertEqual(session.hashWidth, 'auto', 'portable default hash width');
        assertEqual(session.hashLabels, false, 'portable default hash labels');
        assertEqual(session.refAutoUpdate, 'off', 'portable default ref auto update');
        assertEqual(promptForSession(session), 'rdb:-:-> ', 'portable prompt');
        assert(formatRows([{ a: 1 }]).includes('a'), 'portable row formatter');

        session.enableReplDefaults();
        assertEqual(session.hashLabels, true, 'portable REPL labels default');
        assertEqual(session.refAutoUpdate, 'auto', 'portable REPL ref update default');
        session.enableScriptDefaults();
        assertEqual(session.hashWidth, 'full', 'portable script hash width default');
        assertEqual(session.refAutoUpdate, 'off', 'portable script ref update default');

        const pending = await runCommand(session, '\\key create alice');
        assertEqual(pending.exitCode, 1, 'missing passphrase should be structured failure');
        assertEqual(pending.output, 'passphrase required', 'missing passphrase message excludes secret');
        assertEqual(pending.needsPassphrase?.kind, 'create', 'create passphrase need kind');
        assertEqual(pending.needsPassphrase?.label, 'alice', 'create passphrase need label');

        const created = await runCommand(session, '\\key create alice', undefined, {
            requestPassphrase: async () => 'correct horse',
        });
        assert(created.exitCode === 0 && created.output.includes('created alice'), 'interactive key creation');
        assert(!created.output.includes('correct horse'), 'passphrase excluded from output');

        const author = await runCommand(session, '\\author alice');
        assertEqual(author.output, 'author alice', 'author selection');

        const setup = await runCommand(session, `
CREATE SCHEMA shop CREATORS ($me) AS (
  TABLE products (
    sku string PUB READONLY,
    name string
  )
);
CREATE CATALOG shop_catalog VERSION '1.0.0' AS ( TABLEGROUP shop_prod USING SCHEMA shop );
CREATE DATABASE shopdb USING CATALOG shop_catalog;
INSERT INTO shop_prod.products (sku, name) VALUES ('A', 'Widget');
SELECT sku, name FROM shop_prod.products;
`);
        assert(setup.exitCode === 0 && setup.output.includes('Widget'), 'portable table rendering');
        assert(setup.output.includes('created groups shop_prod'), 'CREATE DATABASE reports its groups');
        assertEqual(promptForSession(session), 'rdb:shopdb:alice> ', 'canonical prompt labels');
        await runCommand(session, '\\use group shop_prod');
        assertEqual(promptForSession(session), 'rdb:shopdb.shop_prod:alice> ', 'prompt shows db.group');

        const progress: string[] = [];
        const streamed = await runCommand(session, 'SELECT sku, name FROM shop_prod.products;', undefined, {
            auth: { onProgress: (line) => progress.push(line) },
        });
        assert(progress.some((line) => line.includes('Widget')), 'streamed main output');
        assertEqual(streamed.output, '', 'streamed main output is not rendered twice');

        const streamedRun = await runLanguageText(session, 'SELECT sku, name FROM shop_prod.products;', {
            onProgress: () => undefined,
        });
        const streamedItem = streamedRun.results[0]!;
        streamedItem.mainStreamed = false;
        streamedItem.notices = ['already streamed notice'];
        streamedItem.noticesStreamed = true;
        const unstreamedOnly = renderStatementOutput(session, streamedItem);
        assert(unstreamedOnly.includes('Widget'), 'unstreamed main output remains visible');
        assert(!unstreamedOnly.includes('already streamed notice'), 'streamed notices are not rendered twice');

        const observerSetup = await runCommand(session, `
CREATE SCHEMA users_schema CREATORS ($me) AS (
  TABLE identities (name string) ALLOW all IF true
);
CREATE SCHEMA observer_schema CREATORS ($me) AS (
  TABLE orders (
    customer string REFERENCES users.identities,
    label string
  ) ALLOW all IF true
);
CREATE CATALOG observer_catalog VERSION '1.0.0' AS (
  TABLEGROUP users USING SCHEMA users_schema,
  TABLEGROUP observer USING SCHEMA observer_schema BIND users => users
);
CREATE DATABASE observerdb USING CATALOG observer_catalog;
`);
        assertEqual(observerSetup.exitCode, 0, 'observer setup');
        session.setRefAutoUpdate('auto');
        const orderedProgress: string[] = [];
        const observedInsert = await runCommand(
            session,
            "INSERT INTO users.identities (name) VALUES ('Ada');",
            undefined,
            { auth: { onProgress: (line) => orderedProgress.push(line) } },
        );
        assertEqual(observedInsert.exitCode, 0, 'observed insert');
        const insertIndex = orderedProgress.findIndex((line) => line.startsWith('inserted '));
        const refIndex = orderedProgress.findIndex((line) => line.startsWith('updated ref on observer'));
        assert(insertIndex >= 0, 'insert result was streamed');
        assert(refIndex > insertIndex, 'ref update was streamed after its triggering insert');

        await runCommand(session, '\\output json');
        const selected = await runCommand(session, 'SELECT sku, name FROM shopdb.shop_prod.products;');
        assert(selected.exitCode === 0 && selected.output.includes('"Widget"'), 'portable JSON rendering');

        await runCommand(session, '\\hash-width 12');
        assertEqual(session.hashWidth, 12, 'hash-width meta command');
        const invalid = await runCommand(session, 'SELECT FROM;');
        assert(invalid.exitCode === 2 && invalid.output.length > 0, 'portable diagnostics');

        await runCommand(session, '\\output table');

        // --- \project meta command ---
        const noProj = await runCommand(session, '\\project status');
        assertEqual(noProj.output, '(no active projections)', 'projection status with none active');

        const catalog = await runCommand(session, '\\catalog shopdb');
        assert(catalog.exitCode === 0 && catalog.output.includes('deployed 1.0.0'), `\\catalog shows the deployed release (${catalog.output})`);
        assert(catalog.output.includes('shop_prod') && catalog.output.includes('ok'), 'the member is up to date');
        const adopt = await runCommand(session, '\\adopt ^2 shopdb');
        assert(adopt.exitCode === 0 && adopt.output.includes('adoption range ^2'), `\\adopt sets the range (${adopt.output})`);
        const groups = await runCommand(session, '\\groups');
        assert(groups.output.includes('observerdb') && groups.output.includes('shopdb'), 'groups are listed by database');

        const missingTo = await runCommand(session, '\\project start shopdb as alice');
        assert(missingTo.exitCode === 1 && missingTo.output.includes("Expected 'to'"), 'start without to is refused');

        const started = await runCommand(session, '\\project start shopdb as alice to :memory:');
        assert(started.exitCode === 0 && started.output.includes('started projection 1'), 'projection start');
        assert(started.output.includes('as alice'), 'projection start names the local id');
        assert(started.output.includes('to :memory:'), 'projection start names the destination');

        const projStatus = await runCommand(session, '\\project status');
        assert(projStatus.exitCode === 0 && projStatus.output.includes('shopdb'), 'projection status lists the projection');
        assert(projStatus.output.includes('alice') && projStatus.output.includes(':memory:'), 'projection status shows as and to');

        const synced = await runCommand(session, '\\project update 1');
        assert(synced.exitCode === 0 && synced.output.includes('updated projection 1'), 'projection update');

        const dup = await runCommand(session, '\\project start shopdb as alice to :memory:');
        assert(dup.exitCode === 1 && dup.output.includes('already projecting'), 'starting a second projection is refused');

        const stopByName = await runCommand(session, '\\project stop shopdb');
        assert(stopByName.exitCode === 1 && stopByName.output.includes('numeric session id'), 'stop by database name is refused');

        const stopped = await runCommand(session, '\\project stop 1');
        assert(stopped.exitCode === 0 && stopped.output.includes('stopped projection 1'), 'projection stop');
        const afterStop = await runCommand(session, '\\project status');
        assertEqual(afterStop.output, '(no active projections)', 'projection removed after stop');

        const reused = await runCommand(session, '\\project start shopdb as alice to :memory:');
        assert(reused.exitCode === 0 && reused.output.includes('started projection 2'), 'ids are never reused after stop');

        const idxSpec = JSON.stringify({
            indexes: [
                { name: 'by_name', group: 'shop_prod', table: 'products', columns: ['name', 'sku'] },
                { name: 'by_x', group: 'not_here', table: 't', columns: ['x'] },
            ],
        });
        const withOptions = JSON.stringify({
            indexes: [{ name: 'by_name', group: 'shop_prod', table: 'products', columns: ['name'], options: {} }],
        });
        const refused = await runCommand(session, `\\project indexes 2 ${withOptions}`);
        assert(refused.exitCode === 1 && refused.output.includes('takes no index options'),
            `the target's options validation is reported (${refused.output})`);
        const dry = await runCommand(session, `\\project indexes 2 ${idxSpec} dry-run`);
        assert(dry.exitCode === 0 && dry.output.includes('indexes dry-run'), `indexes dry run (${dry.output})`);
        assert(dry.output.includes('by_name') && dry.output.includes('ensure'), 'dry run lists the ensure');
        assert(dry.output.includes('not_here') && dry.output.includes('pending'), 'dry run lists the pending decl');
        const installed = await runCommand(session, `\\project indexes 2 ${idxSpec}`);
        assert(installed.exitCode === 0 && installed.output.includes('indexes installed'), `indexes install (${installed.output})`);
        const again = await runCommand(session, `\\project indexes 2 ${idxSpec}`);
        assert(again.exitCode === 0 && again.output.includes('indexes unchanged'), 'reinstalling the same spec is a no-op');
        const noReader = await runCommand(session, '\\project indexes 2 ./idx.json');
        assert(noReader.exitCode === 1 && noReader.output.includes('cannot read files'), 'file spec needs a host reader');
        session.readTextFile = async () => JSON.stringify({ indexes: [] });
        const replaced = await runCommand(session, '\\project indexes 2 ./idx.json');
        assert(replaced.exitCode === 0 && replaced.output.includes('indexes installed'), `a different spec installs (${replaced.output})`);
        assert(replaced.output.includes('drop'), 'the previous index is dropped');
        session.readTextFile = undefined;
        const badJson = await runCommand(session, '\\project indexes 2 {"version": 1,}');
        assert(badJson.exitCode === 1 && badJson.output.includes('Invalid index spec JSON'), 'bad inline JSON is reported');

        await runCommand(session, '\\project stop 2');

        const quit = await runCommand(session, '\\quit');
        assert(quit.quit === true, 'portable quit outcome');

        await runSyncCommandTests(session);
    } finally {
        await stopAllProjections(session);
        await stopAllSyncs(session);
        await workspace.close();
    }

    await runProjectionNoticeTests();
    await runProjectFilesTests();
    await runSyncFetchNonDefaultBackendTest();
    await runSyncParseTests();
    await runProjectParseTests();
}

// `\project files`: FILES members mounted as folders of a running projection,
// on MemoryTarget and MemoryDirectory folders. Self-contained workspace.
async function runProjectFilesTests(): Promise<void> {
    const workspace = await openMemWorkspace();
    const keyVault = new MemoryKeyVault(workspace.replica.getHashSuite());
    const session = new ReplSession({
        workspace,
        keyVault,
        projectionTargetFactory: async () => new MemoryTarget({ captureChanges: true }),
    });
    session.enableReplDefaults();
    const folders = new Map<string, MemoryDirectory>();

    try {
        await runCommand(session, '\\key create alice', undefined, { requestPassphrase: async () => 'correct horse' });
        await runCommand(session, '\\author alice');
        const setup = await runCommand(session, `
CREATE SCHEMA users_schema CREATORS ($me) AS (
  TABLE identities (keyId string PUB READONLY, publicKey string PUB READONLY) IDENTITY PROVIDER ALLOW insert IF true
);
CREATE CATALOG app VERSION '1.0.0' PARAMS (:admin identity) AS (
  TABLEGROUP users USING SCHEMA users_schema USING IDENTITIES identities
    WITH ROWS (identities (keyId = :admin, publicKey = publicKey(:admin))),
  FILES media USING IDENTITIES users.identities ALLOW WRITE IF true
);
CREATE DATABASE other_db USING CATALOG app WITH PARAMS (:admin = $me);
CREATE DATABASE app_db USING CATALOG app WITH PARAMS (:admin = $me);
`);
        assertEqual(setup.exitCode, 0, `files setup (${setup.output})`);

        const started = await runCommand(session, '\\project start app_db as alice to :memory:');
        const id = startedProjectId(started.output);
        const other = startedProjectId((await runCommand(session, '\\project start other_db as alice to data/other.sqlite')).output);

        const noHost = await runCommand(session, `\\project files ${id} media to media`);
        assert(noHost.exitCode === 1 && noHost.output.includes("This host can't mount folders"), `no folder factory is refused (${noHost.output})`);

        session.filesDirectoryFactory = async ({ path }) => {
            const dir = new MemoryDirectory();
            folders.set(path, dir);
            return dir;
        };
        const mounted = await runCommand(session, `\\project files ${id} media to media`);
        assertEqual(mounted.exitCode, 0, `files mounts (${mounted.output})`);
        assertEqual(mounted.output, 'media at media: 0 files, writable by $alice', 'the mount line');
        const media = folders.get('media')!;

        const put = await runCommand(session, "PUT STRING 'hello' INTO media AT 'a.txt';");
        assertEqual(put.exitCode, 0, `PUT STRING (${put.output})`);
        assert(await waitFor(() => media.paths().includes('common/a.txt')), `a put file is written to the folder (${media.paths().join(', ')})`);
        assertEqual(await media.readText('common/a.txt'), 'hello', 'with its bytes');

        await media.writeText('common/b.txt', 'from the folder');
        let listed = '';
        for (let i = 0; i < 200 && !listed.includes('b.txt'); i++) {
            await new Promise((resolve) => setTimeout(resolve, 10));
            listed = (await runCommand(session, 'LIST FROM media;')).output;
        }
        assert(listed.includes('b.txt') && listed.includes('a.txt'), `a file written to the folder is added (${listed})`);

        const again = await runCommand(session, `\\project files ${id} media to ./media/`);
        assert(again.exitCode === 0 && again.output.startsWith('media at media: ') && again.output.endsWith('writable by $alice'),
            `the same mount again changes nothing (${again.output})`);
        assertEqual(folders.size, 1, 'and opens no new folder');
        const moved = await runCommand(session, `\\project files ${id} media to elsewhere`);
        assert(moved.exitCode === 1 && moved.output.includes("already mounted at 'media'") && moved.output.includes('stop the projection'),
            `the same name at another path is refused (${moved.output})`);
        const nested = await runCommand(session, `\\project files ${id} docs to media/docs`);
        assert(nested.exitCode === 1 && nested.output.includes("overlaps 'media'"), `a path inside a mount is refused (${nested.output})`);
        const around = await runCommand(session, `\\project files ${id} docs to data`);
        assert(around.exitCode === 1 && around.output.includes(`the target of projection ${other}`), `a path around a projection target is refused (${around.output})`);
        const badName = await runCommand(session, `\\project files ${id} 9lives to cats`);
        assert(badName.exitCode === 1 && badName.output.includes('identifier'), `a bad name is refused (${badName.output})`);
        const noSession = await runCommand(session, '\\project files 99 media to x');
        assert(noSession.exitCode === 1 && noSession.output.includes('No projection session 99'), `an unknown session is refused (${noSession.output})`);
        assert(!folders.has('elsewhere') && !folders.has('media/docs') && !folders.has('cats'), 'refused mounts open no folder');

        const pending = await runCommand(session, `\\project files ${id} docs to docs`);
        assertEqual(pending.output, 'docs at docs: pending, no FILES docs deployed yet', 'a FILES not deployed is pending');

        const status = await runCommand(session, '\\project status');
        assert(status.output.includes('local_only') && status.output.includes('waiting') && status.output.includes('mounted') && status.output.includes('pending'),
            `\\project status lists the mounts (${status.output})`);
        const otherStatus = await runCommand(session, '\\project status other_db');
        assert(!otherStatus.output.includes('local_only'), `the mounts table follows the database filter (${otherStatus.output})`);

        const stopped = await runCommand(session, `\\project stop ${id}`);
        assertEqual(stopped.output, `stopped projection ${id}; its folders (media, docs) stay as they are`, 'stop names the folders');
        assert(media.paths().includes('common/a.txt') && media.paths().includes('common/b.txt'), 'the folder keeps its files');
        const plain = await runCommand(session, `\\project stop ${other}`);
        assertEqual(plain.output, `stopped projection ${other}`, 'a session without mounts stops as before');
    } finally {
        await stopAllProjections(session);
        await workspace.close();
    }
}

function memSyncFactory(): SyncMeshFactory {
    return async (_config, runtime) => {
        const provider = new MemTransportProvider();
        const addr = `mem://sync-${runtime.identity.keyId.slice(0, 12)}`;
        const discovery = new StaticDiscovery([], []);
        const mesh = new Mesh({
            transports: [provider],
            discovery,
            authenticator: createAuthenticator({
                localKey: runtime.identity,
                signingName: SIGNING_ED25519,
                kemPrefs: [KEM_X25519_HKDF],
            }),
            localKeyId: runtime.identity.keyId,
            listenAddresses: [addr],
        });
        return {
            mesh,
            discovery,
            listenAddresses: [addr],
            discoveryNotes: ['mem'],
            closeables: [],
        };
    };
}

async function runSyncCommandTests(session: ReplSession): Promise<void> {
    const missingFactory = await runCommand(session, '\\sync start shopdb as alice');
    assert(missingFactory.exitCode === 1 && missingFactory.output.includes('No sync mesh factory'), 'sync start without factory');

    session.syncMeshFactory = memSyncFactory();

    const started = await runCommand(session, '\\sync start shopdb as alice');
    assert(started.exitCode === 0 && started.output.includes('started sync 1'), `sync start (${started.output})`);
    assert(started.output.includes('as alice'), 'sync start names the local id');

    const dup = await runCommand(session, '\\sync start shopdb as alice');
    assert(dup.exitCode === 1 && dup.output.includes('already syncing'), 'second start on the same db is refused');

    const st = await runCommand(session, '\\sync status');
    assert(st.exitCode === 0 && st.output.includes('shopdb') && st.output.includes('everyone'), 'sync status lists everyone');

    const filtered = await runCommand(session, '\\sync status shopdb');
    assert(filtered.exitCode === 0 && filtered.output.includes('shopdb'), 'sync status can filter by db');

    const listed = await runCommand(session, '\\sync peers 1');
    assert(listed.exitCode === 0 && listed.output.includes('no peers'), 'sync peers with none connected');

    const stopped = await runCommand(session, '\\sync stop 1');
    assert(stopped.exitCode === 0 && stopped.output.includes('stopped sync 1'), 'sync stop');
    const after = await runCommand(session, '\\sync status');
    assertEqual(after.output, '(no active syncs)', 'sync removed after stop');

    const reused = await runCommand(session, '\\sync start shopdb as alice');
    assert(reused.exitCode === 0 && reused.output.includes('started sync 2'), 'ids are never reused after stop');
    await runCommand(session, '\\sync stop 2');

    const shop = session.workspace.roots.list('database').find((root) => root.name === 'shopdb');
    assert(shop !== undefined, 'shopdb is a local root for fetch tests');
    const fetched = await runCommand(session, `\\sync fetch #${shop.id} as alice`);
    assert(fetched.exitCode === 0, `already-local fetch (${fetched.output})`);
    assert(fetched.output.includes('fetched'), 'fetch output mentions fetched');
    assert(fetched.output.includes('already local') || fetched.output.includes('genesis only'), 'fetch notes genesis / already local');
    assert(fetched.output.includes('\\sync start'), 'fetch points at start to share');

    const afterFetch = await runCommand(session, '\\sync status');
    assertEqual(afterFetch.output, '(no active syncs)', 'fetch does not create a sync session');

    const named = await runCommand(session, '\\sync fetch shopdb as alice');
    assert(named.exitCode === 1 && named.output.includes('full #hash'), 'fetch rejects a database name');
}

// Shared mem mesh so two REPL sessions can actually find each other. Mesh.close()
// shuts its TransportProviders, so each mesh gets a wrapper that does not close
// the shared inner provider.
class SharedPeerRegistry {
    private readonly topics = new Map<TopicId, Map<string, PeerInfo>>();

    announce(topic: TopicId, self: PeerInfo): void {
        let peers = this.topics.get(topic);
        if (peers === undefined) {
            peers = new Map();
            this.topics.set(topic, peers);
        }
        peers.set(self.keyId, self);
    }

    leave(topic: TopicId, keyId: string): void {
        this.topics.get(topic)?.delete(keyId);
    }

    list(topic: TopicId): PeerInfo[] {
        return [...(this.topics.get(topic)?.values() ?? [])];
    }
}

class NonClosingProvider implements TransportProvider {
    readonly scheme: string;
    constructor(private readonly inner: TransportProvider) {
        this.scheme = inner.scheme;
    }
    listen(address: NetworkAddress, onConnection: (transport: Transport) => void): Promise<void> {
        return this.inner.listen(address, onConnection);
    }
    connect(remote: NetworkAddress, local?: NetworkAddress): Promise<Transport> {
        return this.inner.connect(remote, local);
    }
    close(): void {}
}

function registryDiscovery(registry: SharedPeerRegistry, selfKeyId: string): PeerDiscovery {
    return {
        async *discover(topic: TopicId, schemes?: string[]): AsyncIterable<PeerInfo> {
            for (const peer of registry.list(topic)) {
                if (peer.keyId === selfKeyId) continue;
                const addresses = schemes === undefined || schemes.length === 0
                    ? peer.addresses
                    : peer.addresses.filter((addr) => schemes.some((s) => addr.startsWith(`${s}://`)));
                if (addresses.length === 0) continue;
                yield { keyId: peer.keyId, addresses };
            }
        },
        announce(topic, self) {
            registry.announce(topic, self);
            return Promise.resolve();
        },
        leave(topic, self) {
            registry.leave(topic, self);
            return Promise.resolve();
        },
    };
}

function sharedMemSyncFactory(provider: MemTransportProvider, registry: SharedPeerRegistry): SyncMeshFactory {
    return async (_config, runtime) => {
        const addr = `mem://sync-${runtime.identity.keyId.slice(0, 12)}`;
        const discovery = registryDiscovery(registry, runtime.identity.keyId);
        const mesh = new Mesh({
            transports: [new NonClosingProvider(provider)],
            discovery,
            authenticator: createAuthenticator({
                localKey: runtime.identity,
                signingName: SIGNING_ED25519,
                kemPrefs: [KEM_X25519_HKDF],
            }),
            localKeyId: runtime.identity.keyId,
            listenAddresses: [addr],
        });
        return {
            mesh,
            discovery,
            listenAddresses: [addr],
            discoveryNotes: ['mem-shared'],
            closeables: [],
        };
    };
}

async function runSyncFetchNonDefaultBackendTest(): Promise<void> {
    const provider = new MemTransportProvider();
    const registry = new SharedPeerRegistry();
    const factory = sharedMemSyncFactory(provider, registry);

    const aliceWs = await openMemWorkspace();
    const alice = new ReplSession({
        workspace: aliceWs,
        keyVault: new MemoryKeyVault(aliceWs.replica.getHashSuite()),
        syncMeshFactory: factory,
    });
    alice.enableReplDefaults();

    const bobWs = await openMemWorkspace({ backendLabel: 'rdb-web' });
    const bob = new ReplSession({
        workspace: bobWs,
        keyVault: new MemoryKeyVault(bobWs.replica.getHashSuite()),
        syncMeshFactory: factory,
    });
    bob.enableReplDefaults();

    const passphrase = async () => 'correct horse';
    try {
        const createdAlice = await runCommand(alice, '\\key create alice', undefined, { requestPassphrase: passphrase });
        assertEqual(createdAlice.exitCode, 0, 'alice key');
        await runCommand(alice, '\\author alice');

        const setup = await runCommand(alice, `
CREATE SCHEMA shop CREATORS ($me) AS (
  TABLE products (sku string PUB READONLY, name string)
);
CREATE CATALOG shop_catalog VERSION '1.0.0' AS ( TABLEGROUP shop_prod USING SCHEMA shop );
CREATE DATABASE shopdb USING CATALOG shop_catalog;
`);
        assertEqual(setup.exitCode, 0, `alice shopdb (${setup.output})`);

        const started = await runCommand(alice, '\\sync start shopdb as alice');
        assert(started.exitCode === 0, `alice sync start (${started.output})`);

        const shop = alice.workspace.roots.list('database').find((root) => root.name === 'shopdb');
        assert(shop !== undefined, 'shopdb is a local root on alice');

        const createdBob = await runCommand(bob, '\\key create bob', undefined, { requestPassphrase: passphrase });
        assertEqual(createdBob.exitCode, 0, 'bob key');

        const fetched = await runCommand(bob, `\\sync fetch #${shop.id} as bob`);
        assert(fetched.exitCode === 0, `remote fetch (${fetched.output})`);
        assert(!fetched.output.includes('No backend attached'), `must not fail on backend label (${fetched.output})`);
        assert(fetched.output.includes('fetched'), 'fetch output mentions fetched');
        assert(fetched.output.includes('genesis only'), 'fetch notes genesis only');

        const obj = await bob.workspace.replica.getObject(shop.id);
        assert(obj !== undefined, 'fetched object is present on bob');
        assertEqual(obj.getBackendLabel(), 'rdb-web', 'stored on the web-like backend');
    } finally {
        await stopAllSyncs(alice);
        await stopAllSyncs(bob);
        await aliceWs.close();
        await bobWs.close();
        provider.close();
    }
}

void main();
