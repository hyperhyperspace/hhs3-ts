// One call to open a host's projection from another process on this machine
// (projection-api-cohesion, Design 5): the projection's SQLite file, a target
// over it that hears the host's commits, a query engine, and the client, all
// on one database handle. The engine is the query source, and
// source.openWriter() the writer.

import { basename, resolve } from "node:path";
import Database from "better-sqlite3";
import { QueryEngine, type TargetCommitEvent } from "@hyper-hyper-space/hhs3_rdb_adapter";
import { SqliteTarget } from "@hyper-hyper-space/hhs3_rdb_adapter_sqlite";
import type { RhostClient } from "@hyper-hyper-space/hhs3_rhost_client";

import { openClient, projectionPath, type NodeRhostClient } from "./client.js";

export type ProjectionClient = {
    // The query source, with openWriter when the target can write.
    readonly source: QueryEngine;
    readonly client: RhostClient;
    // Stops the watch of the host's commits, then closes the engine, the
    // client and the database handle. Calling it again does nothing.
    close(): Promise<void>;
};

// Opens the projection of the host in `hostDir`. Before the host's first
// start there is no projection: it throws, and creates no file.
export function openProjection(hostDir: string): ProjectionClient {
    const path = projectionPath(hostDir);
    let db: Database.Database;
    try {
        db = new Database(path, { fileMustExist: true });
    } catch {
        throw new Error(`host '${basename(resolve(hostDir))}' has no projection yet; start it once`);
    }
    db.pragma('busy_timeout = 5000');
    // Capture is set up in the database already, by the host: a handle
    // captures with the flag or without it, and the flag says so.
    const target = new SqliteTarget(db, { captureChanges: true, dbPath: path });
    let client: NodeRhostClient | undefined;
    let source: QueryEngine | undefined;
    let stopCommits: (() => void) | undefined;
    try {
        client = openClient(hostDir, { db });
        source = new QueryEngine(target);
        // The host's applies and settles, which this handle doesn't make. The
        // watch starts with a reconnect, which runs the engine's catch-up.
        const local = target;
        stopCommits = client.watchCommits((commit) => { local.notifyExternalCommit(commit as TargetCommitEvent); });
    } catch (error) {
        stopCommits?.();
        source?.close();
        void client?.close();
        target.close();
        throw error;
    }
    const opened = { source, client };
    let closing: Promise<void> | undefined;
    return {
        source: opened.source,
        client: opened.client,
        close: () => closing ??= (async () => {
            stopCommits?.();
            opened.source.close();
            await opened.client.close();
            target.close();
        })(),
    };
}
