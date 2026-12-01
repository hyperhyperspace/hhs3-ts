// One call to open a host's projection from a tab of the same browser profile
// (projection-api-cohesion, Design 5): an IndexedDB target over the
// projection's database, whose BroadcastChannel carries the host's commits, a
// query engine, and the client. The engine is the query source, and
// source.openWriter() the writer.

import { QueryEngine } from "@hyper-hyper-space/hhs3_rdb_adapter";
import { IdbTarget } from "@hyper-hyper-space/hhs3_rdb_adapter_idb";
import { browserProjectionDatabase, type RhostClient } from "@hyper-hyper-space/hhs3_rhost_client";

import { openClient, openIfPresent } from "./client.js";

export type ProjectionClient = {
    // The query source, with openWriter when the target can write.
    readonly source: QueryEngine;
    readonly client: RhostClient;
    // Closes the engine, the client and the target. Calling it again does
    // nothing.
    close(): Promise<void>;
};

// Opens the projection of `host` in app `appName`. Before the host's first
// start there is no projection database: it throws, and leaves none behind.
export async function openProjection(appName: string, host: string): Promise<ProjectionClient> {
    const factory = globalThis.indexedDB;
    if (factory === undefined) throw new Error('no IndexedDB in this environment');
    const name = browserProjectionDatabase(appName, host);
    // IdbTarget.open would create a database that isn't there.
    const probe = await openIfPresent(factory, name);
    if (probe === undefined) throw new Error(`host '${host}' has no projection yet; start it once`);
    probe.close();
    // Capture is set up in the database already, by the host: a target
    // captures with the flag or without it, and the flag says so.
    const target = await IdbTarget.open(name, { captureChanges: true });
    let client: RhostClient | undefined;
    try {
        client = openClient(appName, host);
        // Its commit listener opens the target's channel to the host.
        const source = new QueryEngine(target);
        const opened = client;
        let closing: Promise<void> | undefined;
        return {
            source,
            client: opened,
            close: () => closing ??= (async () => {
                source.close();
                await opened.close();
                target.close();
            })(),
        };
    } catch (error) {
        await client?.close();
        target.close();
        throw error;
    }
}
