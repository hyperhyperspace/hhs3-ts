import { HASH_SHA256, createBasicCrypto } from "@hhs3/crypto";
import { SqliteDagDb } from "@hhs3/dag_sqlite";
import { Payload, RObject } from "@hhs3/mvt";
import type { CreatePlan } from "@hhs3/rdb_lang";
import {
    RdbWorkspace,
    payloadName,
} from "@hhs3/rdb_runtime";

export type WorkspaceOpenOptions = {
    path: string;
    backendLabel?: string;
};

export class Workspace {
    readonly path: string;
    readonly backendLabel: string;
    readonly replica: RdbWorkspace['replica'];
    readonly backend: SqliteDagDb;
    readonly roots: RdbWorkspace['roots'];

    private readonly inner: RdbWorkspace;

    private constructor(path: string, inner: RdbWorkspace, backend: SqliteDagDb) {
        this.path = path;
        this.inner = inner;
        this.backendLabel = inner.backendLabel;
        this.replica = inner.replica;
        this.backend = backend;
        this.roots = inner.roots;
    }

    static async open(options: WorkspaceOpenOptions): Promise<Workspace> {
        const crypto = createBasicCrypto();
        const hashSuite = crypto.hash(HASH_SHA256);
        const backend = await SqliteDagDb.open(options.path, { hashSuite });
        const inner = await RdbWorkspace.open({ backend, backendLabel: options.backendLabel ?? 'default', hashSuite });
        return new Workspace(options.path, inner, backend);
    }

    async createRoot(plan: CreatePlan): Promise<RObject> {
        return this.inner.createRoot(plan);
    }

    async close(): Promise<void> {
        await this.inner.close();
    }
}

export { payloadName };
