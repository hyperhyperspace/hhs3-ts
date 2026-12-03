import type { KeyId } from "@hhs3/crypto";
import type { AllowSource, DatabaseSync, SyncScope } from "@hhs3/rhost";

export type SyncSessionEntry = {
    id: number;
    dbId: string;
    dbName: string;
    identityLabel: string;
    identityKeyId: KeyId;
    scope: SyncScope;
    sources: AllowSource[];
    sync: DatabaseSync;
};
