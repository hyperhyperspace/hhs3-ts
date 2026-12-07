export {
    allowIsEveryone,
    closeBuiltMesh,
    columnLookup,
    createAllowAuthorizer,
    fetchDatabase,
    formatAllow,
    formatAllowSource,
    parseAllowSource,
    validateAllowWhere,
    startDatabaseSync,
    validateAllowSources,
    type AllowBootstrap,
    type AllowFrontier,
    type AllowOptions,
    type AllowSource,
    type BuiltSyncMesh,
    type ColumnLookup,
    type ColumnSource,
    type DatabaseSync,
    type FetchDatabaseOptions,
    type ListedAt,
    type StartDatabaseSyncOptions,
    type SyncCloseable,
    type SyncMeshFactory,
    type SyncPeer,
    type SyncScope,
    type MeshRuntime,
} from "./sync.js";
export { openProjection, type OpenProjectionOptions, type OpenedProjection } from "./projection.js";
export {
    ConfigError,
    checkPassphraseSource,
    effectiveConfig,
    listenPort,
    mergeMeshConfig,
    parseAppConfig,
    parseHostRecord,
    type AppConfig,
    type AutoDeploy,
    type EffectiveConfig,
    type FilesMountConfig,
    type HostKeyConfig,
    type HostRecord,
    type ParamsConfig,
    type ProjectionConfig,
    type MeshConfig,
    type ScopedMeshConfig,
} from "./config.js";
export { ShippedReleaseError, adoptionRangeFor, majorOf, shippedReleases } from "./releases.js";
export { ParamError, parseParamText, resolveParams } from "./params.js";
export type { HostPlatform, HostStore } from "./platform.js";
// What a start refuses with when a projection target can't be rebuilt without
// losing something (StartOptions.forceRebuild), from rdb_adapter.
export { OutdatedProjectionError, TARGET_FORMAT, type TargetFormatInfo } from "@hhs3/rdb_adapter";
export {
    DEFAULT_HOST,
    Host,
    Rhost,
    formatReleases,
    type CreateOptions,
    type DeployOptions,
    type DeployReport,
    type HostSetup,
    type HostStatus,
    type ParamNeeds,
    type RhostOptions,
    type ShippedInfo,
    type StartOptions,
    type StartResult,
    type UpdateReport,
} from "./host.js";
export { inProcessClient, toClientEvent } from "./client.js";
export { serveClient, type Connection } from "./serve.js";
