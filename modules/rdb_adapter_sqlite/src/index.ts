// rdb_adapter_sqlite: the SQLite-backed MaterializationTarget for the
// engine-neutral rdb_adapter. The only engine-specific artifact is
// SqliteTarget; the vocabulary, planners, and orchestrator live in
// @hhs3/rdb_adapter.

export * from "./sqlite_target.js";
