import { deployCatalogRelease, deriveRowId } from "@hhs3/rdb";
import { formatValidationFailure, ValidationRejectedError } from "@hhs3/mvt";

import { DiagnosticBag, err, ok, Result, SpannedError } from "../diagnostics.js";
import type { BoundExecutableStatement, BoundStatement } from "../bind/bind.js";
import { compileCreate } from "../compile/create.js";
import { executeLog } from "./history.js";
import { executeGetFile, executeListFiles, executePutFile } from "./files.js";
import type { LangExecutionResult, SelectLangResult } from "./result.js";

export async function execute(bound: BoundStatement): Promise<Result<LangExecutionResult>> {
    const diagnostics = new DiagnosticBag();
    try {
        if (bound.kind === 'create-database' || bound.kind === 'create-schema' || bound.kind === 'create-catalog') {
            return ok({ kind: 'create-plan', plan: await compileCreate(bound) });
        }
        return ok(await executeRuntime(bound));
    } catch (e) {
        if (e instanceof ValidationRejectedError) {
            diagnostics.add('VALIDATION_REJECTED', formatValidationFailure(e.why), bound.ast.span);
            return err(diagnostics.all());
        }
        if (e instanceof SpannedError) {
            diagnostics.add(e.code, e.message, e.span);
            return err(diagnostics.all());
        }
        diagnostics.add('EXECUTION_FAILED', e instanceof Error ? e.message : String(e), bound.ast.span);
        return err(diagnostics.all());
    }
}

async function executeRuntime(bound: BoundExecutableStatement): Promise<LangExecutionResult> {
    switch (bound.kind) {
        case 'import-schema':
            return {
                kind: 'import-schema',
                name: bound.name,
                versions: bound.versions,
                schemaId: bound.schemaId,
                at: bound.at,
            };
        case 'alter-catalog': {
            const published = await bound.catalog.catalog.publishRelease(bound.spec, bound.author, bound.at);
            return {
                kind: 'alter-catalog',
                catalog: bound.catalog.id,
                version: bound.spec.version,
                release: published.release,
                ...(published.declare !== undefined ? { declare: published.declare } : {}),
            };
        }
        case 'update-catalog': {
            const update = await deployCatalogRelease(bound.database.db, {
                release: bound.release,
                params: bound.params,
                ...(bound.note !== undefined ? { note: bound.note } : {}),
                ...(bound.author !== undefined ? { author: bound.author } : {}),
            });
            return { kind: 'update-catalog', catalog: bound.catalog.id, database: bound.database.id, release: bound.release, update };
        }
        case 'use-database':
            return { kind: 'use-database', database: bound.database.id };
        case 'alter-schema': {
            if (bound.schema.schema === undefined) throw new Error('ALTER SCHEMA target is not loaded');
            const entryHash = await bound.schema.schema.updateSchema(bound.rules, bound.author, {
                ...(bound.version !== undefined ? { version: bound.version } : {}),
                ...(bound.params !== undefined ? { params: bound.params } : {}),
                ...(bound.note !== undefined ? { note: bound.note } : {}),
                ...(bound.fork !== undefined ? { name: bound.fork } : {}),
                ...(bound.base !== undefined ? { base: bound.base } : {}),
                at: bound.at,
            });
            return { kind: 'alter-schema', entryHash, schema: bound.schema.id, rules: bound.rules.length };
        }
        case 'update-ref': {
            if (bound.group.group === undefined) throw new Error('UPDATE REF target group is not loaded');
            const entryHash = await bound.group.group.observe(bound.ref, bound.version, bound.author, bound.at);
            return { kind: 'update-ref', entryHash, group: bound.group.id, ref: bound.ref };
        }
        case 'insert': {
            const entryHash = await bound.table.table.insert(bound.uuid, bound.values, bound.author, bound.at);
            return {
                kind: 'insert',
                entryHash,
                table: `${bound.table.groupId}.${bound.table.tableName}`,
                rowId: deriveRowId(bound.uuid, bound.author?.keyId),
                uuid: bound.uuid,
            };
        }
        case 'update': {
            const entryHash = await bound.table.table.update(bound.rowId, bound.values, bound.author, bound.at);
            return { kind: 'update', entryHash, table: `${bound.table.groupId}.${bound.table.tableName}`, rowId: bound.rowId };
        }
        case 'delete': {
            const entryHash = await bound.table.table.delete(bound.rowId, bound.author, bound.at);
            return { kind: 'delete', entryHash, table: `${bound.table.groupId}.${bound.table.tableName}`, rowId: bound.rowId };
        }
        case 'bundle': {
            if (bound.group.group === undefined) throw new Error('BUNDLE target group is not loaded');
            const entryHash = await bound.group.group.bundle(bound.writes, bound.author, bound.at);
            return { kind: 'bundle', entryHash, group: bound.group.id, writes: bound.writes.length };
        }
        case 'set-view': {
            return bound.from === undefined
                ? { kind: 'set-view', at: bound.at }
                : { kind: 'set-view', at: bound.at, from: bound.from };
        }
        case 'select': {
            const view = await bound.table.table.getView(bound.at, bound.from);
            const result: SelectLangResult = {
                kind: 'select',
                table: `${bound.table.groupId}.${bound.table.tableName}`,
                query: bound.query,
                rows: await view.query(bound.query),
            };
            if (bound.ast.projection === '*') {
                result.columns = await view.getColumns();
            }
            // Identity columns for type-driven REPL display.
            try {
                const schemaView = (await bound.table.group.getView(bound.at, bound.from)).getSchemaView();
                const tableName = bound.table.tableName;
                const identityColumns: string[] = [];
                const def = schemaView.getTable(tableName);
                if (def !== undefined) {
                    for (const [col, colDef] of Object.entries(def.columns)) {
                        if (colDef.type === 'identity') identityColumns.push(col);
                    }
                }
                const provider = schemaView.getIdProvider(tableName);
                if (provider !== undefined) identityColumns.push(provider.keyIdColumn);
                if (identityColumns.length > 0) result.identityColumns = identityColumns;
            } catch {
                // Schema unavailable: formatter falls back without type context.
            }
            return result;
        }
        case 'log':
            return executeLog(bound);
        case 'put-file':
            return executePutFile(bound);
        case 'get-file':
            return executeGetFile(bound);
        case 'list-files':
            return executeListFiles(bound);
    }
}
