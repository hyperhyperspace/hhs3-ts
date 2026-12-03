import Database from "better-sqlite3";
import { SqlConnection, SqlRow } from "@hyper-hyper-space/hhs3_dag_sql";
import { LruMap } from "@hyper-hyper-space/hhs3_util";

// How many prepared statements a connection keeps. The texts dag_sql sends are
// a fixed set of a few dozen, so the limit is only reached by a caller that
// sends texts of its own through the connection.
const STATEMENT_LIMIT = 1024;

export type SqliteHandle = {
    conn: SqlConnection;
    close(): void;
};

export function openSqliteConnection(path: string): SqliteHandle {
    const db = new Database(path);
    db.pragma('journal_mode = WAL');
    db.pragma('busy_timeout = 5000');

    let transactionQueue: Promise<unknown> = Promise.resolve();

    // Each SQL text is prepared once and the statement reused. This saves the
    // parse, and it bounds memory: better-sqlite3 13 frees a statement nobody
    // references only after control returns to the event loop
    // (WiseLibs/better-sqlite3#1535), and a transaction's queries all resolve
    // without returning to it, so a statement per query would pile up until
    // the transaction ended. A statement is shared by everyone who sends its
    // text, so nothing here may change one (bind, pluck, raw, expand,
    // safeIntegers) or leave one running (iterate).
    const statements = new LruMap<string, Database.Statement>(STATEMENT_LIMIT);

    const prepared = (sql: string): Database.Statement => {
        let statement = statements.get(sql);
        if (statement === undefined) {
            statement = db.prepare(sql);
            statements.set(sql, statement);
        }
        return statement;
    };

    async function runTransaction<T>(fn: (conn: SqlConnection) => Promise<T>): Promise<T> {
        let began = false;
        try {
            db.exec("BEGIN IMMEDIATE");
            began = true;
            const result = await fn(makeConn());
            db.exec("COMMIT");
            began = false;
            return result;
        } catch (e) {
            if (began) {
                try { db.exec("ROLLBACK"); } catch (_rollbackError) { /* ignore rollback failure */ }
            }
            throw e;
        }
    }

    function makeConn(): SqlConnection {
        return {
            query(sql: string, params: unknown[] = []): Promise<SqlRow[]> {
                return Promise.resolve(prepared(sql).all(...params) as SqlRow[]);
            },
            execute(sql: string, params: unknown[] = []): Promise<number> {
                return Promise.resolve(prepared(sql).run(...params).changes);
            },
            transaction<T>(fn: (conn: SqlConnection) => Promise<T>): Promise<T> {
                const run = transactionQueue.then(() => runTransaction(fn));
                transactionQueue = run.catch(() => undefined);
                return run;
            }
        };
    }

    return { conn: makeConn(), close: () => db.close() };
}
