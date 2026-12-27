import { makeEndpointConsumer, makeStatementConsumer } from "../index.js";
import { errorFromUnknown } from "../../runtime/errors.js";
import { PostgreSQLTransaction } from "./transaction.js";
/** Keep native work and its cancellation inside the request lifetime.
 * Kysely's high-level signal option may release in the background after abort.
 * Here provideConnection owns release and we await both execution and cancellation
 * before returning, so EndRequest cannot race a still-running cursor.
 */
async function withConnection(context, db, execute) {
    const signal = context.signal();
    signal.throwIfAborted();
    const executor = db.getExecutor();
    // Deliberately do not pass AbortableOperationOptions here: Kysely 0.29.9
    // returns on abort while the statement is still running, and Query must finish
    // cleanup before endRequest. Only the wait for a connection ends with the
    // signal: a late one goes back to the pool without having been used.
    const waiting = Promise.withResolvers();
    let acquired = false;
    const giveUp = () => {
        if (!acquired)
            waiting.reject(errorFromUnknown(signal.reason));
    };
    const work = executor.provideConnection(async (connection) => {
        acquired = true;
        signal.throwIfAborted();
        await connection.collectSessionInfo?.();
        signal.throwIfAborted();
        let cancellation;
        const abort = () => {
            // PostgresDialect uses its official controlClient, outside the busy pool.
            // The fallback is part of the public Kysely connection contract.
            cancellation ??=
                connection.cancelQuery?.((run) => executor.provideConnection(run)) ?? Promise.resolve();
            // Observe immediately; the original promise is still awaited in finally.
            void cancellation.catch(() => undefined);
        };
        signal.addEventListener("abort", abort, { once: true });
        try {
            signal.throwIfAborted();
            const result = await execute(connection);
            signal.throwIfAborted();
            return result;
        }
        catch (error) {
            signal.throwIfAborted();
            throw error;
        }
        finally {
            signal.removeEventListener("abort", abort);
            if (cancellation !== undefined)
                await cancellation;
        }
    });
    signal.addEventListener("abort", giveUp, { once: true });
    try {
        return await Promise.race([work, waiting.promise]);
    }
    finally {
        signal.removeEventListener("abort", giveUp);
    }
}
async function readRows(run, handler, fetchSize, db, context, sc, state, value) {
    const query = await handler.buildQuery(context, sc, state, value, db);
    await run(async (connection) => {
        for await (const result of connection.streamQuery(query, fetchSize)) {
            for (const row of result.rows) {
                context.signal().throwIfAborted();
                await handler.handleRow(context, sc, state, row);
            }
        }
    });
}
async function executeOnce(run, handler, db, context, sc, state, value) {
    const query = await handler.buildQuery(context, sc, state, value, db);
    // Alone, native autocommit finishes before application mapping. No write replay.
    const result = await run((connection) => connection.executeQuery(query));
    await handler.handleResult(context, sc, state, result);
}
function checkFetchSize(fetchSize) {
    if (!Number.isSafeInteger(fetchSize) || fetchSize <= 0)
        throw new Error("Query fetchSize must be a positive integer");
}
/** A Statement selects its transaction at run time, so the store is checked here. */
function requirePostgreSQL(native) {
    if (!(native instanceof PostgreSQLTransaction))
        throw new Error("a PostgreSQL Statement runs only inside a PostgreSQL Transaction");
    return native;
}
/** Inside a transaction of the same connector the Query runs on its connection. */
export function makeRowsEndpointConsumer(stream, db, handler, fetchSize = 256, options = {}) {
    checkFetchSize(fetchSize);
    return makeEndpointConsumer(stream, handler, (context, ...rest) => readRows((execute) => withConnection(context, db, execute), handler, fetchSize, db, context, ...rest), options, {
        store: db,
        execute: (native, context, ...rest) => readRows((execute) => requirePostgreSQL(native).run(context, execute), handler, fetchSize, db, context, ...rest)
    });
}
/** Inside a transaction of the same connector the Query runs on its connection. */
export function makeExecuteEndpointConsumer(stream, db, handler, options = {}) {
    return makeEndpointConsumer(stream, handler, (context, ...rest) => executeOnce((execute) => withConnection(context, db, execute), handler, db, context, ...rest), options, {
        store: db,
        execute: (native, context, ...rest) => executeOnce((execute) => requirePostgreSQL(native).run(context, execute), handler, db, context, ...rest)
    });
}
/**
 * Reads rows on the connection of the current transaction. All rows are read
 * before the first result is emitted, so a selection inside a transaction is
 * held in memory.
 */
export function makeRowsStatement(stream, handler, fetchSize = 256) {
    checkFetchSize(fetchSize);
    return makeStatementConsumer(stream, handler, (native, context, ...rest) => {
        const transaction = requirePostgreSQL(native);
        const db = transaction.db;
        return readRows((execute) => transaction.run(context, execute), handler, fetchSize, db, context, ...rest);
    });
}
/** Executes once on the connection of the current transaction. */
export function makeExecuteStatement(stream, handler) {
    return makeStatementConsumer(stream, handler, (native, context, ...rest) => {
        const transaction = requirePostgreSQL(native);
        const db = transaction.db;
        return executeOnce((execute) => transaction.run(context, execute), handler, db, context, ...rest);
    });
}
export { Connector, makeConnector } from "./connector.js";
export { makeTransactionEndpoint } from "./transaction.js";
//# sourceMappingURL=index.js.map