import { PostgresDialect } from "kysely";
import { Client, DatabaseError } from "pg";
import Cursor from "pg-cursor";
import { errorFromUnknown } from "../../runtime/errors.js";
import { TransactionAborted, TransactionCommitFailed, TransactionConflict, TransactionOutcomeUnknown } from "../../runtime/transaction.js";
import { makeTransactionEndpoint as makeCommonEndpoint } from "../transaction.js";
// Ordered from the weakest guarantee to the strictest.
const levels = [
    "ReadCommitted",
    "RepeatableRead",
    "Serializable"
];
const levelSQL = {
    ReadCommitted: "READ COMMITTED",
    RepeatableRead: "REPEATABLE READ",
    Serializable: "SERIALIZABLE"
};
/** How long an interrupted statement may take to stop before its connection is closed. */
const CANCEL_TIMEOUT_MS = 5000;
function checkLevel(level) {
    if (level !== undefined && !levels.includes(level)) {
        throw new Error(`unknown isolation level ${level}`);
    }
}
function beginSQL(options) {
    checkLevel(options.isolationLevel);
    const level = options.isolationLevel === undefined
        ? ""
        : ` ISOLATION LEVEL ${levelSQL[options.isolationLevel]}`;
    return `BEGIN${level}${options.readOnly ? " READ ONLY" : ""}`;
}
/** The state of an answer of the server; undefined when it gave none. */
function sqlState(value) {
    for (let error = value; error instanceof Error; error = error.cause) {
        if (error instanceof DatabaseError)
            return error.code;
    }
    return undefined;
}
/** No answer, a connection failure or a server that is shutting down. */
function isConnectionLost(state) {
    return state === undefined || state.startsWith("08") || state.startsWith("57P");
}
function isConflict(state) {
    return state === "40001" || state === "40P01"; // serialization failure, deadlock
}
function commitError(transaction, error) {
    const state = sqlState(error);
    if (isConflict(state))
        return new TransactionConflict(transaction, error);
    if (isConnectionLost(state) || state === "40003") {
        // 40003: the server itself does not know the completion.
        return new TransactionOutcomeUnknown(transaction, error);
    }
    return new TransactionCommitFailed(transaction, error);
}
export class PostgreSQLTransaction {
    transaction;
    db;
    client;
    connection;
    operationTimeoutMs;
    #released = false;
    #lost;
    #onLost = (error) => {
        this.#lost ??= error;
    };
    constructor(transaction, 
    /** Compiles queries; it does not execute them here. */
    db, client, connection, operationTimeoutMs) {
        this.transaction = transaction;
        this.db = db;
        this.client = client;
        this.connection = connection;
        this.operationTimeoutMs = operationTimeoutMs;
        client.on("error", this.#onLost);
    }
    /** Keeps native work and its cancellation inside the operation. */
    async run(context, execute) {
        const signal = context.signal();
        signal.throwIfAborted();
        let cancellation;
        let timer;
        const abort = () => {
            timer = setTimeout(() => {
                this.#discard();
            }, CANCEL_TIMEOUT_MS);
            // The control client of the dialect works outside the pool. Kysely fails
            // here when the statement has just ended; the result is then already known.
            cancellation = this.connection
                .cancelQuery?.(() => Promise.reject(new Error("no control client")))
                .catch(() => undefined);
        };
        signal.addEventListener("abort", abort, { once: true });
        try {
            return await execute(this.connection);
        }
        catch (error) {
            signal.throwIfAborted();
            throw error;
        }
        finally {
            signal.removeEventListener("abort", abort);
            await cancellation;
            clearTimeout(timer);
        }
    }
    async operationError(cause) {
        const error = isConflict(sqlState(cause))
            ? new TransactionConflict(this.transaction, cause)
            : cause;
        if (this.#closed())
            return { error, usable: false };
        // The driver reports a failure before the state that follows it, so ask.
        try {
            await this.control("SELECT 1", AbortSignal.timeout(CANCEL_TIMEOUT_MS));
        }
        catch {
            return { error, usable: false };
        }
        return { error, usable: this.client.getTransactionStatus() === "T" };
    }
    async commit(signal) {
        if (this.#closed()) {
            this.#discard();
            throw new TransactionAborted(this.transaction, new Error("the connection was closed before the commit", { cause: this.#lost }));
        }
        if (!this.#open()) {
            this.#discard();
            throw new TransactionOutcomeUnknown(this.transaction, new Error("an operation ended the transaction with its own SQL"));
        }
        let command;
        try {
            ({ command } = await this.control("COMMIT", signal));
        }
        catch (cause) {
            const error = commitError(this.transaction, cause);
            // Only an answer of the server proves that the connection can be reused.
            if (error instanceof TransactionOutcomeUnknown)
                this.#discard();
            else
                this.#release();
            throw error;
        }
        this.#release();
        if (command !== "COMMIT") {
            // PostgreSQL answers COMMIT of a failed transaction with a silent rollback.
            throw new TransactionAborted(this.transaction, new Error("the transaction had failed before the commit"));
        }
    }
    async rollback(signal) {
        if (this.#closed()) {
            this.#discard();
            return;
        }
        if (this.#open())
            await this.control("ROLLBACK", signal);
        this.#release();
    }
    /** Runs SQL of this module. The end of the signal closes the connection. */
    async control(sql, signal) {
        const abort = () => {
            this.#discard();
        };
        signal.throwIfAborted();
        signal.addEventListener("abort", abort, { once: true });
        try {
            return await this.client.query(sql);
        }
        catch (error) {
            if (isConnectionLost(sqlState(error)))
                this.#discard();
            if (signal.aborted)
                throw errorFromUnknown(signal.reason);
            throw error;
        }
        finally {
            signal.removeEventListener("abort", abort);
        }
    }
    /** Closes the connection; the server rolls back what is still open on it. */
    #discard() {
        this.#release(true);
    }
    #release(destroy = false) {
        if (this.#released)
            return;
        this.#released = true;
        this.client.off("error", this.#onLost);
        this.client.release(destroy);
    }
    #closed() {
        return this.#released || this.#lost !== undefined;
    }
    #open() {
        const status = this.client.getTransactionStatus();
        return status === "T" || status === "E";
    }
}
/** Waits for a connection until the signal ends. A late one goes back to the pool by itself. */
async function acquire(pool, signal) {
    signal.throwIfAborted();
    const result = Promise.withResolvers();
    const abort = () => {
        result.reject(errorFromUnknown(signal.reason));
    };
    signal.addEventListener("abort", abort, { once: true });
    pool.connect().then((client) => {
        if (signal.aborted)
            client.release();
        else
            result.resolve(client);
    }, (error) => {
        result.reject(errorFromUnknown(error));
    });
    try {
        return await result.promise;
    }
    finally {
        signal.removeEventListener("abort", abort);
    }
}
/** The connection of Kysely over one checked out client, which stays ours. */
async function connectionOf(pool, client) {
    const driver = new PostgresDialect({
        pool: {
            options: pool.options,
            connect: () => Promise.resolve(client),
            end: () => Promise.resolve()
        },
        cursor: Cursor,
        controlClient: Client
    }).createDriver();
    await driver.init();
    const connection = await driver.acquireConnection();
    await connection.collectSessionInfo?.();
    return connection;
}
class Store {
    connector;
    constructor(connector) {
        this.connector = connector;
    }
    get identity() {
        return this.connector.db;
    }
    /** An outer call without a level counts as Read Committed, the default of PostgreSQL. */
    checkJoin(outer, inner) {
        checkLevel(inner.isolationLevel);
        if (inner.isolationLevel === undefined)
            return;
        const current = outer.isolationLevel ?? "ReadCommitted";
        if (levels.indexOf(inner.isolationLevel) > levels.indexOf(current)) {
            throw new Error(`isolation level ${inner.isolationLevel} is stricter than ${current} of the enclosing transaction`);
        }
    }
    async begin(signal, name, options) {
        const { pool, operationTimeoutMs } = this.connector;
        const db = this.connector.db;
        const sql = beginSQL(options);
        for (let attempt = 0;; attempt += 1) {
            const client = await acquire(pool, signal);
            let transaction;
            try {
                const connection = await connectionOf(pool, client);
                transaction = new PostgreSQLTransaction(name, db, client, connection, operationTimeoutMs);
            }
            catch (error) {
                client.release(true);
                throw error;
            }
            try {
                await transaction.control(sql, signal);
                return transaction;
            }
            catch (error) {
                await transaction.rollback(signal).catch(() => undefined);
                // A pooled connection may be stale. Nothing has been executed yet, so
                // another one can be taken.
                if (signal.aborted || !isConnectionLost(sqlState(error)) || attempt === 2)
                    throw error;
            }
        }
    }
}
/**
 * Binds a Transaction to the pool of its connector. The operation timeout of
 * the connector applies to each operation, not to the whole call; return a
 * bounded context from beginRequest for that.
 */
export function makeTransactionEndpoint(stream, connector, handler) {
    const options = (config) => ({
        isolationLevel: config.isolationLevel,
        readOnly: config.readOnly ?? false
    });
    return makeCommonEndpoint(stream, new Store(connector), options, handler);
}
//# sourceMappingURL=transaction.js.map