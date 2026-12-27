import { type DatabaseConnection, type Kysely, PostgresDialect } from "kysely";
import { Client, DatabaseError, type Pool, type PoolClient, type QueryResult } from "pg";
import Cursor from "pg-cursor";

import type { QueryEndpointConfig, TransactionIsolationLevel } from "../../runtime/config/types.js";
import type { MessageContext } from "../../runtime/context.js";
import { errorFromUnknown } from "../../runtime/errors.js";
import {
  TransactionAborted,
  TransactionCommitFailed,
  TransactionConflict,
  TransactionOutcomeUnknown,
  type TransactionEndpoint,
  type TransactionError,
  type TypedTransaction
} from "../../runtime/transaction.js";
import {
  makeTransactionEndpoint as makeCommonEndpoint,
  type NativeTransaction,
  type TransactionHandler as CommonTransactionHandler,
  type TransactionStore
} from "../transaction.js";
import type { Connector } from "./connector.js";

/** Read from the endpoint for every call; beginRequest may change them. */
export interface TransactionOptions {
  /** No level keeps the default of the database. */
  isolationLevel?: TransactionIsolationLevel | undefined;
  readOnly: boolean;
}

/** The endpoint function of a Transaction node. */
export type TransactionHandler<HandlerState, T> = CommonTransactionHandler<
  HandlerState,
  T,
  TransactionOptions
>;

// Ordered from the weakest guarantee to the strictest.
const levels: readonly TransactionIsolationLevel[] = [
  "ReadCommitted",
  "RepeatableRead",
  "Serializable"
];
const levelSQL: Readonly<Record<TransactionIsolationLevel, string>> = {
  ReadCommitted: "READ COMMITTED",
  RepeatableRead: "REPEATABLE READ",
  Serializable: "SERIALIZABLE"
};
/** How long an interrupted statement may take to stop before its connection is closed. */
const CANCEL_TIMEOUT_MS = 5000;

function checkLevel(level: TransactionIsolationLevel | undefined): void {
  if (level !== undefined && !levels.includes(level)) {
    throw new Error(`unknown isolation level ${level}`);
  }
}

function beginSQL(options: TransactionOptions): string {
  checkLevel(options.isolationLevel);
  const level =
    options.isolationLevel === undefined
      ? ""
      : ` ISOLATION LEVEL ${levelSQL[options.isolationLevel]}`;
  return `BEGIN${level}${options.readOnly ? " READ ONLY" : ""}`;
}

/** The state of an answer of the server; undefined when it gave none. */
function sqlState(value: unknown): string | undefined {
  for (let error = value; error instanceof Error; error = error.cause) {
    if (error instanceof DatabaseError) return error.code;
  }
  return undefined;
}

/** No answer, a connection failure or a server that is shutting down. */
function isConnectionLost(state: string | undefined): boolean {
  return state === undefined || state.startsWith("08") || state.startsWith("57P");
}

function isConflict(state: string | undefined): boolean {
  return state === "40001" || state === "40P01"; // serialization failure, deadlock
}

function commitError(transaction: string, error: unknown): TransactionError {
  const state = sqlState(error);
  if (isConflict(state)) return new TransactionConflict(transaction, error);
  if (isConnectionLost(state) || state === "40003") {
    // 40003: the server itself does not know the completion.
    return new TransactionOutcomeUnknown(transaction, error);
  }
  return new TransactionCommitFailed(transaction, error);
}

export class PostgreSQLTransaction implements NativeTransaction {
  #released = false;
  #lost: Error | undefined;
  readonly #onLost = (error: Error): void => {
    this.#lost ??= error;
  };

  public constructor(
    private readonly transaction: string,
    /** Compiles queries; it does not execute them here. */
    public readonly db: Kysely<unknown>,
    private readonly client: PoolClient,
    private readonly connection: DatabaseConnection,
    public readonly operationTimeoutMs: number
  ) {
    client.on("error", this.#onLost);
  }

  /** Keeps native work and its cancellation inside the operation. */
  public async run<Result>(
    context: MessageContext,
    execute: (connection: DatabaseConnection) => Promise<Result>
  ): Promise<Result> {
    const signal = context.signal();
    signal.throwIfAborted();
    let cancellation: Promise<void> | undefined;
    let timer: NodeJS.Timeout | undefined;
    const abort = (): void => {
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
    } catch (error: unknown) {
      signal.throwIfAborted();
      throw error;
    } finally {
      signal.removeEventListener("abort", abort);
      await cancellation;
      clearTimeout(timer);
    }
  }

  public async operationError(
    cause: Error
  ): Promise<{ readonly error: Error; readonly usable: boolean }> {
    const error = isConflict(sqlState(cause))
      ? new TransactionConflict(this.transaction, cause)
      : cause;
    if (this.#closed()) return { error, usable: false };
    // The driver reports a failure before the state that follows it, so ask.
    try {
      await this.control("SELECT 1", AbortSignal.timeout(CANCEL_TIMEOUT_MS));
    } catch {
      return { error, usable: false };
    }
    return { error, usable: this.client.getTransactionStatus() === "T" };
  }

  public async commit(signal: AbortSignal): Promise<void> {
    if (this.#closed()) {
      this.#discard();
      throw new TransactionAborted(
        this.transaction,
        new Error("the connection was closed before the commit", { cause: this.#lost })
      );
    }
    if (!this.#open()) {
      this.#discard();
      throw new TransactionOutcomeUnknown(
        this.transaction,
        new Error("an operation ended the transaction with its own SQL")
      );
    }
    let command: string;
    try {
      ({ command } = await this.control("COMMIT", signal));
    } catch (cause: unknown) {
      const error = commitError(this.transaction, cause);
      // Only an answer of the server proves that the connection can be reused.
      if (error instanceof TransactionOutcomeUnknown) this.#discard();
      else this.#release();
      throw error;
    }
    this.#release();
    if (command !== "COMMIT") {
      // PostgreSQL answers COMMIT of a failed transaction with a silent rollback.
      throw new TransactionAborted(
        this.transaction,
        new Error("the transaction had failed before the commit")
      );
    }
  }

  public async rollback(signal: AbortSignal): Promise<void> {
    if (this.#closed()) {
      this.#discard();
      return;
    }
    if (this.#open()) await this.control("ROLLBACK", signal);
    this.#release();
  }

  /** Runs SQL of this module. The end of the signal closes the connection. */
  public async control(sql: string, signal: AbortSignal): Promise<QueryResult> {
    const abort = (): void => {
      this.#discard();
    };
    signal.throwIfAborted();
    signal.addEventListener("abort", abort, { once: true });
    try {
      return await this.client.query(sql);
    } catch (error: unknown) {
      if (isConnectionLost(sqlState(error))) this.#discard();
      if (signal.aborted) throw errorFromUnknown(signal.reason);
      throw error;
    } finally {
      signal.removeEventListener("abort", abort);
    }
  }

  /** Closes the connection; the server rolls back what is still open on it. */
  #discard(): void {
    this.#release(true);
  }

  #release(destroy = false): void {
    if (this.#released) return;
    this.#released = true;
    this.client.off("error", this.#onLost);
    this.client.release(destroy);
  }

  #closed(): boolean {
    return this.#released || this.#lost !== undefined;
  }

  #open(): boolean {
    const status = this.client.getTransactionStatus();
    return status === "T" || status === "E";
  }
}

/** Waits for a connection until the signal ends. A late one goes back to the pool by itself. */
async function acquire(pool: Pool, signal: AbortSignal): Promise<PoolClient> {
  signal.throwIfAborted();
  const result = Promise.withResolvers<PoolClient>();
  const abort = (): void => {
    result.reject(errorFromUnknown(signal.reason));
  };
  signal.addEventListener("abort", abort, { once: true });
  pool.connect().then(
    (client) => {
      if (signal.aborted) client.release();
      else result.resolve(client);
    },
    (error: unknown) => {
      result.reject(errorFromUnknown(error));
    }
  );
  try {
    return await result.promise;
  } finally {
    signal.removeEventListener("abort", abort);
  }
}

/** The connection of Kysely over one checked out client, which stays ours. */
async function connectionOf(pool: Pool, client: PoolClient): Promise<DatabaseConnection> {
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

class Store<DB> implements TransactionStore<PostgreSQLTransaction, TransactionOptions> {
  public constructor(private readonly connector: Connector<DB>) {}

  public get identity(): object {
    return this.connector.db;
  }

  /** An outer call without a level counts as Read Committed, the default of PostgreSQL. */
  public checkJoin(outer: TransactionOptions, inner: TransactionOptions): void {
    checkLevel(inner.isolationLevel);
    if (inner.isolationLevel === undefined) return;
    const current = outer.isolationLevel ?? "ReadCommitted";
    if (levels.indexOf(inner.isolationLevel) > levels.indexOf(current)) {
      throw new Error(
        `isolation level ${inner.isolationLevel} is stricter than ${current} of the enclosing transaction`
      );
    }
  }

  public async begin(
    signal: AbortSignal,
    name: string,
    options: TransactionOptions
  ): Promise<PostgreSQLTransaction> {
    const { pool, operationTimeoutMs } = this.connector;
    const db = this.connector.db as Kysely<unknown>;
    const sql = beginSQL(options);
    for (let attempt = 0; ; attempt += 1) {
      const client = await acquire(pool, signal);
      let transaction: PostgreSQLTransaction;
      try {
        const connection = await connectionOf(pool, client);
        transaction = new PostgreSQLTransaction(name, db, client, connection, operationTimeoutMs);
      } catch (error: unknown) {
        client.release(true);
        throw error;
      }
      try {
        await transaction.control(sql, signal);
        return transaction;
      } catch (error: unknown) {
        await transaction.rollback(signal).catch(() => undefined);
        // A pooled connection may be stale. Nothing has been executed yet, so
        // another one can be taken.
        if (signal.aborted || !isConnectionLost(sqlState(error)) || attempt === 2) throw error;
      }
    }
  }
}

/**
 * Binds a Transaction to the pool of its connector. The operation timeout of
 * the connector applies to each operation, not to the whole call; return a
 * bounded context from beginRequest for that.
 */
export function makeTransactionEndpoint<DB, HandlerState, T>(
  stream: TypedTransaction<T>,
  connector: Connector<DB>,
  handler: TransactionHandler<HandlerState, T>
): TransactionEndpoint<T> {
  const options = (config: QueryEndpointConfig): TransactionOptions => ({
    isolationLevel: config.isolationLevel,
    readOnly: config.readOnly ?? false
  });
  return makeCommonEndpoint(stream, new Store(connector), options, handler);
}
