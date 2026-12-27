import type { CompiledQuery, DatabaseConnection, Kysely, QueryResult } from "kysely";
import type { EndpointHandler, QueryOptions } from "../index.js";
import { makeEndpointConsumer, makeStatementConsumer, type NativeTransaction } from "../index.js";
import type { TypedQueryStream } from "../../operators/query.js";
import type { StreamContext } from "../index.js";
import type { MessageContext } from "../../runtime/context.js";
import { errorFromUnknown } from "../../runtime/errors.js";
import type { Completion, Consumer } from "../../runtime/stream.js";
import { PostgreSQLTransaction } from "./transaction.js";

export interface RowsHandler<DB, HandlerState, T, Row, R, E> extends EndpointHandler<
  HandlerState,
  T,
  R,
  E
> {
  /** Compile a Kysely expression (or sql template) with separate parameters. */
  buildQuery(
    context: MessageContext,
    sc: StreamContext<T, R, E>,
    state: HandlerState,
    value: T,
    db: Kysely<DB>
  ): CompiledQuery<Row> | Promise<CompiledQuery<Row>>;
  handleRow(
    context: MessageContext,
    sc: StreamContext<T, R, E>,
    state: HandlerState,
    row: Row
  ): Completion;
}
export interface ExecuteHandler<DB, HandlerState, T, Row, R, E> extends EndpointHandler<
  HandlerState,
  T,
  R,
  E
> {
  buildQuery(
    context: MessageContext,
    sc: StreamContext<T, R, E>,
    state: HandlerState,
    value: T,
    db: Kysely<DB>
  ): CompiledQuery<Row> | Promise<CompiledQuery<Row>>;
  handleResult(
    context: MessageContext,
    sc: StreamContext<T, R, E>,
    state: HandlerState,
    result: QueryResult<Row>
  ): Completion;
}

/** Keep native work and its cancellation inside the request lifetime.
 * Kysely's high-level signal option may release in the background after abort.
 * Here provideConnection owns release and we await both execution and cancellation
 * before returning, so EndRequest cannot race a still-running cursor.
 */
async function withConnection<DB, Result>(
  context: MessageContext,
  db: Kysely<DB>,
  execute: (connection: DatabaseConnection) => Promise<Result>
): Promise<Result> {
  const signal = context.signal();
  signal.throwIfAborted();
  const executor = db.getExecutor();
  // Deliberately do not pass AbortableOperationOptions here: Kysely 0.29.9
  // returns on abort while the statement is still running, and Query must finish
  // cleanup before endRequest. Only the wait for a connection ends with the
  // signal: a late one goes back to the pool without having been used.
  const waiting = Promise.withResolvers<never>();
  let acquired = false;
  const giveUp = (): void => {
    if (!acquired) waiting.reject(errorFromUnknown(signal.reason));
  };
  const work = executor.provideConnection(async (connection) => {
    acquired = true;
    signal.throwIfAborted();
    await connection.collectSessionInfo?.();
    signal.throwIfAborted();
    let cancellation: Promise<void> | undefined;
    const abort = (): void => {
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
    } catch (error) {
      signal.throwIfAborted();
      throw error;
    } finally {
      signal.removeEventListener("abort", abort);
      if (cancellation !== undefined) await cancellation;
    }
  });
  signal.addEventListener("abort", giveUp, { once: true });
  try {
    return await Promise.race([work, waiting.promise]);
  } finally {
    signal.removeEventListener("abort", giveUp);
  }
}

type Run = <Result>(
  execute: (connection: DatabaseConnection) => Promise<Result>
) => Promise<Result>;

async function readRows<DB, HandlerState, T, Row, R, E>(
  run: Run,
  handler: RowsHandler<DB, HandlerState, T, Row, R, E>,
  fetchSize: number,
  db: Kysely<DB>,
  context: MessageContext,
  sc: StreamContext<T, R, E>,
  state: HandlerState,
  value: T
): Promise<void> {
  const query = await handler.buildQuery(context, sc, state, value, db);
  await run(async (connection) => {
    for await (const result of connection.streamQuery<Row>(query, fetchSize)) {
      for (const row of result.rows) {
        context.signal().throwIfAborted();
        await handler.handleRow(context, sc, state, row);
      }
    }
  });
}

async function executeOnce<DB, HandlerState, T, Row, R, E>(
  run: Run,
  handler: ExecuteHandler<DB, HandlerState, T, Row, R, E>,
  db: Kysely<DB>,
  context: MessageContext,
  sc: StreamContext<T, R, E>,
  state: HandlerState,
  value: T
): Promise<void> {
  const query = await handler.buildQuery(context, sc, state, value, db);
  // Alone, native autocommit finishes before application mapping. No write replay.
  const result = await run((connection) => connection.executeQuery<Row>(query));
  await handler.handleResult(context, sc, state, result);
}

function checkFetchSize(fetchSize: number): void {
  if (!Number.isSafeInteger(fetchSize) || fetchSize <= 0)
    throw new Error("Query fetchSize must be a positive integer");
}

/** A Statement selects its transaction at run time, so the store is checked here. */
function requirePostgreSQL(native: NativeTransaction): PostgreSQLTransaction {
  if (!(native instanceof PostgreSQLTransaction))
    throw new Error("a PostgreSQL Statement runs only inside a PostgreSQL Transaction");
  return native;
}

/** Inside a transaction of the same connector the Query runs on its connection. */
export function makeRowsEndpointConsumer<DB, HandlerState, T, Row, R, E>(
  stream: TypedQueryStream<T, R, E>,
  db: Kysely<DB>,
  handler: RowsHandler<DB, HandlerState, T, Row, R, E>,
  fetchSize = 256,
  options: QueryOptions = {}
): Consumer<T> {
  checkFetchSize(fetchSize);
  return makeEndpointConsumer(
    stream,
    handler,
    (context, ...rest) =>
      readRows(
        (execute) => withConnection(context, db, execute),
        handler,
        fetchSize,
        db,
        context,
        ...rest
      ),
    options,
    {
      store: db,
      execute: (native, context, ...rest) =>
        readRows(
          (execute) => requirePostgreSQL(native).run(context, execute),
          handler,
          fetchSize,
          db,
          context,
          ...rest
        )
    }
  );
}

/** Inside a transaction of the same connector the Query runs on its connection. */
export function makeExecuteEndpointConsumer<DB, HandlerState, T, Row, R, E>(
  stream: TypedQueryStream<T, R, E>,
  db: Kysely<DB>,
  handler: ExecuteHandler<DB, HandlerState, T, Row, R, E>,
  options: QueryOptions = {}
): Consumer<T> {
  return makeEndpointConsumer(
    stream,
    handler,
    (context, ...rest) =>
      executeOnce((execute) => withConnection(context, db, execute), handler, db, context, ...rest),
    options,
    {
      store: db,
      execute: (native, context, ...rest) =>
        executeOnce(
          (execute) => requirePostgreSQL(native).run(context, execute),
          handler,
          db,
          context,
          ...rest
        )
    }
  );
}

/**
 * Reads rows on the connection of the current transaction. All rows are read
 * before the first result is emitted, so a selection inside a transaction is
 * held in memory.
 */
export function makeRowsStatement<DB, HandlerState, T, Row, R, E>(
  stream: TypedQueryStream<T, R, E>,
  handler: RowsHandler<DB, HandlerState, T, Row, R, E>,
  fetchSize = 256
): Consumer<T> {
  checkFetchSize(fetchSize);
  return makeStatementConsumer(stream, handler, (native, context, ...rest) => {
    const transaction = requirePostgreSQL(native);
    const db = transaction.db as Kysely<DB>;
    return readRows(
      (execute) => transaction.run(context, execute),
      handler,
      fetchSize,
      db,
      context,
      ...rest
    );
  });
}

/** Executes once on the connection of the current transaction. */
export function makeExecuteStatement<DB, HandlerState, T, Row, R, E>(
  stream: TypedQueryStream<T, R, E>,
  handler: ExecuteHandler<DB, HandlerState, T, Row, R, E>
): Consumer<T> {
  return makeStatementConsumer(stream, handler, (native, context, ...rest) => {
    const transaction = requirePostgreSQL(native);
    const db = transaction.db as Kysely<DB>;
    return executeOnce(
      (execute) => transaction.run(context, execute),
      handler,
      db,
      context,
      ...rest
    );
  });
}

export { Connector, makeConnector } from "./connector.js";
export type { PostgreSQLKyselyConfig } from "./connector.js";
export { makeTransactionEndpoint } from "./transaction.js";
export type { TransactionHandler, TransactionOptions } from "./transaction.js";
export type { BeginTransaction, TransactionContext } from "../transaction.js";
