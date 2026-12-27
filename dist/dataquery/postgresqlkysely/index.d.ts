import type { CompiledQuery, Kysely, QueryResult } from "kysely";
import type { EndpointHandler, QueryOptions } from "../index.js";
import type { TypedQueryStream } from "../../operators/query.js";
import type { StreamContext } from "../index.js";
import type { MessageContext } from "../../runtime/context.js";
import type { Completion, Consumer } from "../../runtime/stream.js";
export interface RowsHandler<DB, HandlerState, T, Row, R, E> extends EndpointHandler<HandlerState, T, R, E> {
    /** Compile a Kysely expression (or sql template) with separate parameters. */
    buildQuery(context: MessageContext, sc: StreamContext<T, R, E>, state: HandlerState, value: T, db: Kysely<DB>): CompiledQuery<Row> | Promise<CompiledQuery<Row>>;
    handleRow(context: MessageContext, sc: StreamContext<T, R, E>, state: HandlerState, row: Row): Completion;
}
export interface ExecuteHandler<DB, HandlerState, T, Row, R, E> extends EndpointHandler<HandlerState, T, R, E> {
    buildQuery(context: MessageContext, sc: StreamContext<T, R, E>, state: HandlerState, value: T, db: Kysely<DB>): CompiledQuery<Row> | Promise<CompiledQuery<Row>>;
    handleResult(context: MessageContext, sc: StreamContext<T, R, E>, state: HandlerState, result: QueryResult<Row>): Completion;
}
/** Inside a transaction of the same connector the Query runs on its connection. */
export declare function makeRowsEndpointConsumer<DB, HandlerState, T, Row, R, E>(stream: TypedQueryStream<T, R, E>, db: Kysely<DB>, handler: RowsHandler<DB, HandlerState, T, Row, R, E>, fetchSize?: number, options?: QueryOptions): Consumer<T>;
/** Inside a transaction of the same connector the Query runs on its connection. */
export declare function makeExecuteEndpointConsumer<DB, HandlerState, T, Row, R, E>(stream: TypedQueryStream<T, R, E>, db: Kysely<DB>, handler: ExecuteHandler<DB, HandlerState, T, Row, R, E>, options?: QueryOptions): Consumer<T>;
/**
 * Reads rows on the connection of the current transaction. All rows are read
 * before the first result is emitted, so a selection inside a transaction is
 * held in memory.
 */
export declare function makeRowsStatement<DB, HandlerState, T, Row, R, E>(stream: TypedQueryStream<T, R, E>, handler: RowsHandler<DB, HandlerState, T, Row, R, E>, fetchSize?: number): Consumer<T>;
/** Executes once on the connection of the current transaction. */
export declare function makeExecuteStatement<DB, HandlerState, T, Row, R, E>(stream: TypedQueryStream<T, R, E>, handler: ExecuteHandler<DB, HandlerState, T, Row, R, E>): Consumer<T>;
export { Connector, makeConnector } from "./connector.js";
export type { PostgreSQLKyselyConfig } from "./connector.js";
export { makeTransactionEndpoint } from "./transaction.js";
export type { TransactionHandler, TransactionOptions } from "./transaction.js";
export type { BeginTransaction, TransactionContext } from "../transaction.js";
//# sourceMappingURL=index.d.ts.map