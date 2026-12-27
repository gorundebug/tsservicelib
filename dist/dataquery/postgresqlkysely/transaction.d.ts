import { type DatabaseConnection, type Kysely } from "kysely";
import { type PoolClient, type QueryResult } from "pg";
import type { TransactionIsolationLevel } from "../../runtime/config/types.js";
import type { MessageContext } from "../../runtime/context.js";
import { type TransactionEndpoint, type TypedTransaction } from "../../runtime/transaction.js";
import { type NativeTransaction, type TransactionHandler as CommonTransactionHandler } from "../transaction.js";
import type { Connector } from "./connector.js";
/** Read from the endpoint for every call; beginRequest may change them. */
export interface TransactionOptions {
    /** No level keeps the default of the database. */
    isolationLevel?: TransactionIsolationLevel | undefined;
    readOnly: boolean;
}
/** The endpoint function of a Transaction node. */
export type TransactionHandler<HandlerState, T> = CommonTransactionHandler<HandlerState, T, TransactionOptions>;
export declare class PostgreSQLTransaction implements NativeTransaction {
    #private;
    private readonly transaction;
    /** Compiles queries; it does not execute them here. */
    readonly db: Kysely<unknown>;
    private readonly client;
    private readonly connection;
    readonly operationTimeoutMs: number;
    constructor(transaction: string, 
    /** Compiles queries; it does not execute them here. */
    db: Kysely<unknown>, client: PoolClient, connection: DatabaseConnection, operationTimeoutMs: number);
    /** Keeps native work and its cancellation inside the operation. */
    run<Result>(context: MessageContext, execute: (connection: DatabaseConnection) => Promise<Result>): Promise<Result>;
    operationError(cause: Error): Promise<{
        readonly error: Error;
        readonly usable: boolean;
    }>;
    commit(signal: AbortSignal): Promise<void>;
    rollback(signal: AbortSignal): Promise<void>;
    /** Runs SQL of this module. The end of the signal closes the connection. */
    control(sql: string, signal: AbortSignal): Promise<QueryResult>;
}
/**
 * Binds a Transaction to the pool of its connector. The operation timeout of
 * the connector applies to each operation, not to the whole call; return a
 * bounded context from beginRequest for that.
 */
export declare function makeTransactionEndpoint<DB, HandlerState, T>(stream: TypedTransaction<T>, connector: Connector<DB>, handler: TransactionHandler<HandlerState, T>): TransactionEndpoint<T>;
//# sourceMappingURL=transaction.d.ts.map