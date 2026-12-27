import type { TransactionStreamConfig } from "./config/types.js";
import type { MessageContext } from "./context.js";
import type { TypedStream } from "./stream.js";
import type { SubStreamEntry } from "./substream-calls.js";
/** The answer of a TransactionCollector to one result. */
export declare const TransactionDecision: {
    readonly Continue: "continue";
    readonly Commit: "commit";
    /** The call then resolves normally: a rollback is a decision, not a failure. */
    readonly Rollback: "rollback";
};
export type TransactionDecision = (typeof TransactionDecision)[keyof typeof TransactionDecision];
/** How a call ended, for endRequest of the transaction endpoint. */
export declare const TransactionOutcome: {
    readonly Committed: "committed";
    readonly RolledBack: "rolled_back";
    /** The call ran inside an enclosing transaction, which has not committed yet. */
    readonly Joined: "joined";
    /** Nothing was written. */
    readonly Failed: "failed";
    /** The commit was sent but not confirmed. */
    readonly Unknown: "unknown";
};
export type TransactionOutcome = (typeof TransactionOutcome)[keyof typeof TransactionOutcome];
/**
 * A failure of the transaction itself; the original error is `cause`.
 * The SDK never repeats a transaction: its body may act outside the store.
 */
export declare abstract class TransactionError extends Error {
    readonly transaction: string;
    protected constructor(message: string, transaction: string, cause?: unknown);
}
/** beginRequest refused, or the store gave no transaction. */
export declare class TransactionNotStarted extends TransactionError {
    constructor(transaction: string, cause?: unknown);
}
/** Commit was decided, but the transaction could no longer be committed. Nothing was written. */
export declare class TransactionAborted extends TransactionError {
    constructor(transaction: string, cause?: unknown);
}
/** Rejected because of another transaction. Nothing was written; the caller can repeat the call. */
export declare class TransactionConflict extends TransactionError {
    constructor(transaction: string, cause?: unknown);
}
/** The store rejected the commit. Nothing was written. */
export declare class TransactionCommitFailed extends TransactionError {
    constructor(transaction: string, cause?: unknown);
}
/** The commit was sent but not confirmed: check the data before repeating the call. */
export declare class TransactionOutcomeUnknown extends TransactionError {
    constructor(transaction: string, cause?: unknown);
}
/** An operation started after the transaction had ended. */
export declare class TransactionClosed extends TransactionError {
    constructor(transaction: string, cause?: unknown);
}
/** A Statement ran outside a transaction. */
export declare class TransactionRequired extends TransactionError {
    readonly statement: string;
    constructor(statement: string);
}
/**
 * Receives the results of one Transaction call and decides how it ends.
 *
 * It only decides: the SDK commits or rolls back after `out` has completed and
 * before `consume` resolves, so reply to a client after `consume`. `out`
 * receives the context of the caller, outside the transaction, and must not use
 * the store. After the deadline it is still called, sees the ended context and
 * decides.
 */
export interface TransactionCollector<R> {
    out(context: MessageContext, value: R): TransactionDecision | Promise<TransactionDecision>;
}
export declare class TransactionCollectorFunc<R> implements TransactionCollector<R> {
    private readonly collect;
    constructor(collect: (context: MessageContext, value: R) => TransactionDecision | Promise<TransactionDecision>);
    out(context: MessageContext, value: R): TransactionDecision | Promise<TransactionDecision>;
}
/**
 * A service-local graph that runs inside a transaction, callable from business
 * code.
 *
 * The caller leads it to an end: every path of the body brings a result, and
 * the collector decides. When the context ends without a decision, or the body
 * throws, the transaction is rolled back. A call inside another transaction of
 * the same store joins it: Commit then commits nothing by itself, and Rollback
 * forbids the outer commit.
 */
export interface Transaction<T, R> {
    consume(context: MessageContext, value: T, collector: TransactionCollector<R>): Promise<void>;
}
/** A callable Transaction that knows its configuration. Business functions need only Transaction. */
export interface TransactionHandle<T, R> extends Transaction<T, R>, SubStreamEntry {
}
/**
 * Runs the graph and returns the decision, or Continue when the context ended
 * without one. `context` carries the transaction, `callerContext` does not.
 * `seal` refuses operations that start after the decision.
 */
export type TransactionBody = (context: MessageContext, callerContext: MessageContext, seal: () => void) => Promise<TransactionDecision>;
/** Opens a transaction around a body and ends it. Implemented by the SDK for each store. */
export interface TransactionEndpoint<T> {
    runTransaction(context: MessageContext, value: T, body: TransactionBody): Promise<void>;
}
/** The construction-time side of a Transaction that a storage adapter needs. */
export interface TypedTransaction<T> extends TypedStream<T> {
    config(): TransactionStreamConfig;
    endpointId(): number;
    setTransactionEndpoint(endpoint: TransactionEndpoint<T>): void;
}
//# sourceMappingURL=transaction.d.ts.map