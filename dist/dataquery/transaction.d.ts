/** Transactions of storage adapters. This part does not know any store. */
import { Lock } from "../internal/lock.js";
import type { QueryEndpointConfig } from "../runtime/config/types.js";
import { type MessageContext } from "../runtime/context.js";
import type { SinkStreamContext } from "../runtime/data-sink.js";
import { type Logger } from "../runtime/environment/log.js";
import type { Completion, TypedSerializedStream, TypedStream } from "../runtime/stream.js";
import { TransactionOutcome, type TransactionEndpoint, type TypedTransaction } from "../runtime/transaction.js";
/**
 * One open transaction on one connection; the scope calls it sequentially.
 *
 * commit and rollback release the connection and settle soon after the signal
 * is aborted. When the end is not confirmed, they close the connection instead
 * of returning it to the pool.
 */
export interface NativeTransaction {
    /** Milliseconds for one operation, zero for no limit. */
    readonly operationTimeoutMs: number;
    /**
     * Throws TransactionAborted, TransactionConflict, TransactionCommitFailed or
     * TransactionOutcomeUnknown with the original error as the cause.
     */
    commit(signal: AbortSignal): Promise<void>;
    rollback(signal: AbortSignal): Promise<void>;
    /**
     * Translates the failure of one operation and tells whether the transaction
     * can still be committed. Stores differ in this.
     */
    operationError(error: Error): Promise<{
        readonly error: Error;
        readonly usable: boolean;
    }>;
}
/** What a storage adapter implements. */
export interface TransactionStore<Native extends NativeTransaction, Options> {
    /** The same object for all endpoints sharing one pool. */
    readonly identity: object;
    /** `transaction` is the name for errors. */
    begin(signal: AbortSignal, transaction: string, options: Options): Promise<Native>;
    /** Refuses a nested call that needs more than the outer one gives. */
    checkJoin(outer: Options, inner: Options): void;
}
/** Framework metadata for a transaction endpoint. */
export interface TransactionContext {
    readonly stream: TypedSerializedStream<unknown>;
    readonly logger: Logger;
}
export interface BeginTransaction<HandlerState> {
    /** The context of this call. Bound it here to set a deadline. */
    readonly context: MessageContext;
    readonly state: HandlerState;
    readonly error?: Error;
}
/**
 * The endpoint function of a Transaction.
 *
 * beginRequest runs before the transaction opens. It may change the options,
 * return a bounded context, or refuse by an error; then nothing is started and
 * endRequest is not called. endRequest runs after the end.
 */
export interface TransactionHandler<HandlerState, T, Options> {
    beginRequest(context: MessageContext, tc: TransactionContext, value: T, options: Options): BeginTransaction<HandlerState> | Promise<BeginTransaction<HandlerState>>;
    endRequest(context: MessageContext, tc: TransactionContext, outcome: TransactionOutcome, error: Error | undefined, state: HandlerState): Completion;
}
/** One native transaction. The lock queues its operations. */
declare class Root {
    readonly store: object;
    readonly name: string;
    readonly native: NativeTransaction;
    readonly options: unknown;
    readonly lock: Lock;
    /** Forbids the commit. */
    failure: Error | undefined;
    constructor(store: object, name: string, native: NativeTransaction, options: unknown);
}
/**
 * The part of a transaction owned by one call. A nested call on the same store
 * has its own scope over the same root.
 */
export declare class TransactionScope {
    #private;
    readonly root: Root;
    private readonly outer;
    constructor(root: Root, outer: TransactionScope | undefined);
    static of(context: MessageContext): TransactionScope | undefined;
    /** The open transaction of a store in this invocation. */
    static find(context: MessageContext, store: object): TransactionScope | undefined;
    /** The innermost transaction, which selects the connection of a Statement. */
    static require(context: MessageContext, statement: string): TransactionScope;
    seal(): void;
    checkOpen(): void;
    /**
     * Turns a certain deadlock into an error: a function that holds the
     * connection waits for work that needs the same connection.
     */
    checkNotInsideOperation(context: MessageContext): void;
    /** Runs one operation. `caller` is the context of the invocation, `context` of the request. */
    operation(caller: MessageContext, context: MessageContext, run: (native: NativeTransaction, context: MessageContext) => Promise<void>): Promise<void>;
}
/**
 * Keeps results while the connection is busy. Links are synchronous by default,
 * so the next operation may start inside an emission.
 */
export declare class Emissions<T, R, E> {
    #private;
    /** Given to the function of the operation. */
    readonly context: SinkStreamContext<T, R, E>;
    /** Given to endRequest after the graph behind the operation has failed. */
    readonly closed: SinkStreamContext<T, R, E>;
    constructor(stream: TypedStream<R>, sc: SinkStreamContext<T, R, E>);
    deliver(): Promise<void>;
}
/**
 * Connects a store to a Transaction. `options` reads the current endpoint
 * configuration for every call.
 */
export declare function makeTransactionEndpoint<Native extends NativeTransaction, HandlerState, T, Options>(stream: TypedTransaction<T>, store: TransactionStore<Native, Options>, options: (config: QueryEndpointConfig) => Options, handler: TransactionHandler<HandlerState, T, Options>): TransactionEndpoint<T>;
export {};
//# sourceMappingURL=transaction.d.ts.map