import type { TypedQueryStream } from "../operators/query.js";
import { type SinkStreamContext as StreamContext } from "../runtime/data-sink.js";
export { SinkStreamContext as StreamContext } from "../runtime/data-sink.js";
import type { MessageContext } from "../runtime/context.js";
import type { Completion, Consumer } from "../runtime/stream.js";
import { type NativeTransaction } from "./transaction.js";
export { makeTransactionEndpoint } from "./transaction.js";
export type { BeginTransaction, NativeTransaction, TransactionContext, TransactionHandler, TransactionStore } from "./transaction.js";
/** Per-invocation state; begin failure skips execute and endRequest. */
export interface BeginRequest<HandlerState> {
    readonly context: MessageContext;
    readonly state: HandlerState;
    readonly error?: Error;
}
export interface EndpointHandler<HandlerState, T, R, E> {
    beginRequest(context: MessageContext, sc: StreamContext<T, R, E>): BeginRequest<HandlerState> | Promise<BeginRequest<HandlerState>>;
    /** Called once after successful beginRequest; failed begin owns partial cleanup.
     * Emit application completion through sc.collect, and mapped failures through sc.errorCollect.
     * The SDK supplies sc in every callback; do not retain it in request state.
     */
    endRequest(context: MessageContext, sc: StreamContext<T, R, E>, error: Error | undefined, state: HandlerState | undefined): Completion;
}
/** Native adapter execution. Close cursor/body before returning or throwing.
 * No replay after partial output; no detached work or private delivery queue.
 */
export type Execute<HandlerState, T, R, E> = (context: MessageContext, sc: StreamContext<T, R, E>, state: HandlerState, value: T) => Completion;
/** One cooperative deadline for native execution and application mapping.
 * Zero preserves only the caller's deadline. Finalization is outside this limit.
 */
export interface QueryOptions {
    readonly operationTimeoutMs?: number;
}
/** Execution on the connection of an open transaction, which the adapter must not end. */
export type ExecuteNative<HandlerState, T, R, E> = (native: NativeTransaction, context: MessageContext, sc: StreamContext<T, R, E>, state: HandlerState, value: T) => Promise<void>;
/** Inside an open transaction of `store` the operation joins it and `execute` runs instead. */
export interface JoinOptions<HandlerState, T, R, E> {
    readonly store: object;
    readonly execute: ExecuteNative<HandlerState, T, R, E>;
}
export declare function makeEndpointConsumer<HandlerState, T, R, E>(stream: TypedQueryStream<T, R, E>, handler: EndpointHandler<HandlerState, T, R, E>, execute: Execute<HandlerState, T, R, E>, options?: QueryOptions, join?: JoinOptions<HandlerState, T, R, E>): Consumer<T>;
/**
 * Connects a storage operation to a Statement. The innermost open transaction
 * of the invocation selects the connection.
 */
export declare function makeStatementConsumer<HandlerState, T, R, E>(stream: TypedQueryStream<T, R, E>, handler: EndpointHandler<HandlerState, T, R, E>, execute: ExecuteNative<HandlerState, T, R, E>): Consumer<T>;
//# sourceMappingURL=index.d.ts.map