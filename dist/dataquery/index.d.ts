import type { QueryStream } from "../operators/query.js";
import { type SinkStreamContext as StreamContext } from "../runtime/data-sink.js";
export { SinkStreamContext as StreamContext } from "../runtime/data-sink.js";
import type { MessageContext } from "../runtime/context.js";
import type { Completion, Consumer } from "../runtime/stream.js";
/** Per-invocation state; initial failure still reaches endRequest exactly once. */
export interface BeginRequest<HandlerState> {
    readonly context: MessageContext;
    readonly state: HandlerState;
    readonly error?: Error;
}
export interface EndpointHandler<HandlerState, T, R, E> {
    beginRequest(context: MessageContext, sc: StreamContext<T, R, E>): BeginRequest<HandlerState> | Promise<BeginRequest<HandlerState>>;
    /** state is undefined only when beginRequest threw before returning it.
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
export declare function makeEndpointConsumer<HandlerState, T, R, E>(stream: QueryStream<T, R, E>, handler: EndpointHandler<HandlerState, T, R, E>, execute: Execute<HandlerState, T, R, E>, options?: QueryOptions): Consumer<T>;
//# sourceMappingURL=index.d.ts.map