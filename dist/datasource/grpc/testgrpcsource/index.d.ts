import { MessageContext } from "../../../runtime/context.js";
import { type TestGraph } from "../../../runtime/teststreams/index.js";
import type { EndpointHandler } from "../grpc-js.js";
export interface CallResult<ResR, T, E> {
    /** What the client received. A unary or client-streaming call has at most one. */
    readonly responses: readonly ResR[];
    /** The values that entered the graph. */
    readonly collected: readonly T[];
    /** The values of the error output. */
    readonly errors: readonly E[];
    /** What the client gets as the error of the call: what beginRequest or endRequest threw. */
    readonly error: Error | undefined;
    /**
     * What getMessageId returned for results without a registered callback. The
     * runtime drops such results.
     */
    readonly unknownMessageIds: readonly string[];
}
/**
 * Runs a call with one request and one response. `graph` stands for the graph
 * behind the source and runs inside `stream.collect`, so a callback that is
 * registered after `stream.collect` misses its results. Without an answer the
 * call ends at once, as if the graph had not answered in time. Pass undefined
 * when the source expects no result.
 */
export declare function unary<HandlerState, ReqT, ResR, T, R, E>(handler: EndpointHandler<HandlerState, ReqT, ResR, T, R, E>, request: ReqT, graph: TestGraph<T, R> | undefined, context?: MessageContext): Promise<CallResult<ResR, T, E>>;
/** Runs a call with one request and a stream of responses. See `unary`. */
export declare function serverStreaming<HandlerState, ReqT, ResR, T, R, E>(handler: EndpointHandler<HandlerState, ReqT, ResR, T, R, E>, request: ReqT, graph: TestGraph<T, R> | undefined, context?: MessageContext): Promise<CallResult<ResR, T, E>>;
/** Runs a call with a stream of requests and one response. See `unary`. */
export declare function clientStreaming<HandlerState, ReqT, ResR, T, R, E>(handler: EndpointHandler<HandlerState, ReqT, ResR, T, R, E>, requests: readonly ReqT[], graph: TestGraph<T, R> | undefined, context?: MessageContext): Promise<CallResult<ResR, T, E>>;
/** Runs a call with streams of requests and responses. See `unary`. */
export declare function bidiStreaming<HandlerState, ReqT, ResR, T, R, E>(handler: EndpointHandler<HandlerState, ReqT, ResR, T, R, E>, requests: readonly ReqT[], graph: TestGraph<T, R> | undefined, context?: MessageContext): Promise<CallResult<ResR, T, E>>;
//# sourceMappingURL=index.d.ts.map