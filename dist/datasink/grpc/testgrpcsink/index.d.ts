import { MessageContext } from "../../../runtime/context.js";
import type { EndpointHandler } from "../grpc-js.js";
export interface CallResult<ReqT, R, E> {
    /** What the handler sent. */
    readonly requests: readonly ReqT[];
    /** The values that went on into the graph. */
    readonly collected: readonly R[];
    /** The values of the error output. */
    readonly errors: readonly E[];
    /**
     * What ended the call: the error of beginRequest or the one that endRequest
     * received. undefined after an ordinary call.
     */
    readonly error: Error | undefined;
}
/** Runs a call with one request and one response. */
export declare function unary<HandlerState, ReqT, ResR, T, R, E>(handler: EndpointHandler<HandlerState, ReqT, ResR, T, R, E>, value: T, server: (request: ReqT) => ResR | Promise<ResR>, context?: MessageContext): Promise<CallResult<ReqT, R, E>>;
/** Runs a call with one request and a stream of responses. */
export declare function serverStreaming<HandlerState, ReqT, ResR, T, R, E>(handler: EndpointHandler<HandlerState, ReqT, ResR, T, R, E>, value: T, server: (request: ReqT) => readonly ResR[] | Promise<readonly ResR[]>, context?: MessageContext): Promise<CallResult<ReqT, R, E>>;
/**
 * Runs a call with a stream of requests and one response. Without a call of
 * `done` it ends with ContextDeadlineExceededError at once, because the stream
 * of requests would stay open.
 */
export declare function clientStreaming<HandlerState, ReqT, ResR, T, R, E>(handler: EndpointHandler<HandlerState, ReqT, ResR, T, R, E>, values: readonly T[], server: (requests: readonly ReqT[]) => ResR | Promise<ResR>, context?: MessageContext): Promise<CallResult<ReqT, R, E>>;
/**
 * Runs a call with streams of requests and responses. `server` gets all
 * requests at once. Without a call of `done` the call ends like `clientStreaming`.
 */
export declare function bidiStreaming<HandlerState, ReqT, ResR, T, R, E>(handler: EndpointHandler<HandlerState, ReqT, ResR, T, R, E>, values: readonly T[], server: (requests: readonly ReqT[]) => readonly ResR[] | Promise<readonly ResR[]>, context?: MessageContext): Promise<CallResult<ReqT, R, E>>;
//# sourceMappingURL=index.d.ts.map