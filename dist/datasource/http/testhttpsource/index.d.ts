import { type IncomingHttpHeaders } from "node:http";
import { MessageContext } from "../../../runtime/context.js";
import { type TestGraph } from "../../../runtime/teststreams/index.js";
import type { EndpointHandler } from "../node-http.js";
export interface TestRequest {
    readonly method: string;
    readonly path: string;
    readonly headers?: Readonly<Record<string, string>>;
    /** An object is sent as JSON. */
    readonly body?: string | object;
}
export interface TestResponse {
    readonly status: number;
    readonly headers: IncomingHttpHeaders;
    readonly body: string;
}
export interface ServeResult<T, E> {
    /** What the client received. undefined when the handler never completed the response. */
    readonly response: TestResponse | undefined;
    /** The values that entered the graph. */
    readonly collected: readonly T[];
    /** The values of the error output. */
    readonly errors: readonly E[];
    /**
     * What ended the request: the error of beginRequest or the one that
     * endRequest received. undefined after an ordinary request.
     */
    readonly error: Error | undefined;
    /**
     * What getMessageId returned for results without a registered callback. The
     * runtime drops such results.
     */
    readonly unknownMessageIds: readonly string[];
}
/**
 * Runs one request over a local connection. `graph` stands for the graph behind
 * the source and runs inside `stream.collect`, so a callback that is registered
 * after `stream.collect` misses its results. Without a call of `done` the
 * request ends at once, as if the graph had not answered in time. Pass undefined
 * when the source expects no result.
 */
export declare function serve<HandlerState, ReqT, ResR, T, R, E>(handler: EndpointHandler<HandlerState, ReqT, ResR, T, R, E>, request: TestRequest, graph: TestGraph<T, R> | undefined, context?: MessageContext): Promise<ServeResult<T, E>>;
//# sourceMappingURL=index.d.ts.map