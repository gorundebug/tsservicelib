import { type IncomingHttpHeaders } from "node:http";
import type { HttpDataConnectorConfig, HttpEndpointConfig } from "../../../runtime/config/types.js";
import { MessageContext } from "../../../runtime/context.js";
import { type EndpointHandler } from "../node-http.js";
/** One request as the server received it. `url` is the one the handler used. */
export interface SentRequest {
    readonly method: string;
    readonly url: string;
    readonly headers: IncomingHttpHeaders;
    readonly body: string;
}
export interface ServerAnswer {
    readonly status?: number;
    readonly headers?: Readonly<Record<string, string>>;
    /** An object is sent as JSON. */
    readonly body?: string | object;
}
/** Answers one request. */
export type TestServer = (request: SentRequest) => ServerAnswer | Promise<ServerAnswer>;
/** The configuration that the handler reads from its StreamContext. */
export interface SinkTarget {
    readonly endpoint?: Partial<HttpEndpointConfig>;
    readonly connector?: Partial<HttpDataConnectorConfig>;
}
export interface SendResult<R, E> {
    /** What the handler sent. undefined when no request reached the server. */
    readonly request: SentRequest | undefined;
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
/** Runs one call. An undefined `server` cannot be reached. */
export declare function send<HandlerState, ReqT, ResR, T, R, E>(handler: EndpointHandler<HandlerState, ReqT, ResR, T, R, E>, target: SinkTarget, value: T, server: TestServer | undefined, callContext?: MessageContext): Promise<SendResult<R, E>>;
//# sourceMappingURL=index.d.ts.map