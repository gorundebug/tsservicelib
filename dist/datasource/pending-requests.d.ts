import { type InputEndpoint, type MessageContext } from "../runtime/index.js";
/**
 * The messages of one source endpoint that wait for a result.
 *
 * Several messages of one upstream request carry the same stream ID, so the ID
 * alone does not identify a request. `bind` stores the request itself in the
 * context, and a result finds exactly the request it belongs to. A reply which
 * comes back through another transport has a new context: it is matched by the
 * stream ID, provided that only one request waits with this ID.
 */
export declare class PendingRequests<Q> {
    #private;
    /** Registers the request and returns the context its messages must use. */
    bind(context: MessageContext, streamId: string, request: Q): MessageContext;
    /** Forgets a finished request. Late results no longer find it. */
    remove(streamId: string, request: Q): void;
    /** Returns the waiting request for a result, or undefined when there is none. */
    find(context: MessageContext, endpoint: InputEndpoint): Q | undefined;
}
//# sourceMappingURL=pending-requests.d.ts.map