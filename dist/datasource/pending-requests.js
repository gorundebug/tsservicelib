import { MessageContextKey, str } from "../runtime/index.js";
/**
 * The messages of one source endpoint that wait for a result.
 *
 * Several messages of one upstream request carry the same stream ID, so the ID
 * alone does not identify a request. `bind` stores the request itself in the
 * context, and a result finds exactly the request it belongs to. A reply which
 * comes back through another transport has a new context: it is matched by the
 * stream ID, provided that only one request waits with this ID.
 */
export class PendingRequests {
    #key = new MessageContextKey(undefined);
    #byStream = new Map();
    /** Registers the request and returns the context its messages must use. */
    bind(context, streamId, request) {
        const waiting = this.#byStream.get(streamId);
        if (waiting === undefined)
            this.#byStream.set(streamId, new Set([request]));
        else
            waiting.add(request);
        return context.withLocalValue(this.#key, request);
    }
    /** Forgets a finished request. Late results no longer find it. */
    remove(streamId, request) {
        const waiting = this.#byStream.get(streamId);
        waiting?.delete(request);
        if (waiting?.size === 0)
            this.#byStream.delete(streamId);
    }
    /** Returns the waiting request for a result, or undefined when there is none. */
    find(context, endpoint) {
        const streamId = context.streamId();
        const waiting = streamId === undefined ? undefined : this.#byStream.get(streamId);
        if (streamId === undefined || waiting === undefined)
            return undefined;
        const bound = context.localValue(this.#key);
        if (bound !== undefined)
            return waiting.has(bound) ? bound : undefined;
        if (waiting.size > 1) {
            endpoint
                .runtimeEnvironment()
                .log()
                .error(context, `result cannot be matched: ${String(waiting.size)} requests wait with the same stream ID`, str("endpoint", endpoint.name), str("stream_id", streamId));
            return undefined;
        }
        const [only] = waiting;
        return only;
    }
}
//# sourceMappingURL=pending-requests.js.map