/**
 * Serves gRPC calls with the handler of a gRPC source without a service. It
 * calls the methods of the handler in the same order as the runtime. Use the
 * function that matches the mode of the method.
 */
import { FunctionCollector } from "../../../runtime/collector.js";
import { MessageContext, newStreamId } from "../../../runtime/context.js";
import { StreamContext } from "../../../runtime/data-source.js";
import { ContextDeadlineExceededError, errorFromUnknown } from "../../../runtime/errors.js";
import { TestEnvironment, TestStream } from "../../../runtime/teststreams/index.js";
/**
 * Runs a call with one request and one response. `graph` stands for the graph
 * behind the source and runs inside `stream.collect`, so a callback that is
 * registered after `stream.collect` misses its results. Without an answer the
 * call ends at once, as if the graph had not answered in time. Pass undefined
 * when the source expects no result.
 */
export function unary(handler, request, graph, context = new MessageContext()) {
    return serve("unary", handler, [request], graph, context);
}
/** Runs a call with one request and a stream of responses. See `unary`. */
export function serverStreaming(handler, request, graph, context = new MessageContext()) {
    return serve("streamingResponses", handler, [request], graph, context);
}
/** Runs a call with a stream of requests and one response. See `unary`. */
export function clientStreaming(handler, requests, graph, context = new MessageContext()) {
    return serve("clientStreaming", handler, requests, graph, context);
}
/** Runs a call with streams of requests and responses. See `unary`. */
export function bidiStreaming(handler, requests, graph, context = new MessageContext()) {
    return serve("streamingResponses", handler, requests, graph, context);
}
async function serve(mode, handler, requests, graph, callContext) {
    const responses = [];
    const collected = [];
    const errors = [];
    const unknownMessageIds = [];
    const callbacks = new Map();
    const progress = { done: false, ended: false };
    const sender = {
        send: (_context, value) => {
            if (progress.ended)
                throw new Error("the call has ended");
            if (mode !== "streamingResponses") {
                progress.done = true;
                if (responses.length > 0) {
                    if (mode === "unary")
                        throw new Error("unary gRPC response already sent");
                    return;
                }
            }
            responses.push(value);
        }
    };
    let state;
    const environment = new TestEnvironment();
    const stream = new StreamContext(new TestStream(environment), graph === undefined ? undefined : new TestStream(environment), environment.log(), new FunctionCollector(async (context, value) => {
        collected.push(value);
        if (graph === undefined)
            return;
        for (const answer of await graph(context, value)) {
            if (progress.done || progress.ended)
                return;
            const messageId = handler.getMessageId(context, stream, state, answer);
            const callback = callbacks.get(messageId);
            if (callback === undefined)
                unknownMessageIds.push(messageId);
            else if (await callback(context, stream, state, answer, sender)) {
                callbacks.delete(messageId);
            }
        }
    }), new FunctionCollector((_context, value) => {
        errors.push(value);
    }));
    const finish = (error) => {
        progress.ended = true;
        return { responses, collected, errors, error, unknownMessageIds };
    };
    let context = callContext;
    if (context.streamId() === undefined)
        context = context.withStreamId(newStreamId());
    try {
        ({ context, state } = await handler.beginRequest(context, stream));
    }
    catch (error) {
        return finish(errorFromUnknown(error));
    }
    let failure;
    try {
        const resultContext = {
            setResultCallback: (messageId, callback) => {
                callbacks.set(messageId, callback);
            },
            done: () => {
                // The runtime waits for the response of a unary call, not for done().
                if (mode !== "unary")
                    progress.done = true;
            }
        };
        for (const request of requests) {
            await handler.consumeMessage(context, stream, state, request, resultContext, sender);
        }
        await handler.eof(context, stream, state);
        if (graph !== undefined && !progress.done)
            failure = new ContextDeadlineExceededError();
    }
    catch (error) {
        failure = errorFromUnknown(error);
    }
    try {
        await handler.endRequest(context, stream, failure, state);
    }
    catch (error) {
        return finish(errorFromUnknown(error));
    }
    return finish(undefined);
}
//# sourceMappingURL=index.js.map