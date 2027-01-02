/**
 * Sends values with the handler of a gRPC sink to a test server function. It
 * calls the methods of the handler in the same order as the runtime. Use the
 * function that matches the mode of the method.
 */
import { FunctionCollector } from "../../../runtime/collector.js";
import { MessageContext, newStreamId } from "../../../runtime/context.js";
import { SinkStreamContext } from "../../../runtime/data-sink.js";
import { ContextDeadlineExceededError, errorFromUnknown } from "../../../runtime/errors.js";
import { TestEnvironment, TestStream } from "../../../runtime/teststreams/index.js";
/** Runs a call with one request and one response. */
export function unary(handler, value, server, context = new MessageContext()) {
    return call(false, handler, [value], async (requests) => [await server(single(requests))], context);
}
/** Runs a call with one request and a stream of responses. */
export function serverStreaming(handler, value, server, context = new MessageContext()) {
    return call(false, handler, [value], async (requests) => server(single(requests)), context);
}
/**
 * Runs a call with a stream of requests and one response. Without a call of
 * `done` it ends with ContextDeadlineExceededError at once, because the stream
 * of requests would stay open.
 */
export function clientStreaming(handler, values, server, context = new MessageContext()) {
    return call(true, handler, values, async (requests) => [await server(requests)], context);
}
/**
 * Runs a call with streams of requests and responses. `server` gets all
 * requests at once. Without a call of `done` the call ends like `clientStreaming`.
 */
export function bidiStreaming(handler, values, server, context = new MessageContext()) {
    return call(true, handler, values, async (requests) => server(requests), context);
}
function single(requests) {
    if (requests.length !== 1) {
        throw new Error(`the handler sent ${String(requests.length)} requests, this call has one`);
    }
    return requests[0];
}
async function call(needsDone, handler, values, server, callContext) {
    const requests = [];
    const collected = [];
    const errors = [];
    const environment = new TestEnvironment();
    const stream = new SinkStreamContext(new TestStream(environment), environment.log(), new FunctionCollector((_context, value) => {
        collected.push(value);
    }), new FunctionCollector((_context, value) => {
        errors.push(value);
    }));
    let context = callContext;
    if (context.streamId() === undefined)
        context = context.withStreamId(newStreamId());
    let state;
    try {
        ({ context, state } = await handler.beginRequest(context, stream));
    }
    catch (error) {
        return { requests, collected, errors, error: errorFromUnknown(error) };
    }
    let failure;
    try {
        const progress = { done: false };
        for (const value of values) {
            await handler.consumeMessage(context, stream, state, value, {
                send: (_context, request) => {
                    requests.push(request);
                }
            }, {
                done: () => {
                    progress.done = true;
                }
            });
        }
        if (needsDone && !progress.done)
            throw new ContextDeadlineExceededError();
        for (const response of await server(requests)) {
            await handler.handleResponse(context, stream, state, response);
        }
    }
    catch (error) {
        failure = errorFromUnknown(error);
    }
    try {
        await handler.endRequest(context, stream, failure, state);
    }
    catch (error) {
        failure ??= errorFromUnknown(error);
    }
    return { requests, collected, errors, error: failure };
}
//# sourceMappingURL=index.js.map