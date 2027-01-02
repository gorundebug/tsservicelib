/**
 * Serves HTTP requests with the handler of an HTTP source without a service.
 * It calls the methods of the handler in the same order as the runtime.
 */
import { once } from "node:events";
import { createServer, request as sendRequest } from "node:http";
import { FunctionCollector } from "../../../runtime/collector.js";
import { MessageContext, newStreamId } from "../../../runtime/context.js";
import { StreamContext } from "../../../runtime/data-source.js";
import { ContextDeadlineExceededError, errorFromUnknown } from "../../../runtime/errors.js";
import { TestEnvironment, TestStream } from "../../../runtime/teststreams/index.js";
/**
 * Runs one request over a local connection. `graph` stands for the graph behind
 * the source and runs inside `stream.collect`, so a callback that is registered
 * after `stream.collect` misses its results. Without a call of `done` the
 * request ends at once, as if the graph had not answered in time. Pass undefined
 * when the source expects no result.
 */
export async function serve(handler, request, graph, context = new MessageContext()) {
    const collected = [];
    const errors = [];
    const unknownMessageIds = [];
    let failure;
    let crash;
    const handled = async (incoming, response) => {
        failure = await handle(handler, context, { request: incoming, response }, graph, collected, errors, unknownMessageIds);
    };
    const server = createServer((incoming, response) => {
        handled(incoming, response).then(() => {
            if (!response.writableEnded)
                response.destroy();
        }, (error) => {
            crash = errorFromUnknown(error);
            if (response.headersSent)
                response.destroy();
            else {
                response.statusCode = 500;
                response.end("internal server error");
            }
        });
    });
    server.listen(0, "127.0.0.1");
    await once(server, "listening");
    try {
        const response = await exchange(server.address().port, request);
        return { response, collected, errors, error: failure ?? crash, unknownMessageIds };
    }
    finally {
        server.closeAllConnections();
        await new Promise((resolve) => {
            server.close(() => {
                resolve();
            });
        });
    }
}
async function handle(handler, requestContext, data, graph, collected, errors, unknownMessageIds) {
    const callbacks = new Map();
    const progress = { done: false };
    let state;
    const environment = new TestEnvironment();
    const stream = new StreamContext(new TestStream(environment), graph === undefined ? undefined : new TestStream(environment), environment.log(), new FunctionCollector(async (context, value) => {
        collected.push(value);
        if (graph === undefined)
            return;
        for (const answer of await graph(context, value)) {
            if (progress.done)
                return;
            const messageId = handler.getMessageId(context, stream, state, answer);
            const callback = callbacks.get(messageId);
            if (callback === undefined)
                unknownMessageIds.push(messageId);
            else if (await callback(context, stream, state, answer, data)) {
                callbacks.delete(messageId);
            }
        }
    }), new FunctionCollector((_context, value) => {
        errors.push(value);
    }));
    let context = requestContext;
    try {
        ({ context, state } = await handler.beginRequest(context, stream, data));
    }
    catch (error) {
        return errorFromUnknown(error);
    }
    if (context.streamId() === undefined)
        context = context.withStreamId(newStreamId());
    let failure;
    try {
        await handler.consumeMessage(context, stream, state, data, {
            setResultCallback: (messageId, callback) => {
                callbacks.set(messageId, callback);
            },
            done: () => {
                progress.done = true;
            }
        });
        if (graph !== undefined && !progress.done)
            failure = new ContextDeadlineExceededError();
    }
    catch (error) {
        failure = errorFromUnknown(error);
    }
    await handler.endRequest(context, stream, failure, state, data);
    return failure;
}
function exchange(port, request) {
    const body = typeof request.body === "object" ? JSON.stringify(request.body) : request.body;
    return new Promise((resolve, reject) => {
        const outgoing = sendRequest({
            host: "127.0.0.1",
            port,
            method: request.method,
            path: request.path,
            agent: false,
            headers: {
                ...(typeof request.body === "object" ? { "content-type": "application/json" } : {}),
                ...(body === undefined ? {} : { "content-length": String(Buffer.byteLength(body)) }),
                ...request.headers
            }
        }, (response) => {
            readText(response).then((text) => {
                resolve({ status: response.statusCode ?? 0, headers: response.headers, body: text });
            }, reject);
        });
        outgoing.on("error", (error) => {
            // The server closes the connection of a request that the handler never answered.
            if (error.code === "ECONNRESET")
                resolve(undefined);
            else
                reject(error);
        });
        outgoing.end(body);
    });
}
async function readText(message) {
    const chunks = [];
    for await (const chunk of message)
        chunks.push(Buffer.from(chunk));
    return Buffer.concat(chunks).toString("utf8");
}
//# sourceMappingURL=index.js.map