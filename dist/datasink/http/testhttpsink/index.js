/**
 * Sends values with the handler of an HTTP sink to a test server function. It
 * calls the methods of the handler in the same order as the runtime.
 */
import { once } from "node:events";
import { createServer } from "node:http";
import { Context, MessageContext, newStreamId } from "../../../runtime/context.js";
import { errorFromUnknown } from "../../../runtime/errors.js";
import { TestEnvironment, TestStream } from "../../../runtime/teststreams/index.js";
import { NodeHttpClient, Request, Requester, StreamContext } from "../node-http.js";
/** Runs one call. An undefined `server` cannot be reached. */
export async function send(handler, target, value, server, callContext = new MessageContext()) {
    const collected = [];
    const errors = [];
    const stream = makeStreamContext(target, collected, errors);
    let received;
    const finish = (error) => ({
        request: received,
        collected,
        errors,
        error
    });
    let context = callContext;
    if (context.streamId() === undefined)
        context = context.withStreamId(newStreamId());
    let state;
    try {
        ({ context, state } = await handler.beginRequest(context, stream));
    }
    catch (error) {
        return finish(errorFromUnknown(error));
    }
    let failure;
    try {
        const requester = new Requester();
        await handler.consumeMessage(context, stream, state, value, requester);
        const request = requester.request();
        if (request === undefined)
            throw new Error("no HTTP request set by handler");
        if (server === undefined)
            throw new Error("the server is unavailable");
        await withServer(async (arrived) => {
            received = { ...arrived, url: request.url.href };
            return server(received);
        }, async (port) => {
            const url = new URL(request.url);
            url.protocol = "http:";
            url.host = `127.0.0.1:${String(port)}`;
            const outgoing = new Request(request.context.withStreamId(newStreamId()), request.method, url, request.body);
            for (const [name, header] of request.headers)
                outgoing.headers.set(name, header);
            const client = new NodeHttpClient();
            try {
                const response = await client.do(outgoing);
                try {
                    await handler.handleResponse(context, stream, state, response);
                }
                finally {
                    await response.close();
                }
            }
            finally {
                await client.close(Context.background());
            }
        });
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
    return finish(failure);
}
function makeStreamContext(target, collected, errors) {
    const endpoint = {
        id: 1,
        name: "test",
        idDataConnector: 1,
        httpMethodType: "POST",
        path: "/",
        ...target.endpoint,
        type: "HTTP"
    };
    const connector = {
        id: 1,
        name: "test",
        host: "127.0.0.1",
        port: 80,
        useDedicatedListener: false,
        ...target.connector,
        type: "HTTP"
    };
    const environment = Object.assign(new TestEnvironment(), {
        runtimeConfig: () => ({
            endpointById: () => endpoint,
            dataConnectorById: () => connector
        })
    });
    const stream = Object.assign(new TestStream(environment), {
        endpointId: () => 1,
        consumeResult: (_context, value) => {
            collected.push(value);
        },
        errorStream: () => ({
            consume: (_context, value) => {
                errors.push(value);
            }
        })
    });
    // StreamContext reads only these members of the stream and its configuration.
    return new StreamContext(stream);
}
async function withServer(answer, run) {
    const server = createServer((request, response) => {
        const respond = async () => {
            const chunks = [];
            for await (const chunk of request)
                chunks.push(Buffer.from(chunk));
            const { status, headers, body } = await answer({
                method: request.method ?? "",
                url: request.url ?? "",
                headers: request.headers,
                body: Buffer.concat(chunks).toString("utf8")
            });
            const json = typeof body === "object";
            response.writeHead(status ?? 200, {
                ...(json ? { "content-type": "application/json" } : {}),
                ...headers
            });
            response.end(json ? JSON.stringify(body) : body);
        };
        // A server function that throws breaks the connection.
        respond().catch((error) => response.destroy(errorFromUnknown(error)));
    });
    server.listen(0, "127.0.0.1");
    await once(server, "listening");
    try {
        await run(server.address().port);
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
//# sourceMappingURL=index.js.map