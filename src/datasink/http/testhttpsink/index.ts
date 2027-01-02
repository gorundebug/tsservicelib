/**
 * Sends values with the handler of an HTTP sink to a test server function. It
 * calls the methods of the handler in the same order as the runtime.
 */
import { once } from "node:events";
import { createServer, type IncomingHttpHeaders } from "node:http";
import type { AddressInfo } from "node:net";

import type { HttpDataConnectorConfig, HttpEndpointConfig } from "../../../runtime/config/types.js";
import { Context, MessageContext, newStreamId } from "../../../runtime/context.js";
import type { TypedSinkStreamWithResult } from "../../../runtime/data-sink.js";
import { errorFromUnknown } from "../../../runtime/errors.js";
import { TestEnvironment, TestStream } from "../../../runtime/teststreams/index.js";
import {
  NodeHttpClient,
  Request,
  Requester,
  StreamContext,
  type EndpointHandler
} from "../node-http.js";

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
export async function send<HandlerState, ReqT, ResR, T, R, E>(
  handler: EndpointHandler<HandlerState, ReqT, ResR, T, R, E>,
  target: SinkTarget,
  value: T,
  server: TestServer | undefined,
  callContext: MessageContext = new MessageContext()
): Promise<SendResult<R, E>> {
  const collected: R[] = [];
  const errors: E[] = [];
  const stream = makeStreamContext<T, R, E>(target, collected, errors);
  let received: SentRequest | undefined;
  const finish = (error: Error | undefined): SendResult<R, E> => ({
    request: received,
    collected,
    errors,
    error
  });

  let context = callContext;
  if (context.streamId() === undefined) context = context.withStreamId(newStreamId());
  let state: HandlerState;
  try {
    ({ context, state } = await handler.beginRequest(context, stream));
  } catch (error: unknown) {
    return finish(errorFromUnknown(error));
  }
  let failure: Error | undefined;
  try {
    const requester = new Requester();
    await handler.consumeMessage(context, stream, state, value, requester);
    const request = requester.request();
    if (request === undefined) throw new Error("no HTTP request set by handler");
    if (server === undefined) throw new Error("the server is unavailable");
    await withServer(
      async (arrived) => {
        received = { ...arrived, url: request.url.href };
        return server(received);
      },
      async (port) => {
        const url = new URL(request.url);
        url.protocol = "http:";
        url.host = `127.0.0.1:${String(port)}`;
        const outgoing = new Request(
          request.context.withStreamId(newStreamId()),
          request.method,
          url,
          request.body
        );
        for (const [name, header] of request.headers) outgoing.headers.set(name, header);
        const client = new NodeHttpClient();
        try {
          const response = await client.do(outgoing);
          try {
            await handler.handleResponse(context, stream, state, response);
          } finally {
            await response.close();
          }
        } finally {
          await client.close(Context.background());
        }
      }
    );
  } catch (error: unknown) {
    failure = errorFromUnknown(error);
  }
  try {
    await handler.endRequest(context, stream, failure, state);
  } catch (error: unknown) {
    failure ??= errorFromUnknown(error);
  }
  return finish(failure);
}

function makeStreamContext<T, R, E>(
  target: SinkTarget,
  collected: R[],
  errors: E[]
): StreamContext<T, R, E> {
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
  const stream = Object.assign(new TestStream<R>(environment), {
    endpointId: () => 1,
    consumeResult: (_context: MessageContext, value: R): void => {
      collected.push(value);
    },
    errorStream: () => ({
      consume: (_context: MessageContext, value: E): void => {
        errors.push(value);
      }
    })
  });
  // StreamContext reads only these members of the stream and its configuration.
  return new StreamContext(stream as unknown as TypedSinkStreamWithResult<T, R, E>);
}

async function withServer(answer: TestServer, run: (port: number) => Promise<void>): Promise<void> {
  const server = createServer((request, response) => {
    const respond = async (): Promise<void> => {
      const chunks: Buffer[] = [];
      for await (const chunk of request) chunks.push(Buffer.from(chunk as Uint8Array));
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
    respond().catch((error: unknown) => response.destroy(errorFromUnknown(error)));
  });
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  try {
    await run((server.address() as AddressInfo).port);
  } finally {
    server.closeAllConnections();
    await new Promise<void>((resolve) => {
      server.close(() => {
        resolve();
      });
    });
  }
}
