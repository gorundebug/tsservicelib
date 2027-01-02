/**
 * Serves HTTP requests with the handler of an HTTP source without a service.
 * It calls the methods of the handler in the same order as the runtime.
 */
import { once } from "node:events";
import {
  createServer,
  request as sendRequest,
  type IncomingHttpHeaders,
  type IncomingMessage,
  type ServerResponse
} from "node:http";
import type { AddressInfo } from "node:net";

import { FunctionCollector } from "../../../runtime/collector.js";
import { MessageContext, newStreamId } from "../../../runtime/context.js";
import { StreamContext } from "../../../runtime/data-source.js";
import { ContextDeadlineExceededError, errorFromUnknown } from "../../../runtime/errors.js";
import { TestEnvironment, TestStream, type TestGraph } from "../../../runtime/teststreams/index.js";
import type { EndpointHandler, HandlerData, ResultCallback } from "../node-http.js";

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
export async function serve<HandlerState, ReqT, ResR, T, R, E>(
  handler: EndpointHandler<HandlerState, ReqT, ResR, T, R, E>,
  request: TestRequest,
  graph: TestGraph<T, R> | undefined,
  context: MessageContext = new MessageContext()
): Promise<ServeResult<T, E>> {
  const collected: T[] = [];
  const errors: E[] = [];
  const unknownMessageIds: string[] = [];
  let failure: Error | undefined;
  let crash: Error | undefined;
  const handled = async (incoming: IncomingMessage, response: ServerResponse): Promise<void> => {
    failure = await handle(
      handler,
      context,
      { request: incoming, response },
      graph,
      collected,
      errors,
      unknownMessageIds
    );
  };
  const server = createServer((incoming, response) => {
    handled(incoming, response).then(
      () => {
        if (!response.writableEnded) response.destroy();
      },
      (error: unknown) => {
        crash = errorFromUnknown(error);
        if (response.headersSent) response.destroy();
        else {
          response.statusCode = 500;
          response.end("internal server error");
        }
      }
    );
  });
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  try {
    const response = await exchange((server.address() as AddressInfo).port, request);
    return { response, collected, errors, error: failure ?? crash, unknownMessageIds };
  } finally {
    server.closeAllConnections();
    await new Promise<void>((resolve) => {
      server.close(() => {
        resolve();
      });
    });
  }
}

async function handle<HandlerState, ReqT, ResR, T, R, E>(
  handler: EndpointHandler<HandlerState, ReqT, ResR, T, R, E>,
  requestContext: MessageContext,
  data: HandlerData,
  graph: TestGraph<T, R> | undefined,
  collected: T[],
  errors: E[],
  unknownMessageIds: string[]
): Promise<Error | undefined> {
  const callbacks = new Map<string, ResultCallback<HandlerState, ReqT, ResR, T, R, E>>();
  const progress = { done: false };
  let state: HandlerState;
  const environment = new TestEnvironment();
  const stream = new StreamContext<T, R, E>(
    new TestStream<T>(environment),
    graph === undefined ? undefined : new TestStream<R>(environment),
    environment.log(),
    new FunctionCollector(async (context, value: T) => {
      collected.push(value);
      if (graph === undefined) return;
      for (const answer of await graph(context, value)) {
        if (progress.done) return;
        const messageId = handler.getMessageId(context, stream, state, answer);
        const callback = callbacks.get(messageId);
        if (callback === undefined) unknownMessageIds.push(messageId);
        else if (await callback(context, stream, state, answer, data)) {
          callbacks.delete(messageId);
        }
      }
    }),
    new FunctionCollector((_context, value: E) => {
      errors.push(value);
    })
  );

  let context = requestContext;
  try {
    ({ context, state } = await handler.beginRequest(context, stream, data));
  } catch (error: unknown) {
    return errorFromUnknown(error);
  }
  if (context.streamId() === undefined) context = context.withStreamId(newStreamId());
  let failure: Error | undefined;
  try {
    await handler.consumeMessage(context, stream, state, data, {
      setResultCallback: (messageId, callback) => {
        callbacks.set(messageId, callback);
      },
      done: () => {
        progress.done = true;
      }
    });
    if (graph !== undefined && !progress.done) failure = new ContextDeadlineExceededError();
  } catch (error: unknown) {
    failure = errorFromUnknown(error);
  }
  await handler.endRequest(context, stream, failure, state, data);
  return failure;
}

function exchange(port: number, request: TestRequest): Promise<TestResponse | undefined> {
  const body = typeof request.body === "object" ? JSON.stringify(request.body) : request.body;
  return new Promise((resolve, reject) => {
    const outgoing = sendRequest(
      {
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
      },
      (response) => {
        readText(response).then((text) => {
          resolve({ status: response.statusCode ?? 0, headers: response.headers, body: text });
        }, reject);
      }
    );
    outgoing.on("error", (error: NodeJS.ErrnoException) => {
      // The server closes the connection of a request that the handler never answered.
      if (error.code === "ECONNRESET") resolve(undefined);
      else reject(error);
    });
    outgoing.end(body);
  });
}

async function readText(message: IncomingMessage): Promise<string> {
  const chunks: Buffer[] = [];
  for await (const chunk of message) chunks.push(Buffer.from(chunk as Uint8Array));
  return Buffer.concat(chunks).toString("utf8");
}
