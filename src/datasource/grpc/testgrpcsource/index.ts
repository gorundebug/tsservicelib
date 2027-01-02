/**
 * Serves gRPC calls with the handler of a gRPC source without a service. It
 * calls the methods of the handler in the same order as the runtime. Use the
 * function that matches the mode of the method.
 */
import { FunctionCollector } from "../../../runtime/collector.js";
import { MessageContext, newStreamId } from "../../../runtime/context.js";
import { StreamContext } from "../../../runtime/data-source.js";
import { ContextDeadlineExceededError, errorFromUnknown } from "../../../runtime/errors.js";
import { TestEnvironment, TestStream, type TestGraph } from "../../../runtime/teststreams/index.js";
import type { EndpointHandler, ResultCallback, Sender } from "../grpc-js.js";

export interface CallResult<ResR, T, E> {
  /** What the client received. A unary or client-streaming call has at most one. */
  readonly responses: readonly ResR[];
  /** The values that entered the graph. */
  readonly collected: readonly T[];
  /** The values of the error output. */
  readonly errors: readonly E[];
  /** What the client gets as the error of the call: what beginRequest or endRequest threw. */
  readonly error: Error | undefined;
  /**
   * What getMessageId returned for results without a registered callback. The
   * runtime drops such results.
   */
  readonly unknownMessageIds: readonly string[];
}

type Mode = "unary" | "clientStreaming" | "streamingResponses";

/**
 * Runs a call with one request and one response. `graph` stands for the graph
 * behind the source and runs inside `stream.collect`, so a callback that is
 * registered after `stream.collect` misses its results. Without an answer the
 * call ends at once, as if the graph had not answered in time. Pass undefined
 * when the source expects no result.
 */
export function unary<HandlerState, ReqT, ResR, T, R, E>(
  handler: EndpointHandler<HandlerState, ReqT, ResR, T, R, E>,
  request: ReqT,
  graph: TestGraph<T, R> | undefined,
  context: MessageContext = new MessageContext()
): Promise<CallResult<ResR, T, E>> {
  return serve("unary", handler, [request], graph, context);
}

/** Runs a call with one request and a stream of responses. See `unary`. */
export function serverStreaming<HandlerState, ReqT, ResR, T, R, E>(
  handler: EndpointHandler<HandlerState, ReqT, ResR, T, R, E>,
  request: ReqT,
  graph: TestGraph<T, R> | undefined,
  context: MessageContext = new MessageContext()
): Promise<CallResult<ResR, T, E>> {
  return serve("streamingResponses", handler, [request], graph, context);
}

/** Runs a call with a stream of requests and one response. See `unary`. */
export function clientStreaming<HandlerState, ReqT, ResR, T, R, E>(
  handler: EndpointHandler<HandlerState, ReqT, ResR, T, R, E>,
  requests: readonly ReqT[],
  graph: TestGraph<T, R> | undefined,
  context: MessageContext = new MessageContext()
): Promise<CallResult<ResR, T, E>> {
  return serve("clientStreaming", handler, requests, graph, context);
}

/** Runs a call with streams of requests and responses. See `unary`. */
export function bidiStreaming<HandlerState, ReqT, ResR, T, R, E>(
  handler: EndpointHandler<HandlerState, ReqT, ResR, T, R, E>,
  requests: readonly ReqT[],
  graph: TestGraph<T, R> | undefined,
  context: MessageContext = new MessageContext()
): Promise<CallResult<ResR, T, E>> {
  return serve("streamingResponses", handler, requests, graph, context);
}

async function serve<HandlerState, ReqT, ResR, T, R, E>(
  mode: Mode,
  handler: EndpointHandler<HandlerState, ReqT, ResR, T, R, E>,
  requests: readonly ReqT[],
  graph: TestGraph<T, R> | undefined,
  callContext: MessageContext
): Promise<CallResult<ResR, T, E>> {
  const responses: ResR[] = [];
  const collected: T[] = [];
  const errors: E[] = [];
  const unknownMessageIds: string[] = [];
  const callbacks = new Map<string, ResultCallback<HandlerState, T, ResR, R, E>>();
  const progress = { done: false, ended: false };
  const sender: Sender<ResR> = {
    send: (_context, value) => {
      if (progress.ended) throw new Error("the call has ended");
      if (mode !== "streamingResponses") {
        progress.done = true;
        if (responses.length > 0) {
          if (mode === "unary") throw new Error("unary gRPC response already sent");
          return;
        }
      }
      responses.push(value);
    }
  };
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
        if (progress.done || progress.ended) return;
        const messageId = handler.getMessageId(context, stream, state, answer);
        const callback = callbacks.get(messageId);
        if (callback === undefined) unknownMessageIds.push(messageId);
        else if (await callback(context, stream, state, answer, sender)) {
          callbacks.delete(messageId);
        }
      }
    }),
    new FunctionCollector((_context, value: E) => {
      errors.push(value);
    })
  );
  const finish = (error: Error | undefined): CallResult<ResR, T, E> => {
    progress.ended = true;
    return { responses, collected, errors, error, unknownMessageIds };
  };

  let context = callContext;
  if (context.streamId() === undefined) context = context.withStreamId(newStreamId());
  try {
    ({ context, state } = await handler.beginRequest(context, stream));
  } catch (error: unknown) {
    return finish(errorFromUnknown(error));
  }
  let failure: Error | undefined;
  try {
    const resultContext = {
      setResultCallback: (
        messageId: string,
        callback: ResultCallback<HandlerState, T, ResR, R, E>
      ): void => {
        callbacks.set(messageId, callback);
      },
      done: (): void => {
        // The runtime waits for the response of a unary call, not for done().
        if (mode !== "unary") progress.done = true;
      }
    };
    for (const request of requests) {
      await handler.consumeMessage(context, stream, state, request, resultContext, sender);
    }
    await handler.eof(context, stream, state);
    if (graph !== undefined && !progress.done) failure = new ContextDeadlineExceededError();
  } catch (error: unknown) {
    failure = errorFromUnknown(error);
  }
  try {
    await handler.endRequest(context, stream, failure, state);
  } catch (error: unknown) {
    return finish(errorFromUnknown(error));
  }
  return finish(undefined);
}
