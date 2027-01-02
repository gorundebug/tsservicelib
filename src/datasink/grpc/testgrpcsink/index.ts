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
import type { EndpointHandler } from "../grpc-js.js";

export interface CallResult<ReqT, R, E> {
  /** What the handler sent. */
  readonly requests: readonly ReqT[];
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

/** Runs a call with one request and one response. */
export function unary<HandlerState, ReqT, ResR, T, R, E>(
  handler: EndpointHandler<HandlerState, ReqT, ResR, T, R, E>,
  value: T,
  server: (request: ReqT) => ResR | Promise<ResR>,
  context: MessageContext = new MessageContext()
): Promise<CallResult<ReqT, R, E>> {
  return call(
    false,
    handler,
    [value],
    async (requests) => [await server(single(requests))],
    context
  );
}

/** Runs a call with one request and a stream of responses. */
export function serverStreaming<HandlerState, ReqT, ResR, T, R, E>(
  handler: EndpointHandler<HandlerState, ReqT, ResR, T, R, E>,
  value: T,
  server: (request: ReqT) => readonly ResR[] | Promise<readonly ResR[]>,
  context: MessageContext = new MessageContext()
): Promise<CallResult<ReqT, R, E>> {
  return call(false, handler, [value], async (requests) => server(single(requests)), context);
}

/**
 * Runs a call with a stream of requests and one response. Without a call of
 * `done` it ends with ContextDeadlineExceededError at once, because the stream
 * of requests would stay open.
 */
export function clientStreaming<HandlerState, ReqT, ResR, T, R, E>(
  handler: EndpointHandler<HandlerState, ReqT, ResR, T, R, E>,
  values: readonly T[],
  server: (requests: readonly ReqT[]) => ResR | Promise<ResR>,
  context: MessageContext = new MessageContext()
): Promise<CallResult<ReqT, R, E>> {
  return call(true, handler, values, async (requests) => [await server(requests)], context);
}

/**
 * Runs a call with streams of requests and responses. `server` gets all
 * requests at once. Without a call of `done` the call ends like `clientStreaming`.
 */
export function bidiStreaming<HandlerState, ReqT, ResR, T, R, E>(
  handler: EndpointHandler<HandlerState, ReqT, ResR, T, R, E>,
  values: readonly T[],
  server: (requests: readonly ReqT[]) => readonly ResR[] | Promise<readonly ResR[]>,
  context: MessageContext = new MessageContext()
): Promise<CallResult<ReqT, R, E>> {
  return call(true, handler, values, async (requests) => server(requests), context);
}

function single<ReqT>(requests: readonly ReqT[]): ReqT {
  if (requests.length !== 1) {
    throw new Error(`the handler sent ${String(requests.length)} requests, this call has one`);
  }
  return requests[0] as ReqT;
}

async function call<HandlerState, ReqT, ResR, T, R, E>(
  needsDone: boolean,
  handler: EndpointHandler<HandlerState, ReqT, ResR, T, R, E>,
  values: readonly T[],
  server: (requests: readonly ReqT[]) => Promise<readonly ResR[]>,
  callContext: MessageContext
): Promise<CallResult<ReqT, R, E>> {
  const requests: ReqT[] = [];
  const collected: R[] = [];
  const errors: E[] = [];
  const environment = new TestEnvironment();
  const stream = new SinkStreamContext<T, R, E>(
    new TestStream<R>(environment),
    environment.log(),
    new FunctionCollector((_context, value: R) => {
      collected.push(value);
    }),
    new FunctionCollector((_context, value: E) => {
      errors.push(value);
    })
  );
  let context = callContext;
  if (context.streamId() === undefined) context = context.withStreamId(newStreamId());
  let state: HandlerState;
  try {
    ({ context, state } = await handler.beginRequest(context, stream));
  } catch (error: unknown) {
    return { requests, collected, errors, error: errorFromUnknown(error) };
  }
  let failure: Error | undefined;
  try {
    const progress = { done: false };
    for (const value of values) {
      await handler.consumeMessage(
        context,
        stream,
        state,
        value,
        {
          send: (_context, request) => {
            requests.push(request);
          }
        },
        {
          done: () => {
            progress.done = true;
          }
        }
      );
    }
    if (needsDone && !progress.done) throw new ContextDeadlineExceededError();
    for (const response of await server(requests)) {
      await handler.handleResponse(context, stream, state, response);
    }
  } catch (error: unknown) {
    failure = errorFromUnknown(error);
  }
  try {
    await handler.endRequest(context, stream, failure, state);
  } catch (error: unknown) {
    failure ??= errorFromUnknown(error);
  }
  return { requests, collected, errors, error: failure };
}
