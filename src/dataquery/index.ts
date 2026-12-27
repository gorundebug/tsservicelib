import { endpointMetrics } from "./metrics.js";
import type { TypedQueryStream } from "../operators/query.js";
import { FunctionCollector } from "../runtime/collector.js";
import {
  makeSinkStreamContext,
  type SinkStreamContext as StreamContext
} from "../runtime/data-sink.js";
export { SinkStreamContext as StreamContext } from "../runtime/data-sink.js";
import type { MessageContext } from "../runtime/context.js";
import { errorFromUnknown } from "../runtime/errors.js";
import type { Completion, Consumer } from "../runtime/stream.js";
import { Emissions, TransactionScope, type NativeTransaction } from "./transaction.js";

export { makeTransactionEndpoint } from "./transaction.js";
export type {
  BeginTransaction,
  NativeTransaction,
  TransactionContext,
  TransactionHandler,
  TransactionStore
} from "./transaction.js";

/** Per-invocation state; begin failure skips execute and endRequest. */
export interface BeginRequest<HandlerState> {
  readonly context: MessageContext;
  readonly state: HandlerState;
  readonly error?: Error;
}

// JavaScript handlers may violate the typed contract; retain the boundary guard.
function hasRequestContext(value: unknown): value is MessageContext {
  return value !== undefined && value !== null;
}

export interface EndpointHandler<HandlerState, T, R, E> {
  beginRequest(
    context: MessageContext,
    sc: StreamContext<T, R, E>
  ): BeginRequest<HandlerState> | Promise<BeginRequest<HandlerState>>;
  /** Called once after successful beginRequest; failed begin owns partial cleanup.
   * Emit application completion through sc.collect, and mapped failures through sc.errorCollect.
   * The SDK supplies sc in every callback; do not retain it in request state.
   */
  endRequest(
    context: MessageContext,
    sc: StreamContext<T, R, E>,
    error: Error | undefined,
    state: HandlerState | undefined
  ): Completion;
}

/** Native adapter execution. Close cursor/body before returning or throwing.
 * No replay after partial output; no detached work or private delivery queue.
 */
export type Execute<HandlerState, T, R, E> = (
  context: MessageContext,
  sc: StreamContext<T, R, E>,
  state: HandlerState,
  value: T
) => Completion;

/** One cooperative deadline for native execution and application mapping.
 * Zero preserves only the caller's deadline. Finalization is outside this limit.
 */
export interface QueryOptions {
  readonly operationTimeoutMs?: number;
}

/** Execution on the connection of an open transaction, which the adapter must not end. */
export type ExecuteNative<HandlerState, T, R, E> = (
  native: NativeTransaction,
  context: MessageContext,
  sc: StreamContext<T, R, E>,
  state: HandlerState,
  value: T
) => Promise<void>;

interface Joining<HandlerState, T, R, E> {
  readonly scope: (context: MessageContext) => TransactionScope | undefined;
  readonly execute: ExecuteNative<HandlerState, T, R, E>;
}

/** Inside an open transaction of `store` the operation joins it and `execute` runs instead. */
export interface JoinOptions<HandlerState, T, R, E> {
  readonly store: object;
  readonly execute: ExecuteNative<HandlerState, T, R, E>;
}

export function makeEndpointConsumer<HandlerState, T, R, E>(
  stream: TypedQueryStream<T, R, E>,
  handler: EndpointHandler<HandlerState, T, R, E>,
  execute: Execute<HandlerState, T, R, E>,
  options: QueryOptions = {},
  join?: JoinOptions<HandlerState, T, R, E>
): Consumer<T> {
  return makeConsumer(
    stream,
    handler,
    execute,
    options,
    join && {
      scope: (context) => TransactionScope.find(context, join.store),
      execute: join.execute
    }
  );
}

/**
 * Connects a storage operation to a Statement. The innermost open transaction
 * of the invocation selects the connection.
 */
export function makeStatementConsumer<HandlerState, T, R, E>(
  stream: TypedQueryStream<T, R, E>,
  handler: EndpointHandler<HandlerState, T, R, E>,
  execute: ExecuteNative<HandlerState, T, R, E>
): Consumer<T> {
  const outside = (): never => {
    throw new Error("a Statement has no connection of its own");
  };
  return makeConsumer(
    stream,
    handler,
    outside,
    {},
    { scope: (context) => TransactionScope.require(context, stream.name), execute }
  );
}

function makeConsumer<HandlerState, T, R, E>(
  stream: TypedQueryStream<T, R, E>,
  handler: EndpointHandler<HandlerState, T, R, E>,
  execute: Execute<HandlerState, T, R, E>,
  options: QueryOptions,
  joining: Joining<HandlerState, T, R, E> | undefined
): Consumer<T> {
  const timeout = options.operationTimeoutMs ?? 0;
  if (!Number.isSafeInteger(timeout) || timeout < 0 || timeout > 2147483647) {
    throw new Error("Query operation timeout must be an integer in 0..2147483647");
  }
  const telemetry = endpointMetrics(stream);
  const consumer: Consumer<T> = {
    async consume(context, value): Promise<void> {
      const started = telemetry === undefined ? undefined : performance.now();
      telemetry?.requests.inc(context);
      telemetry?.active.inc();
      const out = new FunctionCollector<R>(
        telemetry === undefined
          ? (_ctx, result) => stream.consumeResult(context, result)
          : (ctx, result) => {
              telemetry.results.inc(ctx);
              return stream.consumeResult(context, result);
            }
      );
      const errors = new FunctionCollector<E>((_ctx, error) =>
        stream.errorStream().emit(context, error)
      );
      const sc = makeSinkStreamContext<T, R, E>(stream, out, errors);
      let handlerContext = context;
      let state: HandlerState | undefined;
      let error: Error | undefined;
      let cancelled = false;
      let began = false;
      let emissions: Emissions<T, R, E> | undefined;
      try {
        execution: try {
          const begun = await handler.beginRequest(context, sc);
          state = begun.state;
          if (!hasRequestContext(begun.context)) {
            error = begun.error ?? new Error("Query beginRequest returned no context");
          } else {
            handlerContext = begun.context;
            error = begun.error;
          }
          if (error === undefined) {
            began = true;
            handlerContext.signal().throwIfAborted();
            // The transaction belongs to the invocation, whatever context the handler returned.
            const transaction = joining?.scope(context);
            if (joining !== undefined && transaction !== undefined) {
              emissions = new Emissions(stream, sc);
              const kept = emissions.context;
              await transaction.operation(context, handlerContext, (native, operationContext) =>
                joining.execute(native, operationContext, kept, begun.state, value)
              );
              break execution;
            }
            const scope = timeout > 0 ? new AbortController() : undefined;
            const operationContext =
              scope === undefined
                ? handlerContext
                : handlerContext.withExternalCancellation(scope.signal).bounded(timeout);
            try {
              operationContext.signal().throwIfAborted();
              await execute(operationContext, sc, begun.state, value);
              operationContext.signal().throwIfAborted();
            } catch (cause) {
              cancelled = operationContext.signal().aborted;
              throw cause;
            } finally {
              // Uses the existing context timer/listener cleanup. Never race the
              // operation promise: its native cleanup completes before endRequest.
              scope?.abort();
            }
          }
        } catch (cause) {
          error = errorFromUnknown(cause);
        }
        if (emissions !== undefined) {
          // The connection is free now, so the graph behind this operation can use
          // it. A failure there is not a failure of this operation: it ends the
          // transaction, as any exception in its body.
          try {
            await emissions.deliver();
          } catch (cause: unknown) {
            error = errorFromUnknown(cause);
            await handler.endRequest(handlerContext, emissions.closed, error, state);
            throw cause;
          }
        }
        if (began) await handler.endRequest(handlerContext, sc, error, state);
      } finally {
        if (telemetry !== undefined && started !== undefined) {
          telemetry.active.dec();
          telemetry.duration.observe(context, (performance.now() - started) / 1000);
          if (error !== undefined) {
            const counter =
              cancelled || handlerContext.cancelled() ? telemetry.cancellations : telemetry.errors;
            counter.inc(context);
          }
        }
      }
    }
  };
  stream.setQueryConsumer(consumer);
  return consumer;
}
