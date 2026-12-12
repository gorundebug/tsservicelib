import { FunctionCollector } from "../runtime/collector.js";
import type { MessageContext } from "../runtime/context.js";
import {
  makeStreamContext,
  type TypedInputStream,
  type StreamContext
} from "../runtime/data-source.js";
import { ContextDeadlineExceededError, errorFromUnknown } from "../runtime/errors.js";
import type { ScheduleEndpointFunction } from "../runtime/schedule.js";
import type { Completion } from "../runtime/stream.js";

/** Ordinary source lifecycle around a scheduler's native completion contract.
 * No completion registry: the adapter supplies its existing correlated wait.
 */
export async function runScheduleRequest<State, T, R, E, Result>(
  parent: MessageContext,
  stream: TypedInputStream<T, R, E>,
  handler: Pick<ScheduleEndpointFunction<State, T, R, E>, "beginRequest" | "endRequest">,
  consume: (context: MessageContext, sc: StreamContext<T, R, E>, state: State) => Completion,
  complete: (context: MessageContext) => Promise<Result>
): Promise<Result> {
  let accepting = true;
  const sc = makeStreamContext(
    stream,
    stream.resultStream(),
    new FunctionCollector((context, value: T) =>
      accepting ? stream.consume(context, value) : undefined
    ),
    new FunctionCollector((context, value: E) =>
      accepting ? stream.errorStream().consume(context, value) : undefined
    )
  );
  let context = parent;
  let state: State | undefined;
  let failure: Error | undefined;
  // Use a tagged result: undefined may itself be a valid one-way result.
  let result: { value: Result } | undefined;
  try {
    const begun = await handler.beginRequest(context, sc);
    context = begun.context;
    state = begun.state;
    throwIfCancelled(context);
    await consume(context, sc, begun.state);
    result = { value: await complete(context) };
  } catch (error: unknown) {
    failure = errorFromUnknown(error);
  }
  // EndRequest cannot submit new work into an activation that is tearing down.
  accepting = false;
  try {
    await handler.endRequest(context, sc, failure, state);
  } catch (error: unknown) {
    const cleanup = errorFromUnknown(error);
    failure =
      failure === undefined
        ? cleanup
        : new AggregateError([failure, cleanup], "Schedule execution and EndRequest both failed", {
            cause: failure
          });
  }
  if (failure !== undefined) throw failure;
  if (result === undefined) throw new Error("Schedule request ended without an outcome");
  return result.value;
}

/** Wait only for a native correlated result, bounded by the received context.
 * Never race a still-running user callback and finalize its resources early.
 */
export async function waitForInputResult<R>(
  context: MessageContext,
  result: Promise<R>
): Promise<R> {
  const signal = context.signal();
  let onAbort: () => void = () => undefined;
  const cancelled = new Promise<never>((_resolve, reject) => {
    onAbort = () => {
      try {
        throwIfCancelled(context);
      } catch (error: unknown) {
        reject(errorFromUnknown(error));
      }
    };
    signal.addEventListener("abort", onAbort, { once: true });
    if (context.cancelled()) onAbort();
  });
  try {
    // A reply already delivered to the Input wins over cancellation performed
    // immediately afterwards by its producer's cleanup, as in the Go backend.
    return await Promise.race([result, cancelled]);
  } finally {
    signal.removeEventListener("abort", onAbort);
  }
}

function throwIfCancelled(context: MessageContext): void {
  context.signal().throwIfAborted();
  // Deadline time may already have passed before its abort timer gets a turn.
  if (context.cancelled()) throw new ContextDeadlineExceededError();
}
