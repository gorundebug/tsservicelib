import type { MessageContext } from "../runtime/context.js";
import { type TypedInputStream, type StreamContext } from "../runtime/data-source.js";
import type { ScheduleEndpointFunction } from "../runtime/schedule.js";
import type { Completion } from "../runtime/stream.js";
/** Ordinary source lifecycle around a scheduler's native completion contract.
 * No completion registry: the adapter supplies its existing correlated wait.
 */
export declare function runScheduleRequest<State, T, R, E, Result>(parent: MessageContext, stream: TypedInputStream<T, R, E>, handler: Pick<ScheduleEndpointFunction<State, T, R, E>, "beginRequest" | "endRequest">, consume: (context: MessageContext, sc: StreamContext<T, R, E>, state: State) => Completion, complete: (context: MessageContext) => Promise<Result>): Promise<Result>;
/** Wait only for a native correlated result, bounded by the received context.
 * Never race a still-running user callback and finalize its resources early.
 */
export declare function waitForInputResult<R>(context: MessageContext, result: Promise<R>): Promise<R>;
//# sourceMappingURL=schedule-request.d.ts.map