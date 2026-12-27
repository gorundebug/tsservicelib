import { endpointMetrics } from "./metrics.js";
import { FunctionCollector } from "../runtime/collector.js";
import { makeSinkStreamContext } from "../runtime/data-sink.js";
export { SinkStreamContext as StreamContext } from "../runtime/data-sink.js";
import { errorFromUnknown } from "../runtime/errors.js";
import { Emissions, TransactionScope } from "./transaction.js";
export { makeTransactionEndpoint } from "./transaction.js";
// JavaScript handlers may violate the typed contract; retain the boundary guard.
function hasRequestContext(value) {
    return value !== undefined && value !== null;
}
export function makeEndpointConsumer(stream, handler, execute, options = {}, join) {
    return makeConsumer(stream, handler, execute, options, join && {
        scope: (context) => TransactionScope.find(context, join.store),
        execute: join.execute
    });
}
/**
 * Connects a storage operation to a Statement. The innermost open transaction
 * of the invocation selects the connection.
 */
export function makeStatementConsumer(stream, handler, execute) {
    const outside = () => {
        throw new Error("a Statement has no connection of its own");
    };
    return makeConsumer(stream, handler, outside, {}, { scope: (context) => TransactionScope.require(context, stream.name), execute });
}
function makeConsumer(stream, handler, execute, options, joining) {
    const timeout = options.operationTimeoutMs ?? 0;
    if (!Number.isSafeInteger(timeout) || timeout < 0 || timeout > 2147483647) {
        throw new Error("Query operation timeout must be an integer in 0..2147483647");
    }
    const telemetry = endpointMetrics(stream);
    const consumer = {
        async consume(context, value) {
            const started = telemetry === undefined ? undefined : performance.now();
            telemetry?.requests.inc(context);
            telemetry?.active.inc();
            const out = new FunctionCollector(telemetry === undefined
                ? (_ctx, result) => stream.consumeResult(context, result)
                : (ctx, result) => {
                    telemetry.results.inc(ctx);
                    return stream.consumeResult(context, result);
                });
            const errors = new FunctionCollector((_ctx, error) => stream.errorStream().emit(context, error));
            const sc = makeSinkStreamContext(stream, out, errors);
            let handlerContext = context;
            let state;
            let error;
            let cancelled = false;
            let began = false;
            let emissions;
            try {
                execution: try {
                    const begun = await handler.beginRequest(context, sc);
                    state = begun.state;
                    if (!hasRequestContext(begun.context)) {
                        error = begun.error ?? new Error("Query beginRequest returned no context");
                    }
                    else {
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
                            await transaction.operation(context, handlerContext, (native, operationContext) => joining.execute(native, operationContext, kept, begun.state, value));
                            break execution;
                        }
                        const scope = timeout > 0 ? new AbortController() : undefined;
                        const operationContext = scope === undefined
                            ? handlerContext
                            : handlerContext.withExternalCancellation(scope.signal).bounded(timeout);
                        try {
                            operationContext.signal().throwIfAborted();
                            await execute(operationContext, sc, begun.state, value);
                            operationContext.signal().throwIfAborted();
                        }
                        catch (cause) {
                            cancelled = operationContext.signal().aborted;
                            throw cause;
                        }
                        finally {
                            // Uses the existing context timer/listener cleanup. Never race the
                            // operation promise: its native cleanup completes before endRequest.
                            scope?.abort();
                        }
                    }
                }
                catch (cause) {
                    error = errorFromUnknown(cause);
                }
                if (emissions !== undefined) {
                    // The connection is free now, so the graph behind this operation can use
                    // it. A failure there is not a failure of this operation: it ends the
                    // transaction, as any exception in its body.
                    try {
                        await emissions.deliver();
                    }
                    catch (cause) {
                        error = errorFromUnknown(cause);
                        await handler.endRequest(handlerContext, emissions.closed, error, state);
                        throw cause;
                    }
                }
                if (began)
                    await handler.endRequest(handlerContext, sc, error, state);
            }
            finally {
                if (telemetry !== undefined && started !== undefined) {
                    telemetry.active.dec();
                    telemetry.duration.observe(context, (performance.now() - started) / 1000);
                    if (error !== undefined) {
                        const counter = cancelled || handlerContext.cancelled() ? telemetry.cancellations : telemetry.errors;
                        counter.inc(context);
                    }
                }
            }
        }
    };
    stream.setQueryConsumer(consumer);
    return consumer;
}
//# sourceMappingURL=index.js.map