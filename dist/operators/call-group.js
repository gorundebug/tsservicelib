import { CallGroupStoppedError, CallNotStartedError, CallResult } from "../runtime/call-group.js";
import { ConsumedStream } from "../runtime/consumed-stream.js";
import { requireCallGroupStreamConfig } from "../runtime/config/streams.js";
import { configListenerEnvironment } from "../runtime/environment/config-listener-environment.js";
import { ContextDeadlineExceededError, errorFromUnknown } from "../runtime/errors.js";
function contextError(context) {
    if (context.signal().aborted)
        return errorFromUnknown(context.signal().reason);
    return context.cancelled() ? new ContextDeadlineExceededError() : undefined;
}
function groupCall(entry, request, result, ordered) {
    return {
        entry, ordered,
        async run(context, value, results, finish) {
            const outcome = new CallResult();
            const initialError = contextError(context);
            if (initialError !== undefined) {
                outcome.err = new CallNotStartedError(initialError);
            }
            else {
                let attempted;
                try {
                    attempted = { value: await request(context, value, results) };
                }
                catch (error) {
                    attempted = { error: errorFromUnknown(error) };
                }
                const cancelled = contextError(context);
                if (cancelled !== undefined) {
                    outcome.err = new CallNotStartedError(cancelled, "error" in attempted ? attempted.error : undefined);
                }
                else if ("error" in attempted) {
                    outcome.err = attempted.error;
                }
                else {
                    try {
                        await entry.consume(context, attempted.value, { out: (_ctx, response) => {
                                outcome.value = response;
                                return true;
                            } });
                        outcome.err = undefined;
                    }
                    catch (error) {
                        const failure = errorFromUnknown(error);
                        outcome.err = contextError(context) instanceof CallGroupStoppedError
                            ? new CallGroupStoppedError(failure) : failure;
                    }
                }
            }
            await finish(() => {
                const slot = result(results);
                slot.value = outcome.value;
                slot.err = outcome.err;
            });
        }
    };
}
export function makeGroupCall(entry, request, result) {
    return groupCall(entry, request, result, false);
}
export function makeOrderedGroupCall(entry, request, result) {
    return groupCall(entry, request, result, true);
}
export class CallGroupStream extends ConsumedStream {
    function_;
    resultsFactory;
    calls;
    #settings;
    constructor(cfg, source, function_, resultsFactory, calls) {
        const environment = source.runtimeEnvironment();
        super(cfg, environment, environment.serdeByName(cfg.valueType));
        this.function_ = function_;
        this.resultsFactory = resultsFactory;
        this.calls = calls;
        if (environment.isDurableWorkflow)
            throw new Error(`CallGroup ${cfg.name} cannot run in a Temporal Workflow`);
        if (calls.length === 0)
            throw new Error(`CallGroup ${cfg.name} has no calls`);
        this.#settings = this.parse(cfg);
        const makerEnv = configListenerEnvironment(environment, {
            kind: "stream", id: cfg.id, name: cfg.name, initialGeneration: environment.runtimeConfig().generation()
        });
        for (const call of calls)
            makerEnv.registerSubStreamCall(call.entry);
        makerEnv.registerConfigListener(this);
        source.setConsumer(this);
        environment.registerStream(this);
    }
    parse(cfg) {
        if (!Number.isSafeInteger(cfg.timeout) || cfg.timeout <= 0 || cfg.timeout > 9_223_372_036_854) {
            throw new Error(`CallGroup ${cfg.name} requires a positive, representable timeout`);
        }
        if (cfg.callMode !== "Parallel" && cfg.callMode !== "Sequential")
            throw new Error(`CallGroup ${cfg.name} has an unknown call mode`);
        if (cfg.callMode === "Parallel" && this.calls.some(call => call.ordered))
            throw new Error(`CallGroup ${cfg.name} request methods read earlier results`);
        if (cfg.stopEarly && this.function_.done === undefined)
            throw new Error(`CallGroup ${cfg.name} cannot stop early without a done method`);
        return { sequential: cfg.callMode === "Sequential", stopEarly: cfg.stopEarly, timeout: cfg.timeout };
    }
    verifyConfig(snapshot) {
        try {
            this.parse(requireCallGroupStreamConfig(snapshot.streamById(this.id)));
            return undefined;
        }
        catch (error) {
            return errorFromUnknown(error);
        }
    }
    applyConfig(snapshot) {
        this.#settings = this.parse(requireCallGroupStreamConfig(snapshot.streamById(this.id)));
    }
    functionImplementation() { return this.function_; }
    consume(context, value) {
        if (!this.tracingEnabled(context))
            return this.callAll(context, value);
        return this.traceCompletion(context, "stream.callgroup", ctx => this.callAll(ctx, value));
    }
    async callAll(context, value) {
        const settings = this.#settings;
        const results = this.resultsFactory();
        const stop = new AbortController();
        const callContext = context.withExternalCancellation(stop.signal).bounded(settings.timeout);
        let completed = Promise.resolve();
        const finish = write => {
            completed = completed.then(() => {
                write();
                if (settings.stopEarly && !callContext.cancelled() && this.function_.done?.(callContext, value, results)) {
                    stop.abort(new CallGroupStoppedError());
                }
            });
            return completed;
        };
        try {
            if (settings.sequential) {
                for (const call of this.calls)
                    await call.run(callContext, value, results, finish);
            }
            else {
                const settled = await Promise.allSettled(this.calls.map(call => call.run(callContext, value, results, finish)));
                for (const outcome of settled)
                    if (outcome.status === "rejected")
                        throw outcome.reason;
            }
        }
        finally {
            stop.abort();
        }
        await this.function_.results(context, value, results, this);
    }
}
export function makeCallGroupStream(config, source, fn, resultsFactory, ...calls) {
    return new CallGroupStream(config, source, fn, resultsFactory, calls);
}
//# sourceMappingURL=call-group.js.map