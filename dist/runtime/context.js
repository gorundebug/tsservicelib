import { ContextDeadlineExceededError } from "./errors.js";
export const STREAM_ID_HEADER = "x-stream-id";
export const TRACE_SAMPLING_HEADER = "x-trace";
export function newStreamId() {
    return globalThis.crypto.randomUUID();
}
const EMPTY_METADATA = new Map();
const STREAM_TRANSPORT_HEADERS = [STREAM_ID_HEADER];
const TRACING_TRANSPORT_HEADERS = [
    STREAM_ID_HEADER,
    TRACE_SAMPLING_HEADER,
    "traceparent",
    "tracestate",
    "baggage"
];
/** Identity-based, typed key for process-local invocation state. */
export class MessageContextKey {
    defaultValue;
    constructor(defaultValue) {
        this.defaultValue = defaultValue;
    }
}
/** Monotonic on Node.js and deterministic inside a Temporal Workflow isolate. */
function contextNow() {
    const performanceValue = Reflect.get(globalThis, "performance");
    if (typeof performanceValue === "object" && performanceValue !== null) {
        const now = Reflect.get(performanceValue, "now");
        if (typeof now === "function")
            return Number(Reflect.apply(now, performanceValue, []));
    }
    return Date.now();
}
function composeSignal(signal, deadline) {
    if (deadline === undefined)
        return signal;
    const controller = new AbortController();
    let timer;
    const abortFromParent = () => {
        clearTimeout(timer);
        signal.removeEventListener("abort", abortFromParent);
        if (!controller.signal.aborted)
            controller.abort(signal.reason);
    };
    const schedule = () => {
        // Node timers overflow above the signed 32-bit millisecond range.
        const remaining = Math.max(0, Math.ceil(deadline - contextNow()));
        timer = setTimeout(() => {
            if (deadline > contextNow()) {
                schedule();
                return;
            }
            signal.removeEventListener("abort", abortFromParent);
            if (!controller.signal.aborted)
                controller.abort(new ContextDeadlineExceededError());
        }, Math.min(remaining, 2_147_483_647));
        timer.unref?.();
    };
    schedule();
    signal.addEventListener("abort", abortFromParent, { once: true });
    // Cover an already-aborted parent and the generic EventTarget race between
    // inspecting a signal and subscribing to it.
    if (signal.aborted)
        abortFromParent();
    return controller.signal;
}
/** Portable equivalent of AbortSignal.any for runtimes such as Temporal isolates. */
export function combineAbortSignals(signals) {
    // Native composition uses weak dependencies: completed request contexts do not
    // leave strong listeners on long-lived assignment/task signals. Keep the
    // portable implementation for isolates without AbortSignal.any.
    if (typeof AbortSignal !== "undefined" && typeof AbortSignal.any === "function") {
        return AbortSignal.any([...signals]);
    }
    if (signals.length === 0)
        return new AbortController().signal;
    const first = signals[0];
    if (signals.length === 1 && first !== undefined)
        return first;
    const controller = new AbortController();
    const abort = (signal) => {
        if (!controller.signal.aborted)
            controller.abort(signal.reason);
        for (const candidate of signals) {
            const listener = listeners.get(candidate);
            if (listener !== undefined)
                candidate.removeEventListener("abort", listener);
        }
    };
    const listeners = new Map();
    for (const signal of signals) {
        if (listeners.has(signal))
            continue;
        if (signal.aborted) {
            abort(signal);
            return controller.signal;
        }
        const listener = () => {
            abort(signal);
        };
        listeners.set(signal, listener);
        signal.addEventListener("abort", listener, { once: true });
    }
    return controller.signal;
}
function boundedDeadline(current, timeoutMs) {
    const candidate = contextNow() + Math.max(0, timeoutMs);
    return current === undefined ? candidate : Math.min(current, candidate);
}
function childDeadline(current, requested) {
    if (requested === undefined)
        return current;
    return current === undefined ? requested : Math.min(current, requested);
}
export class Context {
    #state;
    constructor(signal = new AbortController().signal) {
        this.#state = { signal, deadline: undefined, samplingEnabled: false };
    }
    static background() {
        return new Context();
    }
    static fromState(state) {
        const context = new Context(state.signal);
        context.#state = state;
        return context;
    }
    state() {
        return this.#state;
    }
    signal() {
        return this.#state.signal;
    }
    deadline() {
        return this.#state.deadline;
    }
    remainingMs() {
        return this.#state.deadline === undefined
            ? undefined
            : Math.max(0, this.#state.deadline - contextNow());
    }
    cancelled() {
        return this.#state.signal.aborted || (this.#state.deadline ?? Infinity) <= contextNow();
    }
    samplingEnabled() {
        return this.#state.samplingEnabled;
    }
    withDeadline(deadline) {
        const effective = childDeadline(this.#state.deadline, deadline);
        if (effective === this.#state.deadline)
            return this;
        return Context.fromState({
            ...this.#state,
            deadline: effective,
            signal: composeSignal(this.#state.signal, effective)
        });
    }
    bounded(timeoutMs) {
        return this.withDeadline(boundedDeadline(this.#state.deadline, timeoutMs));
    }
    withExternalCancellation(signal) {
        if (signal === this.#state.signal)
            return this;
        return Context.fromState({
            ...this.#state,
            signal: combineAbortSignals([this.#state.signal, signal])
        });
    }
    withoutCancellation() {
        return Context.fromState({
            ...this.#state,
            signal: new AbortController().signal,
            deadline: undefined
        });
    }
    withSampling(enabled) {
        return Context.fromState({ ...this.#state, samplingEnabled: enabled });
    }
}
export class MessageContext extends Context {
    #messageState;
    constructor(signal = new AbortController().signal) {
        super(signal);
        this.#messageState = {
            ...this.state(),
            durableCallContext: undefined,
            localValues: undefined,
            metadata: undefined,
            openTelemetryContext: undefined,
            priority: undefined
        };
    }
    static fromContext(context) {
        return new MessageContext(context.signal())
            .withDeadline(context.deadline())
            .withSampling(context.samplingEnabled());
    }
    static fromMessageState(state) {
        const context = new MessageContext(state.signal);
        context.#messageState = state;
        return context;
    }
    clone(changes) {
        return MessageContext.fromMessageState({ ...this.#messageState, ...changes });
    }
    signal() {
        return this.#messageState.signal;
    }
    deadline() {
        return this.#messageState.deadline;
    }
    remainingMs() {
        return this.#messageState.deadline === undefined
            ? undefined
            : Math.max(0, this.#messageState.deadline - contextNow());
    }
    cancelled() {
        return (this.#messageState.signal.aborted || (this.#messageState.deadline ?? Infinity) <= contextNow());
    }
    samplingEnabled() {
        return this.#messageState.samplingEnabled;
    }
    withDeadline(deadline) {
        const effective = childDeadline(this.#messageState.deadline, deadline);
        if (effective === this.#messageState.deadline)
            return this;
        return this.clone({
            deadline: effective,
            signal: composeSignal(this.#messageState.signal, effective)
        });
    }
    bounded(timeoutMs) {
        return this.withDeadline(boundedDeadline(this.#messageState.deadline, timeoutMs));
    }
    withExternalCancellation(signal) {
        if (signal === this.#messageState.signal)
            return this;
        return this.clone({ signal: combineAbortSignals([this.#messageState.signal, signal]) });
    }
    withoutCancellation() {
        return this.clone({
            signal: new AbortController().signal,
            deadline: undefined
        });
    }
    withSampling(enabled) {
        const metadata = new Map(this.metadata());
        if (enabled) {
            metadata.set(TRACE_SAMPLING_HEADER, "1");
        }
        else {
            metadata.delete(TRACE_SAMPLING_HEADER);
        }
        return this.clone({
            metadata: metadata.size === 0 ? undefined : metadata,
            samplingEnabled: enabled
        });
    }
    metadata() {
        return this.#messageState.metadata ?? EMPTY_METADATA;
    }
    withMetadata(metadata) {
        const copy = new Map(metadata);
        const samplingEnabled = (copy.get(TRACE_SAMPLING_HEADER)?.length ?? 0) > 0 ||
            traceparentIsSampled(copy.get("traceparent"));
        return this.clone({ metadata: copy.size === 0 ? undefined : copy, samplingEnabled });
    }
    streamId() {
        const streamId = this.#messageState.metadata?.get(STREAM_ID_HEADER);
        return streamId === "" ? undefined : streamId;
    }
    /** An empty ID clears the current one, so the next Input generates its own. */
    withStreamId(streamId) {
        const metadata = new Map(this.metadata());
        if (streamId === "")
            metadata.delete(STREAM_ID_HEADER);
        else
            metadata.set(STREAM_ID_HEADER, streamId);
        return this.clone({ metadata: metadata.size === 0 ? undefined : metadata });
    }
    priority() {
        return this.#messageState.priority;
    }
    withPriority(priority) {
        return this.clone({ priority });
    }
    openTelemetryContext() {
        return this.#messageState.openTelemetryContext;
    }
    withOpenTelemetryContext(context) {
        return this.clone({ openTelemetryContext: context });
    }
    /** Local values survive derived contexts but are never serialized to transports. */
    withLocalValue(key, value) {
        return this.clone({ localValues: { key, value, parent: this.#messageState.localValues } });
    }
    localValue(key) {
        for (let binding = this.#messageState.localValues; binding !== undefined; binding = binding.parent) {
            // The value is stored with this exact typed key by withLocalValue.
            if (binding.key === key)
                return binding.value;
        }
        return key.defaultValue;
    }
    transportMetadata(tracingEnabled = true) {
        const result = new Map();
        const names = tracingEnabled ? TRACING_TRANSPORT_HEADERS : STREAM_TRANSPORT_HEADERS;
        for (const name of names) {
            const value = this.#messageState.metadata?.get(name);
            if (value !== undefined && !(name === STREAM_ID_HEADER && value === "")) {
                result.set(name, value);
            }
        }
        return result;
    }
    /** @internal Attaches processing-side Activity state without serializing it. */
    withDurableCallContext(durable) {
        return this.clone({ durableCallContext: durable });
    }
    /** @internal Returns local state owned by the receiving Activity adapter. */
    durableCallContext() {
        return this.#messageState.durableCallContext;
    }
}
function traceparentIsSampled(value) {
    if (value === undefined) {
        return false;
    }
    const fields = value.split("-");
    const flags = fields[3];
    if (fields.length !== 4 || flags?.length !== 2) {
        return false;
    }
    const parsed = Number.parseInt(flags, 16);
    return Number.isFinite(parsed) && (parsed & 1) === 1;
}
//# sourceMappingURL=context.js.map