import { CallGroupStoppedError, CallNotStartedError, CallResult } from "../runtime/call-group.js";
import type { Collector } from "../runtime/collector.js";
import { ConsumedStream } from "../runtime/consumed-stream.js";
import { requireCallGroupStreamConfig } from "../runtime/config/streams.js";
import type { RuntimeConfig } from "../runtime/config/runtime-config.js";
import type { CallGroupStreamConfig } from "../runtime/config/types.js";
import type { MessageContext } from "../runtime/context.js";
import { configListenerEnvironment } from "../runtime/environment/config-listener-environment.js";
import { ContextDeadlineExceededError, errorFromUnknown } from "../runtime/errors.js";
import type { Completion, SubStreamHandle, TypedStream, TypedStreamConsumer } from "../runtime/stream.js";
import type { SubStreamEntry } from "../runtime/substream-calls.js";

export interface CallGroupFunction<T, S, R> {
  results(context: MessageContext, value: T, results: S, out: Collector<R>): Completion;
  /** Asked serially after each finished call. Do not retain or modify results. */
  done?(context: MessageContext, value: T, results: S): boolean;
}

type Finish = (write: () => void) => Promise<void>;

export interface GroupCall<T, S> {
  readonly entry: SubStreamEntry;
  readonly ordered: boolean;
  run(context: MessageContext, value: T, results: S, finish: Finish): Promise<void>;
}

function contextError(context: MessageContext): Error | undefined {
  if (context.signal().aborted) return errorFromUnknown(context.signal().reason);
  return context.cancelled() ? new ContextDeadlineExceededError() : undefined;
}

function groupCall<T, S, A, V>(entry: SubStreamHandle<A, V>,
  request: (context: MessageContext, value: T, results: S) => A | Promise<A>,
  result: (results: S) => CallResult<V>, ordered: boolean): GroupCall<T, S> {
  return {
    entry, ordered,
    async run(context, value, results, finish) {
      const outcome = new CallResult<V>();
      const initialError = contextError(context);
      if (initialError !== undefined) {
        outcome.err = new CallNotStartedError(initialError);
      } else {
        let attempted: { value: A } | { error: Error };
        try { attempted = { value: await request(context, value, results) }; }
        catch (error) { attempted = { error: errorFromUnknown(error) }; }
        const cancelled = contextError(context);
        if (cancelled !== undefined) {
          outcome.err = new CallNotStartedError(cancelled, "error" in attempted ? attempted.error : undefined);
        } else if ("error" in attempted) {
          outcome.err = attempted.error;
        } else {
          try {
            await entry.consume(context, attempted.value, { out: (_ctx, response) => {
              outcome.value = response;
              return true;
            } });
            outcome.err = undefined;
          } catch (error) {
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

export function makeGroupCall<T, S, A, V>(entry: SubStreamHandle<A, V>,
  request: (context: MessageContext, value: T) => A | Promise<A>,
  result: (results: S) => CallResult<V>): GroupCall<T, S> {
  return groupCall(entry, request, result, false);
}

export function makeOrderedGroupCall<T, S, A, V>(entry: SubStreamHandle<A, V>,
  request: (context: MessageContext, value: T, results: S) => A | Promise<A>,
  result: (results: S) => CallResult<V>): GroupCall<T, S> {
  return groupCall(entry, request, result, true);
}

interface Settings { readonly sequential: boolean; readonly stopEarly: boolean; readonly timeout: number }

export class CallGroupStream<T, S, R> extends ConsumedStream<R> implements TypedStreamConsumer<T> {
  #settings: Settings;

  public constructor(cfg: CallGroupStreamConfig, source: TypedStream<T>,
    private readonly function_: CallGroupFunction<T, S, R>, private readonly resultsFactory: () => S,
    private readonly calls: readonly GroupCall<T, S>[]) {
    const environment = source.runtimeEnvironment();
    super(cfg, environment, environment.serdeByName<R>(cfg.valueType));
    if (environment.isDurableWorkflow) throw new Error(`CallGroup ${cfg.name} cannot run in a Temporal Workflow`);
    if (calls.length === 0) throw new Error(`CallGroup ${cfg.name} has no calls`);
    this.#settings = this.parse(cfg);
    const makerEnv = configListenerEnvironment(environment, {
      kind: "stream", id: cfg.id, name: cfg.name, initialGeneration: environment.runtimeConfig().generation()
    });
    for (const call of calls) makerEnv.registerSubStreamCall(call.entry);
    makerEnv.registerConfigListener(this);
    source.setConsumer(this);
    environment.registerStream(this);
  }

  private parse(cfg: CallGroupStreamConfig): Settings {
    if (!Number.isSafeInteger(cfg.timeout) || cfg.timeout <= 0 || cfg.timeout > 9_223_372_036_854) {
      throw new Error(`CallGroup ${cfg.name} requires a positive, representable timeout`);
    }
    if (cfg.callMode !== "Parallel" && cfg.callMode !== "Sequential") throw new Error(`CallGroup ${cfg.name} has an unknown call mode`);
    if (cfg.callMode === "Parallel" && this.calls.some(call => call.ordered)) throw new Error(`CallGroup ${cfg.name} request methods read earlier results`);
    if (cfg.stopEarly && this.function_.done === undefined) throw new Error(`CallGroup ${cfg.name} cannot stop early without a done method`);
    return { sequential: cfg.callMode === "Sequential", stopEarly: cfg.stopEarly, timeout: cfg.timeout };
  }

  public verifyConfig(snapshot: RuntimeConfig): Error | undefined {
    try { this.parse(requireCallGroupStreamConfig(snapshot.streamById(this.id))); return undefined; }
    catch (error) { return errorFromUnknown(error); }
  }

  public applyConfig(snapshot: RuntimeConfig): void {
    this.#settings = this.parse(requireCallGroupStreamConfig(snapshot.streamById(this.id)));
  }

  public functionImplementation(): CallGroupFunction<T, S, R> { return this.function_; }

  public consume(context: MessageContext, value: T): Completion {
    if (!this.tracingEnabled(context)) return this.callAll(context, value);
    return this.traceCompletion(context, "stream.callgroup", ctx => this.callAll(ctx, value));
  }

  private async callAll(context: MessageContext, value: T): Promise<void> {
    const settings = this.#settings;
    const results = this.resultsFactory();
    const stop = new AbortController();
    const callContext = context.withExternalCancellation(stop.signal).bounded(settings.timeout);
    let completed = Promise.resolve();
    const finish: Finish = write => {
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
        for (const call of this.calls) await call.run(callContext, value, results, finish);
      } else {
        const settled = await Promise.allSettled(this.calls.map(call => call.run(callContext, value, results, finish)));
        for (const outcome of settled) if (outcome.status === "rejected") throw outcome.reason;
      }
    } finally { stop.abort(); }
    await this.function_.results(context, value, results, this);
  }
}

export function makeCallGroupStream<T, S, R>(config: CallGroupStreamConfig, source: TypedStream<T>,
  fn: CallGroupFunction<T, S, R>, resultsFactory: () => S, ...calls: GroupCall<T, S>[]): CallGroupStream<T, S, R> {
  return new CallGroupStream(config, source, fn, resultsFactory, calls);
}
