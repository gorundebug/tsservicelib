import type { MessageContext } from "./context.js";
import { transformationName, type StreamConfig } from "./config/types.js";
import type { RuntimeEnvironment, ServiceEnvironment } from "./environment/runtime-environment.js";
import {
  stringAttribute,
  type Attribute,
  type StartedSpan,
  type Tracer
} from "./environment/tracing/tracing.js";
import type { StreamSerde } from "./serde/serde.js";
import type { SubStreamEntry } from "./substream-calls.js";

export type Completion = void | Promise<void>;

export interface Stream {
  readonly id: number;
  readonly name: string;
  readonly transformationName: string;
  runtimeEnvironment(): ServiceEnvironment;
}

export interface RuntimeStream extends Stream {
  runtimeEnvironment(): RuntimeEnvironment;
  config(): StreamConfig;
}

export interface Consumer<T> {
  consume(context: MessageContext, value: T): Completion;
}

export interface SubStreamCollector<R> {
  out(context: MessageContext, value: R): boolean | Promise<boolean>;
}

export class SubStreamCollectorFunc<R> implements SubStreamCollector<R> {
  public constructor(
    private readonly collect: (context: MessageContext, value: R) => boolean | Promise<boolean>
  ) {}

  public out(context: MessageContext, value: R): boolean | Promise<boolean> {
    return this.collect(context, value);
  }
}

export interface SubStream<T, R> {
  consume(context: MessageContext, value: T, collector: SubStreamCollector<R>): Promise<void>;
}

/**
 * A callable SubStream that knows its configuration. The accessors of a
 * generated service return it before the graph is built. Business functions
 * need only SubStream.
 */
export interface SubStreamHandle<T, R> extends SubStream<T, R>, SubStreamEntry {}

export type Caller<T> = Consumer<T>;

export interface TypedStreamConsumer<T> extends RuntimeStream, Consumer<T> {}

export interface TypedConsumedStream<T> extends TypedStream<T>, TypedStreamConsumer<T> {}

export interface TypedSerializedStream<T> extends Stream {
  serde(): StreamSerde<T>;
  typeName(): string;
}

export interface TypedStream<T> extends RuntimeStream {
  serde(): StreamSerde<T>;
  typeName(): string;
  consumer(): TypedStreamConsumer<T> | undefined;
  consumers(): readonly RuntimeStream[];
  setConsumer(consumer: TypedStreamConsumer<T>): void;
}

export interface CallerFactory {
  create<T>(source: RuntimeStream, consumer: TypedStreamConsumer<T>): Caller<T>;
}

/**
 * Direct delivery preserves FunctionCall semantics.
 */
export class FunctionCaller<T> implements Caller<T> {
  readonly #consumer: Consumer<T>;

  public constructor(consumer: Consumer<T>) {
    this.#consumer = consumer;
  }

  public consume(context: MessageContext, value: T): Completion {
    return this.#consumer.consume(context, value);
  }
}

/** Stores only immutable graph identity; reloadable config is resolved elsewhere by ID. */
export class ServiceStream implements RuntimeStream {
  readonly #id: number;
  readonly #environment: RuntimeEnvironment;
  readonly #name: string;
  readonly #traceAttributes: readonly Attribute[] | undefined;
  readonly #tracer: Tracer | undefined;
  public readonly transformationName: string;

  public constructor(config: StreamConfig, environment: RuntimeEnvironment) {
    this.#id = config.id;
    this.#environment = environment;
    this.#tracer = environment.tracing()?.tracer(environment.serviceConfig().name);
    this.#name = config.name;
    this.#traceAttributes =
      this.#tracer === undefined
        ? undefined
        : Object.freeze([
            Object.freeze(stringAttribute("stream", config.name)),
            Object.freeze(stringAttribute("pipeline", config.pipeline)),
            Object.freeze(stringAttribute("component", config.component ?? ""))
          ]);
    this.transformationName = transformationName(config.type);
  }

  public get id(): number {
    return this.#id;
  }

  public get name(): string {
    return this.#name;
  }

  public runtimeEnvironment(): RuntimeEnvironment {
    return this.#environment;
  }

  public config(): StreamConfig {
    const config = this.#environment.runtimeConfig().streamById(this.#id);
    if (config === undefined) {
      throw new Error(`stream config ${String(this.#id)} not found`);
    }
    return config;
  }

  protected tracingEnabled(context: MessageContext): boolean {
    return this.#tracer !== undefined && context.samplingEnabled();
  }

  protected startSpan(context: MessageContext, operation: string): StartedSpan | undefined {
    if (!this.tracingEnabled(context)) {
      return undefined;
    }
    return this.#tracer?.start(context, operation, this.#traceAttributes);
  }

  protected traceCompletion(
    context: MessageContext,
    operation: string,
    consume: (spanContext: MessageContext) => Completion
  ): Completion {
    if (!this.tracingEnabled(context)) {
      return consume(context);
    }
    const started = this.startSpan(context, operation);
    if (started === undefined) {
      return consume(context);
    }
    let completion: Completion;
    try {
      completion = consume(started.context);
    } catch (error: unknown) {
      started.span.end();
      throw error;
    }
    if (completion === undefined) {
      started.span.end();
      return;
    }
    return completion.finally(() => {
      started.span.end();
    });
  }
}
