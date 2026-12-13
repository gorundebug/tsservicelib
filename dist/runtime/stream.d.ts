import type { MessageContext } from "./context.js";
import { type StreamConfig } from "./config/types.js";
import type { RuntimeEnvironment, ServiceEnvironment } from "./environment/runtime-environment.js";
import { type StartedSpan } from "./environment/tracing/tracing.js";
import type { StreamSerde } from "./serde/serde.js";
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
export declare class SubStreamCollectorFunc<R> implements SubStreamCollector<R> {
    private readonly collect;
    constructor(collect: (context: MessageContext, value: R) => boolean | Promise<boolean>);
    out(context: MessageContext, value: R): boolean | Promise<boolean>;
}
export interface SubStream<T, R> {
    consume(context: MessageContext, value: T, collector: SubStreamCollector<R>): Promise<void>;
}
export interface Caller<T> extends Consumer<T> {
    isAsync(): boolean;
}
export interface TypedStreamConsumer<T> extends RuntimeStream, Consumer<T> {
}
export interface TypedConsumedStream<T> extends TypedStream<T>, TypedStreamConsumer<T> {
}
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
 * Direct delivery preserves FunctionCall semantics. The async bit is graph
 * metadata and never turns this call into detached work.
 */
export declare class FunctionCaller<T> implements Caller<T> {
    #private;
    constructor(consumer: Consumer<T>, async?: boolean);
    isAsync(): boolean;
    consume(context: MessageContext, value: T): Completion;
}
/** Stores only immutable graph identity; reloadable config is resolved elsewhere by ID. */
export declare class ServiceStream implements RuntimeStream {
    #private;
    readonly transformationName: string;
    constructor(config: StreamConfig, environment: RuntimeEnvironment);
    get id(): number;
    get name(): string;
    runtimeEnvironment(): RuntimeEnvironment;
    config(): StreamConfig;
    protected tracingEnabled(context: MessageContext): boolean;
    protected startSpan(context: MessageContext, operation: string): StartedSpan | undefined;
    protected traceCompletion(context: MessageContext, operation: string, consume: (spanContext: MessageContext) => Completion): Completion;
}
//# sourceMappingURL=stream.d.ts.map