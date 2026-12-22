import type { Collector } from "../runtime/collector.js";
import type { MessageContext } from "../runtime/context.js";
import type { KeyValue } from "../runtime/datastruct/key-value.js";
import type { Completion, Stream } from "../runtime/stream.js";
export interface When {
    readonly name: string;
    valueType(): string;
    whenConsumer(): Stream;
}
/** Resolve the When node identity once in buildSwitch, not for every message. */
export declare function whenIndex(whenItems: readonly When[], name: string): number;
export interface BuildSwitchFunction<T> {
    buildSwitch(stream: Stream, whenItems: readonly When[]): (value: Readonly<T>) => number;
}
/** JavaScript equivalent of Go's runtime-type Case selector. */
export declare function defaultBuildSwitch(stream: Stream, whenItems: readonly When[]): (value: unknown) => number;
export interface FilterFunction<T> {
    filter(context: MessageContext, stream: Stream, value: Readonly<T>): boolean | Promise<boolean>;
}
export interface DelayFunction<T> {
    duration(context: MessageContext, stream: Stream, value: Readonly<T>): number | Promise<number>;
    delayError(context: MessageContext, stream: Stream, value: Readonly<T>, error: unknown, out: Collector<T>): Completion;
}
export interface FlatMapFunction<T, R> {
    flatMap(context: MessageContext, stream: Stream, value: Readonly<T>, out: Collector<R>): Completion;
}
export interface KeyByFunction<T, K, V> {
    keyBy(context: MessageContext, stream: Stream, value: Readonly<T>, out: Collector<KeyValue<K, V>>): Completion;
}
export interface JoinFunction<K, L, R, O> {
    join(context: MessageContext, stream: Stream, key: K, left: readonly Readonly<L>[], right: readonly Readonly<R>[], out: Collector<O>, error: Error | undefined): boolean | Promise<boolean>;
}
export interface MapFunction<T, R> {
    map(context: MessageContext, stream: Stream, value: Readonly<T>, out: Collector<R>): Completion;
}
export interface MultiJoinFunction<K, T, R> {
    multiJoin(context: MessageContext, stream: Stream, key: K, values: readonly [readonly Readonly<T>[], ...(readonly (readonly unknown[])[])], out: Collector<R>, error: Error | undefined): boolean | Promise<boolean>;
}
export interface ProcessFunction<T, R, E> {
    process(context: MessageContext, stream: Stream, value: Readonly<T>, out: Collector<R>, errorOut: Collector<E>): Completion;
}
//# sourceMappingURL=functions.d.ts.map