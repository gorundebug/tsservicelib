import { CallResult } from "../runtime/call-group.js";
import type { Collector } from "../runtime/collector.js";
import { ConsumedStream } from "../runtime/consumed-stream.js";
import type { RuntimeConfig } from "../runtime/config/runtime-config.js";
import type { CallGroupStreamConfig } from "../runtime/config/types.js";
import type { MessageContext } from "../runtime/context.js";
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
export declare function makeGroupCall<T, S, A, V>(entry: SubStreamHandle<A, V>, request: (context: MessageContext, value: T) => A | Promise<A>, result: (results: S) => CallResult<V>): GroupCall<T, S>;
export declare function makeOrderedGroupCall<T, S, A, V>(entry: SubStreamHandle<A, V>, request: (context: MessageContext, value: T, results: S) => A | Promise<A>, result: (results: S) => CallResult<V>): GroupCall<T, S>;
export declare class CallGroupStream<T, S, R> extends ConsumedStream<R> implements TypedStreamConsumer<T> {
    #private;
    private readonly function_;
    private readonly resultsFactory;
    private readonly calls;
    constructor(cfg: CallGroupStreamConfig, source: TypedStream<T>, function_: CallGroupFunction<T, S, R>, resultsFactory: () => S, calls: readonly GroupCall<T, S>[]);
    private parse;
    verifyConfig(snapshot: RuntimeConfig): Error | undefined;
    applyConfig(snapshot: RuntimeConfig): void;
    functionImplementation(): CallGroupFunction<T, S, R>;
    consume(context: MessageContext, value: T): Completion;
    private callAll;
}
export declare function makeCallGroupStream<T, S, R>(config: CallGroupStreamConfig, source: TypedStream<T>, fn: CallGroupFunction<T, S, R>, resultsFactory: () => S, ...calls: GroupCall<T, S>[]): CallGroupStream<T, S, R>;
export {};
//# sourceMappingURL=call-group.d.ts.map