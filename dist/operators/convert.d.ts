import { ConsumedStream } from "../runtime/consumed-stream.js";
import type { ConvertStreamConfig } from "../runtime/config/types.js";
import type { MessageContext } from "../runtime/context.js";
import type { Completion, TypedStream, TypedStreamConsumer } from "../runtime/stream.js";
export declare class ConvertStream<T, R> extends ConsumedStream<R> implements TypedStreamConsumer<T> {
    private readonly convert;
    constructor(config: ConvertStreamConfig, source: TypedStream<T>, convert: (value: T) => R);
    functionImplementation(): undefined;
    consume(context: MessageContext, value: T): Completion;
}
export declare function makeConvertStream<T, R>(config: ConvertStreamConfig, source: TypedStream<T>, convert: (value: T) => R): ConvertStream<T, R>;
//# sourceMappingURL=convert.d.ts.map