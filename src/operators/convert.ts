import { ConsumedStream } from "../runtime/consumed-stream.js";
import type { ConvertStreamConfig } from "../runtime/config/types.js";
import type { MessageContext } from "../runtime/context.js";
import type { Completion, TypedStream, TypedStreamConsumer } from "../runtime/stream.js";

export class ConvertStream<T, R> extends ConsumedStream<R> implements TypedStreamConsumer<T> {
  public constructor(config: ConvertStreamConfig, source: TypedStream<T>, private readonly convert: (value: T) => R) {
    const environment = source.runtimeEnvironment();
    super(config, environment, environment.serdeByName<R>(config.valueType));
    source.setConsumer(this);
    environment.registerStream(this);
  }

  public functionImplementation(): undefined { return undefined; }

  public consume(context: MessageContext, value: T): Completion {
    if (!this.tracingEnabled(context)) return this.emit(context, this.convert(value));
    return this.traceCompletion(context, "stream.convert", (spanContext) =>
      this.emit(spanContext, this.convert(value)));
  }
}

export function makeConvertStream<T, R>(config: ConvertStreamConfig, source: TypedStream<T>, convert: (value: T) => R): ConvertStream<T, R> {
  return new ConvertStream(config, source, convert);
}
