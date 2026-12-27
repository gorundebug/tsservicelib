import type { StatementStreamConfig } from "../runtime/config/types.js";
import { ConsumedStream } from "../runtime/consumed-stream.js";
import type { MessageContext } from "../runtime/context.js";
import type { StreamSerde } from "../runtime/serde/serde.js";
import type { Completion, Consumer, TypedStream, TypedStreamConsumer } from "../runtime/stream.js";
import { ErrorStream } from "./error.js";
import type { TypedQueryStream } from "./query.js";

/** A Query without an endpoint: the transaction of the invocation selects the store. */
export class StatementStream<T, R, E>
  extends ConsumedStream<R>
  implements TypedQueryStream<T, R, E>, TypedStreamConsumer<T>
{
  readonly #errorStream: ErrorStream<E>;
  readonly #inputSerde: StreamSerde<T>;
  #queryConsumer: Consumer<T> | undefined;

  public constructor(config: StatementStreamConfig, source: TypedStream<T>) {
    const environment = source.runtimeEnvironment();
    super(config, environment, environment.serdeByName<R>(config.valueType));
    this.#inputSerde = source.serde();
    this.#errorStream = new ErrorStream(
      config,
      environment,
      environment.streamErrorSerde(config.id),
      this
    );
    source.setConsumer(this);
    environment.registerStream(this);
  }

  public endpointId(): undefined {
    return undefined;
  }

  public errorStream(): ErrorStream<E> {
    return this.#errorStream;
  }

  public setQueryConsumer(consumer: Consumer<T>): void {
    this.#queryConsumer = consumer;
  }

  public inputSerde(): StreamSerde<T> {
    return this.#inputSerde;
  }

  public consume(context: MessageContext, value: T): Completion {
    const consumer = this.#queryConsumer;
    if (consumer === undefined) return;
    return this.traceCompletion(context, "stream.statement", (spanContext) =>
      consumer.consume(spanContext, value)
    );
  }

  public consumeResult(context: MessageContext, value: R): Completion {
    return this.emit(context, value);
  }
}

export function makeStatementStream<T, R, E>(
  config: StatementStreamConfig,
  source: TypedStream<T>
): StatementStream<T, R, E> {
  return new StatementStream(config, source);
}
