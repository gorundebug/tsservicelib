import { Lock } from "../internal/lock.js";
import type { TransactionStreamConfig } from "../runtime/config/types.js";
import { ConsumedStream } from "../runtime/consumed-stream.js";
import { type MessageContext, MessageContextKey } from "../runtime/context.js";
import type { RuntimeEnvironment } from "../runtime/environment/runtime-environment.js";
import { errorFromUnknown } from "../runtime/errors.js";
import type { StreamSerde } from "../runtime/serde/serde.js";
import type { Completion, TypedStream, TypedStreamConsumer } from "../runtime/stream.js";
import {
  TransactionDecision,
  TransactionNotStarted,
  type TransactionBody,
  type TransactionCollector,
  type TransactionEndpoint,
  type TransactionHandle,
  type TypedTransaction
} from "../runtime/transaction.js";
import { StreamLink } from "./stream-link.js";

class TransactionCall<R> {
  readonly #context: MessageContext;
  readonly #seal: () => void;
  readonly #lock = new Lock();
  readonly #ended = Promise.withResolvers<undefined>();
  #collector: TransactionCollector<R> | undefined;
  #decision: TransactionDecision = TransactionDecision.Continue;
  #failure: Error | undefined;

  public constructor(
    context: MessageContext,
    collector: TransactionCollector<R>,
    seal: () => void
  ) {
    this.#context = context;
    this.#collector = collector;
    this.#seal = seal;
  }

  /** Calls the collector even after the deadline: the application decides. */
  public async deliver(value: R): Promise<void> {
    if (this.#collector === undefined) return;
    const release = await this.#lock.acquire();
    try {
      const collector = this.#collector;
      // Another result has decided while this one waited.
      // eslint-disable-next-line @typescript-eslint/no-unnecessary-condition
      if (collector === undefined) return;
      const decision = await collector.out(this.#context, value);
      if (decision === TransactionDecision.Commit || decision === TransactionDecision.Rollback) {
        this.#decision = decision;
        this.#end();
      }
    } catch (cause: unknown) {
      this.#failure = errorFromUnknown(cause);
      this.#end();
      throw cause;
    } finally {
      release();
    }
  }

  /** Waits for a decision or for the end of the context. */
  public async wait(): Promise<void> {
    if (this.#collector === undefined || this.#context.cancelled()) return;
    const signal = this.#context.signal();
    const wake = (): void => {
      this.#ended.resolve(undefined);
    };
    signal.addEventListener("abort", wake, { once: true });
    if (signal.aborted) wake();
    try {
      await this.#ended.promise;
    } finally {
      signal.removeEventListener("abort", wake);
    }
  }

  /** Waits for a running callback, whose decision wins over the end of the context. */
  public async close(): Promise<void> {
    const release = await this.#lock.acquire();
    this.#collector = undefined;
    release();
  }

  public result(): TransactionDecision {
    if (this.#failure !== undefined) throw this.#failure;
    return this.#decision;
  }

  #end(): void {
    this.#collector = undefined;
    this.#seal();
    this.#ended.resolve(undefined);
  }
}

class ResultLink<T, R> extends StreamLink implements TypedStreamConsumer<R> {
  public constructor(
    entry: TransactionStream<T, R>,
    private readonly key: MessageContextKey<TransactionCall<R> | undefined>
  ) {
    super(entry);
  }

  public consume(context: MessageContext, value: R): Completion {
    return context.localValue(this.key)?.deliver(value);
  }
}

/**
 * Delivers results as a SubStream does; the endpoint owns the native
 * transaction. No work is started here: links alone decide where the body runs.
 */
export class TransactionStream<T, R>
  extends ConsumedStream<T>
  implements TransactionHandle<T, R>, TypedTransaction<T>
{
  readonly #call = new MessageContextKey<TransactionCall<R> | undefined>(undefined);
  #source: TypedStream<R> | undefined;
  #endpoint: TransactionEndpoint<T> | undefined;

  public constructor(
    config: TransactionStreamConfig,
    environment: RuntimeEnvironment,
    serde: StreamSerde<T>
  ) {
    super(config, environment, serde);
    if (config.idService !== environment.serviceConfig().id) {
      throw new Error("Transaction must belong to its execution service");
    }
    environment.registerStream(this);
    environment.registerRuntimeBuildable(this);
  }

  public override config(): TransactionStreamConfig {
    return super.config() as TransactionStreamConfig;
  }

  public endpointId(): number {
    return this.config().idEndpoint;
  }

  public override setConsumer(consumer: TypedStreamConsumer<T>): void {
    if (consumer.config().idService !== this.config().idService) {
      throw new Error("Transaction body must belong to the same service");
    }
    super.setConsumer(consumer);
  }

  public setSource(source: TypedStream<R>): void {
    if (source.id === this.id || source.config().idService !== this.config().idService) {
      throw new Error("Transaction source must be a different stream in the same service");
    }
    if (this.#source !== undefined) throw new Error("Transaction source is already configured");
    source.setConsumer(new ResultLink(this, this.#call));
    this.#source = source;
  }

  public setTransactionEndpoint(endpoint: TransactionEndpoint<T>): void {
    if (this.#endpoint !== undefined) {
      throw new Error(`Transaction ${this.name} already has an endpoint`);
    }
    this.#endpoint = endpoint;
  }

  public build(): void {
    this.#requireEndpoint();
  }

  public async consume(
    context: MessageContext,
    value: T,
    collector: TransactionCollector<R>
  ): Promise<void> {
    let endpoint: TransactionEndpoint<T>;
    try {
      endpoint = this.#requireEndpoint();
      if (this.runtimeEnvironment().isDurableWorkflow === true) {
        throw new Error("a durable Workflow cannot run a transaction, call it from an Activity");
      }
    } catch (cause: unknown) {
      throw new TransactionNotStarted(this.name, cause);
    }
    const body: TransactionBody = async (bodyContext, callerContext, seal) => {
      const call = new TransactionCall<R>(callerContext, collector, seal);
      try {
        await this.emit(bodyContext.withLocalValue(this.#call, call), value);
        await call.wait();
      } finally {
        await call.close();
      }
      return call.result();
    };
    await this.traceCompletion(context, "stream.transaction", (spanContext) =>
      endpoint.runTransaction(spanContext, value, body)
    );
  }

  #requireEndpoint(): TransactionEndpoint<T> {
    if (
      this.consumer() === undefined ||
      this.#source === undefined ||
      this.#endpoint === undefined
    ) {
      throw new Error(`Transaction ${this.name} requires a body, a result source and an endpoint`);
    }
    return this.#endpoint;
  }
}

export function makeTransactionStream<T, R>(
  config: TransactionStreamConfig,
  environment: RuntimeEnvironment
): TransactionStream<T, R> {
  return new TransactionStream(config, environment, environment.serdeByName<T>(config.valueType));
}
