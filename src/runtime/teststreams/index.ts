/**
 * What a unit test needs to call a business function without a running service:
 * an environment, a stream, a collector, SubStreams and Transactions that
 * answer at once, and the branches of a Case.
 */
import type { When } from "../../operators/functions.js";
import type { Collector } from "../collector.js";
import type { RuntimeConfig } from "../config/runtime-config.js";
import type { MessageContext } from "../context.js";
import type { Logger } from "../environment/log.js";
import type { Metrics } from "../environment/metrics/metrics.js";
import type { ConfigListener, ServiceEnvironment } from "../environment/runtime-environment.js";
import type { Tracing } from "../environment/tracing/tracing.js";
import { ContextDeadlineExceededError } from "../errors.js";
import { SerdeRegistry } from "../serde/registry.js";
import type { StreamSerde } from "../serde/serde.js";
import type { SubStream, SubStreamCollector, TypedSerializedStream } from "../stream.js";
import { TestLog } from "../testlog/index.js";
import { TestMetrics } from "../testmetrics/index.js";
import {
  TransactionDecision,
  type Transaction,
  type TransactionCollector
} from "../transaction.js";

/**
 * Stands for a graph: returns the results for one value. Without an answer the
 * waiting side fails at once with ContextDeadlineExceededError, as if the graph
 * had not answered in time.
 */
export type TestGraph<T, R> = (
  context: MessageContext,
  value: T
) => readonly R[] | Promise<readonly R[]>;

/**
 * A ServiceEnvironment for makers and handlers under test. Tracing is disabled,
 * as in a service without a tracing engine.
 */
export class TestEnvironment implements ServiceEnvironment {
  /** Everything that was logged. */
  public readonly logs = new TestLog();
  readonly #metrics = new TestMetrics();
  readonly #serdes = new SerdeRegistry();
  readonly #listeners: ConfigListener[] = [];

  public registerConfigListener(listener: ConfigListener): void {
    this.#listeners.push(listener);
  }

  /**
   * Delivers a changed configuration to the registered listeners. Like in a
   * running service, all of them verify it first; an error of one rejects it.
   */
  public reload(config: RuntimeConfig): void {
    for (const listener of this.#listeners) {
      const error = listener.verifyConfig(config);
      if (error !== undefined) throw error;
    }
    for (const listener of this.#listeners) listener.applyConfig(config);
  }

  public registerSubStreamCall(): void {
    // A test has no graph to validate.
  }

  public serdeRegistry(): SerdeRegistry {
    return this.#serdes;
  }

  public log(): Logger {
    return this.logs.defaultLogger();
  }

  public metrics(): Metrics {
    return this.#metrics;
  }

  public tracing(): Tracing | undefined {
    return undefined;
  }
}

/** A stream that only knows its environment. */
export class TestStream<T> implements TypedSerializedStream<T> {
  public readonly id = 1;
  public readonly name = "test";
  public readonly transformationName = "test";

  public constructor(private readonly environment: ServiceEnvironment = new TestEnvironment()) {}

  public runtimeEnvironment(): ServiceEnvironment {
    return this.environment;
  }

  public serde(): StreamSerde<T> {
    throw new Error("a test stream has no serde");
  }

  public typeName(): string {
    return "test";
  }
}

/** A collector that keeps the values. */
export class Collected<T> implements Collector<T> {
  public readonly values: T[] = [];

  public out(_context: MessageContext, value: T): void {
    this.values.push(value);
  }
}

/** A SubStream whose graph is the given function. */
export class TestSubStream<T, R> implements SubStream<T, R> {
  public constructor(private readonly graph: TestGraph<T, R>) {}

  public async consume(
    context: MessageContext,
    value: T,
    collector: SubStreamCollector<R>
  ): Promise<void> {
    for (const result of await this.graph(context, value)) {
      if (await collector.out(context, result)) return;
    }
    throw new ContextDeadlineExceededError();
  }
}

/** A Transaction whose graph is the given function. It works like TestSubStream. */
export class TestTransaction<T, R> implements Transaction<T, R> {
  /**
   * How the calls ended. Continue means that the collector decided nothing and
   * the transaction was rolled back.
   */
  public readonly decisions: TransactionDecision[] = [];

  public constructor(private readonly graph: TestGraph<T, R>) {}

  public async consume(
    context: MessageContext,
    value: T,
    collector: TransactionCollector<R>
  ): Promise<void> {
    for (const result of await this.graph(context, value)) {
      const decision = await collector.out(context, result);
      if (decision !== TransactionDecision.Continue) {
        this.decisions.push(decision);
        return;
      }
    }
    this.decisions.push(TransactionDecision.Continue);
    throw new ContextDeadlineExceededError();
  }
}

/** Creates a When branch of a Case. */
export function testBranch(name: string, valueType = "test"): When {
  return {
    name,
    valueType: () => valueType,
    whenConsumer: () => {
      throw new Error("a test branch has no consumer");
    }
  };
}
