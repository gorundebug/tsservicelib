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
import { SerdeRegistry } from "../serde/registry.js";
import type { StreamSerde } from "../serde/serde.js";
import type { SubStream, SubStreamCollector, TypedSerializedStream } from "../stream.js";
import { TestLog } from "../testlog/index.js";
import { TransactionDecision, type Transaction, type TransactionCollector } from "../transaction.js";
/**
 * Stands for a graph: returns the results for one value. Without an answer the
 * waiting side fails at once with ContextDeadlineExceededError, as if the graph
 * had not answered in time.
 */
export type TestGraph<T, R> = (context: MessageContext, value: T) => readonly R[] | Promise<readonly R[]>;
/**
 * A ServiceEnvironment for makers and handlers under test. Tracing is disabled,
 * as in a service without a tracing engine.
 */
export declare class TestEnvironment implements ServiceEnvironment {
    #private;
    /** Everything that was logged. */
    readonly logs: TestLog;
    registerConfigListener(listener: ConfigListener): void;
    /**
     * Delivers a changed configuration to the registered listeners. Like in a
     * running service, all of them verify it first; an error of one rejects it.
     */
    reload(config: RuntimeConfig): void;
    registerSubStreamCall(): void;
    serdeRegistry(): SerdeRegistry;
    log(): Logger;
    metrics(): Metrics;
    tracing(): Tracing | undefined;
}
/** A stream that only knows its environment. */
export declare class TestStream<T> implements TypedSerializedStream<T> {
    private readonly environment;
    readonly id = 1;
    readonly name = "test";
    readonly transformationName = "test";
    constructor(environment?: ServiceEnvironment);
    runtimeEnvironment(): ServiceEnvironment;
    serde(): StreamSerde<T>;
    typeName(): string;
}
/** A collector that keeps the values. */
export declare class Collected<T> implements Collector<T> {
    readonly values: T[];
    out(_context: MessageContext, value: T): void;
}
/** A SubStream whose graph is the given function. */
export declare class TestSubStream<T, R> implements SubStream<T, R> {
    private readonly graph;
    constructor(graph: TestGraph<T, R>);
    consume(context: MessageContext, value: T, collector: SubStreamCollector<R>): Promise<void>;
}
/** A Transaction whose graph is the given function. It works like TestSubStream. */
export declare class TestTransaction<T, R> implements Transaction<T, R> {
    private readonly graph;
    /**
     * How the calls ended. Continue means that the collector decided nothing and
     * the transaction was rolled back.
     */
    readonly decisions: TransactionDecision[];
    constructor(graph: TestGraph<T, R>);
    consume(context: MessageContext, value: T, collector: TransactionCollector<R>): Promise<void>;
}
/** Creates a When branch of a Case. */
export declare function testBranch(name: string, valueType?: string): When;
//# sourceMappingURL=index.d.ts.map