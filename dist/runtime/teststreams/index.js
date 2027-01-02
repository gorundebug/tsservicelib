import { ContextDeadlineExceededError } from "../errors.js";
import { SerdeRegistry } from "../serde/registry.js";
import { TestLog } from "../testlog/index.js";
import { TestMetrics } from "../testmetrics/index.js";
import { TransactionDecision } from "../transaction.js";
/**
 * A ServiceEnvironment for makers and handlers under test. Tracing is disabled,
 * as in a service without a tracing engine.
 */
export class TestEnvironment {
    /** Everything that was logged. */
    logs = new TestLog();
    #metrics = new TestMetrics();
    #serdes = new SerdeRegistry();
    #listeners = [];
    registerConfigListener(listener) {
        this.#listeners.push(listener);
    }
    /**
     * Delivers a changed configuration to the registered listeners. Like in a
     * running service, all of them verify it first; an error of one rejects it.
     */
    reload(config) {
        for (const listener of this.#listeners) {
            const error = listener.verifyConfig(config);
            if (error !== undefined)
                throw error;
        }
        for (const listener of this.#listeners)
            listener.applyConfig(config);
    }
    registerSubStreamCall() {
        // A test has no graph to validate.
    }
    serdeRegistry() {
        return this.#serdes;
    }
    log() {
        return this.logs.defaultLogger();
    }
    metrics() {
        return this.#metrics;
    }
    tracing() {
        return undefined;
    }
}
/** A stream that only knows its environment. */
export class TestStream {
    environment;
    id = 1;
    name = "test";
    transformationName = "test";
    constructor(environment = new TestEnvironment()) {
        this.environment = environment;
    }
    runtimeEnvironment() {
        return this.environment;
    }
    serde() {
        throw new Error("a test stream has no serde");
    }
    typeName() {
        return "test";
    }
}
/** A collector that keeps the values. */
export class Collected {
    values = [];
    out(_context, value) {
        this.values.push(value);
    }
}
/** A SubStream whose graph is the given function. */
export class TestSubStream {
    graph;
    constructor(graph) {
        this.graph = graph;
    }
    async consume(context, value, collector) {
        for (const result of await this.graph(context, value)) {
            if (await collector.out(context, result))
                return;
        }
        throw new ContextDeadlineExceededError();
    }
}
/** A Transaction whose graph is the given function. It works like TestSubStream. */
export class TestTransaction {
    graph;
    /**
     * How the calls ended. Continue means that the collector decided nothing and
     * the transaction was rolled back.
     */
    decisions = [];
    constructor(graph) {
        this.graph = graph;
    }
    async consume(context, value, collector) {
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
export function testBranch(name, valueType = "test") {
    return {
        name,
        valueType: () => valueType,
        whenConsumer: () => {
            throw new Error("a test branch has no consumer");
        }
    };
}
//# sourceMappingURL=index.js.map