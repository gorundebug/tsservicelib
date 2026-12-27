import { Lock } from "../internal/lock.js";
import { ConsumedStream } from "../runtime/consumed-stream.js";
import { MessageContextKey } from "../runtime/context.js";
import { errorFromUnknown } from "../runtime/errors.js";
import { TransactionDecision, TransactionNotStarted } from "../runtime/transaction.js";
import { StreamLink } from "./stream-link.js";
class TransactionCall {
    #context;
    #seal;
    #lock = new Lock();
    #ended = Promise.withResolvers();
    #collector;
    #decision = TransactionDecision.Continue;
    #failure;
    constructor(context, collector, seal) {
        this.#context = context;
        this.#collector = collector;
        this.#seal = seal;
    }
    /** Calls the collector even after the deadline: the application decides. */
    async deliver(value) {
        if (this.#collector === undefined)
            return;
        const release = await this.#lock.acquire();
        try {
            const collector = this.#collector;
            // Another result has decided while this one waited.
            // eslint-disable-next-line @typescript-eslint/no-unnecessary-condition
            if (collector === undefined)
                return;
            const decision = await collector.out(this.#context, value);
            if (decision === TransactionDecision.Commit || decision === TransactionDecision.Rollback) {
                this.#decision = decision;
                this.#end();
            }
        }
        catch (cause) {
            this.#failure = errorFromUnknown(cause);
            this.#end();
            throw cause;
        }
        finally {
            release();
        }
    }
    /** Waits for a decision or for the end of the context. */
    async wait() {
        if (this.#collector === undefined || this.#context.cancelled())
            return;
        const signal = this.#context.signal();
        const wake = () => {
            this.#ended.resolve(undefined);
        };
        signal.addEventListener("abort", wake, { once: true });
        if (signal.aborted)
            wake();
        try {
            await this.#ended.promise;
        }
        finally {
            signal.removeEventListener("abort", wake);
        }
    }
    /** Waits for a running callback, whose decision wins over the end of the context. */
    async close() {
        const release = await this.#lock.acquire();
        this.#collector = undefined;
        release();
    }
    result() {
        if (this.#failure !== undefined)
            throw this.#failure;
        return this.#decision;
    }
    #end() {
        this.#collector = undefined;
        this.#seal();
        this.#ended.resolve(undefined);
    }
}
class ResultLink extends StreamLink {
    key;
    constructor(entry, key) {
        super(entry);
        this.key = key;
    }
    consume(context, value) {
        return context.localValue(this.key)?.deliver(value);
    }
}
/**
 * Delivers results as a SubStream does; the endpoint owns the native
 * transaction. No work is started here: links alone decide where the body runs.
 */
export class TransactionStream extends ConsumedStream {
    #call = new MessageContextKey(undefined);
    #source;
    #endpoint;
    constructor(config, environment, serde) {
        super(config, environment, serde);
        if (config.idService !== environment.serviceConfig().id) {
            throw new Error("Transaction must belong to its execution service");
        }
        environment.registerStream(this);
        environment.registerRuntimeBuildable(this);
    }
    config() {
        return super.config();
    }
    endpointId() {
        return this.config().idEndpoint;
    }
    setConsumer(consumer) {
        if (consumer.config().idService !== this.config().idService) {
            throw new Error("Transaction body must belong to the same service");
        }
        super.setConsumer(consumer);
    }
    setSource(source) {
        if (source.id === this.id || source.config().idService !== this.config().idService) {
            throw new Error("Transaction source must be a different stream in the same service");
        }
        if (this.#source !== undefined)
            throw new Error("Transaction source is already configured");
        source.setConsumer(new ResultLink(this, this.#call));
        this.#source = source;
    }
    setTransactionEndpoint(endpoint) {
        if (this.#endpoint !== undefined) {
            throw new Error(`Transaction ${this.name} already has an endpoint`);
        }
        this.#endpoint = endpoint;
    }
    build() {
        this.#requireEndpoint();
    }
    async consume(context, value, collector) {
        let endpoint;
        try {
            endpoint = this.#requireEndpoint();
            if (this.runtimeEnvironment().isDurableWorkflow === true) {
                throw new Error("a durable Workflow cannot run a transaction, call it from an Activity");
            }
        }
        catch (cause) {
            throw new TransactionNotStarted(this.name, cause);
        }
        const body = async (bodyContext, callerContext, seal) => {
            const call = new TransactionCall(callerContext, collector, seal);
            try {
                await this.emit(bodyContext.withLocalValue(this.#call, call), value);
                await call.wait();
            }
            finally {
                await call.close();
            }
            return call.result();
        };
        await this.traceCompletion(context, "stream.transaction", (spanContext) => endpoint.runTransaction(spanContext, value, body));
    }
    #requireEndpoint() {
        if (this.consumer() === undefined ||
            this.#source === undefined ||
            this.#endpoint === undefined) {
            throw new Error(`Transaction ${this.name} requires a body, a result source and an endpoint`);
        }
        return this.#endpoint;
    }
}
export function makeTransactionStream(config, environment) {
    return new TransactionStream(config, environment, environment.serdeByName(config.valueType));
}
//# sourceMappingURL=transaction.js.map