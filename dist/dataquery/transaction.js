/** Transactions of storage adapters. This part does not know any store. */
import { Lock } from "../internal/lock.js";
import { MessageContextKey } from "../runtime/context.js";
import { makeSinkStreamContext } from "../runtime/data-sink.js";
import { FunctionCollector } from "../runtime/collector.js";
import { err, str } from "../runtime/environment/log.js";
import { ContextDeadlineExceededError, errorFromUnknown } from "../runtime/errors.js";
import { TransactionAborted, TransactionClosed, TransactionDecision, TransactionError, TransactionNotStarted, TransactionOutcome, TransactionOutcomeUnknown, TransactionRequired } from "../runtime/transaction.js";
import { endpointMetrics } from "./metrics.js";
/**
 * Bounds COMMIT and ROLLBACK. They do not inherit the deadline of the call: a
 * decision taken after it is still executed.
 */
const END_TIMEOUT_MS = 5000;
/** One native transaction. The lock queues its operations. */
class Root {
    store;
    name;
    native;
    options;
    lock = new Lock();
    /** Forbids the commit. */
    failure;
    constructor(store, name, native, options) {
        this.store = store;
        this.name = name;
        this.native = native;
        this.options = options;
    }
}
const currentScope = new MessageContextKey(undefined);
const executingRoots = new MessageContextKey([]);
/**
 * The part of a transaction owned by one call. A nested call on the same store
 * has its own scope over the same root.
 */
export class TransactionScope {
    root;
    outer;
    #sealed = false;
    constructor(root, outer) {
        this.root = root;
        this.outer = outer;
    }
    static of(context) {
        return context.localValue(currentScope);
    }
    /** The open transaction of a store in this invocation. */
    static find(context, store) {
        let scope = TransactionScope.of(context);
        while (scope !== undefined && scope.root.store !== store)
            scope = scope.outer;
        return scope;
    }
    /** The innermost transaction, which selects the connection of a Statement. */
    static require(context, statement) {
        const scope = TransactionScope.of(context);
        if (scope === undefined)
            throw new TransactionRequired(statement);
        return scope;
    }
    seal() {
        this.#sealed = true;
    }
    checkOpen() {
        // eslint-disable-next-line @typescript-eslint/no-this-alias
        let scope = this;
        for (; scope !== undefined; scope = scope.outer) {
            if (scope.root === this.root && scope.#sealed)
                throw new TransactionClosed(this.root.name);
        }
    }
    /**
     * Turns a certain deadlock into an error: a function that holds the
     * connection waits for work that needs the same connection.
     */
    checkNotInsideOperation(context) {
        if (context.localValue(executingRoots).includes(this.root)) {
            throw new Error(`operation of Transaction "${this.root.name}" calls the same transaction before it has finished`);
        }
    }
    /** Runs one operation. `caller` is the context of the invocation, `context` of the request. */
    async operation(caller, context, run) {
        const root = this.root;
        this.checkNotInsideOperation(caller);
        this.checkOpen();
        const release = await root.lock.acquire(context.signal());
        const limit = new AbortController();
        try {
            this.checkOpen();
            let bounded = context.withLocalValue(executingRoots, [
                ...caller.localValue(executingRoots),
                root
            ]);
            if (root.native.operationTimeoutMs > 0) {
                bounded = bounded
                    .withExternalCancellation(limit.signal)
                    .bounded(root.native.operationTimeoutMs);
            }
            try {
                await run(root.native, bounded);
            }
            catch (cause) {
                const { error, usable } = await root.native.operationError(errorFromUnknown(cause));
                if (!usable)
                    root.failure ??= error;
                throw error;
            }
        }
        finally {
            limit.abort(); // Clears the timer of the operation.
            release();
        }
    }
}
/**
 * Keeps results while the connection is busy. Links are synchronous by default,
 * so the next operation may start inside an emission.
 */
export class Emissions {
    #pending = [];
    /** Given to the function of the operation. */
    context;
    /** Given to endRequest after the graph behind the operation has failed. */
    closed;
    constructor(stream, sc) {
        this.context = makeSinkStreamContext(stream, new FunctionCollector((context, value) => {
            this.#pending.push(() => sc.collect(context, value));
        }), new FunctionCollector((context, value) => {
            this.#pending.push(() => sc.errorCollect(context, value));
        }));
        const drop = new FunctionCollector(() => undefined);
        this.closed = makeSinkStreamContext(stream, drop, drop);
    }
    async deliver() {
        for (const emit of this.#pending)
            await emit();
    }
}
class Endpoint {
    stream;
    store;
    options;
    handler;
    #telemetry;
    constructor(stream, store, options, handler) {
        this.stream = stream;
        this.store = store;
        this.options = options;
        this.handler = handler;
        this.#telemetry = endpointMetrics(stream);
    }
    async runTransaction(context, value, body) {
        const telemetry = this.#telemetry;
        if (telemetry === undefined) {
            await this.#run(context, value, body);
            return;
        }
        const started = performance.now();
        telemetry.requests.inc(context);
        telemetry.active.inc();
        try {
            await this.#run(context, value, body);
        }
        catch (error) {
            (context.cancelled() ? telemetry.cancellations : telemetry.errors).inc(context);
            throw error;
        }
        finally {
            telemetry.active.dec();
            telemetry.duration.observe(context, (performance.now() - started) / 1000);
        }
    }
    async #run(context, value, body) {
        const tc = {
            stream: this.stream,
            logger: this.stream.runtimeEnvironment().log()
        };
        let options;
        let begun;
        try {
            options = this.options(this.#config());
            begun = await this.handler.beginRequest(context, tc, value, options);
            if (begun.error !== undefined)
                throw begun.error;
        }
        catch (cause) {
            throw new TransactionNotStarted(this.stream.name, cause);
        }
        const { outcome, error } = await this.#call(context, begun.context, options, body);
        try {
            await this.handler.endRequest(begun.context, tc, outcome, error, begun.state);
        }
        catch (cause) {
            const failure = errorFromUnknown(cause);
            if (error !== undefined && failure !== error)
                failure.cause ??= error;
            throw failure;
        }
        if (error !== undefined)
            throw error;
    }
    /** The current endpoint, so that a changed configuration applies to the next call. */
    #config() {
        const endpoint = this.stream
            .runtimeEnvironment()
            .runtimeConfig()
            .endpointById(this.stream.endpointId());
        if (endpoint === undefined ||
            !("queryOperation" in endpoint) ||
            endpoint.queryOperation !== "Transaction") {
            throw new Error(`Transaction ${this.stream.name} has no transaction endpoint`);
        }
        const config = endpoint;
        if (!config.enabled)
            throw new Error(`endpoint ${config.name} is disabled`);
        return config;
    }
    /** `invocation` carries the enclosing transactions; a handler may return another context. */
    async #open(invocation, context, options) {
        const enclosing = TransactionScope.of(invocation);
        const outer = TransactionScope.find(invocation, this.store.identity);
        if (outer !== undefined) {
            outer.checkNotInsideOperation(invocation);
            outer.checkOpen();
            this.store.checkJoin(outer.root.options, options);
            return { scope: new TransactionScope(outer.root, enclosing), joined: true };
        }
        context.signal().throwIfAborted();
        const native = await this.store.begin(context.signal(), this.stream.name, options);
        const root = new Root(this.store.identity, this.stream.name, native, options);
        return { scope: new TransactionScope(root, enclosing), joined: false };
    }
    async #call(invocation, context, options, body) {
        let opened;
        try {
            opened = await this.#open(invocation, context, options);
        }
        catch (cause) {
            return {
                outcome: TransactionOutcome.Failed,
                error: new TransactionNotStarted(this.stream.name, cause)
            };
        }
        const { scope, joined } = opened;
        let decision;
        try {
            decision = await body(context.withLocalValue(currentScope, scope), context, () => {
                scope.seal();
            });
        }
        catch (cause) {
            await this.#finish(context, scope, joined, TransactionDecision.Rollback);
            return { outcome: TransactionOutcome.RolledBack, error: errorFromUnknown(cause) };
        }
        const ending = await this.#finish(context, scope, joined, decision);
        if (decision !== TransactionDecision.Continue || ending.error !== undefined)
            return ending;
        const signal = context.signal();
        return {
            outcome: ending.outcome,
            error: signal.aborted ? errorFromUnknown(signal.reason) : new ContextDeadlineExceededError()
        };
    }
    /** Waits for the operation that is executing and refuses later ones. */
    async #finish(context, scope, joined, decision) {
        scope.seal();
        const root = scope.root;
        const release = await root.lock.acquire();
        try {
            if (joined)
                return this.#finishJoined(root, decision);
            if (decision === TransactionDecision.Commit && root.failure === undefined) {
                return await this.#commit(root.native);
            }
            await this.#rollback(context, root.native);
            return decision === TransactionDecision.Commit
                ? this.#aborted(root)
                : { outcome: TransactionOutcome.RolledBack };
        }
        finally {
            release();
        }
    }
    #aborted(root) {
        return {
            outcome: TransactionOutcome.Failed,
            error: new TransactionAborted(this.stream.name, root.failure)
        };
    }
    #finishJoined(root, decision) {
        if (decision !== TransactionDecision.Commit) {
            root.failure ??= new Error(`nested Transaction "${this.stream.name}" was rolled back`);
            return { outcome: TransactionOutcome.RolledBack };
        }
        return root.failure === undefined
            ? { outcome: TransactionOutcome.Joined }
            : this.#aborted(root);
    }
    async #commit(native) {
        try {
            await native.commit(AbortSignal.timeout(END_TIMEOUT_MS));
            return { outcome: TransactionOutcome.Committed };
        }
        catch (cause) {
            const error = cause instanceof TransactionError
                ? cause
                : new TransactionOutcomeUnknown(this.stream.name, cause);
            return {
                outcome: error instanceof TransactionOutcomeUnknown
                    ? TransactionOutcome.Unknown
                    : TransactionOutcome.Failed,
                error
            };
        }
    }
    async #rollback(context, native) {
        try {
            await native.rollback(AbortSignal.timeout(END_TIMEOUT_MS));
        }
        catch (cause) {
            // The connection is closed, so the store rolls back by itself.
            this.stream
                .runtimeEnvironment()
                .log()
                .warn(context, "Transaction rollback was not confirmed, the connection is closed", str("transaction", this.stream.name), err(errorFromUnknown(cause)));
        }
    }
}
/**
 * Connects a store to a Transaction. `options` reads the current endpoint
 * configuration for every call.
 */
export function makeTransactionEndpoint(stream, store, options, handler) {
    const endpoint = new Endpoint(stream, store, options, handler);
    stream.setTransactionEndpoint(endpoint);
    return endpoint;
}
//# sourceMappingURL=transaction.js.map