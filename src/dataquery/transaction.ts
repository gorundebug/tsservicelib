/** Transactions of storage adapters. This part does not know any store. */
import { Lock } from "../internal/lock.js";
import type { EndpointConfig, QueryEndpointConfig } from "../runtime/config/types.js";
import { type MessageContext, MessageContextKey } from "../runtime/context.js";
import type { SinkStreamContext } from "../runtime/data-sink.js";
import { makeSinkStreamContext } from "../runtime/data-sink.js";
import { FunctionCollector } from "../runtime/collector.js";
import { err, str, type Logger } from "../runtime/environment/log.js";
import { ContextDeadlineExceededError, errorFromUnknown } from "../runtime/errors.js";
import type { Completion, TypedSerializedStream, TypedStream } from "../runtime/stream.js";
import {
  TransactionAborted,
  TransactionClosed,
  TransactionDecision,
  TransactionError,
  TransactionNotStarted,
  TransactionOutcome,
  TransactionOutcomeUnknown,
  TransactionRequired,
  type TransactionBody,
  type TransactionEndpoint,
  type TypedTransaction
} from "../runtime/transaction.js";
import { endpointMetrics } from "./metrics.js";

/**
 * Bounds COMMIT and ROLLBACK. They do not inherit the deadline of the call: a
 * decision taken after it is still executed.
 */
const END_TIMEOUT_MS = 5000;

/**
 * One open transaction on one connection; the scope calls it sequentially.
 *
 * commit and rollback release the connection and settle soon after the signal
 * is aborted. When the end is not confirmed, they close the connection instead
 * of returning it to the pool.
 */
export interface NativeTransaction {
  /** Milliseconds for one operation, zero for no limit. */
  readonly operationTimeoutMs: number;
  /**
   * Throws TransactionAborted, TransactionConflict, TransactionCommitFailed or
   * TransactionOutcomeUnknown with the original error as the cause.
   */
  commit(signal: AbortSignal): Promise<void>;
  rollback(signal: AbortSignal): Promise<void>;
  /**
   * Translates the failure of one operation and tells whether the transaction
   * can still be committed. Stores differ in this.
   */
  operationError(error: Error): Promise<{ readonly error: Error; readonly usable: boolean }>;
}

/** What a storage adapter implements. */
export interface TransactionStore<Native extends NativeTransaction, Options> {
  /** The same object for all endpoints sharing one pool. */
  readonly identity: object;
  /** `transaction` is the name for errors. */
  begin(signal: AbortSignal, transaction: string, options: Options): Promise<Native>;
  /** Refuses a nested call that needs more than the outer one gives. */
  checkJoin(outer: Options, inner: Options): void;
}

/** Framework metadata for a transaction endpoint. */
export interface TransactionContext {
  readonly stream: TypedSerializedStream<unknown>;
  readonly logger: Logger;
}

export interface BeginTransaction<HandlerState> {
  /** The context of this call. Bound it here to set a deadline. */
  readonly context: MessageContext;
  readonly state: HandlerState;
  readonly error?: Error;
}

/**
 * The endpoint function of a Transaction.
 *
 * beginRequest runs before the transaction opens. It may change the options,
 * return a bounded context, or refuse by an error; then nothing is started and
 * endRequest is not called. endRequest runs after the end.
 */
export interface TransactionHandler<HandlerState, T, Options> {
  beginRequest(
    context: MessageContext,
    tc: TransactionContext,
    value: T,
    options: Options
  ): BeginTransaction<HandlerState> | Promise<BeginTransaction<HandlerState>>;
  endRequest(
    context: MessageContext,
    tc: TransactionContext,
    outcome: TransactionOutcome,
    error: Error | undefined,
    state: HandlerState
  ): Completion;
}

/** One native transaction. The lock queues its operations. */
class Root {
  public readonly lock = new Lock();
  /** Forbids the commit. */
  public failure: Error | undefined;

  public constructor(
    public readonly store: object,
    public readonly name: string,
    public readonly native: NativeTransaction,
    public readonly options: unknown
  ) {}
}

const currentScope = new MessageContextKey<TransactionScope | undefined>(undefined);
const executingRoots = new MessageContextKey<readonly Root[]>([]);

/**
 * The part of a transaction owned by one call. A nested call on the same store
 * has its own scope over the same root.
 */
export class TransactionScope {
  #sealed = false;

  public constructor(
    public readonly root: Root,
    private readonly outer: TransactionScope | undefined
  ) {}

  public static of(context: MessageContext): TransactionScope | undefined {
    return context.localValue(currentScope);
  }

  /** The open transaction of a store in this invocation. */
  public static find(context: MessageContext, store: object): TransactionScope | undefined {
    let scope = TransactionScope.of(context);
    while (scope !== undefined && scope.root.store !== store) scope = scope.outer;
    return scope;
  }

  /** The innermost transaction, which selects the connection of a Statement. */
  public static require(context: MessageContext, statement: string): TransactionScope {
    const scope = TransactionScope.of(context);
    if (scope === undefined) throw new TransactionRequired(statement);
    return scope;
  }

  public seal(): void {
    this.#sealed = true;
  }

  public checkOpen(): void {
    // eslint-disable-next-line @typescript-eslint/no-this-alias
    let scope: TransactionScope | undefined = this;
    for (; scope !== undefined; scope = scope.outer) {
      if (scope.root === this.root && scope.#sealed) throw new TransactionClosed(this.root.name);
    }
  }

  /**
   * Turns a certain deadlock into an error: a function that holds the
   * connection waits for work that needs the same connection.
   */
  public checkNotInsideOperation(context: MessageContext): void {
    if (context.localValue(executingRoots).includes(this.root)) {
      throw new Error(
        `operation of Transaction "${this.root.name}" calls the same transaction before it has finished`
      );
    }
  }

  /** Runs one operation. `caller` is the context of the invocation, `context` of the request. */
  public async operation(
    caller: MessageContext,
    context: MessageContext,
    run: (native: NativeTransaction, context: MessageContext) => Promise<void>
  ): Promise<void> {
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
      } catch (cause: unknown) {
        const { error, usable } = await root.native.operationError(errorFromUnknown(cause));
        if (!usable) root.failure ??= error;
        throw error;
      }
    } finally {
      limit.abort(); // Clears the timer of the operation.
      release();
    }
  }
}

/**
 * Keeps results while the connection is busy. Links are synchronous by default,
 * so the next operation may start inside an emission.
 */
export class Emissions<T, R, E> {
  readonly #pending: (() => Completion)[] = [];
  /** Given to the function of the operation. */
  public readonly context: SinkStreamContext<T, R, E>;
  /** Given to endRequest after the graph behind the operation has failed. */
  public readonly closed: SinkStreamContext<T, R, E>;

  public constructor(stream: TypedStream<R>, sc: SinkStreamContext<T, R, E>) {
    this.context = makeSinkStreamContext<T, R, E>(
      stream,
      new FunctionCollector<R>((context, value) => {
        this.#pending.push(() => sc.collect(context, value));
      }),
      new FunctionCollector<E>((context, value) => {
        this.#pending.push(() => sc.errorCollect(context, value));
      })
    );
    const drop = new FunctionCollector<unknown>(() => undefined);
    this.closed = makeSinkStreamContext<T, R, E>(stream, drop, drop);
  }

  public async deliver(): Promise<void> {
    for (const emit of this.#pending) await emit();
  }
}

interface Ending {
  readonly outcome: TransactionOutcome;
  readonly error?: Error | undefined;
}

class Endpoint<
  Native extends NativeTransaction,
  HandlerState,
  T,
  Options
> implements TransactionEndpoint<T> {
  readonly #telemetry: ReturnType<typeof endpointMetrics>;

  public constructor(
    private readonly stream: TypedTransaction<T>,
    private readonly store: TransactionStore<Native, Options>,
    private readonly options: (config: QueryEndpointConfig) => Options,
    private readonly handler: TransactionHandler<HandlerState, T, Options>
  ) {
    this.#telemetry = endpointMetrics(stream);
  }

  public async runTransaction(
    context: MessageContext,
    value: T,
    body: TransactionBody
  ): Promise<void> {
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
    } catch (error: unknown) {
      (context.cancelled() ? telemetry.cancellations : telemetry.errors).inc(context);
      throw error;
    } finally {
      telemetry.active.dec();
      telemetry.duration.observe(context, (performance.now() - started) / 1000);
    }
  }

  async #run(context: MessageContext, value: T, body: TransactionBody): Promise<void> {
    const tc: TransactionContext = {
      stream: this.stream,
      logger: this.stream.runtimeEnvironment().log()
    };
    let options: Options;
    let begun: BeginTransaction<HandlerState>;
    try {
      options = this.options(this.#config());
      begun = await this.handler.beginRequest(context, tc, value, options);
      if (begun.error !== undefined) throw begun.error;
    } catch (cause: unknown) {
      throw new TransactionNotStarted(this.stream.name, cause);
    }
    const { outcome, error } = await this.#call(context, begun.context, options, body);
    try {
      await this.handler.endRequest(begun.context, tc, outcome, error, begun.state);
    } catch (cause: unknown) {
      const failure = errorFromUnknown(cause);
      if (error !== undefined && failure !== error) failure.cause ??= error;
      throw failure;
    }
    if (error !== undefined) throw error;
  }

  /** The current endpoint, so that a changed configuration applies to the next call. */
  #config(): QueryEndpointConfig {
    const endpoint: EndpointConfig | undefined = this.stream
      .runtimeEnvironment()
      .runtimeConfig()
      .endpointById(this.stream.endpointId());
    if (
      endpoint === undefined ||
      !("queryOperation" in endpoint) ||
      endpoint.queryOperation !== "Transaction"
    ) {
      throw new Error(`Transaction ${this.stream.name} has no transaction endpoint`);
    }
    const config = endpoint as QueryEndpointConfig;
    if (!config.enabled) throw new Error(`endpoint ${config.name} is disabled`);
    return config;
  }

  /** `invocation` carries the enclosing transactions; a handler may return another context. */
  async #open(
    invocation: MessageContext,
    context: MessageContext,
    options: Options
  ): Promise<{ readonly scope: TransactionScope; readonly joined: boolean }> {
    const enclosing = TransactionScope.of(invocation);
    const outer = TransactionScope.find(invocation, this.store.identity);
    if (outer !== undefined) {
      outer.checkNotInsideOperation(invocation);
      outer.checkOpen();
      this.store.checkJoin(outer.root.options as Options, options);
      return { scope: new TransactionScope(outer.root, enclosing), joined: true };
    }
    context.signal().throwIfAborted();
    const native = await this.store.begin(context.signal(), this.stream.name, options);
    const root = new Root(this.store.identity, this.stream.name, native, options);
    return { scope: new TransactionScope(root, enclosing), joined: false };
  }

  async #call(
    invocation: MessageContext,
    context: MessageContext,
    options: Options,
    body: TransactionBody
  ): Promise<Ending> {
    let opened: { readonly scope: TransactionScope; readonly joined: boolean };
    try {
      opened = await this.#open(invocation, context, options);
    } catch (cause: unknown) {
      return {
        outcome: TransactionOutcome.Failed,
        error: new TransactionNotStarted(this.stream.name, cause)
      };
    }
    const { scope, joined } = opened;
    let decision: TransactionDecision;
    try {
      decision = await body(context.withLocalValue(currentScope, scope), context, () => {
        scope.seal();
      });
    } catch (cause: unknown) {
      await this.#finish(context, scope, joined, TransactionDecision.Rollback);
      return { outcome: TransactionOutcome.RolledBack, error: errorFromUnknown(cause) };
    }
    const ending = await this.#finish(context, scope, joined, decision);
    if (decision !== TransactionDecision.Continue || ending.error !== undefined) return ending;
    const signal = context.signal();
    return {
      outcome: ending.outcome,
      error: signal.aborted ? errorFromUnknown(signal.reason) : new ContextDeadlineExceededError()
    };
  }

  /** Waits for the operation that is executing and refuses later ones. */
  async #finish(
    context: MessageContext,
    scope: TransactionScope,
    joined: boolean,
    decision: TransactionDecision
  ): Promise<Ending> {
    scope.seal();
    const root = scope.root;
    const release = await root.lock.acquire();
    try {
      if (joined) return this.#finishJoined(root, decision);
      if (decision === TransactionDecision.Commit && root.failure === undefined) {
        return await this.#commit(root.native);
      }
      await this.#rollback(context, root.native);
      return decision === TransactionDecision.Commit
        ? this.#aborted(root)
        : { outcome: TransactionOutcome.RolledBack };
    } finally {
      release();
    }
  }

  #aborted(root: Root): Ending {
    return {
      outcome: TransactionOutcome.Failed,
      error: new TransactionAborted(this.stream.name, root.failure)
    };
  }

  #finishJoined(root: Root, decision: TransactionDecision): Ending {
    if (decision !== TransactionDecision.Commit) {
      root.failure ??= new Error(`nested Transaction "${this.stream.name}" was rolled back`);
      return { outcome: TransactionOutcome.RolledBack };
    }
    return root.failure === undefined
      ? { outcome: TransactionOutcome.Joined }
      : this.#aborted(root);
  }

  async #commit(native: NativeTransaction): Promise<Ending> {
    try {
      await native.commit(AbortSignal.timeout(END_TIMEOUT_MS));
      return { outcome: TransactionOutcome.Committed };
    } catch (cause: unknown) {
      const error =
        cause instanceof TransactionError
          ? cause
          : new TransactionOutcomeUnknown(this.stream.name, cause);
      return {
        outcome:
          error instanceof TransactionOutcomeUnknown
            ? TransactionOutcome.Unknown
            : TransactionOutcome.Failed,
        error
      };
    }
  }

  async #rollback(context: MessageContext, native: NativeTransaction): Promise<void> {
    try {
      await native.rollback(AbortSignal.timeout(END_TIMEOUT_MS));
    } catch (cause: unknown) {
      // The connection is closed, so the store rolls back by itself.
      this.stream
        .runtimeEnvironment()
        .log()
        .warn(
          context,
          "Transaction rollback was not confirmed, the connection is closed",
          str("transaction", this.stream.name),
          err(errorFromUnknown(cause))
        );
    }
  }
}

/**
 * Connects a store to a Transaction. `options` reads the current endpoint
 * configuration for every call.
 */
export function makeTransactionEndpoint<Native extends NativeTransaction, HandlerState, T, Options>(
  stream: TypedTransaction<T>,
  store: TransactionStore<Native, Options>,
  options: (config: QueryEndpointConfig) => Options,
  handler: TransactionHandler<HandlerState, T, Options>
): TransactionEndpoint<T> {
  const endpoint = new Endpoint(stream, store, options, handler);
  stream.setTransactionEndpoint(endpoint);
  return endpoint;
}
