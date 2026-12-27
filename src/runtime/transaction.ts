import type { TransactionStreamConfig } from "./config/types.js";
import type { MessageContext } from "./context.js";
import { errorFromUnknown } from "./errors.js";
import type { TypedStream } from "./stream.js";
import type { SubStreamEntry } from "./substream-calls.js";

/** The answer of a TransactionCollector to one result. */
export const TransactionDecision = {
  Continue: "continue",
  Commit: "commit",
  /** The call then resolves normally: a rollback is a decision, not a failure. */
  Rollback: "rollback"
} as const;
export type TransactionDecision = (typeof TransactionDecision)[keyof typeof TransactionDecision];

/** How a call ended, for endRequest of the transaction endpoint. */
export const TransactionOutcome = {
  Committed: "committed",
  RolledBack: "rolled_back",
  /** The call ran inside an enclosing transaction, which has not committed yet. */
  Joined: "joined",
  /** Nothing was written. */
  Failed: "failed",
  /** The commit was sent but not confirmed. */
  Unknown: "unknown"
} as const;
export type TransactionOutcome = (typeof TransactionOutcome)[keyof typeof TransactionOutcome];

/**
 * A failure of the transaction itself; the original error is `cause`.
 * The SDK never repeats a transaction: its body may act outside the store.
 */
export abstract class TransactionError extends Error {
  protected constructor(
    message: string,
    public readonly transaction: string,
    cause?: unknown
  ) {
    super(message, cause === undefined ? undefined : { cause });
    this.name = new.target.name;
  }
}

function describe(transaction: string, kind: string, cause: unknown): string {
  const text = `Transaction "${transaction}": ${kind}`;
  if (cause === undefined) return text;
  return `${text}: ${errorFromUnknown(cause).message}`;
}

/** beginRequest refused, or the store gave no transaction. */
export class TransactionNotStarted extends TransactionError {
  public constructor(transaction: string, cause?: unknown) {
    super(describe(transaction, "transaction not started", cause), transaction, cause);
  }
}

/** Commit was decided, but the transaction could no longer be committed. Nothing was written. */
export class TransactionAborted extends TransactionError {
  public constructor(transaction: string, cause?: unknown) {
    super(describe(transaction, "transaction aborted", cause), transaction, cause);
  }
}

/** Rejected because of another transaction. Nothing was written; the caller can repeat the call. */
export class TransactionConflict extends TransactionError {
  public constructor(transaction: string, cause?: unknown) {
    super(describe(transaction, "transaction conflict", cause), transaction, cause);
  }
}

/** The store rejected the commit. Nothing was written. */
export class TransactionCommitFailed extends TransactionError {
  public constructor(transaction: string, cause?: unknown) {
    super(describe(transaction, "transaction commit failed", cause), transaction, cause);
  }
}

/** The commit was sent but not confirmed: check the data before repeating the call. */
export class TransactionOutcomeUnknown extends TransactionError {
  public constructor(transaction: string, cause?: unknown) {
    super(describe(transaction, "transaction outcome unknown", cause), transaction, cause);
  }
}

/** An operation started after the transaction had ended. */
export class TransactionClosed extends TransactionError {
  public constructor(transaction: string, cause?: unknown) {
    super(describe(transaction, "transaction closed", cause), transaction, cause);
  }
}

/** A Statement ran outside a transaction. */
export class TransactionRequired extends TransactionError {
  public constructor(public readonly statement: string) {
    super(`Statement "${statement}" runs only inside a Transaction`, "");
  }
}

/**
 * Receives the results of one Transaction call and decides how it ends.
 *
 * It only decides: the SDK commits or rolls back after `out` has completed and
 * before `consume` resolves, so reply to a client after `consume`. `out`
 * receives the context of the caller, outside the transaction, and must not use
 * the store. After the deadline it is still called, sees the ended context and
 * decides.
 */
export interface TransactionCollector<R> {
  out(context: MessageContext, value: R): TransactionDecision | Promise<TransactionDecision>;
}

export class TransactionCollectorFunc<R> implements TransactionCollector<R> {
  public constructor(
    private readonly collect: (
      context: MessageContext,
      value: R
    ) => TransactionDecision | Promise<TransactionDecision>
  ) {}

  public out(
    context: MessageContext,
    value: R
  ): TransactionDecision | Promise<TransactionDecision> {
    return this.collect(context, value);
  }
}

/**
 * A service-local graph that runs inside a transaction, callable from business
 * code.
 *
 * The caller leads it to an end: every path of the body brings a result, and
 * the collector decides. When the context ends without a decision, or the body
 * throws, the transaction is rolled back. A call inside another transaction of
 * the same store joins it: Commit then commits nothing by itself, and Rollback
 * forbids the outer commit.
 */
export interface Transaction<T, R> {
  consume(context: MessageContext, value: T, collector: TransactionCollector<R>): Promise<void>;
}

/** A callable Transaction that knows its configuration. Business functions need only Transaction. */
export interface TransactionHandle<T, R> extends Transaction<T, R>, SubStreamEntry {}

/**
 * Runs the graph and returns the decision, or Continue when the context ended
 * without one. `context` carries the transaction, `callerContext` does not.
 * `seal` refuses operations that start after the decision.
 */
export type TransactionBody = (
  context: MessageContext,
  callerContext: MessageContext,
  seal: () => void
) => Promise<TransactionDecision>;

/** Opens a transaction around a body and ends it. Implemented by the SDK for each store. */
export interface TransactionEndpoint<T> {
  runTransaction(context: MessageContext, value: T, body: TransactionBody): Promise<void>;
}

/** The construction-time side of a Transaction that a storage adapter needs. */
export interface TypedTransaction<T> extends TypedStream<T> {
  config(): TransactionStreamConfig;
  endpointId(): number;
  setTransactionEndpoint(endpoint: TransactionEndpoint<T>): void;
}
