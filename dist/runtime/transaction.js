import { errorFromUnknown } from "./errors.js";
/** The answer of a TransactionCollector to one result. */
export const TransactionDecision = {
    Continue: "continue",
    Commit: "commit",
    /** The call then resolves normally: a rollback is a decision, not a failure. */
    Rollback: "rollback"
};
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
};
/**
 * A failure of the transaction itself; the original error is `cause`.
 * The SDK never repeats a transaction: its body may act outside the store.
 */
export class TransactionError extends Error {
    transaction;
    constructor(message, transaction, cause) {
        super(message, cause === undefined ? undefined : { cause });
        this.transaction = transaction;
        this.name = new.target.name;
    }
}
function describe(transaction, kind, cause) {
    const text = `Transaction "${transaction}": ${kind}`;
    if (cause === undefined)
        return text;
    return `${text}: ${errorFromUnknown(cause).message}`;
}
/** beginRequest refused, or the store gave no transaction. */
export class TransactionNotStarted extends TransactionError {
    constructor(transaction, cause) {
        super(describe(transaction, "transaction not started", cause), transaction, cause);
    }
}
/** Commit was decided, but the transaction could no longer be committed. Nothing was written. */
export class TransactionAborted extends TransactionError {
    constructor(transaction, cause) {
        super(describe(transaction, "transaction aborted", cause), transaction, cause);
    }
}
/** Rejected because of another transaction. Nothing was written; the caller can repeat the call. */
export class TransactionConflict extends TransactionError {
    constructor(transaction, cause) {
        super(describe(transaction, "transaction conflict", cause), transaction, cause);
    }
}
/** The store rejected the commit. Nothing was written. */
export class TransactionCommitFailed extends TransactionError {
    constructor(transaction, cause) {
        super(describe(transaction, "transaction commit failed", cause), transaction, cause);
    }
}
/** The commit was sent but not confirmed: check the data before repeating the call. */
export class TransactionOutcomeUnknown extends TransactionError {
    constructor(transaction, cause) {
        super(describe(transaction, "transaction outcome unknown", cause), transaction, cause);
    }
}
/** An operation started after the transaction had ended. */
export class TransactionClosed extends TransactionError {
    constructor(transaction, cause) {
        super(describe(transaction, "transaction closed", cause), transaction, cause);
    }
}
/** A Statement ran outside a transaction. */
export class TransactionRequired extends TransactionError {
    statement;
    constructor(statement) {
        super(`Statement "${statement}" runs only inside a Transaction`, "");
        this.statement = statement;
    }
}
export class TransactionCollectorFunc {
    collect;
    constructor(collect) {
        this.collect = collect;
    }
    out(context, value) {
        return this.collect(context, value);
    }
}
//# sourceMappingURL=transaction.js.map