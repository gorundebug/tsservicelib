export class CallNotFinishedError extends Error {
    constructor() { super("call has not finished"); this.name = "CallNotFinishedError"; }
}
export class CallGroupStoppedError extends Error {
    constructor(cause) { super("call group was stopped by its function", { cause }); this.name = "CallGroupStoppedError"; }
}
export class CallNotStartedError extends Error {
    requestError;
    constructor(cause, requestError) {
        super("call was not started", { cause });
        this.requestError = requestError;
        this.name = "CallNotStartedError";
    }
}
/** A business failure of the SubStream travels inside value. */
export class CallResult {
    value;
    err = new CallNotFinishedError();
    ok() { return this.err === undefined; }
}
//# sourceMappingURL=call-group.js.map