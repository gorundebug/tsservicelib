export declare class CallNotFinishedError extends Error {
    constructor();
}
export declare class CallGroupStoppedError extends Error {
    constructor(cause?: Error);
}
export declare class CallNotStartedError extends Error {
    readonly requestError?: Error | undefined;
    constructor(cause: Error, requestError?: Error | undefined);
}
/** A business failure of the SubStream travels inside value. */
export declare class CallResult<R> {
    value: R | undefined;
    err: Error | undefined;
    ok(): boolean;
}
//# sourceMappingURL=call-group.d.ts.map