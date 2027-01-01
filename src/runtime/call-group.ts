export class CallNotFinishedError extends Error {
  public constructor() { super("call has not finished"); this.name = "CallNotFinishedError"; }
}

export class CallGroupStoppedError extends Error {
  public constructor(cause?: Error) { super("call group was stopped by its function", { cause }); this.name = "CallGroupStoppedError"; }
}

export class CallNotStartedError extends Error {
  public constructor(cause: Error, public readonly requestError?: Error) {
    super("call was not started", { cause });
    this.name = "CallNotStartedError";
  }
}

/** A business failure of the SubStream travels inside value. */
export class CallResult<R> {
  public value: R | undefined;
  public err: Error | undefined = new CallNotFinishedError();
  public ok(): boolean { return this.err === undefined; }
}
