/** A FIFO lock for asynchronous sections. It starts no work of its own. */
export class Lock {
  #held = false;
  readonly #waiting: (() => void)[] = [];

  /** Resolves with the release function. An ended signal only ends the waiting. */
  public async acquire(signal?: AbortSignal): Promise<() => void> {
    signal?.throwIfAborted();
    if (this.#held) {
      const turn = Promise.withResolvers<undefined>();
      const enter = (): void => {
        turn.resolve(undefined);
      };
      const leave = (): void => {
        const index = this.#waiting.indexOf(enter);
        // Without an entry the lock is already ours.
        if (index < 0) return;
        this.#waiting.splice(index, 1);
        turn.reject(signal?.reason);
      };
      this.#waiting.push(enter);
      signal?.addEventListener("abort", leave, { once: true });
      try {
        await turn.promise;
      } finally {
        signal?.removeEventListener("abort", leave);
      }
    }
    this.#held = true;
    let released = false;
    return () => {
      if (released) return;
      released = true;
      const next = this.#waiting.shift();
      // The lock stays held for the next owner, so nobody can overtake it.
      if (next === undefined) this.#held = false;
      else next();
    };
  }
}
