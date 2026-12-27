/** A FIFO lock for asynchronous sections. It starts no work of its own. */
export class Lock {
    #held = false;
    #waiting = [];
    /** Resolves with the release function. An ended signal only ends the waiting. */
    async acquire(signal) {
        signal?.throwIfAborted();
        if (this.#held) {
            const turn = Promise.withResolvers();
            const enter = () => {
                turn.resolve(undefined);
            };
            const leave = () => {
                const index = this.#waiting.indexOf(enter);
                // Without an entry the lock is already ours.
                if (index < 0)
                    return;
                this.#waiting.splice(index, 1);
                turn.reject(signal?.reason);
            };
            this.#waiting.push(enter);
            signal?.addEventListener("abort", leave, { once: true });
            try {
                await turn.promise;
            }
            finally {
                signal?.removeEventListener("abort", leave);
            }
        }
        this.#held = true;
        let released = false;
        return () => {
            if (released)
                return;
            released = true;
            const next = this.#waiting.shift();
            // The lock stays held for the next owner, so nobody can overtake it.
            if (next === undefined)
                this.#held = false;
            else
                next();
        };
    }
}
//# sourceMappingURL=lock.js.map