/** A FIFO lock for asynchronous sections. It starts no work of its own. */
export declare class Lock {
    #private;
    /** Resolves with the release function. An ended signal only ends the waiting. */
    acquire(signal?: AbortSignal): Promise<() => void>;
}
//# sourceMappingURL=lock.d.ts.map