import type { StreamConfig } from "./config/types.js";
/** A callable SubStream or Transaction returned by an accessor of the generated service. */
export interface SubStreamEntry {
    config(): StreamConfig;
}
/** The stream whose function a maker builds. */
export interface SubStreamCaller {
    readonly id: number;
    readonly name: string;
}
/** Collects the calls declared by the makers of one graph. */
export declare class SubStreamCalls {
    #private;
    register(caller: SubStreamCaller | undefined, entry: SubStreamEntry | undefined): void;
    /** Close the registration and reject calls the graph cannot contain. */
    finish(configs: readonly StreamConfig[], registered: ReadonlySet<number>): void;
    /** Entries called by one stream, for the exported graph. */
    entriesOf(caller: number): readonly number[];
}
//# sourceMappingURL=substream-calls.d.ts.map