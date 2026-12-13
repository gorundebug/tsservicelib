/** Explicit transport codec: typed readers are reconstructed after JSON/Temporal transport. */
import { Properties } from "./properties.js";
import type { CanonicalConfig } from "./types.js";
type WireRecord<T extends {
    readonly properties: Properties;
}> = Omit<T, "properties"> & {
    readonly properties: string;
};
export type ConfigSnapshotWire = {
    readonly [K in keyof CanonicalConfig]: K extends "properties" ? string : CanonicalConfig[K] extends readonly (infer R extends {
        readonly properties: Properties;
    })[] ? readonly WireRecord<R>[] : never;
};
export declare function serializeConfigSnapshot(config: CanonicalConfig): ConfigSnapshotWire;
export declare function deserializeConfigSnapshot(config: ConfigSnapshotWire): CanonicalConfig;
export {};
//# sourceMappingURL=snapshot.d.ts.map