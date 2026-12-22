import type { KeyValue } from "../datastruct/key-value.js";
import type { StreamSerde } from "../serde/serde.js";
import type { JoinValues } from "./join-storage.js";
export interface JoinPayload {
    newId(): string;
    start(): Promise<void>;
    stop(): Promise<void>;
    get(id: string): Promise<Uint8Array>;
    put(id: string, value: Uint8Array, ttlMs: number): Promise<void>;
    delete(id: string): Promise<void>;
}
export type JoinSerializer<K> = (index: number) => StreamSerde<KeyValue<K, unknown>> | undefined;
export declare function encodeJoinValues<K>(key: K, values: JoinValues, serializer: JoinSerializer<K>): Uint8Array;
export declare function decodeJoinValues<K>(data: Uint8Array, serializer: JoinSerializer<K>): JoinValues;
//# sourceMappingURL=join-payload-codec.d.ts.map