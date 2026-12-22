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

export function encodeJoinValues<K>(
  key: K,
  values: JoinValues,
  serializer: JoinSerializer<K>
): Uint8Array {
  const chunks: Uint8Array[] = [];
  function count(n: number): void {
    const data = new Uint8Array(4);
    new DataView(data.buffer).setUint32(0, n);
    chunks.push(data);
  }
  count(values.length);
  for (const [index, group] of values.entries()) {
    count(group.length);
    if (group.length === 0) continue;
    const serde = serializer(index);
    if (serde === undefined || serde.isStub())
      throw new Error(`join input ${index} has no serializer`);
    for (const value of group) {
      const encoded = serde.serialize({ key, value });
      count(encoded.byteLength);
      chunks.push(encoded);
    }
  }
  const result = new Uint8Array(chunks.reduce((size, chunk) => size + chunk.byteLength, 0));
  let offset = 0;
  for (const chunk of chunks) {
    result.set(chunk, offset);
    offset += chunk.byteLength;
  }
  return result;
}

export function decodeJoinValues<K>(data: Uint8Array, serializer: JoinSerializer<K>): JoinValues {
  const view = new DataView(data.buffer, data.byteOffset, data.byteLength);
  let offset = 0;
  function count(): number {
    const value = view.getUint32(offset);
    offset += 4;
    if (value > data.byteLength - offset) throw new Error("invalid join payload length");
    return value;
  }
  const values: JoinValues = [];
  const groups = count();
  for (let index = 0; index < groups; index += 1) {
    const size = count();
    const group: unknown[] = [];
    if (size > 0) {
      const serde = serializer(index);
      if (serde === undefined || serde.isStub())
        throw new Error(`join input ${index} has no serializer`);
      for (let i = 0; i < size; i += 1) {
        const length = count();
        group.push(serde.deserialize(data.subarray(offset, offset + length)).value);
        offset += length;
      }
    }
    values.push(group);
  }
  if (offset !== data.byteLength) throw new Error("trailing bytes in join payload");
  return values;
}
