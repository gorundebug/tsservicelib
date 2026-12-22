import type { MessageContext } from "../context.js";
import { JoinStorageType, joinStorageType, type JoinStorageGroup } from "../config/types.js";
import type { RuntimeEnvironment } from "../environment/runtime-environment.js";
import { HashMapJoinStorage } from "./hash-map-join-storage.js";
import type { Storage } from "./storage.js";
import type { StreamSerde } from "../serde/serde.js";
import type { KeyValue } from "../datastruct/key-value.js";

export type JoinValues = unknown[][];
export type JoinValueCallback = (
  values: JoinValues,
  error: Error | undefined
) => boolean | Promise<boolean>;

export interface JoinStorageOptions<K> {
  readonly serializer: (index: number) => StreamSerde<KeyValue<K, unknown>> | undefined;
}

export interface JoinStorageConfig {
  ttlMs(): number;
  renewTTL(): boolean;
  name(): string;
}

export interface JoinStorage<K> extends Storage {
  joinValue(
    context: MessageContext,
    key: K,
    index: number,
    value: unknown,
    callback: JoinValueCallback
  ): Promise<void>;
  size(): number;
}

export function makeJoinStorage<K>(
  group: JoinStorageGroup,
  environment: RuntimeEnvironment,
  config: JoinStorageConfig
): JoinStorage<K> {
  switch (joinStorageType(group)) {
    case JoinStorageType.HashMap:
      return new HashMapJoinStorage<K>(environment, config);
    default:
      throw new Error(`join storage type ${String(joinStorageType(group))} is not supported`);
  }
}
