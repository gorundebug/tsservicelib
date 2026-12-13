/** Explicit transport codec: typed readers are reconstructed after JSON/Temporal transport. */
import { Properties } from "./properties.js";
import type { CanonicalConfig } from "./types.js";

type WireRecord<T extends { readonly properties: Properties }> = Omit<T, "properties"> & {
  readonly properties: string;
};
export type ConfigSnapshotWire = {
  readonly [K in keyof CanonicalConfig]: K extends "properties"
    ? string
    : CanonicalConfig[K] extends readonly (infer R extends { readonly properties: Properties })[]
      ? readonly WireRecord<R>[]
      : never;
};
function encode<T extends { readonly properties: Properties }>(record: T): WireRecord<T> {
  return { ...record, properties: record.properties.serialize() };
}
function decode<T extends { readonly properties: Properties }>(record: WireRecord<T>): T {
  return { ...record, properties: Properties.deserialize(record.properties) } as T;
}
export function serializeConfigSnapshot(config: CanonicalConfig): ConfigSnapshotWire {
  return {
    properties: config.properties.serialize(),
    services: config.services.map(encode),
    streams: config.streams.map(encode),
    dataConnectors: config.dataConnectors.map(encode),
    endpoints: config.endpoints.map(encode),
    pools: config.pools.map(encode),
    links: config.links.map(encode),
    modules: config.modules.map(encode),
    types: config.types.map(encode)
  };
}
export function deserializeConfigSnapshot(config: ConfigSnapshotWire): CanonicalConfig {
  return {
    properties: Properties.deserialize(config.properties),
    services: config.services.map(decode),
    streams: config.streams.map(decode),
    dataConnectors: config.dataConnectors.map(decode),
    endpoints: config.endpoints.map(decode),
    pools: config.pools.map(decode),
    links: config.links.map(decode),
    modules: config.modules.map(decode),
    types: config.types.map(decode)
  };
}
