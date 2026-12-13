/** Explicit transport codec: typed readers are reconstructed after JSON/Temporal transport. */
import { Properties } from "./properties.js";
function encode(record) {
    return { ...record, properties: record.properties.serialize() };
}
function decode(record) {
    return { ...record, properties: Properties.deserialize(record.properties) };
}
export function serializeConfigSnapshot(config) {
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
export function deserializeConfigSnapshot(config) {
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
//# sourceMappingURL=snapshot.js.map