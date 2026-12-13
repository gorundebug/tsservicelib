export { Properties, PropertyValue, PropertyError } from "./properties.js";
const transformationNames = {
    Case: "case",
    CycleLink: "cycleLink",
    Delay: "delay",
    Error: "error",
    Filter: "filter",
    FlatMap: "flatMap",
    FlatMapIterable: "flatMapIterable",
    Input: "input",
    SubStream: "substream",
    Join: "join",
    KeyBy: "keyBy",
    Map: "map",
    Merge: "merge",
    MultiJoin: "multiJoin",
    Process: "process",
    Sink: "sink",
    Query: "query",
    Split: "split",
    When: "when"
};
export function transformationName(type) {
    return transformationNames[type];
}
export const JoinType = {
    Undefined: 0,
    Inner: 1,
    Left: 2,
    Right: 3,
    Outer: 4
};
export const JoinStorageType = {
    Undefined: 0,
    HashMap: 1,
    RocksDB: 2,
    Aerospike: 3
};
export const DataConnectorType = {
    Undefined: 0,
    HTTP: 1,
    GRPC: 2,
    Kafka: 3,
    Custom: 4,
    Cron: 5,
    Temporal: 6,
    NATS: 7,
    JetStream: 8,
    RabbitMQ: 9,
    RedisStreams: 10,
    Pulsar: 11,
    PostgreSQLKysely: 13,
    S3AWS: 18
};
export const HTTPMethodType = {
    Undefined: "",
    GET: "GET",
    POST: "POST",
    PUT: "PUT",
    PATCH: "PATCH",
    DELETE: "DELETE",
    HEAD: "HEAD",
    OPTIONS: "OPTIONS",
    TRACE: "TRACE",
    CONNECT: "CONNECT"
};
//# sourceMappingURL=types.js.map