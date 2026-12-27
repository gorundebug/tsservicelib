import type { RuntimeStream } from "../runtime/stream.js";
interface MeteredStream extends RuntimeStream {
    endpointId(): number | undefined;
}
/** Bind topology-only handles once. Never inspect SQL, keys or result values. */
export declare function endpointMetrics(stream: MeteredStream): {
    requests: import("../index.js").Int64Counter;
    results: import("../index.js").Int64Counter;
    errors: import("../index.js").Int64Counter;
    cancellations: import("../index.js").Int64Counter;
    active: import("../index.js").Int64Gauge;
    duration: import("../index.js").Float64Histogram;
} | undefined;
export {};
//# sourceMappingURL=metrics.d.ts.map