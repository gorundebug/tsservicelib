import type { QueryEndpointConfig, StatementStreamConfig } from "../runtime/config/types.js";
import type { RuntimeEnvironment } from "../runtime/environment/runtime-environment.js";
import type { RuntimeStream } from "../runtime/stream.js";

interface MeteredStream extends RuntimeStream {
  endpointId(): number | undefined;
}

/** Label a Query by its endpoint and a Statement, which has none, by the stream. */
function metricScope(stream: MeteredStream, environment: RuntimeEnvironment) {
  const id = stream.endpointId();
  if (id === undefined) {
    return environment.metrics().scope("dataquery_statement", {
      statement: stream.name, operation: (stream.config() as StatementStreamConfig).queryOperation
    });
  }
  const config = environment.runtimeConfig();
  const endpoint = config.endpointById(id) as QueryEndpointConfig | undefined;
  if (endpoint?.queryOperation === undefined) throw new Error("Query metrics require a Query endpoint configuration");
  const connector = config.dataConnectorById(endpoint.idDataConnector);
  if (connector === undefined) throw new Error("Query endpoint has no connector");
  return environment.metrics().scope("dataquery_endpoint", {
    connector: connector.name, endpoint: endpoint.name, operation: endpoint.queryOperation
  });
}

/** Bind topology-only handles once. Never inspect SQL, keys or result values. */
export function endpointMetrics(stream: MeteredStream) {
  const environment = stream.runtimeEnvironment();
  if (!environment.metrics().enabled()) return undefined;
  const scope = metricScope(stream, environment);
  const failures = scope.counterVec("failures_total", "Failed Query endpoint requests");
  return {
    requests: scope.counter("requests_total", "Admitted Query endpoint requests"),
    results: scope.counter("results_total", "Query result collector emissions, including application completion"),
    errors: failures.with({ outcome: "error" }),
    cancellations: failures.with({ outcome: "cancelled" }),
    active: scope.gauge("active_requests", "Active Query endpoint requests through EndRequest"),
    duration: scope.histogram("request_duration_seconds", "Query request duration through EndRequest in seconds")
  };
}
