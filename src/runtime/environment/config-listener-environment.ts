import type {
  ServiceEnvironment,
  RuntimeEnvironment,
  ConfigListenerIdentity
} from "./runtime-environment.js";
import type { SubStreamCaller } from "../substream-calls.js";

/**
 * Generated maker binding; no mutable global current-node state.
 * Listeners belong to the identity. SubStream calls belong to the stream the
 * maker serves: the maker of an endpoint function passes it separately because
 * several streams can share an endpoint.
 */
export function configListenerEnvironment(
  environment: RuntimeEnvironment,
  identity: ConfigListenerIdentity,
  stream?: SubStreamCaller
): ServiceEnvironment {
  const caller = stream ?? (identity.kind === "stream" ? identity : undefined);
  return {
    registerConfigListener: (listener) =>
      environment.registerNodeConfigListener(listener, identity),
    registerSubStreamCall: (entry) => {
      environment.subStreamCalls().register(caller, entry);
    },
    serdeRegistry: () => environment.serdeRegistry(),
    log: () => environment.log(),
    metrics: () => environment.metrics(),
    tracing: () => environment.tracing()
  };
}
