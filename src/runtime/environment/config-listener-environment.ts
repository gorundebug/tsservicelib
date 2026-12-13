import type { ServiceEnvironment, RuntimeEnvironment, ConfigListenerIdentity } from "./runtime-environment.js";

/** Generated maker binding; no mutable global current-node state. */
export function configListenerEnvironment(environment: RuntimeEnvironment, identity: ConfigListenerIdentity): ServiceEnvironment {
  return {
    registerConfigListener: listener => environment.registerNodeConfigListener(listener, identity),
    serdeRegistry: () => environment.serdeRegistry(),
    log: () => environment.log(), metrics: () => environment.metrics(), tracing: () => environment.tracing()
  };
}

