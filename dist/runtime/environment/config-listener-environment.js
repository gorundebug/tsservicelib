/** Generated maker binding; no mutable global current-node state. */
export function configListenerEnvironment(environment, identity) {
    return {
        registerConfigListener: listener => environment.registerNodeConfigListener(listener, identity),
        serdeRegistry: () => environment.serdeRegistry(),
        log: () => environment.log(), metrics: () => environment.metrics(), tracing: () => environment.tracing()
    };
}
//# sourceMappingURL=config-listener-environment.js.map