/**
 * Generated maker binding; no mutable global current-node state.
 * Listeners belong to the identity. SubStream calls belong to the stream the
 * maker serves: the maker of an endpoint function passes it separately because
 * several streams can share an endpoint.
 */
export function configListenerEnvironment(environment, identity, stream) {
    const caller = stream ?? (identity.kind === "stream" ? identity : undefined);
    return {
        registerConfigListener: (listener) => environment.registerNodeConfigListener(listener, identity),
        registerSubStreamCall: (entry) => {
            environment.subStreamCalls().register(caller, entry);
        },
        serdeRegistry: () => environment.serdeRegistry(),
        log: () => environment.log(),
        metrics: () => environment.metrics(),
        tracing: () => environment.tracing()
    };
}
//# sourceMappingURL=config-listener-environment.js.map