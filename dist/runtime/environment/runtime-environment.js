import { callerMetadata } from "../caller-metadata.js";
import { CountedCaller } from "../counted-caller.js";
import { DelayPool } from "../pool/index.js";
import { ServiceHTTPServer } from "../service-http-server.js";
import { makeDefaultSerdeRegistry } from "../serde/index.js";
import { FunctionCaller } from "../stream.js";
import { err, noopLogger } from "./log.js";
import { noopMetrics } from "./metrics/index.js";
import { stringAttribute } from "./tracing/index.js";
import { errorFromUnknown } from "../errors.js";
class DirectCallerFactory {
    create(_source, consumer) {
        return new FunctionCaller(consumer);
    }
}
export class ServiceRuntimeEnvironment {
    #config;
    #configListeners = [];
    #unsubscribeConfigListeners;
    #configListenersClosed = false;
    #configListenerContext;
    #pendingConfigListenerErrors = [];
    #serviceId;
    #callerFactory;
    #streams = new Map();
    #dataSources = new Map();
    #dataSinks = new Map();
    #managedDataConnectors = new Map();
    #storages = new Set();
    #buildables = new Set();
    #logger;
    #metrics;
    #tracing;
    #httpServer;
    #linkCallCounts = new Map();
    #taskPools;
    #priorityTaskPools;
    #joinStorageFactory;
    constructor(config, serviceId, callerFactory = new DirectCallerFactory(), delayPool = new DelayPool(), serdeRegistry = makeDefaultSerdeRegistry(), logger = noopLogger, metrics = noopMetrics, tracing, taskPools = new Map(), priorityTaskPools = new Map(), joinStorageFactory) {
        this.#config = config;
        this.#serviceId = serviceId;
        this.#callerFactory = callerFactory;
        this.#delayPool = delayPool;
        this.#serdeRegistry = serdeRegistry;
        this.#logger = logger;
        this.#metrics = metrics;
        this.#tracing = tracing?.enabled() === true ? tracing : undefined;
        this.#taskPools = taskPools;
        this.#priorityTaskPools = priorityTaskPools;
        this.#joinStorageFactory = joinStorageFactory;
        this.#httpServer = new ServiceHTTPServer(() => this.serviceConfig());
        if (metrics.enabled()) {
            const service = this.serviceConfig();
            const serviceScope = metrics.scope("service", { service: service.name });
            serviceScope
                .gauge("info", "Service information (value is always 1)", {
                environment: service.environment
            })
                .set(1);
            serviceScope.counter("config_reloads_total", "Total number of config reload attempts", {
                event: "success"
            });
            serviceScope.counter("config_reloads_total", "Total number of config reload attempts", {
                event: "error"
            });
        }
    }
    /** Observe future snapshots; no initial replay or manual unsubscribe. */
    registerConfigListener(listener) {
        if (this.#configListenersClosed)
            throw new Error("config listener registered after service stop");
        if (typeof listener !== "function") {
            throw new TypeError("config listener must be a synchronous function");
        }
        if (this.#unsubscribeConfigListeners === undefined) {
            this.#unsubscribeConfigListeners = this.#config.subscribe((next) => this.notifyConfigListeners(next));
        }
        this.#configListeners.push(listener);
    }
    /** @internal Uses the actual owner context supplied at service startup. */
    setConfigListenerContext(context) {
        this.#configListenerContext = context;
        for (const failure of this.#pendingConfigListenerErrors.splice(0)) {
            this.#logger.error(context, "config listener failed", err(failure));
        }
    }
    /** @internal Stop notifications before releasing business handlers. */
    closeConfigListeners() {
        this.#configListenersClosed = true;
        this.#unsubscribeConfigListeners?.();
        this.#configListeners.length = 0;
        this.#pendingConfigListenerErrors.length = 0;
    }
    notifyConfigListeners(config) {
        if (this.#configListenersClosed)
            return;
        for (const listener of [...this.#configListeners]) {
            try {
                listener(config);
            }
            catch (error) {
                const failure = errorFromUnknown(error);
                if (this.#configListenerContext !== undefined) {
                    this.#logger.error(this.#configListenerContext, "config listener failed", err(failure));
                }
                else {
                    this.#pendingConfigListenerErrors.push(failure);
                }
            }
        }
    }
    runtimeConfig() {
        return this.#config.current();
    }
    taskPool(name) {
        return this.#taskPools.get(name);
    }
    priorityTaskPool(name) {
        return this.#priorityTaskPools.get(name);
    }
    serviceConfig() {
        const config = this.runtimeConfig().serviceById(this.#serviceId);
        if (config === undefined) {
            throw new Error(`service config ${String(this.#serviceId)} not found`);
        }
        return config;
    }
    registerStream(stream) {
        if (this.#streams.has(stream.id)) {
            throw new Error(`duplicate runtime stream id ${String(stream.id)}`);
        }
        this.#streams.set(stream.id, stream);
    }
    streamById(id) {
        return this.#streams.get(id);
    }
    runtimeStreamIds() {
        return new Set(this.#streams.keys());
    }
    graphLinks() {
        const links = [];
        for (const stream of this.#streams.values()) {
            if (!isTypedStream(stream)) {
                continue;
            }
            for (const consumer of stream.consumers()) {
                links.push({ from: stream.id, to: consumer.id });
            }
        }
        return links.sort((left, right) => left.from - right.from || left.to - right.to);
    }
    runtimeStreams() {
        return [...this.#streams.values()];
    }
    linkCallCount(from, to) {
        return this.#linkCallCounts.get(graphLinkKey(from, to))?.count ?? 0;
    }
    async buildRuntimeStreams() {
        for (const buildable of this.#buildables) {
            await buildable.build();
        }
    }
    validateRuntimeTopology() {
        const runtime = this.runtimeConfig();
        const links = new Set(this.graphLinks().map(({ from, to }) => graphLinkKey(from, to)));
        for (const config of runtime.config().streams) {
            if (config.type === "Error" ||
                (config.idService !== 0 && config.idService !== this.#serviceId)) {
                continue;
            }
            if (!this.#streams.has(config.id)) {
                throw new Error(`runtime stream ${config.name} (${String(config.id)}) is not registered`);
            }
            for (const source of [config.idSource, ...config.idSources]) {
                if (source !== 0 && !links.has(graphLinkKey(source, config.id))) {
                    throw new Error(`runtime graph link from=${String(source)} to=${String(config.id)} is missing`);
                }
            }
        }
    }
    registerStorage(storage) {
        if (this.#storages.has(storage)) {
            throw new Error("storage is already registered");
        }
        this.#storages.add(storage);
    }
    createKeyValueJoinStorage(storageType, config, stream) {
        return this.#joinStorageFactory?.(storageType, config, stream);
    }
    addDataSource(dataSource) {
        this.#dataSources.set(dataSource.id, dataSource);
    }
    dataSourceById(id) {
        return this.#dataSources.get(id);
    }
    dataSources() {
        return [...this.#dataSources.values()];
    }
    addDataSink(dataSink) {
        this.#dataSinks.set(dataSink.id, dataSink);
    }
    dataSinkById(id) {
        return this.#dataSinks.get(id);
    }
    dataSinks() {
        return [...this.#dataSinks.values()];
    }
    addManagedDataConnector(connector) {
        const existing = this.#managedDataConnectors.get(connector.id);
        if (existing !== undefined && existing !== connector) {
            throw new Error(`managed data connector ${String(connector.id)} is already registered`);
        }
        this.#managedDataConnectors.set(connector.id, connector);
    }
    managedDataConnectorById(id) {
        return this.#managedDataConnectors.get(id);
    }
    managedDataConnectors() {
        return [...this.#managedDataConnectors.values()];
    }
    log() {
        return this.#logger;
    }
    metrics() {
        return this.#metrics;
    }
    tracing() {
        return this.#tracing;
    }
    registerHttpHandler(path, handler) {
        this.#httpServer.register(path, handler);
    }
    httpServer() {
        return this.#httpServer;
    }
    /** Replace the service listener before generated routes are registered. */
    replaceHttpServer(server) {
        this.#httpServer = server;
    }
    storages() {
        return [...this.#storages];
    }
    registerRuntimeBuildable(buildable) {
        if (this.#buildables.has(buildable)) {
            throw new Error("runtime buildable is already registered");
        }
        this.#buildables.add(buildable);
    }
    buildables() {
        return [...this.#buildables];
    }
    makeCaller(source, consumer) {
        const caller = this.#callerFactory.create(source, consumer);
        const recordCall = this.makeLinkRecorder(source, consumer);
        if (this.#tracing === undefined) {
            return new CountedCaller(caller, recordCall);
        }
        const metadata = callerMetadata(caller);
        const grouping = this.runtimeConfig().streamById(consumer.id);
        const traceAttributes = [
            stringAttribute("from", source.name),
            stringAttribute("to", consumer.name),
            stringAttribute("pipeline", grouping?.pipeline ?? ""),
            stringAttribute("component", grouping?.component ?? ""),
            ...(metadata === undefined ? [] : [stringAttribute("type", metadata.type)]),
            ...(metadata?.taskPoolName === undefined
                ? []
                : [stringAttribute("taskpoolname", metadata.taskPoolName)])
        ];
        return new InstrumentedCaller(caller, recordCall, this.#tracing.tracer(this.serviceConfig().name), traceAttributes);
    }
    makeLinkRecorder(source, consumer) {
        const key = graphLinkKey(source.id, consumer.id);
        const grouping = this.runtimeConfig().streamById(consumer.id);
        const statistics = { count: 0 };
        this.#linkCallCounts.set(key, statistics);
        const counter = this.#metrics.enabled()
            ? this.#metrics
                .scope("stream", { service: this.serviceConfig().name })
                .counter("messages_total", "Total number of messages processed by stream link", {
                from: source.name,
                to: consumer.name,
                pipeline: grouping?.pipeline ?? "",
                component: grouping?.component ?? ""
            })
            : undefined;
        if (counter === undefined) {
            return () => {
                statistics.count += 1;
            };
        }
        return (context) => {
            statistics.count += 1;
            counter.inc(context);
        };
    }
    #delayPool;
    #serdeRegistry;
    serdeRegistry() {
        return this.#serdeRegistry;
    }
    serde(type) {
        return this.#serdeRegistry.require(type);
    }
    serdeByName(name) {
        return this.#serdeRegistry.requireByName(name);
    }
    // eslint-disable-next-line @typescript-eslint/no-unnecessary-type-parameters
    assertSerdeValue(name, value) {
        this.#serdeRegistry.assertByName(name, value);
    }
    streamErrorSerde(streamId) {
        return this.#serdeRegistry.requireStreamError(streamId);
    }
    streamValueSerde(streamId) {
        return this.#serdeRegistry.requireStreamValue(streamId);
    }
    delay(context, delayMs, execute) {
        this.#delayPool.delay(context, delayMs, execute);
    }
    delayPool() {
        return this.#delayPool;
    }
}
class InstrumentedCaller {
    caller;
    recordCall;
    tracer;
    traceAttributes;
    constructor(caller, recordCall, tracer, traceAttributes) {
        this.caller = caller;
        this.recordCall = recordCall;
        this.tracer = tracer;
        this.traceAttributes = traceAttributes;
    }
    isAsync() {
        return this.caller.isAsync();
    }
    consume(context, value) {
        this.recordCall(context);
        if (!context.samplingEnabled()) {
            return this.caller.consume(context, value);
        }
        const started = this.tracer.start(context, "stream.call", this.traceAttributes);
        let completion;
        try {
            completion = this.caller.consume(started.context, value);
        }
        catch (error) {
            started.span.end();
            throw error;
        }
        if (completion === undefined) {
            started.span.end();
            return;
        }
        return completion.finally(() => {
            started.span.end();
        });
    }
}
function isTypedStream(stream) {
    return "consumers" in stream && typeof stream.consumers === "function";
}
function graphLinkKey(from, to) {
    return `${String(from)}:${String(to)}`;
}
//# sourceMappingURL=runtime-environment.js.map