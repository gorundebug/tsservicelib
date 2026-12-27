import type { CanonicalConfig, ServiceConfig } from "../config/index.js";
import { SubStreamCalls, type SubStreamEntry } from "../substream-calls.js";
import { JoinStorageType, type JoinStorageGroup } from "../config/types.js";
import type { RuntimeConfig, RuntimeConfigStore } from "../config/index.js";
import type { Context, MessageContext } from "../context.js";
import type { DataSink } from "../data-sink.js";
import type { DataSource } from "../data-source.js";
import type { ManagedDataConnector } from "../data-connector.js";
import { DelayPool, type PriorityTaskPool, type PriorityTaskPoolLike, type TaskPool, type TaskPoolLike } from "../pool/index.js";
import type { JoinStorage, JoinStorageConfig, JoinStorageOptions, Storage } from "../store/index.js";
import { ServiceHTTPServer, type HTTPHandler } from "../service-http-server.js";
import { type SerdeRegistry, type SerdeType, type StreamSerde } from "../serde/index.js";
import { type Caller, type CallerFactory, type RuntimeStream, type TypedStreamConsumer } from "../stream.js";
import { type Logger } from "./log.js";
import { type Metrics } from "./metrics/index.js";
import type { Tracing } from "./tracing/index.js";
/** Mandatory two-phase target: docs/config-listener-contract.md.
 * Verify is pure; apply repeats deterministic parsing and publishes node state.
 * See registerConfigListener for the mandatory contract.
 */
export interface ConfigListener {
    verifyConfig(config: RuntimeConfig): Error | undefined;
    /** Synchronous application; no error return. See registerConfigListener. */
    applyConfig(config: RuntimeConfig): void;
}
export interface ConfigListenerIdentity {
    readonly kind: "service" | "stream" | "endpoint";
    readonly id: number;
    readonly name: string;
    readonly initialGeneration: number;
}
export interface RuntimeGraphLink {
    readonly from: number;
    readonly to: number;
}
export type JoinStorageFactory = <K>(storageType: JoinStorageType, config: JoinStorageConfig, stream: RuntimeStream) => JoinStorage<K> | undefined;
/** Business-facing environment: initial config comes from the maker. */
export interface ServiceEnvironment {
    serdeRegistry(): SerdeRegistry;
    /**
     * Register a synchronous service-lifetime listener; no initial replay.
     * VerifyConfig is pure: validate without active-state mutation, external resource
     * creation or retained preparation. All listeners verify before any apply;
     * any verification error/panic rejects the candidate without application.
     * ApplyConfig receives the same immutable candidate and may repeat deterministic
     * parsing. It has no error return and must not fail. The developer owns atomic
     * publication within the node and resource lifetimes. No cleanup/rollback hooks
     * or request-wide generation consistency are provided. Never silently ignore an
     * unexpected apply failure; it is a programming contract violation.
     * Example (parseSettings is pure; settings is an immutable reference):
     * env.registerConfigListener({
     *   verifyConfig(cfg) {
     *     try { parseSettings(cfg); return undefined; }
     *     catch (e) { return e instanceof Error ? e : new Error(String(e)); }
     *   },
     *   applyConfig(cfg) { settings = parseSettings(cfg); } // unexpected errors propagate
     * });
     * See docs/config-listener-contract.md.
     */
    registerConfigListener(listener: ConfigListener): void;
    /**
     * Declare that the function built by this maker calls a SubStream or a
     * Transaction. Use the
     * environment that the maker received: it knows the calling stream. Pass the
     * value returned by the service accessor, next to the place that puts it into
     * the dependencies of the function. The graph is validated when it is
     * complete; a mistake stops the startup.
     */
    registerSubStreamCall(entry: SubStreamEntry): void;
    log(): Logger;
    metrics(): Metrics;
    tracing(): Tracing | undefined;
}
export interface RuntimeEnvironment extends ServiceEnvironment {
    /** Optional deterministic wait adapter; does not wait for graph quiescence. */
    waitSubStreamResult?(result: Promise<void>): Promise<void>;
    /** True in a graph that a durable Workflow replays: it must not touch a store. */
    readonly isDurableWorkflow?: boolean;
    /** SDK-only maker registration. Business code uses registerConfigListener(listener). */
    registerNodeConfigListener(listener: ConfigListener, identity: ConfigListenerIdentity): void;
    /** SDK-only registry of the calls declared through maker environments. */
    subStreamCalls(): SubStreamCalls;
    runtimeConfig(): RuntimeConfig;
    serviceConfig(): ServiceConfig;
    registerStream(stream: RuntimeStream): void;
    registerStorage(storage: Storage): void;
    createKeyValueJoinStorage<K>(group: JoinStorageGroup, config: JoinStorageConfig, stream: RuntimeStream, options: JoinStorageOptions<K>): JoinStorage<K> | undefined;
    storages(): readonly Storage[];
    addDataSource(dataSource: DataSource): void;
    dataSourceById(id: number): DataSource | undefined;
    dataSources(): readonly DataSource[];
    addDataSink(dataSink: DataSink): void;
    dataSinkById(id: number): DataSink | undefined;
    dataSinks(): readonly DataSink[];
    addManagedDataConnector(connector: ManagedDataConnector): void;
    managedDataConnectorById(id: number): ManagedDataConnector | undefined;
    managedDataConnectors(): readonly ManagedDataConnector[];
    log(): Logger;
    metrics(): Metrics;
    tracing(): Tracing | undefined;
    registerHttpHandler(path: string, handler: HTTPHandler): void;
    httpServer(): ServiceHTTPServer;
    registerRuntimeBuildable(buildable: RuntimeBuildable): void;
    streamById(id: number): RuntimeStream | undefined;
    runtimeStreamIds(): ReadonlySet<number>;
    graphLinks(): readonly RuntimeGraphLink[];
    runtimeStreams(): readonly RuntimeStream[];
    linkCallCount(from: number, to: number): number;
    buildRuntimeStreams(): Promise<void>;
    validateRuntimeTopology(): void;
    serdeRegistry(): SerdeRegistry;
    serde<T>(type: SerdeType<T>): StreamSerde<T>;
    serdeByName<T>(name: string): StreamSerde<T>;
    assertSerdeValue<T>(name: string, value: unknown): asserts value is T;
    streamValueSerde<T>(streamId: number): StreamSerde<T>;
    streamErrorSerde<T>(streamId: number): StreamSerde<T>;
    taskPool(name: string): TaskPoolLike | undefined;
    priorityTaskPool(name: string): PriorityTaskPoolLike | undefined;
    makeCaller<T>(source: RuntimeStream, consumer: TypedStreamConsumer<T>): Caller<T>;
    makeLinkRecorder(source: RuntimeStream, consumer: RuntimeStream): (context: MessageContext) => void;
    delay(context: MessageContext, delayMs: number, execute: () => void | Promise<void>): void;
}
export interface RuntimeBuildable {
    build(): void | Promise<void>;
}
export declare class ServiceRuntimeEnvironment<T extends CanonicalConfig = CanonicalConfig> implements RuntimeEnvironment {
    #private;
    constructor(config: RuntimeConfigStore<T>, serviceId: number, callerFactory?: CallerFactory, delayPool?: DelayPool, serdeRegistry?: SerdeRegistry, logger?: Logger, metrics?: Metrics, tracing?: Tracing, taskPools?: ReadonlyMap<string, TaskPool>, priorityTaskPools?: ReadonlyMap<string, PriorityTaskPool>, joinStorageFactory?: JoinStorageFactory);
    registerSubStreamCall(entry: SubStreamEntry): void;
    subStreamCalls(): SubStreamCalls;
    registerConfigListener(listener: ConfigListener): void;
    registerNodeConfigListener(listener: ConfigListener, identity: ConfigListenerIdentity): void;
    private countListener;
    setConfigListenerContext(context: Context): void;
    private reportConfigFailure;
    closeConfigListeners(): void;
    private prepareConfigListeners;
    runtimeConfig(): RuntimeConfig<T>;
    taskPool(name: string): TaskPool | undefined;
    priorityTaskPool(name: string): PriorityTaskPool | undefined;
    serviceConfig(): ServiceConfig;
    registerStream(stream: RuntimeStream): void;
    streamById(id: number): RuntimeStream | undefined;
    runtimeStreamIds(): ReadonlySet<number>;
    graphLinks(): readonly RuntimeGraphLink[];
    runtimeStreams(): readonly RuntimeStream[];
    linkCallCount(from: number, to: number): number;
    buildRuntimeStreams(): Promise<void>;
    validateRuntimeTopology(): void;
    registerStorage(storage: Storage): void;
    createKeyValueJoinStorage<K>(group: JoinStorageGroup, config: JoinStorageConfig, stream: RuntimeStream, options: JoinStorageOptions<K>): JoinStorage<K> | undefined;
    addDataSource(dataSource: DataSource): void;
    dataSourceById(id: number): DataSource | undefined;
    dataSources(): readonly DataSource[];
    addDataSink(dataSink: DataSink): void;
    dataSinkById(id: number): DataSink | undefined;
    dataSinks(): readonly DataSink[];
    addManagedDataConnector(connector: ManagedDataConnector): void;
    managedDataConnectorById(id: number): ManagedDataConnector | undefined;
    managedDataConnectors(): readonly ManagedDataConnector[];
    log(): Logger;
    metrics(): Metrics;
    tracing(): Tracing | undefined;
    registerHttpHandler(path: string, handler: HTTPHandler): void;
    httpServer(): ServiceHTTPServer;
    /** Replace the service listener before generated routes are registered. */
    replaceHttpServer(server: ServiceHTTPServer): void;
    storages(): readonly Storage[];
    registerRuntimeBuildable(buildable: RuntimeBuildable): void;
    buildables(): readonly RuntimeBuildable[];
    makeCaller<T>(source: RuntimeStream, consumer: TypedStreamConsumer<T>): Caller<T>;
    makeLinkRecorder(source: RuntimeStream, consumer: RuntimeStream): (context: MessageContext) => void;
    serdeRegistry(): SerdeRegistry;
    serde<T>(type: SerdeType<T>): StreamSerde<T>;
    serdeByName<T>(name: string): StreamSerde<T>;
    assertSerdeValue<T>(name: string, value: unknown): asserts value is T;
    streamErrorSerde<T>(streamId: number): StreamSerde<T>;
    streamValueSerde<T>(streamId: number): StreamSerde<T>;
    delay(context: MessageContext, delayMs: number, execute: () => void | Promise<void>): void;
    delayPool(): DelayPool;
}
//# sourceMappingURL=runtime-environment.d.ts.map