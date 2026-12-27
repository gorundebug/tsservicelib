import type { CanonicalConfig, ServiceConfig } from "../config/index.js";
import { SubStreamCalls, type SubStreamEntry } from "../substream-calls.js";
import { JoinStorageType, joinStorageType, type JoinStorageGroup } from "../config/types.js";
import { makeExternalJoinStorage } from "../store/join-payload.js";
import type { RuntimeConfig, RuntimeConfigStore } from "../config/index.js";
import type { Context, MessageContext } from "../context.js";
import { callerMetadata } from "../caller-metadata.js";
import { CountedCaller } from "../counted-caller.js";
import type { DataSink } from "../data-sink.js";
import type { DataSource } from "../data-source.js";
import type { ManagedDataConnector } from "../data-connector.js";
import {
  DelayPool,
  type PriorityTaskPool,
  type PriorityTaskPoolLike,
  type TaskPool,
  type TaskPoolLike
} from "../pool/index.js";
import type {
  JoinStorage,
  JoinStorageConfig,
  JoinStorageOptions,
  Storage
} from "../store/index.js";
import { ServiceHTTPServer, type HTTPHandler } from "../service-http-server.js";
import {
  makeDefaultSerdeRegistry,
  type SerdeRegistry,
  type SerdeType,
  type StreamSerde
} from "../serde/index.js";
import {
  FunctionCaller,
  type Caller,
  type CallerFactory,
  type RuntimeStream,
  type TypedStream,
  type TypedStreamConsumer
} from "../stream.js";
import { err, str, int, noopLogger, type Logger } from "./log.js";
import { noopMetrics, type Metrics, type Int64Counter, type Int64Gauge } from "./metrics/index.js";
import type { Tracing } from "./tracing/index.js";
import { stringAttribute, type Attribute, type Tracer } from "./tracing/index.js";

import { errorFromUnknown } from "../errors.js";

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
interface ConfigListenerRegistration {
  listener: ConfigListener;
  identity: ConfigListenerIdentity;
  index: number;
  success: Int64Counter;
  failure: Int64Counter;
  verifyPanic: Int64Counter;
  applyPanic: Int64Counter;
  observed: Int64Gauge;
  applied: Int64Gauge;
}

export interface RuntimeGraphLink {
  readonly from: number;
  readonly to: number;
}

export type JoinStorageFactory = <K>(
  storageType: JoinStorageType,
  config: JoinStorageConfig,
  stream: RuntimeStream
) => JoinStorage<K> | undefined;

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
  createKeyValueJoinStorage<K>(
    group: JoinStorageGroup,
    config: JoinStorageConfig,
    stream: RuntimeStream,
    options: JoinStorageOptions<K>
  ): JoinStorage<K> | undefined;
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
  // eslint-disable-next-line @typescript-eslint/no-unnecessary-type-parameters
  assertSerdeValue<T>(name: string, value: unknown): asserts value is T;
  streamValueSerde<T>(streamId: number): StreamSerde<T>;
  streamErrorSerde<T>(streamId: number): StreamSerde<T>;
  taskPool(name: string): TaskPoolLike | undefined;
  priorityTaskPool(name: string): PriorityTaskPoolLike | undefined;
  makeCaller<T>(source: RuntimeStream, consumer: TypedStreamConsumer<T>): Caller<T>;
  makeLinkRecorder(
    source: RuntimeStream,
    consumer: RuntimeStream
  ): (context: MessageContext) => void;
  delay(context: MessageContext, delayMs: number, execute: () => void | Promise<void>): void;
}

export interface RuntimeBuildable {
  build(): void | Promise<void>;
}

class DirectCallerFactory implements CallerFactory {
  public create<T>(_source: RuntimeStream, consumer: TypedStreamConsumer<T>): Caller<T> {
    return new FunctionCaller(consumer);
  }
}

export class ServiceRuntimeEnvironment<
  T extends CanonicalConfig = CanonicalConfig
> implements RuntimeEnvironment {
  readonly #config: RuntimeConfigStore<T>;
  readonly #configListeners: ConfigListenerRegistration[] = [];
  #unsubscribeConfigListeners: (() => void) | undefined;
  #configListenersClosed = false;
  readonly #subStreamCalls = new SubStreamCalls();
  #configListenerContext: Context | undefined;
  readonly #pendingConfigListenerErrors: {
    failure: Error;
    identity: ConfigListenerIdentity;
    index: number;
    generation: number;
    phase: string;
  }[] = [];
  readonly #serviceId: number;
  readonly #callerFactory: CallerFactory;
  readonly #streams = new Map<number, RuntimeStream>();
  readonly #dataSources = new Map<number, DataSource>();
  readonly #dataSinks = new Map<number, DataSink>();
  readonly #managedDataConnectors = new Map<number, ManagedDataConnector>();
  readonly #storages = new Set<Storage>();
  readonly #buildables = new Set<RuntimeBuildable>();
  readonly #logger: Logger;
  readonly #metrics: Metrics;
  readonly #tracing: Tracing | undefined;
  #httpServer: ServiceHTTPServer;
  readonly #linkCallCounts = new Map<string, LinkCallStatistics>();
  readonly #taskPools: ReadonlyMap<string, TaskPool>;
  readonly #priorityTaskPools: ReadonlyMap<string, PriorityTaskPool>;
  readonly #joinStorageFactory: JoinStorageFactory | undefined;

  public constructor(
    config: RuntimeConfigStore<T>,
    serviceId: number,
    callerFactory: CallerFactory = new DirectCallerFactory(),
    delayPool: DelayPool = new DelayPool(),
    serdeRegistry: SerdeRegistry = makeDefaultSerdeRegistry(),
    logger: Logger = noopLogger,
    metrics: Metrics = noopMetrics,
    tracing?: Tracing,
    taskPools: ReadonlyMap<string, TaskPool> = new Map(),
    priorityTaskPools: ReadonlyMap<string, PriorityTaskPool> = new Map(),
    joinStorageFactory?: JoinStorageFactory
  ) {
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

  public registerSubStreamCall(entry: SubStreamEntry): void {
    this.#subStreamCalls.register(undefined, entry);
  }

  public subStreamCalls(): SubStreamCalls {
    return this.#subStreamCalls;
  }

  public registerConfigListener(listener: ConfigListener): void {
    const service = this.serviceConfig();
    this.registerNodeConfigListener(listener, {
      kind: "service",
      id: service.id,
      name: service.name,
      initialGeneration: this.#config.current().generation()
    });
  }

  public registerNodeConfigListener(
    listener: ConfigListener,
    identity: ConfigListenerIdentity
  ): void {
    if (this.#configListenersClosed)
      throw new Error("config listener registered after service stop");
    if (typeof listener.verifyConfig !== "function" || typeof listener.applyConfig !== "function")
      throw new TypeError("two-phase config listener required");
    if (this.#unsubscribeConfigListeners === undefined) {
      this.#unsubscribeConfigListeners = this.#config.participate((next) =>
        this.prepareConfigListeners(next)
      );
    }
    for (const callback of [listener.verifyConfig, listener.applyConfig]) {
      if (callback.constructor.name === "AsyncFunction")
        throw new TypeError("config listener must be synchronous");
    }
    const service = this.serviceConfig();
    const owner = identity;
    const index = this.#configListeners.filter(
      (entry) => entry.identity.kind === owner.kind && entry.identity.id === owner.id
    ).length;
    const scope = this.#metrics.scope("service", {
      service: service.name,
      node_kind: owner.kind,
      node: owner.name,
      node_id: String(owner.id),
      listener: String(index)
    });
    const counter = (phase: string, event: string) =>
      scope.counter("config_listener_updates_total", "Configuration listener update outcomes", {
        phase,
        event
      });
    const observed = scope.gauge(
      "config_listener_observed_generation",
      "Latest generation delivered for verification",
      {}
    );
    const applied = scope.gauge(
      "config_listener_applied_generation",
      "Last successfully applied generation",
      {}
    );
    observed.set(owner.initialGeneration);
    applied.set(owner.initialGeneration);
    this.#configListeners.push({
      listener,
      identity: owner,
      index,
      observed,
      applied,
      success: counter("apply", "success"),
      failure: counter("verify", "error"),
      verifyPanic: counter("verify", "panic"),
      applyPanic: counter("apply", "panic")
    });
  }

  readonly #pendingListenerCounters = new Map<Int64Counter, number>();
  private countListener(counter: Int64Counter): void {
    if (this.#configListenerContext !== undefined) counter.inc(this.#configListenerContext);
    else
      this.#pendingListenerCounters.set(
        counter,
        (this.#pendingListenerCounters.get(counter) ?? 0) + 1
      );
  }

  public setConfigListenerContext(context: Context): void {
    this.#configListenerContext = context;
    for (const [counter, count] of this.#pendingListenerCounters) counter.add(context, count);
    this.#pendingListenerCounters.clear();
    for (const failure of this.#pendingConfigListenerErrors.splice(0))
      this.reportConfigFailure(failure);
  }

  private reportConfigFailure(failure: {
    failure: Error;
    identity: ConfigListenerIdentity;
    index: number;
    generation: number;
    phase: string;
  }): void {
    if (this.#configListenerContext === undefined) {
      this.#pendingConfigListenerErrors.push(failure);
      return;
    }
    this.#logger.error(
      this.#configListenerContext,
      failure.phase === "apply"
        ? "ApplyConfig violated its infallible contract"
        : "configuration verification rejected candidate",
      err(failure.failure),
      str("node_kind", failure.identity.kind),
      str("node", failure.identity.name),
      int("node_id", failure.identity.id),
      int("listener", failure.index),
      int("generation", failure.generation),
      str("phase", failure.phase)
    );
  }

  public closeConfigListeners(): void {
    this.#configListenersClosed = true;
    this.#unsubscribeConfigListeners?.();
    this.#configListeners.length = 0;
    this.#pendingConfigListenerErrors.length = 0;
  }

  private prepareConfigListeners(config: RuntimeConfig): () => void {
    const listeners = this.#configListenersClosed ? [] : [...this.#configListeners];
    const failures: Error[] = [];
    for (const entry of listeners) {
      entry.observed.set(config.generation());
      let failure: Error | undefined;
      let panic = false;
      try {
        failure = entry.listener.verifyConfig(config);
        if (failure !== undefined && !(failure instanceof Error))
          throw new TypeError("verifyConfig must synchronously return Error or undefined");
      } catch (error: unknown) {
        failure = errorFromUnknown(error);
        panic = true;
      }
      if (failure !== undefined) {
        this.countListener(panic ? entry.verifyPanic : entry.failure);
        failures.push(failure);
        this.reportConfigFailure({
          failure,
          identity: entry.identity,
          index: entry.index,
          generation: config.generation(),
          phase: "verify"
        });
      }
    }
    if (failures.length)
      throw new AggregateError(failures, "configuration verification rejected candidate");
    return () => {
      for (const entry of listeners) {
        try {
          const result: unknown = entry.listener.applyConfig(config);
          if (result !== undefined)
            throw new TypeError("applyConfig must synchronously return void");
        } catch (error: unknown) {
          const failure = errorFromUnknown(error);
          this.countListener(entry.applyPanic);
          this.reportConfigFailure({
            failure,
            identity: entry.identity,
            index: entry.index,
            generation: config.generation(),
            phase: "apply"
          });
          throw failure;
        }
      }
      for (const entry of listeners) {
        entry.applied.set(config.generation());
        this.countListener(entry.success);
      }
    };
  }

  public runtimeConfig(): RuntimeConfig<T> {
    return this.#config.current();
  }

  public taskPool(name: string): TaskPool | undefined {
    return this.#taskPools.get(name);
  }

  public priorityTaskPool(name: string): PriorityTaskPool | undefined {
    return this.#priorityTaskPools.get(name);
  }

  public serviceConfig(): ServiceConfig {
    const config = this.runtimeConfig().serviceById(this.#serviceId);
    if (config === undefined) {
      throw new Error(`service config ${String(this.#serviceId)} not found`);
    }
    return config;
  }

  public registerStream(stream: RuntimeStream): void {
    if (this.#streams.has(stream.id)) {
      throw new Error(`duplicate runtime stream id ${String(stream.id)}`);
    }
    this.#streams.set(stream.id, stream);
  }

  public streamById(id: number): RuntimeStream | undefined {
    return this.#streams.get(id);
  }

  public runtimeStreamIds(): ReadonlySet<number> {
    return new Set(this.#streams.keys());
  }

  public graphLinks(): readonly RuntimeGraphLink[] {
    const links: RuntimeGraphLink[] = [];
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

  public runtimeStreams(): readonly RuntimeStream[] {
    return [...this.#streams.values()];
  }

  public linkCallCount(from: number, to: number): number {
    return this.#linkCallCounts.get(graphLinkKey(from, to))?.count ?? 0;
  }

  public async buildRuntimeStreams(): Promise<void> {
    for (const buildable of this.#buildables) {
      await buildable.build();
    }
  }

  public validateRuntimeTopology(): void {
    const runtime = this.runtimeConfig();
    const links = new Set(this.graphLinks().map(({ from, to }) => graphLinkKey(from, to)));
    for (const config of runtime.config().streams) {
      if (
        config.type === "Error" ||
        (config.idService !== 0 && config.idService !== this.#serviceId)
      ) {
        continue;
      }
      if (!this.#streams.has(config.id)) {
        throw new Error(`runtime stream ${config.name} (${String(config.id)}) is not registered`);
      }
      for (const source of [config.idSource, ...config.idSources]) {
        if (source !== 0 && !links.has(graphLinkKey(source, config.id))) {
          throw new Error(
            `runtime graph link from=${String(source)} to=${String(config.id)} is missing`
          );
        }
      }
    }
    this.#subStreamCalls.finish(runtime.config().streams, this.runtimeStreamIds());
  }

  public registerStorage(storage: Storage): void {
    if (this.#storages.has(storage)) {
      throw new Error("storage is already registered");
    }
    this.#storages.add(storage);
  }

  public createKeyValueJoinStorage<K>(
    group: JoinStorageGroup,
    config: JoinStorageConfig,
    stream: RuntimeStream,
    options: JoinStorageOptions<K>
  ): JoinStorage<K> | undefined {
    const storageType = joinStorageType(group);
    const custom = this.#joinStorageFactory?.<K>(storageType, config, stream);
    if (custom !== undefined) return custom;
    if (storageType === JoinStorageType.HashMap) return undefined;
    return makeExternalJoinStorage(group, this, config, options);
  }

  public addDataSource(dataSource: DataSource): void {
    this.#dataSources.set(dataSource.id, dataSource);
  }

  public dataSourceById(id: number): DataSource | undefined {
    return this.#dataSources.get(id);
  }

  public dataSources(): readonly DataSource[] {
    return [...this.#dataSources.values()];
  }

  public addDataSink(dataSink: DataSink): void {
    this.#dataSinks.set(dataSink.id, dataSink);
  }

  public dataSinkById(id: number): DataSink | undefined {
    return this.#dataSinks.get(id);
  }

  public dataSinks(): readonly DataSink[] {
    return [...this.#dataSinks.values()];
  }

  public addManagedDataConnector(connector: ManagedDataConnector): void {
    const existing = this.#managedDataConnectors.get(connector.id);
    if (existing !== undefined && existing !== connector) {
      throw new Error(`managed data connector ${String(connector.id)} is already registered`);
    }
    this.#managedDataConnectors.set(connector.id, connector);
  }

  public managedDataConnectorById(id: number): ManagedDataConnector | undefined {
    return this.#managedDataConnectors.get(id);
  }

  public managedDataConnectors(): readonly ManagedDataConnector[] {
    return [...this.#managedDataConnectors.values()];
  }

  public log(): Logger {
    return this.#logger;
  }

  public metrics(): Metrics {
    return this.#metrics;
  }

  public tracing(): Tracing | undefined {
    return this.#tracing;
  }

  public registerHttpHandler(path: string, handler: HTTPHandler): void {
    this.#httpServer.register(path, handler);
  }

  public httpServer(): ServiceHTTPServer {
    return this.#httpServer;
  }

  /** Replace the service listener before generated routes are registered. */
  public replaceHttpServer(server: ServiceHTTPServer): void {
    this.#httpServer = server;
  }

  public storages(): readonly Storage[] {
    return [...this.#storages];
  }

  public registerRuntimeBuildable(buildable: RuntimeBuildable): void {
    if (this.#buildables.has(buildable)) {
      throw new Error("runtime buildable is already registered");
    }
    this.#buildables.add(buildable);
  }

  public buildables(): readonly RuntimeBuildable[] {
    return [...this.#buildables];
  }

  public makeCaller<T>(source: RuntimeStream, consumer: TypedStreamConsumer<T>): Caller<T> {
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
    return new InstrumentedCaller(
      caller,
      recordCall,
      this.#tracing.tracer(this.serviceConfig().name),
      traceAttributes
    );
  }

  public makeLinkRecorder(
    source: RuntimeStream,
    consumer: RuntimeStream
  ): (context: MessageContext) => void {
    const key = graphLinkKey(source.id, consumer.id);
    const grouping = this.runtimeConfig().streamById(consumer.id);
    const statistics: LinkCallStatistics = { count: 0 };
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
      return (): void => {
        statistics.count += 1;
      };
    }
    return (context: MessageContext): void => {
      statistics.count += 1;
      counter.inc(context);
    };
  }

  readonly #delayPool: DelayPool;
  readonly #serdeRegistry: SerdeRegistry;

  public serdeRegistry(): SerdeRegistry {
    return this.#serdeRegistry;
  }

  public serde<T>(type: SerdeType<T>): StreamSerde<T> {
    return this.#serdeRegistry.require(type);
  }

  public serdeByName<T>(name: string): StreamSerde<T> {
    return this.#serdeRegistry.requireByName(name);
  }

  // eslint-disable-next-line @typescript-eslint/no-unnecessary-type-parameters
  public assertSerdeValue<T>(name: string, value: unknown): asserts value is T {
    this.#serdeRegistry.assertByName<T>(name, value);
  }

  public streamErrorSerde<T>(streamId: number): StreamSerde<T> {
    return this.#serdeRegistry.requireStreamError(streamId);
  }

  public streamValueSerde<T>(streamId: number): StreamSerde<T> {
    return this.#serdeRegistry.requireStreamValue(streamId);
  }

  public delay(
    context: MessageContext,
    delayMs: number,
    execute: () => void | Promise<void>
  ): void {
    this.#delayPool.delay(context, delayMs, execute);
  }

  public delayPool(): DelayPool {
    return this.#delayPool;
  }
}

class InstrumentedCaller<T> implements Caller<T> {
  public constructor(
    private readonly caller: Caller<T>,
    private readonly recordCall: (context: MessageContext) => void,
    private readonly tracer: Tracer,
    private readonly traceAttributes: readonly Attribute[]
  ) {}

  public consume(context: MessageContext, value: T): void | Promise<void> {
    this.recordCall(context);
    if (!context.samplingEnabled()) {
      return this.caller.consume(context, value);
    }
    const started = this.tracer.start(context, "stream.call", this.traceAttributes);
    let completion: void | Promise<void>;
    try {
      completion = this.caller.consume(started.context, value);
    } catch (error: unknown) {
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

function isTypedStream<T>(stream: RuntimeStream): stream is TypedStream<T> {
  return "consumers" in stream && typeof stream.consumers === "function";
}

function graphLinkKey(from: number, to: number): string {
  return `${String(from)}:${String(to)}`;
}

interface LinkCallStatistics {
  count: number;
}
