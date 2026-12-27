import { SubStreamCalls, type SubStreamEntry } from "../../runtime/substream-calls.js";
import type {
  CanonicalConfig,
  JoinStorageGroup,
  ServiceConfig
} from "../../runtime/config/types.js";
import { RuntimeConfig } from "../../runtime/config/runtime-config.js";
import type { MessageContext } from "../../runtime/context.js";
import { Context } from "../../runtime/context.js";
import { RuntimeCallerFactory } from "../../runtime/caller-factory.js";
import { callerMetadata } from "../../runtime/caller-metadata.js";
import type { DataSink } from "../../runtime/data-sink.js";
import type { DataSource } from "../../runtime/data-source.js";
import type { ManagedDataConnector } from "../../runtime/data-connector.js";
import type { Logger } from "../../runtime/environment/log.js";
import type { Metrics } from "../../runtime/environment/metrics/metrics.js";
import { noopMetrics } from "../../runtime/environment/metrics/noop.js";
import { CountedCaller } from "../../runtime/counted-caller.js";
import type {
  ConfigListener,
  ConfigListenerIdentity,
  RuntimeBuildable,
  RuntimeEnvironment,
  RuntimeGraphLink
} from "../../runtime/environment/runtime-environment.js";
import {
  stringAttribute,
  type Attribute,
  type Tracer,
  type Tracing
} from "../../runtime/environment/tracing/index.js";
import type { PriorityTaskPoolLike, TaskPoolLike } from "../../runtime/pool/index.js";
import { type SerdeRegistry, type SerdeType } from "../../runtime/serde/registry.js";
import type { StreamSerde } from "../../runtime/serde/serde.js";
import type { ServiceHTTPServer, HTTPHandler } from "../../runtime/service-http-server.js";
import type { Storage } from "../../runtime/store/index.js";
import {
  makeJoinStorage,
  type JoinStorage,
  type JoinStorageConfig
} from "../../runtime/store/join-storage.js";
import type {
  Caller,
  RuntimeStream,
  TypedStream,
  TypedStreamConsumer
} from "../../runtime/stream.js";
import { RuntimeTaskRegistry } from "../../runtime/task-registry.js";
import { WorkflowPriorityTaskPool, WorkflowTaskPool } from "./workflow-pool.js";
import { WorkflowMetrics, WorkflowTracing, workflowLogger } from "./workflow-telemetry.js";

/**
 * Workflow-isolate implementation of the ordinary graph environment.
 *
 * It deliberately owns no sockets, filesystem access, SDK clients, logging,
 * metrics, or tracing exporters. Existing operators and configured call
 * semantics are reused; Temporal owns the durable execution and timer.
 */
export class TemporalWorkflowEnvironment implements RuntimeEnvironment {
  public readonly isDurableWorkflow = true;
  readonly #subStreamCalls = new SubStreamCalls();
  readonly #config: RuntimeConfig;
  readonly #serviceId: number;
  readonly #serdeRegistry: SerdeRegistry;
  readonly #streams = new Map<number, RuntimeStream>();
  readonly #dataSources = new Map<number, DataSource>();
  readonly #dataSinks = new Map<number, DataSink>();
  readonly #connectors = new Map<number, ManagedDataConnector>();
  readonly #storages = new Set<Storage>();
  readonly #buildables = new Set<RuntimeBuildable>();
  readonly #linkCallCounts = new Map<string, number>();
  readonly #tasks: RuntimeTaskRegistry;
  readonly #taskPools: ReadonlyMap<string, WorkflowTaskPool>;
  readonly #priorityTaskPools: ReadonlyMap<string, WorkflowPriorityTaskPool>;
  readonly #logger: Logger;
  readonly #metrics: Metrics;
  readonly #tracing: Tracing | undefined;
  readonly #callerFactory: RuntimeCallerFactory;
  readonly #failureSignal = Promise.withResolvers<boolean>();
  readonly #substreamWaiters = new Set<() => void>();
  #failure: Error | undefined;
  #started = false;

  public constructor(
    config: CanonicalConfig,
    serviceId: number,
    serdeRegistry: SerdeRegistry,
    telemetry: {
      readonly logger?: Logger;
      readonly metrics?: Metrics;
      readonly tracing?: Tracing;
      readonly noopMetrics?: boolean;
      readonly noopTracing?: boolean;
    } = {}
  ) {
    this.#config = new RuntimeConfig(config);
    this.#serviceId = serviceId;
    this.#serdeRegistry = serdeRegistry;
    this.#logger = telemetry.logger ?? workflowLogger;
    this.#metrics = telemetry.noopMetrics
      ? noopMetrics
      : (telemetry.metrics ?? new WorkflowMetrics());
    this.#tracing = telemetry.noopTracing
      ? undefined
      : (telemetry.tracing ?? new WorkflowTracing());
    this.#tasks = new RuntimeTaskRegistry((error) => {
      this.recordFailure(error);
    });
    const pools = this.makePools();
    this.#taskPools = pools.task;
    this.#priorityTaskPools = pools.priority;
    this.#callerFactory = new RuntimeCallerFactory({
      config: () => this.runtimeConfig(),
      serviceId,
      taskPools: this.#taskPools,
      priorityTaskPools: this.#priorityTaskPools,
      tasks: this.#tasks,
      onRejected: (error) => {
        this.recordFailure(error);
      }
    });
  }

  public runtimeConfig(): RuntimeConfig {
    return this.#config;
  }

  public registerNodeConfigListener(
    listener: ConfigListener,
    _identity: ConfigListenerIdentity
  ): void {
    this.registerConfigListener(listener);
  }

  public registerSubStreamCall(entry: SubStreamEntry): void {
    this.#subStreamCalls.register(undefined, entry);
  }

  public subStreamCalls(): SubStreamCalls {
    return this.#subStreamCalls;
  }

  /** Accept shared makers; workflow history fixes config and there is no initial replay. */
  public registerConfigListener(listener: ConfigListener): void {
    if (typeof listener.verifyConfig !== "function" || typeof listener.applyConfig !== "function")
      throw new TypeError("two-phase config listener required");
    for (const callback of [listener.verifyConfig, listener.applyConfig]) {
      if (callback.constructor.name === "AsyncFunction")
        throw new TypeError("config listener must be synchronous");
    }
    // No process reload subscription, retained callback, or invocation in workflow code.
  }

  public serviceConfig(): ServiceConfig {
    const config = this.runtimeConfig().serviceById(this.#serviceId);
    if (config === undefined)
      throw new Error(`service config ${String(this.#serviceId)} not found`);
    return config;
  }

  public registerStream(stream: RuntimeStream): void {
    if (this.#streams.has(stream.id))
      throw new Error(`duplicate runtime stream id ${String(stream.id)}`);
    this.#streams.set(stream.id, stream);
  }

  public registerStorage(storage: Storage): void {
    if (this.#storages.has(storage)) throw new Error("storage is already registered");
    this.#storages.add(storage);
  }

  public createKeyValueJoinStorage<K>(
    group: JoinStorageGroup,
    config: JoinStorageConfig,
    stream: RuntimeStream
  ): JoinStorage<K> {
    void stream;
    return makeJoinStorage(group, this, config);
  }

  public storages(): readonly Storage[] {
    return [...this.#storages];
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
    const existing = this.#connectors.get(connector.id);
    if (existing !== undefined && existing !== connector) {
      throw new Error(`managed connector ${String(connector.id)} is already registered`);
    }
    this.#connectors.set(connector.id, connector);
  }

  public managedDataConnectorById(id: number): ManagedDataConnector | undefined {
    return this.#connectors.get(id);
  }

  public managedDataConnectors(): readonly ManagedDataConnector[] {
    return [...this.#connectors.values()];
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
    void path;
    void handler;
    throw new Error("HTTP handlers are unavailable in a Temporal Workflow");
  }

  public httpServer(): ServiceHTTPServer {
    throw new Error("HTTP server is unavailable in a Temporal Workflow");
  }

  public registerRuntimeBuildable(buildable: RuntimeBuildable): void {
    if (this.#buildables.has(buildable)) throw new Error("runtime buildable is already registered");
    this.#buildables.add(buildable);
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
      if (!isTypedStream(stream)) continue;
      for (const consumer of stream.consumers()) links.push({ from: stream.id, to: consumer.id });
    }
    return links.sort((left, right) => left.from - right.from || left.to - right.to);
  }

  public runtimeStreams(): readonly RuntimeStream[] {
    return [...this.#streams.values()];
  }

  public linkCallCount(from: number, to: number): number {
    return this.#linkCallCounts.get(graphLinkKey(from, to)) ?? 0;
  }

  public async buildRuntimeStreams(): Promise<void> {
    for (const buildable of this.#buildables) await buildable.build();
  }

  public validateRuntimeTopology(): void {
    const links = new Set(this.graphLinks().map(({ from, to }) => graphLinkKey(from, to)));
    for (const config of this.runtimeConfig().config().streams) {
      if (
        config.type === "Error" ||
        (config.idService !== 0 && config.idService !== this.#serviceId)
      )
        continue;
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
    this.#subStreamCalls.finish(this.runtimeConfig().config().streams, this.runtimeStreamIds());
  }

  public serdeRegistry(): SerdeRegistry {
    return this.#serdeRegistry;
  }

  public serde<T>(type: SerdeType<T>): StreamSerde<T> {
    return this.#serdeRegistry.require(type);
  }

  public serdeByName<T>(name: string): StreamSerde<T> {
    return this.#serdeRegistry.requireByName(name);
  }

  // The generic is required by RuntimeEnvironment's assertion contract.
  // eslint-disable-next-line @typescript-eslint/no-unnecessary-type-parameters
  public assertSerdeValue<T>(name: string, value: unknown): asserts value is T {
    this.#serdeRegistry.assertByName<T>(name, value);
  }

  public streamValueSerde<T>(streamId: number): StreamSerde<T> {
    return this.#serdeRegistry.requireStreamValue(streamId);
  }

  public streamErrorSerde<T>(streamId: number): StreamSerde<T> {
    return this.#serdeRegistry.requireStreamError(streamId);
  }

  public taskPool(name: string): TaskPoolLike | undefined {
    return this.#taskPools.get(name);
  }

  public priorityTaskPool(name: string): PriorityTaskPoolLike | undefined {
    return this.#priorityTaskPools.get(name);
  }

  public makeCaller<T>(source: RuntimeStream, consumer: TypedStreamConsumer<T>): Caller<T> {
    const caller = this.#callerFactory.create(source, consumer);
    const recordCall = this.makeLinkRecorder(source, consumer);
    if (this.#tracing === undefined || !this.#tracing.enabled()) {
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
    return new WorkflowInstrumentedCaller(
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
        this.#linkCallCounts.set(key, (this.#linkCallCounts.get(key) ?? 0) + 1);
      };
    }
    return (context): void => {
      this.#linkCallCounts.set(key, (this.#linkCallCounts.get(key) ?? 0) + 1);
      counter.inc(context);
    };
  }

  public delay(
    context: MessageContext,
    delayMs: number,
    execute: () => void | Promise<void>
  ): void {
    void context;
    void delayMs;
    void execute;
    throw new Error("Temporal Workflow Delay must use its durable execution context");
  }

  public async start(context: Context): Promise<void> {
    if (this.#started) return;
    await this.buildRuntimeStreams();
    this.validateRuntimeTopology();
    for (const storage of this.#storages) await storage.start(context);
    for (const pool of this.#taskPools.values()) pool.start();
    for (const pool of this.#priorityTaskPools.values()) pool.start();
    this.#started = true;
  }

  public async finish(context: Context): Promise<void> {
    if (!this.#started) return;
    try {
      await this.waitForQuiescence();
    } catch {
      // The recorded graph failure is rethrown after deterministic cleanup.
    }
    this.#tasks.stopAdmission();
    for (const pool of this.#taskPools.values()) await pool.stop();
    for (const pool of this.#priorityTaskPools.values()) await pool.stop();
    await this.#tasks.drain();
    for (const storage of this.#storages) await storage.stop(context);
    this.#started = false;
    this.throwIfFailed();
  }

  public async waitSubStreamResult(result: Promise<void>): Promise<void> {
    this.throwIfFailed();
    const failure = Promise.withResolvers<undefined>();
    const notifyFailure = (): void => {
      failure.resolve(undefined);
    };
    this.#substreamWaiters.add(notifyFailure);
    try {
      await Promise.race([result, failure.promise]);
      this.throwIfFailed();
    } finally {
      this.#substreamWaiters.delete(notifyFailure);
    }
  }

  public async waitForCompletion<T>(result?: Promise<T>): Promise<T | undefined> {
    if (result === undefined) {
      await this.waitForQuiescence();
      return undefined;
    }
    const completed = await Promise.race([
      result.then((value) => ({ kind: "result" as const, value })),
      this.#failureSignal.promise.then(() => ({ kind: "failure" as const }))
    ]);
    this.throwIfFailed();
    if (completed.kind !== "result") throw new Error("Temporal Workflow graph failed");
    await this.waitForQuiescence();
    return completed.value;
  }

  public throwIfFailed(): void {
    if (this.#failure !== undefined) throw this.#failure;
  }

  private makePools(): {
    readonly task: ReadonlyMap<string, WorkflowTaskPool>;
    readonly priority: ReadonlyMap<string, WorkflowPriorityTaskPool>;
  } {
    const task = new Map<string, WorkflowTaskPool>();
    const priority = new Map<string, WorkflowPriorityTaskPool>();
    const service = this.serviceConfig().name;
    const use = (semantics: ServiceConfig["defaultCallSemantics"]): void => {
      if (semantics === undefined || "functionCall" in semantics || "parallelCall" in semantics)
        return;
      const name =
        "taskPool" in semantics ? semantics.taskPool.poolName : semantics.priorityTaskPool.poolName;
      const config = this.runtimeConfig().poolByName(name);
      if (config === undefined) throw new Error(`pool config ${name} not found`);
      if ("taskPool" in semantics) {
        if (!task.has(name)) {
          task.set(
            name,
            new WorkflowTaskPool(name, config.executorsCount, this.#metrics, service, (error) => {
              this.recordFailure(error);
            })
          );
        }
      } else if (!priority.has(name)) {
        priority.set(
          name,
          new WorkflowPriorityTaskPool(
            name,
            config.executorsCount,
            this.#metrics,
            service,
            (error) => {
              this.recordFailure(error);
            }
          )
        );
      }
    };
    for (const link of this.runtimeConfig().config().links) use(link.callSemantics);
    for (const service of this.runtimeConfig().config().services) use(service.defaultCallSemantics);
    return { task, priority };
  }

  private async waitForQuiescence(): Promise<void> {
    for (;;) {
      this.throwIfFailed();
      await Promise.all([
        ...[...this.#taskPools.values()].map(async (pool) => pool.waitIdle()),
        ...[...this.#priorityTaskPools.values()].map(async (pool) => pool.waitIdle()),
        this.#tasks.drain()
      ]);
      await Promise.resolve(undefined);
      if (
        this.#tasks.activeCount() === 0 &&
        ![...this.#taskPools.values()].some(
          (pool) => pool.activeCount() > 0 || pool.queueLength() > 0
        ) &&
        ![...this.#priorityTaskPools.values()].some(
          (pool) => pool.activeCount() > 0 || pool.queueLength() > 0
        )
      )
        return;
    }
  }

  private recordFailure(value: unknown): void {
    if (this.#failure !== undefined) return;
    this.#failure = value instanceof Error ? value : new Error(String(value));
    this.#failureSignal.resolve(true);
    for (const wake of this.#substreamWaiters) wake();
    this.#substreamWaiters.clear();
  }
}

class WorkflowInstrumentedCaller<T> implements Caller<T> {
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
