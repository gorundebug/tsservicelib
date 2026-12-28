import { serializeConfigSnapshot } from "../../runtime/config/snapshot.js";
import { readFile } from "node:fs/promises";
import { fileURLToPath } from "node:url";

import {
  Client,
  ScheduleAlreadyRunning,
  ScheduleOverlapPolicy,
  type WorkflowHandle
} from "@temporalio/client";
import { cancellationSignal, heartbeat } from "@temporalio/activity";
import { WorkflowIdConflictPolicy, WorkflowIdReusePolicy } from "@temporalio/common";
import { NativeConnection, Runtime, Worker } from "@temporalio/worker";
import type { WorkerPlugin } from "@temporalio/worker";
import type { WorkflowClientInterceptor } from "@temporalio/client";

import {
  DataConnectorType,
  type CanonicalConfig,
  type DataConnectorConfig,
  type EndpointConfig,
  type TemporalDataConnectorConfig,
  type TemporalEndpointConfig
} from "../../runtime/config/index.js";
import type { Context, MessageContext } from "../../runtime/context.js";
import type { ManagedDataConnector } from "../../runtime/data-connector.js";
import {
  DurableCallContext,
  DurableCallEvent,
  runDurableCallActivity,
  type DurableCallDiagnostics
} from "../../runtime/durable-call-context.js";
import type { RuntimeEnvironment, Tracing } from "../../runtime/environment/index.js";
import { err, str, type Int64CounterVec } from "../../runtime/environment/index.js";
import { normalizeTemporalPriority } from "../../runtime/schedule.js";
import {
  ENDPOINT_WORKFLOW_TYPE,
  temporalDirectWorkflowType,
  temporalEndpointActivityType,
  temporalEndpointWorkflowId,
  temporalIdentityName,
  type EndpointEnvelope,
  type EndpointResult,
  type EndpointWireEnvelope,
  type EndpointWireResult,
  type EndpointWorkflowRequest
} from "./contracts.js";
import {
  currentTemporalActivityMessageContext,
  runWithTemporalSubmissionContext,
  temporalActivityInterceptors,
  temporalWorkflowClientInterceptor
} from "./context-propagation.js";

import { resolveSubmissionQueue, type SubmissionOptions } from "./submission-options.js";

const MANAGED_BY = "servicelib.managedBy";
const OWNER = "servicelib.owner";
const CALL_ID = "servicelib.callId";
const SDK_METRICS_BIND_ADDRESS_ENVIRONMENT = "TEMPORAL_SDK_METRICS_BIND_ADDRESS";
let sdkMetricsBindAddress: string | undefined;
let sdkRuntimeInstalled = false;

export function temporalCronExpression(expression: string): string {
  // Temporal accepts the five-field DSL cron as is. Do not add a seconds field:
  // Temporal reads six fields as minute through year, and only seven fields
  // begin with seconds.
  return expression.trim().split(/\s+/u).join(" ");
}

export type TemporalConnectorEndpointHandler = (
  envelope: EndpointEnvelope,
  context: MessageContext,
  cancellationSignal?: AbortSignal
) => Promise<EndpointResult>;

interface EndpointRegistration {
  readonly endpointId: number;
  readonly activityType: string;
  readonly workflowType: string;
  readonly handler?: TemporalConnectorEndpointHandler;
}

export interface TemporalConnectorOptions {
  /** Compiled service-owned module exporting every direct Workflow endpoint. */
  readonly workflowsPath?: string | undefined;
}

/**
 * Workflow interceptor modules shared by live Workers and offline history
 * replayers. Keeping this list in one place prevents replay from silently
 * using different native-header propagation semantics.
 */
export function temporalWorkflowInterceptorModules(): string[] {
  return [fileURLToPath(new URL("./workflow-context-interceptor.js", import.meta.url))];
}

/** Replay one Temporal Event History with the live Worker's Workflow bundle. */
export async function replayTemporalWorkflowHistory(
  workflowsPath: string,
  history: unknown,
  workflowId = "servicegen-replay"
): Promise<void> {
  await Worker.runReplayHistory(
    {
      workflowsPath,
      interceptors: { workflowModules: temporalWorkflowInterceptorModules() }
    },
    history,
    workflowId
  );
}

export class TemporalConnector implements ManagedDataConnector {
  readonly #environment: RuntimeEnvironment;
  readonly #metricsEnabled: boolean;
  readonly #tracingEnabled: boolean;
  readonly #endpoints = new Map<number, EndpointRegistration>();
  readonly #activityEvents: Int64CounterVec;
  readonly #telemetryPlugin: WorkerPlugin | undefined;
  readonly #telemetryClientInterceptor: WorkflowClientInterceptor | undefined;
  #connection: NativeConnection | undefined;
  #client: Client | undefined;
  #workers: Worker[] = [];
  #workerRuns: Promise<void>[] = [];
  #started = false;
  #admissionStarted = false;
  readonly #workflowsPath: string;
  public readonly id: number;
  public readonly name: string;

  public constructor(
    connectorId: number,
    environment: RuntimeEnvironment,
    options: TemporalConnectorOptions = {}
  ) {
    const config = environment.runtimeConfig().dataConnectorById(connectorId);
    if (config?.type !== DataConnectorType.Temporal) {
      throw new Error(`data connector ${String(connectorId)} is not Temporal`);
    }
    this.id = connectorId;
    this.name = config.name;
    this.#environment = environment;
    this.#metricsEnabled = environment.metrics().enabled();
    this.#workflowsPath =
      options.workflowsPath ?? fileURLToPath(new URL("./workflows.js", import.meta.url));
    this.#activityEvents = environment
      .metrics()
      .scope("temporal_activity", { connector: this.name })
      .counterVec("events_total", "Total number of Temporal Activity lifecycle events");
    const tracing = environment.tracing();
    this.#tracingEnabled = tracing !== undefined;
    this.#telemetryPlugin = temporalWorkerPlugin(tracing);
    this.#telemetryClientInterceptor = getTemporalWorkflowClientInterceptor(tracing);
  }

  public registerEndpoint(endpointId: number, handler: TemporalConnectorEndpointHandler): void {
    if (this.#started) throw new Error("cannot register endpoint after Temporal start");
    const registration = this.#endpoints.get(endpointId) ?? this.endpointRegistration(endpointId);
    if (registration.handler !== undefined) {
      throw new Error(`Temporal endpoint ${String(endpointId)} is already registered`);
    }
    this.#endpoints.set(endpointId, { ...registration, handler });
  }

  public assertOptions(options: TemporalConnectorOptions): void {
    if (options.workflowsPath !== undefined && options.workflowsPath !== this.#workflowsPath) {
      throw new Error(
        `Temporal connector ${this.name} was initialized with another Workflow bundle`
      );
    }
  }

  public registerEndpointSubmission(endpointId: number): void {
    if (!this.#endpoints.has(endpointId)) {
      this.#endpoints.set(endpointId, this.endpointRegistration(endpointId));
    }
  }

  public async start(context: Context): Promise<void> {
    if (this.#started) return;
    context.signal().throwIfAborted();
    const config = this.config();
    resolveWorkerStopTimeout(
      config.workerStopTimeout,
      this.#environment.serviceConfig().shutdownTimeout
    );
    installSdkRuntime();
    const tls = await tlsOptions(config);
    const connection = await abortable(
      NativeConnection.connect({
        address: config.address,
        ...(tls === undefined ? {} : { tls }),
        ...(config.apiKey === "" ? {} : { apiKey: config.apiKey }),
        ...(context.remainingMs() === undefined ? {} : { connectTimeout: context.remainingMs() })
      }),
      context.signal()
    );
    this.#connection = connection;
    this.#client = new Client({
      connection,
      namespace: config.namespace,
      interceptors: {
        workflow: [
          temporalWorkflowClientInterceptor,
          ...(this.#telemetryClientInterceptor === undefined
            ? []
            : [this.#telemetryClientInterceptor])
        ]
      },
      ...(config.identity === "" ? {} : { identity: config.identity })
    });
    try {
      this.#started = true;
      for (const endpointId of this.#endpoints.keys()) {
        const endpoint = this.endpointConfig(endpointId);
        if (endpoint.enabled && endpoint.schedule !== "") await this.ensureSchedule(endpoint);
      }
    } catch (error: unknown) {
      try {
        await this.shutdownWorkers();
      } catch (shutdownError: unknown) {
        this.#environment
          .log()
          .warn(
            context,
            "Temporal Worker startup rollback failed",
            str("connector", this.name),
            err(shutdownError instanceof Error ? shutdownError : new Error(String(shutdownError)))
          );
      }
      try {
        await connection.close();
      } catch (closeError: unknown) {
        this.#environment
          .log()
          .warn(
            context,
            "Temporal connection startup rollback failed",
            str("connector", this.name),
            err(closeError instanceof Error ? closeError : new Error(String(closeError)))
          );
      }
      this.#connection = undefined;
      this.#client = undefined;
      throw error;
    }
  }

  public async startAdmission(context: Context): Promise<void> {
    if (!this.#started || this.#connection === undefined) {
      throw new Error(`Temporal connector ${this.name} is not started`);
    }
    if (this.#admissionStarted) return;
    context.signal().throwIfAborted();
    const config = this.config();
    const workerStopTimeout = resolveWorkerStopTimeout(
      config.workerStopTimeout,
      this.#environment.serviceConfig().shutdownTimeout
    );
    try {
      for (const [taskQueue, activities] of this.queueActivities()) {
        const policy = this.queuePolicy(taskQueue);
        const tracingEnabled = this.#tracingEnabled;
        const worker = await Worker.create({
          connection: this.#connection,
          namespace: config.namespace,
          taskQueue,
          activities,
          workflowsPath: this.#workflowsPath,
          interceptors: {
            activity: [
              (activityContext) => temporalActivityInterceptors(activityContext, tracingEnabled)
            ],
            workflowModules: temporalWorkflowInterceptorModules()
          },
          ...(this.#telemetryPlugin === undefined ? {} : { plugins: [this.#telemetryPlugin] }),
          ...(config.identity === "" ? {} : { identity: config.identity }),
          ...(policy.maxConcurrentActivities > 0
            ? { maxConcurrentActivityTaskExecutions: policy.maxConcurrentActivities }
            : {}),
          ...(policy.maxConcurrentWorkflowTasks > 0
            ? { maxConcurrentWorkflowTaskExecutions: policy.maxConcurrentWorkflowTasks }
            : {}),
          shutdownGraceTime: workerStopTimeout
        });
        this.#workers.push(worker);
        this.#workerRuns.push(worker.run());
      }
      await ensureWorkersRunning(this.#workerRuns);
      this.#admissionStarted = true;
    } catch (error: unknown) {
      await this.shutdownWorkers();
      throw error;
    }
  }

  public async stopAdmission(context: Context): Promise<void> {
    void context;
    await this.shutdownWorkers();
    this.#admissionStarted = false;
  }

  public async stop(context: Context): Promise<void> {
    let shutdownError: unknown;
    try {
      await this.shutdownWorkers();
    } catch (error: unknown) {
      shutdownError = error;
    }
    const connection = this.#connection;
    this.#started = false;
    this.#admissionStarted = false;
    this.#client = undefined;
    this.#connection = undefined;
    try {
      if (connection !== undefined) await connection.close();
    } catch (closeError: unknown) {
      if (shutdownError === undefined) shutdownError = closeError;
      else {
        this.#environment
          .log()
          .warn(
            context,
            "Temporal connection shutdown failed after Worker failure",
            str("connector", this.name),
            err(closeError instanceof Error ? closeError : new Error(String(closeError)))
          );
      }
    }
    if (shutdownError !== undefined) {
      throw shutdownError instanceof Error
        ? shutdownError
        : new Error("Temporal connector shutdown failed", { cause: shutdownError });
    }
  }

  public async submitEndpoint(
    context: MessageContext,
    endpointId: number,
    envelope: EndpointEnvelope,
    waitForResult: boolean
  ): Promise<EndpointResult> {
    return this.submitEndpointWithOptions(context, endpointId, envelope, waitForResult, {});
  }

  public async submitEndpointWithOptions(
    context: MessageContext,
    endpointId: number,
    envelope: EndpointEnvelope,
    waitForResult: boolean,
    options: SubmissionOptions
  ): Promise<EndpointResult> {
    if (!this.#started) throw new Error(`Temporal connector ${this.name} is not started`);
    const registration = this.#endpoints.get(endpointId);
    if (registration === undefined) {
      throw new Error(`Temporal endpoint ${String(endpointId)} is not registered`);
    }
    const config = this.endpointConfig(endpointId);
    if (!config.enabled) throw new Error(`Temporal endpoint ${config.name} is disabled`);
    const taskQueue = resolveSubmissionQueue(
      config.taskQueue,
      config.temporalExecutionType,
      options
    );
    if (envelope.messageId === "") throw new Error("Temporal endpoint message ID is empty");
    const request = endpointRequest(
      registration,
      config,
      envelope,
      this.#environment.runtimeConfig().config(),
      this.#metricsEnabled,
      this.#tracingEnabled
    );
    const routedRequest = options.scheduleToStartTimeout
      ? { ...request, activityScheduleToStartTimeout: options.scheduleToStartTimeout }
      : request;
    const workflowType =
      config.temporalExecutionType === "Workflow"
        ? registration.workflowType
        : ENDPOINT_WORKFLOW_TYPE;
    const owner = endpointOwner(this.name, config.name);
    const handle = await runWithTemporalSubmissionContext(
      context,
      () =>
        this.client().workflow.start(workflowType, {
          args: [routedRequest],
          workflowId: temporalEndpointWorkflowId(this.name, config.name, envelope.messageId),
          taskQueue,
          ...(config.workflowExecutionTimeout > 0
            ? { workflowExecutionTimeout: config.workflowExecutionTimeout }
            : {}),
          workflowIdReusePolicy: WorkflowIdReusePolicy.REJECT_DUPLICATE,
          workflowIdConflictPolicy: WorkflowIdConflictPolicy.USE_EXISTING,
          memo: ownershipMemo(owner, envelope.messageId),
          priority: { priorityKey: request.priority }
        }),
      this.#tracingEnabled
    );
    await validateWorkflowOwnership(
      handle,
      workflowType,
      owner,
      envelope.messageId,
      options.taskQueue
    );
    if (!waitForResult) return { payload: new Uint8Array() };
    const result = (await handle.result()) as EndpointWireResult;
    return { payload: bytesFromWire(result.payload) };
  }

  private queueActivities(): Map<string, Record<string, (value: unknown) => Promise<unknown>>> {
    const queues = new Map<string, Record<string, (value: unknown) => Promise<unknown>>>();
    for (const registration of this.#endpoints.values()) {
      const config = this.endpointConfig(registration.endpointId);
      if (!config.enabled || registration.handler === undefined) continue;
      if (!queues.has(config.taskQueue)) queues.set(config.taskQueue, {});
      if (config.temporalExecutionType !== "Activity") continue;
      const handler = registration.handler;
      const activities = queues.get(config.taskQueue) ?? {};
      queues.set(config.taskQueue, activities);
      activities[registration.activityType] = async (value) => {
        const signal = cancellationSignal();
        const received = endpointEnvelopeFromWire(value as EndpointWireEnvelope);
        if (received.version !== 1 || received.messageId === "") {
          throw new Error(
            `invalid Temporal endpoint envelope for ${String(registration.endpointId)}`
          );
        }
        // Activity type selects the named endpoint; numeric IDs are local to
        // each generated service. Its graph adapter receives the owner's ID.
        const envelope = { ...received, endpointId: registration.endpointId };
        const durable = new DurableCallContext(envelope.messageId, "Activity", {
          heartbeat,
          diagnostics: this.activityDiagnostics(
            "endpoint",
            String(registration.endpointId),
            currentTemporalActivityMessageContext()
          )
        });
        const context = currentTemporalActivityMessageContext()
          .withExternalCancellation(signal)
          .withDurableCallContext(durable);
        const result = await runDurableCallActivity(durable, () =>
          handler(envelope, context, signal)
        );
        return { payload: bytesToWire(result.payload) } satisfies EndpointWireResult;
      };
    }
    return queues;
  }

  private queuePolicy(taskQueue: string): {
    maxConcurrentActivities: number;
    maxConcurrentWorkflowTasks: number;
  } {
    let maxConcurrentActivities = 0;
    let maxConcurrentWorkflowTasks = 0;
    for (const registration of this.#endpoints.values()) {
      const config = this.endpointConfig(registration.endpointId);
      if (!config.enabled || config.taskQueue !== taskQueue || registration.handler === undefined)
        continue;
      if (config.temporalExecutionType === "Activity") {
        if (
          maxConcurrentActivities !== 0 &&
          maxConcurrentActivities !== config.maxConcurrentActivities
        ) {
          throw new Error(
            `Temporal Task Queue ${taskQueue} has conflicting maxConcurrentActivities`
          );
        }
        maxConcurrentActivities = config.maxConcurrentActivities;
      } else {
        if (
          maxConcurrentWorkflowTasks !== 0 &&
          maxConcurrentWorkflowTasks !== config.maxConcurrentWorkflowTasks
        ) {
          throw new Error(
            `Temporal Task Queue ${taskQueue} has conflicting maxConcurrentWorkflowTasks`
          );
        }
        maxConcurrentWorkflowTasks = config.maxConcurrentWorkflowTasks;
      }
    }
    return { maxConcurrentActivities, maxConcurrentWorkflowTasks };
  }

  private activityDiagnostics(
    boundary: string,
    target: string,
    context: Context
  ): DurableCallDiagnostics {
    return (event, failure): void => {
      if (this.#metricsEnabled) {
        this.#activityEvents.with({ connector: this.name, boundary, target, event }).inc(context);
      }
      if (failure === undefined) return;
      const fields = [
        str("connector", this.name),
        str("boundary", boundary),
        str("target", target),
        str("event", event),
        err(failure)
      ] as const;
      if (event === DurableCallEvent.LateHeartbeat) {
        this.#environment.log().warn(context, "Temporal Activity lifecycle misuse", ...fields);
      } else {
        this.#environment.log().error(context, "Temporal Activity failed", ...fields);
      }
    };
  }

  private async ensureSchedule(config: TemporalEndpointConfig): Promise<void> {
    const registration = this.#endpoints.get(config.id);
    if (registration?.handler === undefined) return;
    const owner = endpointOwner(this.name, config.name);
    const request = endpointRequest(
      registration,
      config,
      {
        version: 1,
        endpointId: config.id,
        messageId: "",
        streamId: "",
        priority: 0,
        deadlineUnixMillis: 0,
        scheduled: true,
        scheduleId: config.scheduleId,
        scheduledAtUnixMillis: 0,
        firedAtUnixMillis: 0,
        payload: new Uint8Array()
      },
      this.#environment.runtimeConfig().config(),
      this.#metricsEnabled,
      this.#tracingEnabled
    );
    const workflowType =
      config.temporalExecutionType === "Workflow"
        ? registration.workflowType
        : ENDPOINT_WORKFLOW_TYPE;
    try {
      await this.client().schedule.create({
        scheduleId: config.scheduleId,
        spec: {
          cronExpressions: [temporalCronExpression(config.schedule)],
          timezone: config.timezone
        },
        action: {
          type: "startWorkflow",
          workflowType,
          workflowId: `${temporalIdentityName(this.name)}/schedule/${temporalIdentityName(config.name)}`,
          taskQueue: config.taskQueue,
          args: [request],
          memo: ownershipMemo(owner, config.scheduleId),
          ...(config.workflowExecutionTimeout > 0
            ? { workflowExecutionTimeout: config.workflowExecutionTimeout }
            : {})
        },
        policies: {
          overlap:
            config.overlapPolicy === "Allow"
              ? ScheduleOverlapPolicy.ALLOW_ALL
              : ScheduleOverlapPolicy.SKIP,
          catchupWindow: config.missedRunPolicy === "FireOnce" ? 365 * 24 * 60 * 60 * 1000 : 10_000
        },
        memo: ownershipMemo(owner, config.scheduleId)
      });
    } catch (error: unknown) {
      if (!(error instanceof ScheduleAlreadyRunning)) throw error;
      const description = await this.client().schedule.getHandle(config.scheduleId).describe();
      validateMemo(description.memo, owner, config.scheduleId);
      if (
        description.action.workflowType !== workflowType ||
        description.action.taskQueue !== config.taskQueue
      ) {
        throw new Error(`Temporal schedule ${config.scheduleId} ownership collision`, {
          cause: error
        });
      }
    }
  }

  private endpointRegistration(endpointId: number): EndpointRegistration {
    const config = this.endpointConfig(endpointId);
    if (config.idDataConnector !== this.id) {
      throw new Error(`endpoint ${String(endpointId)} does not belong to connector ${this.name}`);
    }
    return {
      endpointId,
      activityType: temporalEndpointActivityType(this.name, config.name),
      workflowType: temporalDirectWorkflowType(this.name, config.name)
    };
  }

  private config(): TemporalDataConnectorConfig {
    const config = this.#environment.runtimeConfig().dataConnectorById(this.id);
    if (!isTemporalConnectorConfig(config)) {
      throw new Error(`Temporal connector ${this.name} configuration not found`);
    }
    return config;
  }

  private endpointConfig(endpointId: number): TemporalEndpointConfig {
    const config = this.#environment.runtimeConfig().endpointById(endpointId);
    if (!isTemporalEndpointConfig(config)) {
      throw new Error(`Temporal endpoint configuration ${String(endpointId)} not found`);
    }
    return config;
  }

  private client(): Client {
    if (this.#client === undefined)
      throw new Error(`Temporal connector ${this.name} is not started`);
    return this.#client;
  }

  private async shutdownWorkers(): Promise<void> {
    const shutdownResults = await Promise.allSettled(
      this.#workers.map((worker) =>
        Promise.resolve().then(() => {
          worker.shutdown();
        })
      )
    );
    const runResults = await Promise.allSettled(this.#workerRuns);
    this.#workers = [];
    this.#workerRuns = [];
    const failure = [...shutdownResults, ...runResults].find(
      (result): result is PromiseRejectedResult => result.status === "rejected"
    );
    if (failure !== undefined) {
      throw failure.reason instanceof Error
        ? failure.reason
        : new Error("Temporal worker shutdown failed", { cause: failure.reason });
    }
  }
}

export function makeTemporalConnector(
  connectorId: number,
  environment: RuntimeEnvironment,
  options: TemporalConnectorOptions = {}
): TemporalConnector {
  const existing = environment.managedDataConnectorById(connectorId);
  if (existing !== undefined) {
    if (!(existing instanceof TemporalConnector)) {
      throw new Error(`managed connector ${String(connectorId)} is not Temporal`);
    }
    existing.assertOptions(options);
    return existing;
  }
  const connector = new TemporalConnector(connectorId, environment, options);
  environment.addManagedDataConnector(connector);
  return connector;
}

export function endpointWorkflowId(
  connectorName: string,
  endpointName: string,
  messageId: string
): string {
  return temporalEndpointWorkflowId(connectorName, endpointName, messageId);
}

function endpointOwner(connectorName: string, endpointName: string): string {
  return `${temporalIdentityName(connectorName)}/endpoint/${temporalIdentityName(endpointName)}/v1`;
}

function endpointRequest(
  registration: EndpointRegistration,
  config: TemporalEndpointConfig,
  envelope: EndpointEnvelope,
  runtimeConfig: CanonicalConfig,
  metricsEnabled: boolean,
  tracingEnabled: boolean
): EndpointWorkflowRequest {
  return {
    executionType: config.temporalExecutionType,
    runtimeConfig: serializeConfigSnapshot(runtimeConfig),
    telemetry: { noopMetrics: !metricsEnabled, noopTracing: !tracingEnabled },
    activityType: registration.activityType,
    activityStartToCloseTimeout: config.activityStartToCloseTimeout,
    activityHeartbeatTimeout: config.activityHeartbeatTimeout,
    maximumAttempts: config.maximumAttempts,
    priority: normalizeTemporalPriority(envelope.priority),
    envelope: endpointEnvelopeToWire(envelope)
  };
}

function endpointEnvelopeToWire(envelope: EndpointEnvelope): EndpointWireEnvelope {
  return { ...envelope, payload: bytesToWire(envelope.payload) };
}

function endpointEnvelopeFromWire(envelope: EndpointWireEnvelope): EndpointEnvelope {
  return { ...envelope, payload: bytesFromWire(envelope.payload) };
}

function bytesToWire(value: Uint8Array): readonly number[] {
  return Array.from(value);
}

function bytesFromWire(value: readonly number[]): Uint8Array {
  if (
    !Array.isArray(value) ||
    value.some((item) => !Number.isInteger(item) || item < 0 || item > 255)
  ) {
    throw new TypeError("invalid Temporal byte payload");
  }
  return Uint8Array.from(value);
}

function ownershipMemo(owner: string, messageId: string): Record<string, unknown> {
  return { [MANAGED_BY]: "servicelib", [OWNER]: owner, [CALL_ID]: messageId };
}

async function validateWorkflowOwnership(
  handle: WorkflowHandle,
  workflowType: string,
  owner: string,
  messageId: string,
  expectedQueue?: string
): Promise<void> {
  const description = await handle.describe();
  if (description.type !== workflowType) throw new Error("Temporal workflow ownership collision");
  validateMemo(description.memo, owner, messageId);
  if (expectedQueue && description.taskQueue !== expectedQueue) {
    throw new Error("Temporal workflow task queue collision");
  }
}

function validateMemo(
  memo: Record<string, unknown> | undefined,
  owner: string,
  messageId: string
): void {
  if (memo?.[MANAGED_BY] !== "servicelib" || memo[OWNER] !== owner || memo[CALL_ID] !== messageId) {
    throw new Error(`Temporal ownership collision for ${owner}`);
  }
}

function isTemporalConnectorConfig(
  config: DataConnectorConfig | undefined
): config is TemporalDataConnectorConfig {
  return (
    config?.type === DataConnectorType.Temporal && "address" in config && "namespace" in config
  );
}

function isTemporalEndpointConfig(
  config: EndpointConfig | undefined
): config is TemporalEndpointConfig {
  return config !== undefined && "taskQueue" in config && typeof config.taskQueue === "string";
}

function installSdkRuntime(): void {
  const configuredAddress = process.env[SDK_METRICS_BIND_ADDRESS_ENVIRONMENT]?.trim();
  const address = configuredAddress === "" ? undefined : configuredAddress;
  if (sdkRuntimeInstalled) {
    if (sdkMetricsBindAddress !== address) {
      throw new Error(
        `Temporal SDK metrics already listen on ${String(sdkMetricsBindAddress)}, cannot also use ${String(address)}`
      );
    }
    return;
  }
  Runtime.install({
    // ServiceRuntime owns signal handling and the ordered admission/drain phases.
    // Temporal's automatic signal handler would race our Worker.shutdown().
    shutdownSignals: [],
    ...(address === undefined
      ? {}
      : {
          telemetryOptions: {
            metrics: { prometheus: { bindAddress: address, useSecondsForDurations: true } }
          }
        })
  });
  sdkMetricsBindAddress = address;
  sdkRuntimeInstalled = true;
}

interface TemporalTracingIntegration {
  temporalWorkerPlugin(): WorkerPlugin;
  temporalWorkflowClientInterceptor(): WorkflowClientInterceptor;
}

function temporalTracingIntegration(
  tracing: Tracing | undefined
): TemporalTracingIntegration | undefined {
  if (
    tracing === undefined ||
    !("temporalWorkerPlugin" in tracing) ||
    !("temporalWorkflowClientInterceptor" in tracing) ||
    typeof tracing.temporalWorkerPlugin !== "function" ||
    typeof tracing.temporalWorkflowClientInterceptor !== "function"
  ) {
    return undefined;
  }
  return tracing as Tracing & TemporalTracingIntegration;
}

function temporalWorkerPlugin(tracing: Tracing | undefined): WorkerPlugin | undefined {
  return temporalTracingIntegration(tracing)?.temporalWorkerPlugin();
}

function getTemporalWorkflowClientInterceptor(
  tracing: Tracing | undefined
): WorkflowClientInterceptor | undefined {
  return temporalTracingIntegration(tracing)?.temporalWorkflowClientInterceptor();
}

async function tlsOptions(config: TemporalDataConnectorConfig): Promise<
  | true
  | {
      readonly serverNameOverride?: string;
      readonly serverRootCACertificate?: Uint8Array;
      readonly clientCertPair?: { readonly crt: Uint8Array; readonly key: Uint8Array };
    }
  | undefined
> {
  if (!config.tlsEnabled) return undefined;
  if ((config.tlsCertFile === "") !== (config.tlsKeyFile === "")) {
    throw new Error(`Temporal connector ${config.name} requires both TLS cert and key`);
  }
  const ca = config.tlsCaFile === "" ? undefined : await readFile(config.tlsCaFile);
  const pair =
    config.tlsCertFile === ""
      ? undefined
      : {
          crt: await readFile(config.tlsCertFile),
          key: await readFile(config.tlsKeyFile)
        };
  if (config.tlsServerName === "" && ca === undefined && pair === undefined) return true;
  return {
    ...(config.tlsServerName === "" ? {} : { serverNameOverride: config.tlsServerName }),
    ...(ca === undefined ? {} : { serverRootCACertificate: ca }),
    ...(pair === undefined ? {} : { clientCertPair: pair })
  };
}

function resolveWorkerStopTimeout(configuredMillis: number, serviceShutdownMillis: number): number {
  if (!Number.isSafeInteger(configuredMillis) || configuredMillis < 0) {
    throw new Error("workerStopTimeout must be a non-negative integer");
  }
  if (!Number.isSafeInteger(serviceShutdownMillis) || serviceShutdownMillis < 0) {
    throw new Error("service shutdownTimeout must be a non-negative integer");
  }
  const timeout = configuredMillis === 0 ? serviceShutdownMillis : configuredMillis;
  if (timeout > serviceShutdownMillis) {
    throw new Error(
      `workerStopTimeout ${String(timeout)}ms exceeds service shutdownTimeout ${String(serviceShutdownMillis)}ms`
    );
  }
  return timeout;
}

async function abortable<T>(promise: Promise<T>, signal: AbortSignal): Promise<T> {
  if (signal.aborted) throw abortReason(signal);
  return new Promise<T>((resolve, reject) => {
    const onAbort = (): void => {
      reject(abortReason(signal));
    };
    signal.addEventListener("abort", onAbort, { once: true });
    void promise.then(
      (value) => {
        signal.removeEventListener("abort", onAbort);
        resolve(value);
      },
      (error: unknown) => {
        signal.removeEventListener("abort", onAbort);
        reject(error instanceof Error ? error : new Error(String(error)));
      }
    );
  });
}

async function ensureWorkersRunning(workerRuns: readonly Promise<void>[]): Promise<void> {
  if (workerRuns.length === 0) return;
  const state = await Promise.race([
    Promise.all(workerRuns).then(() => "stopped" as const),
    new Promise<"running">((resolve) => {
      setImmediate(resolve, "running");
    })
  ]);
  if (state === "stopped") throw new Error("Temporal workers stopped during startup");
}

function abortReason(signal: AbortSignal): Error {
  return signal.reason instanceof Error ? signal.reason : new Error("Temporal operation aborted");
}
