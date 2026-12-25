import {
  Server,
  ServerCredentials,
  status,
  type handleBidiStreamingCall,
  type handleClientStreamingCall,
  type handleServerStreamingCall,
  type ServerDuplexStream,
  type ServerReadableStream,
  type handleUnaryCall,
  type Metadata,
  type ServerUnaryCall,
  type ServerWritableStream,
  type ServiceDefinition,
  type UntypedHandleCall
} from "@grpc/grpc-js";
import {
  create,
  fromBinary,
  toBinary,
  type DescMessage,
  type DescMethod,
  type DescService,
  type MessageShape
} from "@bufbuild/protobuf";

import { makeEndpointTraceAttributes } from "../../runtime/endpoint-tracing.js";
import {
  applyDataSourceEndpointTracing,
  DataSourceEndpoint,
  DataSourceEndpointConsumer,
  FunctionCollector,
  InputDataSource,
  type Context,
  MessageContext,
  STREAM_ID_HEADER,
  TRACE_SAMPLING_HEADER,
  errorFromUnknown,
  err,
  boolAttribute,
  int64Attribute,
  makeStreamContext,
  newStreamId,
  requireGrpcDataConnectorConfig,
  requireGrpcEndpointConfig,
  settleWithinDeadline,
  spanError,
  str,
  stringAttribute,
  type Completion,
  type Consumer,
  type InputEndpointConsumer,
  type InputEndpoint,
  type RuntimeEnvironment,
  type Span,
  type StreamContext,
  type Tracer,
  type TypedInputStream
} from "../../runtime/index.js";

interface GrpcServerCallContext {
  readonly metadata: Metadata;
  getDeadline(): Date | number;
  once(event: "cancelled", listener: () => void): unknown;
}

export interface Sender<ResR> {
  send(context: MessageContext, value: ResR): Completion;
}

export type ResultCallback<HandlerState, T, ResR, R, E> = (
  context: MessageContext,
  stream: StreamContext<T, R, E>,
  state: HandlerState,
  value: Readonly<R>,
  sender: Sender<ResR>
) => boolean | Promise<boolean>;

export interface ResultContext<HandlerState, T, ResR, R, E> {
  setResultCallback(messageId: string, callback: ResultCallback<HandlerState, T, ResR, R, E>): void;
  done(): void;
}

export interface EndpointHandler<HandlerState, ReqT, ResR, T, R, E> {
  beginRequest(
    context: MessageContext,
    stream: StreamContext<T, R, E>
  ):
    | { readonly context: MessageContext; readonly state: HandlerState }
    | Promise<{ readonly context: MessageContext; readonly state: HandlerState }>;
  consumeMessage(
    context: MessageContext,
    stream: StreamContext<T, R, E>,
    state: HandlerState,
    request: Readonly<ReqT>,
    result: ResultContext<HandlerState, T, ResR, R, E>,
    sender: Sender<ResR>
  ): Completion;
  getMessageId(
    context: MessageContext,
    stream: StreamContext<T, R, E>,
    state: HandlerState,
    value: Readonly<R>
  ): string;
  eof(context: MessageContext, stream: StreamContext<T, R, E>, state: HandlerState): Completion;
  /**
   * Decides the final result of the call. Returning normally completes it
   * successfully even when `error` is set; throw to report a failure, usually
   * `if (error !== undefined) throw error`.
   */
  endRequest(
    context: MessageContext,
    stream: StreamContext<T, R, E>,
    error: Error | undefined,
    state: HandlerState
  ): Completion;
}

/**
 * Ends a streaming call with an error status. grpc-js sends the status when it
 * receives an "error" event; destroying the call would discard the status and
 * leave the client waiting for its own deadline.
 */
function failStreamingCall(
  call: { readonly destroyed: boolean; emit(event: "error", error: Error): boolean },
  error: Error
): void {
  if (!call.destroyed) call.emit("error", error);
}

// A service owns one listening address; connectors own disjoint RPC methods.
const grpcServers = new WeakMap<RuntimeEnvironment, GrpcServerHost>();
const CONTEXT_METADATA_KEYS = [
  STREAM_ID_HEADER,
  TRACE_SAMPLING_HEADER,
  "traceparent",
  "tracestate",
  "baggage"
] as const;
const STREAM_ID_ONLY_KEYS = [STREAM_ID_HEADER] as const;

class GrpcServerHost {
  public readonly server = new Server();
  public readonly sources = new Set<GrpcJsDataSource>();
  public readonly ready: Promise<void>;
  public closing = false;

  public constructor(environment: RuntimeEnvironment) {
    const config = environment.serviceConfig();
    this.ready = new Promise<void>((resolve, reject) => {
      this.server.bindAsync(
        `${config.grpcHost}:${String(config.grpcPort)}`,
        ServerCredentials.createInsecure(),
        (error) => {
          if (error === null) resolve();
          else reject(error);
        }
      );
    });
  }
}

export class GrpcJsDataSource extends InputDataSource {
  readonly #services = new Map<DescService, Map<string, UntypedHandleCall>>();
  readonly #paths = new Set<string>();
  readonly #calls = new Set<() => void>();
  #host: GrpcServerHost | undefined;
  #starting: Promise<void> | undefined;
  #stopping: Promise<void> | undefined;
  #admitting = false;
  #idle: (() => void) | undefined;

  public constructor(connectorId: number, environment: RuntimeEnvironment) {
    super(connectorId, environment);
    requireGrpcDataConnectorConfig(this.config());
  }

  public add(service: DescService, method: DescMethod, handler: UntypedHandleCall): void {
    if (this.#host !== undefined || this.#starting !== undefined || this.#stopping !== undefined)
      throw new Error(`gRPC data source ${this.name} is running`);
    let methods = this.#services.get(service);
    if (methods === undefined) {
      methods = new Map();
      this.#services.set(service, methods);
    }
    if (methods.has(method.localName)) throw new Error(`gRPC method ${method.name} already bound`);
    methods.set(method.localName, handler);
  }

  public async start(context: Context): Promise<void> {
    void context;
    if (this.#host !== undefined || this.#starting !== undefined || this.#stopping !== undefined)
      throw new Error(`gRPC data source ${this.name} already started`);
    this.#starting = this.startListening();
    try {
      await this.#starting;
    } finally {
      this.#starting = undefined;
    }
  }

  private async startListening(): Promise<void> {
    const environment = this.runtimeEnvironment();
    let host = grpcServers.get(environment);
    if (host === undefined) {
      host = new GrpcServerHost(environment);
      grpcServers.set(environment, host);
    }
    if (host.closing) throw new Error("gRPC service listener is stopping");
    this.#host = host;
    host.sources.add(this);
    try {
      for (const [service, handlers] of this.#services) {
        const definitions = serviceDefinition(service);
        for (const [name, handler] of handlers) {
          const definition = definitions[name];
          if (definition === undefined) throw new Error(`gRPC method ${name} is not declared`);
          // Register only this connector's methods, not default handlers for its peers.
          host.server.addService(
            { [name]: definition },
            { [name]: this.trackHandler(handler, definition.responseStream) }
          );
          this.#paths.add(definition.path);
        }
      }
      this.#admitting = true;
      await host.ready;
    } catch (error: unknown) {
      this.#admitting = false;
      for (const path of this.#paths) host.server.unregister(path);
      this.#paths.clear();
      host.sources.delete(this);
      this.#host = undefined;
      await host.ready.catch(() => undefined);
      if (host.sources.size === 0) {
        host.server.forceShutdown();
        grpcServers.delete(environment);
      }
      throw error;
    }
  }

  private trackHandler(handler: UntypedHandleCall, streaming: boolean): UntypedHandleCall {
    if (streaming) {
      const wrapped: handleServerStreamingCall<unknown, unknown> = (call) => {
        const reject = (error: Error): void => {
          failStreamingCall(call, error);
        };
        if (!this.#admitting) {
          reject(
            Object.assign(new Error("gRPC connector is stopping"), { code: status.UNAVAILABLE })
          );
          return;
        }
        this.trackCall(
          call,
          () => {
            call.emit("cancelled");
            reject(Object.assign(new Error("gRPC call cancelled"), { code: status.CANCELLED }));
          },
          true
        );
        try {
          (handler as handleServerStreamingCall<unknown, unknown>)(call);
        } catch (error: unknown) {
          reject(errorFromUnknown(error));
        }
      };
      return wrapped;
    }
    const wrapped: handleUnaryCall<unknown, unknown> = (call, callback) => {
      if (!this.#admitting) {
        callback(
          Object.assign(new Error("gRPC connector is stopping"), { code: status.UNAVAILABLE })
        );
        return;
      }
      let completed = false;
      let release = (): void => undefined;
      const complete: typeof callback = (...args) => {
        if (completed) return;
        completed = true;
        try {
          callback(...args);
        } finally {
          release();
        }
      };
      release = this.trackCall(
        call,
        () => {
          call.emit("cancelled");
          complete(Object.assign(new Error("gRPC call cancelled"), { code: status.CANCELLED }));
        },
        false
      );
      try {
        (handler as handleUnaryCall<unknown, unknown>)(call, complete);
      } catch (error: unknown) {
        complete(errorFromUnknown(error));
      }
    };
    return wrapped;
  }

  private trackCall(
    call: Pick<ServerUnaryCall<unknown, unknown>, "once" | "removeListener">,
    cancel: () => void,
    streaming: boolean
  ): () => void {
    this.#calls.add(cancel);
    const release = (): void => {
      this.#calls.delete(cancel);
      call.removeListener("cancelled", release);
      if (streaming) {
        call.removeListener("finish", release);
        call.removeListener("error", release);
      }
      if (this.#calls.size === 0) this.#idle?.();
    };
    call.once("cancelled", release);
    if (streaming) {
      call.once("finish", release);
      call.once("error", release);
    }
    return release;
  }

  public async stop(context: Context): Promise<void> {
    await this.stopAdmission(context);
  }

  public async stopAdmission(context: Context): Promise<void> {
    this.#stopping ??= this.stopListening(context);
    try {
      await this.#stopping;
    } finally {
      this.#stopping = undefined;
    }
  }

  private async stopListening(context: Context): Promise<void> {
    await this.#starting?.catch(() => undefined);
    const host = this.#host;
    if (host === undefined) return;
    this.#admitting = false;
    for (const path of this.#paths) host.server.unregister(path);
    this.#paths.clear();
    if (this.#calls.size !== 0) {
      try {
        const idle = new Promise<void>((resolve) => {
          this.#idle = resolve;
        });
        const [drained] = await settleWithinDeadline(context, [idle]);
        if (drained === undefined) {
          for (const cancel of [...this.#calls]) cancel();
        }
      } finally {
        this.#idle = undefined;
      }
    }
    this.#host = undefined;
    host.sources.delete(this);
    if (host.sources.size !== 0) return;
    host.closing = true;
    const server = host.server;
    const [closed] = await settleWithinDeadline(context, [
      new Promise<void>((resolve) => {
        server.tryShutdown(() => {
          resolve();
        });
      })
    ]);
    if (closed === undefined) server.forceShutdown();
    grpcServers.delete(this.runtimeEnvironment());
  }
}

class RequestResult<HandlerState, T, ResR, R, E> implements ResultContext<
  HandlerState,
  T,
  ResR,
  R,
  E
> {
  readonly #callbacks = new Map<string, ResultCallback<HandlerState, T, ResR, R, E>>();
  readonly #span: Span | undefined;
  readonly #recordDone: boolean;
  readonly #ignoreDone: boolean;
  #done: Promise<void> | undefined;
  #resolve: (() => void) | undefined;
  #completed = false;
  #retiring = false;
  #activeCallbacks = 0;
  #retired: Promise<void> | undefined;
  #resolveRetired: (() => void) | undefined;

  public constructor(span: Span | undefined, recordDone: boolean, ignoreDone = false) {
    this.#span = span;
    this.#recordDone = recordDone;
    this.#ignoreDone = ignoreDone;
  }
  public setResultCallback(
    messageId: string,
    callback: ResultCallback<HandlerState, T, ResR, R, E>
  ): void {
    if (this.#retiring) return;
    this.#callbacks.set(messageId, callback);
  }
  public callback(messageId: string): ResultCallback<HandlerState, T, ResR, R, E> | undefined {
    return this.#callbacks.get(messageId);
  }
  public remove(messageId: string, callback: ResultCallback<HandlerState, T, ResR, R, E>): boolean {
    if (this.#callbacks.get(messageId) !== callback) return false;
    return this.#callbacks.delete(messageId);
  }
  public done(): void {
    if (!this.#ignoreDone) this.complete();
  }
  public complete(): void {
    if (this.#completed) return;
    this.#completed = true;
    if (this.#recordDone) this.#span?.addEvent("done_called");
    this.#resolve?.();
    this.#resolve = undefined;
  }
  public wait(): Promise<void> {
    if (this.#completed) return Promise.resolve();
    this.#done ??= new Promise((resolve) => {
      this.#resolve = resolve;
    });
    return this.#done;
  }
  public completed(): boolean {
    return this.#completed;
  }
  public span(): Span | undefined {
    return this.#span;
  }
  public beginCallback(): boolean {
    if (this.#retiring) return false;
    this.#activeCallbacks += 1;
    return true;
  }
  public endCallback(): void {
    this.#activeCallbacks -= 1;
    if (this.#retiring && this.#activeCallbacks === 0) {
      this.#resolveRetired?.();
      this.#resolveRetired = undefined;
    }
  }
  public async retire(): Promise<boolean> {
    this.#retiring = true;
    if (this.#activeCallbacks !== 0) {
      this.#retired ??= new Promise((resolve) => {
        this.#resolveRetired = resolve;
      });
      await this.#retired;
    }
    this.#callbacks.clear();
    return this.#completed;
  }
}

class UnarySender<ResR> implements Sender<ResR> {
  readonly #send: (value: ResR) => void;
  readonly #span: Span | undefined;
  readonly #rejectDuplicate: boolean;
  #sent = false;
  public constructor(send: (value: ResR) => void, span: Span | undefined, rejectDuplicate = true) {
    this.#send = send;
    this.#span = span;
    this.#rejectDuplicate = rejectDuplicate;
  }
  public send(_context: MessageContext, value: ResR): void {
    if (this.#sent) {
      if (!this.#rejectDuplicate) return;
      const error = new Error("unary gRPC response already sent");
      if (this.#span !== undefined) spanError(this.#span, error);
      this.#span?.addEvent("send.error", [stringAttribute("error", error.message)]);
      throw error;
    }
    this.#sent = true;
    this.#span?.addEvent("send");
    this.#send(value);
  }
}

class StreamingSender<ResR> implements Sender<ResR> {
  readonly #write: (value: ResR, callback: (error?: Error | null) => void) => boolean;
  #tail = Promise.resolve();
  #active = true;
  readonly #span: Span | undefined;

  public constructor(
    write: (value: ResR, callback: (error?: Error | null) => void) => boolean,
    span: Span | undefined
  ) {
    this.#write = write;
    this.#span = span;
  }

  public send(_context: MessageContext, value: ResR): Promise<void> {
    if (!this.#active) {
      const error = new Error("stream is closed");
      if (this.#span !== undefined) spanError(this.#span, error);
      this.#span?.addEvent("send.error", [stringAttribute("error", error.message)]);
      return Promise.reject(error);
    }
    const delivery = this.#tail.then(
      () =>
        new Promise<void>((resolve, reject) => {
          this.#write(value, (error) => {
            if (error === undefined || error === null) {
              this.#span?.addEvent("send");
              resolve();
            } else {
              if (this.#span !== undefined) spanError(this.#span, error);
              this.#span?.addEvent("send.error", [stringAttribute("error", error.message)]);
              reject(error);
            }
          });
        })
    );
    this.#tail = delivery.catch(() => undefined);
    return delivery;
  }

  public async close(): Promise<void> {
    this.#active = false;
    await this.#tail;
  }
}

interface PendingRequest<HandlerState, T, ResR, R, E> {
  readonly state: HandlerState;
  readonly result: RequestResult<HandlerState, T, ResR, R, E>;
  readonly sender: Sender<ResR>;
}

function consumePendingResult<HandlerState, ReqT, ResR, T, R, E>(
  context: MessageContext,
  value: R,
  pendingRequests: ReadonlyMap<string, PendingRequest<HandlerState, T, ResR, R, E>>,
  handler: EndpointHandler<HandlerState, ReqT, ResR, T, R, E>,
  streamContext: StreamContext<T, R, E>,
  endpoint: InputEndpoint
): Completion {
  const streamId = context.streamId();
  if (streamId === undefined) {
    endpoint.onMissingStreamId(context);
    return;
  }
  const pending = pendingRequests.get(streamId);
  if (pending === undefined) {
    endpoint.onLateResult(context, streamId);
    return;
  }
  if (!pending.result.beginCallback()) {
    endpoint.onLateResult(context, streamId);
    pending.result.span()?.addEvent("late_result");
    return;
  }
  let asynchronous = false;
  try {
    const messageId = handler.getMessageId(context, streamContext, pending.state, value);
    const callback = pending.result.callback(messageId);
    if (callback === undefined) {
      endpoint.onUnknownMessageId(context, streamId, messageId);
      pending.result
        .span()
        ?.addEvent("unknown_message_id", [stringAttribute("message_id", messageId)]);
      return;
    }
    const finish = (remove: boolean): void => {
      if (remove && !pending.result.remove(messageId, callback)) {
        endpoint.onDuplicateMessageId(context, streamId, messageId);
        pending.result
          .span()
          ?.addEvent("duplicate_message_id", [stringAttribute("message_id", messageId)]);
      }
      pending.result
        .span()
        ?.addEvent("result_consumed", [stringAttribute("message_id", messageId)]);
    };
    const consumed = callback(context, streamContext, pending.state, value, pending.sender);
    if (consumed instanceof Promise) {
      asynchronous = true;
      return consumed.then(finish).finally(() => {
        pending.result.endCallback();
      });
    }
    finish(consumed);
  } finally {
    if (!asynchronous) pending.result.endCallback();
  }
}

function observeGrpcHandler(
  context: MessageContext,
  handler: Promise<void>,
  endpoint: InputEndpoint,
  failTransport: (error: Error) => void
): void {
  void handler.catch((value: unknown) => {
    const failure = errorFromUnknown(value);
    endpoint
      .runtimeEnvironment()
      .log()
      .error(
        context,
        "gRPC request handler failed",
        str("endpoint", endpoint.name),
        err(failure)
      );
    try {
      failTransport(failure);
    } catch (transportError: unknown) {
      endpoint
        .runtimeEnvironment()
        .log()
        .error(
          context,
          "gRPC request failure reporting failed",
          str("endpoint", endpoint.name),
          err(errorFromUnknown(transportError))
        );
    }
  });
}

abstract class GrpcStreamingSourceConsumer<HandlerState, ReqT, ResR, T, R, E>
  extends DataSourceEndpointConsumer<T, R, E>
  implements InputEndpointConsumer
{
  protected readonly handler: EndpointHandler<HandlerState, ReqT, ResR, T, R, E>;
  protected readonly streamContext: StreamContext<T, R, E>;
  protected readonly pending = new Map<string, PendingRequest<HandlerState, T, ResR, R, E>>();
  protected readonly traceAttributes: ReturnType<typeof makeEndpointTraceAttributes>;
  protected readonly tracer: Tracer | undefined;
  protected readonly tracingEnabled: boolean;

  public constructor(
    endpoint: DataSourceEndpoint,
    stream: TypedInputStream<T, R, E>,
    handler: EndpointHandler<HandlerState, ReqT, ResR, T, R, E>
  ) {
    super(endpoint, stream);
    this.handler = handler;
    this.streamContext = makeStreamContext(
      stream,
      stream.resultStream(),
      new FunctionCollector((context, value: T) => stream.consume(context, value)),
      new FunctionCollector((context, value: E) => stream.errorStream().consume(context, value))
    );
    if (stream.resultStream() !== undefined) {
      stream.setResultConsumer({ consume: (context, value) => this.consumeResult(context, value) });
    }
    const tracing = stream.runtimeEnvironment().tracing();
    this.tracingEnabled = tracing !== undefined;
    this.tracer = tracing?.tracer(stream.runtimeEnvironment().serviceConfig().name);
    this.traceAttributes = makeEndpointTraceAttributes(stream, endpoint.name);
  }

  protected hasResult(): boolean {
    return this.stream().resultStream() !== undefined;
  }

  protected requestContext(context: MessageContext): {
    context: MessageContext;
    span: Span | undefined;
  } {
    if (this.tracingEnabled) {
      context = applyDataSourceEndpointTracing(
        context,
        this.stream().runtimeEnvironment(),
        this.endpoint().id
      );
    }
    let span: Span | undefined;
    if (this.tracer !== undefined && context.samplingEnabled()) {
      const started = this.tracer.start(context, "grpc.input", this.traceAttributes);
      context = started.context;
      span = started.span;
    }
    return { context, span };
  }

  protected addPending(
    context: MessageContext,
    state: HandlerState,
    result: RequestResult<HandlerState, T, ResR, R, E>,
    sender: Sender<ResR>
  ): string {
    const streamId = context.streamId() ?? newStreamId();
    if (this.pending.has(streamId)) {
      const failure = new Error("duplicate key");
      this.endpoint().onBeginRequestFailed(context, failure);
      result.span()?.addEvent("request_rejected", [stringAttribute("error", failure.message)]);
      throw failure;
    }
    this.pending.set(streamId, { state, result, sender });
    if (this.hasResult()) this.endpoint().onPendingAdd(context, streamId);
    return streamId;
  }

  protected removePending(context: MessageContext, streamId: string): void {
    if (this.pending.delete(streamId) && this.hasResult())
      this.endpoint().onPendingRemove(context, streamId);
  }

  private consumeResult(context: MessageContext, value: R): Completion {
    return consumePendingResult(
      context,
      value,
      this.pending,
      this.handler,
      this.streamContext,
      this.endpoint()
    );
  }
}

class GrpcUnaryEndpointConsumer<HandlerState, ReqT, ResR, T, R, E>
  extends DataSourceEndpointConsumer<T, R, E>
  implements InputEndpointConsumer
{
  readonly #handler: EndpointHandler<HandlerState, ReqT, ResR, T, R, E>;
  readonly #method: DescMethod;
  readonly #streamContext: StreamContext<T, R, E>;
  readonly #pending = new Map<string, PendingRequest<HandlerState, T, ResR, R, E>>();
  readonly #traceAttributes: ReturnType<typeof makeEndpointTraceAttributes>;
  readonly #tracer: Tracer | undefined;
  readonly #tracingEnabled: boolean;

  public constructor(
    endpoint: DataSourceEndpoint,
    stream: TypedInputStream<T, R, E>,
    handler: EndpointHandler<HandlerState, ReqT, ResR, T, R, E>,
    method: DescMethod
  ) {
    super(endpoint, stream);
    this.#handler = handler;
    this.#method = method;
    this.#streamContext = makeStreamContext(
      stream,
      stream.resultStream(),
      new FunctionCollector((context, value: T) => stream.consume(context, value)),
      new FunctionCollector((context, value: E) => stream.errorStream().consume(context, value))
    );
    stream.setResultConsumer({ consume: (context, value) => this.consumeResult(context, value) });
    const tracing = stream.runtimeEnvironment().tracing();
    this.#tracingEnabled = tracing !== undefined;
    this.#tracer = tracing?.tracer(stream.runtimeEnvironment().serviceConfig().name);
    this.#traceAttributes = makeEndpointTraceAttributes(stream, endpoint.name);
  }

  public handle(): handleUnaryCall<ReqT, ResR> {
    return (call, callback) => {
      const context = contextFromCall(call, this.#tracingEnabled);
      let completed = false;
      const complete = (error: Error | null, value?: ResR): void => {
        if (completed) return;
        completed = true;
        callback(error, value);
      };
      observeGrpcHandler(context, this.handleCall(call, complete, context), this.endpoint(), (failure) => {
        complete(failure);
      });
    };
  }

  private async handleCall(
    call: ServerUnaryCall<ReqT, ResR>,
    callback: (error: Error | null, value?: ResR) => void,
    context: MessageContext
  ): Promise<void> {
    if (this.#tracingEnabled) {
      context = applyDataSourceEndpointTracing(
        context,
        this.stream().runtimeEnvironment(),
        this.endpoint().id
      );
    }
    let span: Span | undefined;
    if (this.#tracer !== undefined && context.samplingEnabled()) {
      const started = this.#tracer.start(context, "grpc.input", this.#traceAttributes);
      context = started.context;
      span = started.span;
    }
    let state: HandlerState;
    try {
      const starting = this.#handler.beginRequest(context, this.#streamContext);
      const started = starting instanceof Promise ? await starting : starting;
      context = started.context;
      state = started.state;
    } catch (error: unknown) {
      const failure = errorFromUnknown(error);
      if (span !== undefined) spanError(span, failure);
      span?.addEvent("begin_request.error", [stringAttribute("error", failure.message)]);
      this.endpoint().onBeginRequestFailed(context, failure);
      callback(failure);
      span?.end();
      return;
    }
    span?.addEvent("begin_request");
    const startedAt = this.endpoint().onRequestStart(context);
    const streamId = context.streamId() ?? newStreamId();
    context = context.withStreamId(streamId);
    const hasResult = this.stream().resultStream() !== undefined;
    span?.setAttributes([
      stringAttribute("stream_id", streamId),
      boolAttribute("has_result", hasResult)
    ]);
    const result = new RequestResult<HandlerState, T, ResR, R, E>(span, false, true);
    let response: ResR | undefined;
    const sender = new UnarySender<ResR>((value) => {
      response = value;
      result.complete();
    }, span);
    let failure: Error | undefined;
    let resultWaitFailed = false;
    let phase = "admission";
    let pending = false;
    try {
      if (this.#pending.has(streamId)) {
        const rejected = new Error("duplicate key");
        this.endpoint().onBeginRequestFailed(context, rejected);
        span?.addEvent("request_rejected", [stringAttribute("error", rejected.message)]);
        throw rejected;
      }
      this.#pending.set(streamId, { state, result, sender });
      pending = true;
      if (hasResult) this.endpoint().onPendingAdd(context, streamId);
      phase = "consume_message";
      const consuming = this.#handler.consumeMessage(
        context,
        this.#streamContext,
        state,
        call.request,
        result,
        sender
      );
      if (consuming !== undefined) await consuming;
      span?.addEvent("consume_message");
      phase = "eof";
      const eof = this.#handler.eof(context, this.#streamContext, state);
      if (eof !== undefined) await eof;
      span?.addEvent("eof");
      if (hasResult) {
        phase = "result";
        const waiting = waitForResult(result, context);
        const waitFailure = waiting instanceof Promise ? await waiting : waiting;
        if (waitFailure !== undefined) {
          resultWaitFailed = true;
          throw waitFailure;
        }
        span?.addEvent("result_received");
      }
    } catch (error: unknown) {
      failure = errorFromUnknown(error);
      if (phase === "consume_message") {
        span?.addEvent("consume_message.error", [stringAttribute("error", failure.message)]);
      } else if (phase === "result") {
        span?.addEvent("context_cancelled", [stringAttribute("error", failure.message)]);
      }
    } finally {
      if (pending) {
        const resultCompleted = await result.retire();
        if (resultWaitFailed && resultCompleted) failure = undefined;
      }
      if (span !== undefined && failure !== undefined) spanError(span, failure);
      try {
        const ending = this.#handler.endRequest(context, this.#streamContext, failure, state);
        if (ending !== undefined) await ending;
        failure = undefined;
      } catch (error: unknown) {
        failure = errorFromUnknown(error);
        if (span !== undefined) spanError(span, failure);
      }
      try {
        this.endpoint().onRequestEnd(context, startedAt, failure);
      } finally {
        if (pending) {
          this.#pending.delete(streamId);
          if (hasResult) this.endpoint().onPendingRemove(context, streamId);
        }
        span?.end();
      }
    }
    if (failure !== undefined) callback(failure);
    else callback(null, response ?? (create(this.#method.output) as ResR));
  }

  private consumeResult(context: MessageContext, value: R): Completion {
    return consumePendingResult(
      context,
      value,
      this.#pending,
      this.#handler,
      this.#streamContext,
      this.endpoint()
    );
  }
}

class GrpcClientStreamingEndpointConsumer<
  HandlerState,
  ReqT,
  ResR,
  T,
  R,
  E
> extends GrpcStreamingSourceConsumer<HandlerState, ReqT, ResR, T, R, E> {
  readonly #method: DescMethod;

  public constructor(
    endpoint: DataSourceEndpoint,
    stream: TypedInputStream<T, R, E>,
    method: DescMethod,
    handler: EndpointHandler<HandlerState, ReqT, ResR, T, R, E>
  ) {
    super(endpoint, stream, handler);
    this.#method = method;
  }

  public handle(): handleClientStreamingCall<ReqT, ResR> {
    return (call, callback) => {
      const context = contextFromCall(call, this.tracingEnabled);
      let completed = false;
      const complete = (error: Error | null, value?: ResR | null): void => {
        if (completed) return;
        completed = true;
        callback(error, value);
      };
      observeGrpcHandler(context, this.handleCall(call, complete, context), this.endpoint(), (failure) => {
        complete(failure);
      });
    };
  }

  private async handleCall(
    call: ServerReadableStream<ReqT, ResR>,
    callback: (error: Error | null, value?: ResR | null) => void,
    callContext: MessageContext
  ): Promise<void> {
    const request = this.requestContext(callContext);
    let { context } = request;
    const { span } = request;
    let state: HandlerState;
    try {
      const started = await this.handler.beginRequest(context, this.streamContext);
      context = started.context;
      state = started.state;
    } catch (error: unknown) {
      const failure = errorFromUnknown(error);
      if (span !== undefined) spanError(span, failure);
      span?.addEvent("begin_request.error", [stringAttribute("error", failure.message)]);
      this.endpoint().onBeginRequestFailed(context, failure);
      callback(failure);
      span?.end();
      return;
    }
    span?.addEvent("begin_request");
    const startedAt = this.endpoint().onRequestStart(context);
    const streamId = context.streamId() ?? newStreamId();
    context = context.withStreamId(streamId);
    const hasResult = this.hasResult();
    span?.setAttributes([
      stringAttribute("stream_id", streamId),
      boolAttribute("has_result", hasResult)
    ]);
    const result = new RequestResult<HandlerState, T, ResR, R, E>(span, hasResult);
    let response: ResR | undefined;
    const sender = new UnarySender<ResR>(
      (value) => {
        response = value;
        result.done();
      },
      span,
      false
    );
    let pending = false;
    let failure: Error | undefined;
    let resultWaitFailed = false;
    let phase = "recv";
    try {
      this.addPending(context, state, result, sender);
      pending = true;
      const requests: AsyncIterable<ReqT> = call;
      let messageCount = 0;
      for await (const request of requests) {
        phase = "consume_message";
        await this.handler.consumeMessage(
          context,
          this.streamContext,
          state,
          request,
          result,
          sender
        );
        messageCount += 1;
        phase = "recv";
      }
      span?.addEvent("eof", [int64Attribute("messages_received", BigInt(messageCount))]);
      phase = "eof";
      await this.handler.eof(context, this.streamContext, state);
      if (hasResult) {
        phase = "result";
        const waiting = waitForResult(result, context);
        const waitFailure = waiting instanceof Promise ? await waiting : waiting;
        if (waitFailure !== undefined) {
          resultWaitFailed = true;
          throw waitFailure;
        }
        span?.addEvent("done_received");
      }
      if (!hasResult) {
        sender.send(context, create(this.#method.output) as ResR);
      }
    } catch (error: unknown) {
      failure = errorFromUnknown(error);
      if (phase === "consume_message") {
        span?.addEvent("consume_message.error", [stringAttribute("error", failure.message)]);
      } else if (phase === "recv") {
        span?.addEvent("recv.error", [stringAttribute("error", failure.message)]);
      } else if (phase === "result") {
        span?.addEvent("context_cancelled", [stringAttribute("error", failure.message)]);
      }
    } finally {
      if (pending) {
        const resultCompleted = await result.retire();
        if (resultWaitFailed && resultCompleted) failure = undefined;
      }
      if (span !== undefined && failure !== undefined) spanError(span, failure);
      try {
        await this.handler.endRequest(context, this.streamContext, failure, state);
        failure = undefined;
      } catch (error: unknown) {
        failure = errorFromUnknown(error);
        if (span !== undefined) spanError(span, failure);
      }
      try {
        this.endpoint().onRequestEnd(context, startedAt, failure);
      } finally {
        if (pending) this.removePending(context, streamId);
        span?.end();
      }
    }
    if (failure !== undefined) callback(failure);
    else callback(null, response ?? (create(this.#method.output) as ResR));
  }
}

class GrpcServerStreamingEndpointConsumer<
  HandlerState,
  ReqT,
  ResR,
  T,
  R,
  E
> extends GrpcStreamingSourceConsumer<HandlerState, ReqT, ResR, T, R, E> {
  public handle(): handleServerStreamingCall<ReqT, ResR> {
    return (call) => {
      const context = contextFromCall(call, this.tracingEnabled);
      observeGrpcHandler(context, this.handleCall(call, context), this.endpoint(), (failure) => {
        failStreamingCall(call, failure);
      });
    };
  }

  private async handleCall(
    call: ServerWritableStream<ReqT, ResR>,
    callContext: MessageContext
  ): Promise<void> {
    const request = this.requestContext(callContext);
    let { context } = request;
    const { span } = request;
    const sender = new StreamingSender<ResR>(
      (value, callback) => call.write(value, callback),
      span
    );
    let state: HandlerState;
    try {
      const started = await this.handler.beginRequest(context, this.streamContext);
      context = started.context;
      state = started.state;
    } catch (error: unknown) {
      const failure = errorFromUnknown(error);
      if (span !== undefined) spanError(span, failure);
      span?.addEvent("begin_request.error", [stringAttribute("error", failure.message)]);
      this.endpoint().onBeginRequestFailed(context, failure);
      await sender.close();
      failStreamingCall(call, failure);
      span?.end();
      return;
    }
    span?.addEvent("begin_request");
    const startedAt = this.endpoint().onRequestStart(context);
    const streamId = context.streamId() ?? newStreamId();
    context = context.withStreamId(streamId);
    const hasResult = this.hasResult();
    span?.setAttributes([
      stringAttribute("stream_id", streamId),
      boolAttribute("has_result", hasResult)
    ]);
    const result = new RequestResult<HandlerState, T, ResR, R, E>(span, hasResult);
    let pending = false;
    let failure: Error | undefined;
    let resultWaitFailed = false;
    let phase = "consume_message";
    try {
      this.addPending(context, state, result, sender);
      pending = true;
      await this.handler.consumeMessage(
        context,
        this.streamContext,
        state,
        call.request,
        result,
        sender
      );
      span?.addEvent("consume_message");
      phase = "eof";
      await this.handler.eof(context, this.streamContext, state);
      span?.addEvent("eof");
      if (hasResult) {
        phase = "result";
        const waiting = waitForResult(result, context);
        const waitFailure = waiting instanceof Promise ? await waiting : waiting;
        if (waitFailure !== undefined) {
          resultWaitFailed = true;
          throw waitFailure;
        }
        span?.addEvent("done_received");
      }
    } catch (error: unknown) {
      failure = errorFromUnknown(error);
      if (phase === "consume_message") {
        span?.addEvent("consume_message.error", [stringAttribute("error", failure.message)]);
      } else if (phase === "result") {
        span?.addEvent("context_cancelled", [stringAttribute("error", failure.message)]);
      }
    } finally {
      if (pending) {
        const resultCompleted = await result.retire();
        if (resultWaitFailed && resultCompleted) failure = undefined;
      }
      if (span !== undefined && failure !== undefined) spanError(span, failure);
      try {
        await this.handler.endRequest(context, this.streamContext, failure, state);
        failure = undefined;
      } catch (error: unknown) {
        failure = errorFromUnknown(error);
        if (span !== undefined) spanError(span, failure);
      }
      await sender.close();
      try {
        this.endpoint().onRequestEnd(context, startedAt, failure);
      } finally {
        if (pending) this.removePending(context, streamId);
        span?.end();
      }
    }
    if (failure === undefined) call.end();
    else failStreamingCall(call, failure);
  }
}

class GrpcBidiStreamingEndpointConsumer<
  HandlerState,
  ReqT,
  ResR,
  T,
  R,
  E
> extends GrpcStreamingSourceConsumer<HandlerState, ReqT, ResR, T, R, E> {
  public handle(): handleBidiStreamingCall<ReqT, ResR> {
    return (call) => {
      const context = contextFromCall(call, this.tracingEnabled);
      observeGrpcHandler(context, this.handleCall(call, context), this.endpoint(), (failure) => {
        failStreamingCall(call, failure);
      });
    };
  }

  private async handleCall(
    call: ServerDuplexStream<ReqT, ResR>,
    callContext: MessageContext
  ): Promise<void> {
    const request = this.requestContext(callContext);
    let { context } = request;
    const { span } = request;
    const sender = new StreamingSender<ResR>(
      (value, callback) => call.write(value, callback),
      span
    );
    let state: HandlerState;
    try {
      const started = await this.handler.beginRequest(context, this.streamContext);
      context = started.context;
      state = started.state;
    } catch (error: unknown) {
      const failure = errorFromUnknown(error);
      if (span !== undefined) spanError(span, failure);
      span?.addEvent("begin_request.error", [stringAttribute("error", failure.message)]);
      this.endpoint().onBeginRequestFailed(context, failure);
      await sender.close();
      failStreamingCall(call, failure);
      span?.end();
      return;
    }
    span?.addEvent("begin_request");
    const startedAt = this.endpoint().onRequestStart(context);
    const streamId = context.streamId() ?? newStreamId();
    context = context.withStreamId(streamId);
    const hasResult = this.hasResult();
    span?.setAttributes([
      stringAttribute("stream_id", streamId),
      boolAttribute("has_result", hasResult)
    ]);
    const result = new RequestResult<HandlerState, T, ResR, R, E>(span, hasResult);
    let pending = false;
    let failure: Error | undefined;
    let resultWaitFailed = false;
    let phase = "recv";
    try {
      this.addPending(context, state, result, sender);
      pending = true;
      // Reading the request half must not destroy the duplex response half when
      // the client half-closes it. The response stream remains active through
      // eof/result delivery, exactly like the canonical bidirectional endpoint.
      const requests: AsyncIterable<ReqT> = call.iterator({ destroyOnReturn: false });
      let messageCount = 0;
      for await (const request of requests) {
        phase = "consume_message";
        await this.handler.consumeMessage(
          context,
          this.streamContext,
          state,
          request,
          result,
          sender
        );
        messageCount += 1;
        phase = "recv";
      }
      span?.addEvent("eof", [int64Attribute("messages_received", BigInt(messageCount))]);
      phase = "eof";
      await this.handler.eof(context, this.streamContext, state);
      if (hasResult) {
        phase = "result";
        const waiting = waitForResult(result, context);
        const waitFailure = waiting instanceof Promise ? await waiting : waiting;
        if (waitFailure !== undefined) {
          resultWaitFailed = true;
          throw waitFailure;
        }
        span?.addEvent("done_received");
      }
    } catch (error: unknown) {
      failure = errorFromUnknown(error);
      if (phase === "consume_message") {
        span?.addEvent("consume_message.error", [stringAttribute("error", failure.message)]);
      } else if (phase === "recv") {
        span?.addEvent("recv.error", [stringAttribute("error", failure.message)]);
      } else if (phase === "result") {
        span?.addEvent("context_cancelled", [stringAttribute("error", failure.message)]);
      }
    } finally {
      if (pending) {
        const resultCompleted = await result.retire();
        if (resultWaitFailed && resultCompleted) failure = undefined;
      }
      if (span !== undefined && failure !== undefined) spanError(span, failure);
      try {
        await this.handler.endRequest(context, this.streamContext, failure, state);
        failure = undefined;
      } catch (error: unknown) {
        failure = errorFromUnknown(error);
        if (span !== undefined) spanError(span, failure);
      }
      await sender.close();
      try {
        this.endpoint().onRequestEnd(context, startedAt, failure);
      } finally {
        if (pending) this.removePending(context, streamId);
        span?.end();
      }
    }
    if (failure === undefined) call.end();
    else failStreamingCall(call, failure);
  }
}

export function makeGrpcNoStreamingEndpointConsumer<HandlerState, ReqT, ResR, T, R, E>(
  stream: TypedInputStream<T, R, E>,
  service: DescService,
  method: DescMethod,
  handler: EndpointHandler<HandlerState, ReqT, ResR, T, R, E>
): Consumer<T> {
  if (method.methodKind !== "unary") throw new Error(`gRPC method ${method.name} is not unary`);
  const environment = stream.runtimeEnvironment();
  const endpointConfig = requireGrpcEndpointConfig(
    environment.runtimeConfig().endpointById(stream.endpointId())
  );
  const dataSource = getOrCreateDataSource(endpointConfig.idDataConnector, environment);
  if (dataSource.endpoint(endpointConfig.id) !== undefined) {
    throw new Error(`endpoint ${endpointConfig.name} already exists`);
  }
  const endpoint = new DataSourceEndpoint(dataSource, endpointConfig.id);
  const consumer = new GrpcUnaryEndpointConsumer(endpoint, stream, handler, method);
  endpoint.addEndpointConsumer(consumer);
  dataSource.addEndpoint(endpoint);
  dataSource.add(service, method, consumer.handle());
  return consumer;
}

export function makeGrpcClientStreamingEndpointConsumer<HandlerState, ReqT, ResR, T, R, E>(
  stream: TypedInputStream<T, R, E>,
  service: DescService,
  method: DescMethod,
  handler: EndpointHandler<HandlerState, ReqT, ResR, T, R, E>
): Consumer<T> {
  if (method.methodKind !== "client_streaming")
    throw new Error(`gRPC method ${method.name} is not client-streaming`);
  const [dataSource, endpoint] = createSourceEndpoint(stream);
  const consumer = new GrpcClientStreamingEndpointConsumer(endpoint, stream, method, handler);
  bindSourceEndpoint(dataSource, endpoint, service, method, consumer, consumer.handle());
  return consumer;
}

export function makeGrpcServerStreamingEndpointConsumer<HandlerState, ReqT, ResR, T, R, E>(
  stream: TypedInputStream<T, R, E>,
  service: DescService,
  method: DescMethod,
  handler: EndpointHandler<HandlerState, ReqT, ResR, T, R, E>
): Consumer<T> {
  if (method.methodKind !== "server_streaming")
    throw new Error(`gRPC method ${method.name} is not server-streaming`);
  const [dataSource, endpoint] = createSourceEndpoint(stream);
  const consumer = new GrpcServerStreamingEndpointConsumer(endpoint, stream, handler);
  bindSourceEndpoint(dataSource, endpoint, service, method, consumer, consumer.handle());
  return consumer;
}

export function makeGrpcBidiStreamingEndpointConsumer<HandlerState, ReqT, ResR, T, R, E>(
  stream: TypedInputStream<T, R, E>,
  service: DescService,
  method: DescMethod,
  handler: EndpointHandler<HandlerState, ReqT, ResR, T, R, E>
): Consumer<T> {
  if (method.methodKind !== "bidi_streaming")
    throw new Error(`gRPC method ${method.name} is not bidirectional-streaming`);
  const [dataSource, endpoint] = createSourceEndpoint(stream);
  const consumer = new GrpcBidiStreamingEndpointConsumer(endpoint, stream, handler);
  bindSourceEndpoint(dataSource, endpoint, service, method, consumer, consumer.handle());
  return consumer;
}

function createSourceEndpoint<T, R, E>(
  stream: TypedInputStream<T, R, E>
): readonly [GrpcJsDataSource, DataSourceEndpoint] {
  const environment = stream.runtimeEnvironment();
  const endpointConfig = requireGrpcEndpointConfig(
    environment.runtimeConfig().endpointById(stream.endpointId())
  );
  const dataSource = getOrCreateDataSource(endpointConfig.idDataConnector, environment);
  if (dataSource.endpoint(endpointConfig.id) !== undefined) {
    throw new Error(`endpoint ${endpointConfig.name} already exists`);
  }
  const endpoint = new DataSourceEndpoint(dataSource, endpointConfig.id);
  return [dataSource, endpoint];
}

function bindSourceEndpoint<T, R, E>(
  dataSource: GrpcJsDataSource,
  endpoint: DataSourceEndpoint,
  service: DescService,
  method: DescMethod,
  consumer: DataSourceEndpointConsumer<T, R, E>,
  handler: UntypedHandleCall
): void {
  endpoint.addEndpointConsumer(consumer);
  dataSource.addEndpoint(endpoint);
  dataSource.add(service, method, handler);
}

function getOrCreateDataSource(
  connectorId: number,
  environment: RuntimeEnvironment
): GrpcJsDataSource {
  const existing = environment.dataSourceById(connectorId);
  if (existing !== undefined) {
    if (!(existing instanceof GrpcJsDataSource))
      throw new Error(`data source ${String(connectorId)} is not gRPC`);
    return existing;
  }
  requireGrpcDataConnectorConfig(environment.runtimeConfig().dataConnectorById(connectorId));
  const source = new GrpcJsDataSource(connectorId, environment);
  environment.addDataSource(source);
  return source;
}

function contextFromMetadata(metadata: Metadata, tracingEnabled: boolean): MessageContext {
  const values = new Map<string, string>();
  for (const key of tracingEnabled ? CONTEXT_METADATA_KEYS : STREAM_ID_ONLY_KEYS) {
    const value = metadata.get(key)[0];
    if (value !== undefined) {
      values.set(key, typeof value === "string" ? value : value.toString("utf8"));
    }
  }
  if (!values.has(STREAM_ID_HEADER)) values.set(STREAM_ID_HEADER, newStreamId());
  return new MessageContext().withMetadata(values);
}

function contextFromCall(call: GrpcServerCallContext, tracingEnabled: boolean): MessageContext {
  const controller = new AbortController();
  call.once("cancelled", () => {
    controller.abort(new Error("gRPC call cancelled"));
  });
  let context = contextFromMetadata(call.metadata, tracingEnabled).withExternalCancellation(
    controller.signal
  );
  const deadline = call.getDeadline();
  const deadlineTimestamp = deadline instanceof Date ? deadline.getTime() : deadline;
  if (Number.isFinite(deadlineTimestamp)) {
    context = context.bounded(Math.max(0, deadlineTimestamp - Date.now()));
  }
  return context;
}

function waitForResult<HandlerState, T, ResR, R, E>(
  result: RequestResult<HandlerState, T, ResR, R, E>,
  context: MessageContext
): Error | undefined | Promise<Error | undefined> {
  if (context.cancelled())
    return errorFromUnknown(context.signal().reason ?? new Error("gRPC call cancelled"));
  if (result.completed()) return undefined;
  return waitForResultCompletion(result, context);
}

async function waitForResultCompletion<HandlerState, T, ResR, R, E>(
  result: RequestResult<HandlerState, T, ResR, R, E>,
  context: MessageContext
): Promise<Error | undefined> {
  let cancelled: (() => void) | undefined;
  try {
    return await Promise.race([
      result.wait().then(() => undefined),
      new Promise<Error>((resolve) => {
        cancelled = () => {
          resolve(errorFromUnknown(context.signal().reason ?? new Error("gRPC call cancelled")));
        };
        context.signal().addEventListener("abort", cancelled, { once: true });
      })
    ]);
  } finally {
    if (cancelled !== undefined) context.signal().removeEventListener("abort", cancelled);
  }
}

function serviceDefinition(service: DescService): ServiceDefinition {
  return Object.fromEntries(
    service.methods.map((method) => [
      method.localName,
      {
        path: `/${service.typeName}/${method.name}`,
        requestStream:
          method.methodKind === "client_streaming" || method.methodKind === "bidi_streaming",
        responseStream:
          method.methodKind === "server_streaming" || method.methodKind === "bidi_streaming",
        requestSerialize: (value: unknown) => serialize(method.input, value),
        requestDeserialize: (bytes: Buffer) => deserialize(method.input, bytes),
        responseSerialize: (value: unknown) => serialize(method.output, value),
        responseDeserialize: (bytes: Buffer) => deserialize(method.output, bytes)
      }
    ])
  );
}

function serialize(schema: DescMessage, value: unknown): Buffer {
  const bytes = toBinary(schema, value as MessageShape<DescMessage>);
  return Buffer.from(bytes.buffer, bytes.byteOffset, bytes.byteLength);
}

function deserialize(schema: DescMessage, bytes: Uint8Array): unknown {
  return fromBinary(schema, bytes);
}
