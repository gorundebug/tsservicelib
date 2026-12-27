/** Transactions of a real graph environment over any store. */
import {
  makeMapStream,
  makeTransactionStream,
  type TransactionStream,
  type TypedQueryStream
} from "@gorundebug/tsservicelib/operators";
import {
  Properties,
  type AnyStreamConfig,
  type EndpointConfig,
  type MapStreamConfig,
  type PostgreSQLKyselyDataConnectorConfig,
  type QueryEndpointConfig,
  type TransactionStreamConfig
} from "@gorundebug/tsservicelib/runtime/config";
import {
  TransactionCollectorFunc,
  TransactionDecision,
  noopLogger,
  noopMetrics,
  type Completion,
  type Consumer,
  type MessageContext,
  type RuntimeEnvironment,
  type TransactionOutcome
} from "@gorundebug/tsservicelib/runtime";
import type {
  BeginRequest,
  BeginTransaction,
  EndpointHandler,
  StreamContext,
  TransactionContext,
  TransactionHandler
} from "@gorundebug/tsservicelib/dataquery";

import { makeTestEnvironment } from "./environment.js";

export type Out = (context: MessageContext, value: number) => Completion;
/** The body of a transaction as one function; it runs operations by itself. */
export type Body = (context: MessageContext, value: number, out: Out) => Completion;
export type Then = (context: MessageContext, value: number) => Completion;

/** Receives what an operation emits. `then` continues the graph inside an emission. */
export class Sink {
  public readonly values: number[] = [];
  public readonly errors: Error[] = [];
  #consumer: Consumer<number> | undefined;
  public readonly stream: TypedQueryStream<number, number, Error>;

  public constructor(
    public readonly name: string,
    then?: Then
  ) {
    this.stream = {
      name,
      endpointId: () => undefined,
      runtimeEnvironment: () => ({ log: () => noopLogger, metrics: () => noopMetrics }),
      consumeResult: (context: MessageContext, value: number) => {
        this.values.push(value);
        return then?.(context, value);
      },
      errorStream: () => ({
        emit: (_context: MessageContext, error: Error) => {
          this.errors.push(error);
        }
      }),
      setQueryConsumer: (consumer: Consumer<number>) => {
        this.#consumer = consumer;
      }
    } as unknown as TypedQueryStream<number, number, Error>;
  }

  public async run(context: MessageContext, value: number): Promise<void> {
    await this.#consumer?.consume(context, value);
  }
}

export class QueryHandler implements EndpointHandler<undefined, number, number, Error> {
  public readonly ended: (Error | undefined)[] = [];

  public beginRequest(context: MessageContext): BeginRequest<undefined> {
    return { context, state: undefined };
  }

  public endRequest(
    context: MessageContext,
    sc: StreamContext<number, number, Error>,
    error: Error | undefined
  ): Completion {
    this.ended.push(error);
    if (error !== undefined) return sc.errorCollect(context, error);
  }
}

/** Records how every call ended. */
export class Endpoint<Options> implements TransactionHandler<string, number, Options> {
  public readonly ended: [TransactionOutcome, string | undefined][] = [];

  public constructor(
    private readonly begin?: (
      context: MessageContext,
      value: number,
      options: Options
    ) => MessageContext
  ) {}

  public beginRequest(
    context: MessageContext,
    _tc: TransactionContext,
    value: number,
    options: Options
  ): BeginTransaction<string> {
    return { context: this.begin?.(context, value, options) ?? context, state: "state" };
  }

  public endRequest(
    _context: MessageContext,
    tc: TransactionContext,
    outcome: TransactionOutcome,
    error: Error | undefined,
    state: string
  ): void {
    if (state !== "state" || tc.stream.name === "") throw new Error("lost metadata");
    this.ended.push([outcome, error?.name]);
  }
}

export interface Definition {
  readonly name: string;
  readonly body: Body;
  readonly options?: Partial<QueryEndpointConfig>;
}

export type Entry = TransactionStream<number, number>;
export type Bind = (entry: Entry, name: string) => void;

function configs(definition: Definition, index: number) {
  const common = {
    properties: new Properties(),
    pipeline: "main",
    idService: 1,
    idSources: [],
    xPos: 0,
    yPos: 0
  };
  const first = index * 2 + 1;
  const { name } = definition;
  const entry: TransactionStreamConfig = {
    ...common,
    id: first,
    name,
    type: "Transaction",
    idSource: first + 1,
    idEndpoint: index + 1,
    valueType: "int32"
  };
  const body: MapStreamConfig = {
    ...common,
    id: first + 1,
    name: `${name} body`,
    type: "Map",
    idSource: first,
    valueType: "int32"
  };
  const endpoint: QueryEndpointConfig = {
    id: index + 1,
    name: `${name} options`,
    idDataConnector: 1,
    tracingEnabled: false,
    enabled: true,
    queryOperation: "Transaction",
    fetchSize: 256,
    properties: new Properties(),
    ...definition.options
  };
  return { entry, body, endpoint };
}

/** Builds one environment with all given transactions and returns them by name. */
export function makeTransactions(
  definitions: readonly Definition[],
  bind: Bind,
  extra: readonly AnyStreamConfig[] = []
): { readonly environment: RuntimeEnvironment; readonly entries: readonly Entry[] } {
  const all = definitions.map(configs);
  const environment = makeTestEnvironment(
    [...all.flatMap(({ entry, body }) => [entry, body]), ...extra],
    {
      endpoints: all.map(({ endpoint }) => endpoint as EndpointConfig),
      dataConnectors: [
        {
          id: 1,
          name: "database",
          type: 13,
          implementation: "node/kysely",
          properties: new Properties(),
          connectionString: "postgresql://localhost/test",
          connectionsCount: 1,
          connectTimeoutMs: 0,
          operationTimeoutMs: 0
        } as PostgreSQLKyselyDataConnectorConfig
      ]
    }
  );
  const entries = all.map((config, index) => {
    const definition = definitions[index];
    if (definition === undefined) throw new Error("unreachable");
    const entry = makeTransactionStream<number, number>(config.entry, environment);
    entry.setSource(
      makeMapStream<number, number>(config.body, entry, {
        map: (context, _stream, value, out) =>
          definition.body(context, value, (caller, result) => out.out(caller, result))
      })
    );
    bind(entry, definition.name);
    entry.build();
    return entry;
  });
  return { environment, entries };
}

/** Answers results in order; the last decision repeats. */
export function decide(...decisions: TransactionDecision[]): {
  readonly collector: TransactionCollectorFunc<number>;
  readonly seen: number[];
} {
  const seen: number[] = [];
  const collector = new TransactionCollectorFunc<number>((_context, value) => {
    seen.push(value);
    return decisions[Math.min(seen.length, decisions.length) - 1] ?? TransactionDecision.Continue;
  });
  return { collector, seen };
}
