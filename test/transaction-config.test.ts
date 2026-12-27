import assert from "node:assert/strict";
import { test } from "node:test";

import {
  parseCanonicalConfig,
  requireStatementStreamConfig,
  requireTransactionStreamConfig
} from "@gorundebug/tsservicelib/runtime/config";
import { makeStatementConsumer } from "@gorundebug/tsservicelib/dataquery";
import type { TypedQueryStream } from "@gorundebug/tsservicelib/operators";
import {
  MessageContext,
  RuntimeConfig,
  configListenerEnvironment,
  noopLogger,
  runtimeToCanonicalConfig
} from "@gorundebug/tsservicelib/runtime";
import { TestMetrics } from "@gorundebug/tsservicelib/runtime/testmetrics";

import { QueryHandler, makeTransactions } from "./support/transactions.js";

function document(endpoint: Record<string, unknown>) {
  const position = { pipeline: "main", idService: 1, xPos: 0, yPos: 0 };
  return parseCanonicalConfig({
    services: {
      worker: {
        id: 1,
        name: "worker",
        environment: "test",
        color: "#000000",
        grpcHost: "127.0.0.1",
        grpcPort: 9201,
        httpHost: "127.0.0.1",
        httpPort: 9091,
        metricsHandler: "/metrics",
        startupHandler: "/health/startup",
        readinessHandler: "/health/ready",
        livenessHandler: "/health/live",
        kubernetesWorkloadType: "Deployment",
        shutdownTimeout: 1000,
        statusHandler: "/status"
      }
    },
    dataConnectors: {
      database: {
        id: 1,
        name: "database",
        type: 13,
        implementation: "node/kysely",
        connectionString: "postgresql://localhost/test",
        connectionsCount: 1
      }
    },
    endpoints: {
      save: { id: 1, name: "Save options", idDataConnector: 1, functionName: "Save", ...endpoint }
    },
    streams: {
      save: {
        id: 1,
        name: "Save",
        type: 21,
        idSource: 2,
        idEndpoint: 1,
        valueType: "int32",
        ...position
      },
      insert: {
        id: 2,
        name: "Insert",
        type: "Statement",
        idSource: 1,
        valueType: "int32",
        queryOperation: "Execute",
        functionName: "Insert",
        ...position
      },
      recover: { id: 3, name: "Recover", type: 2, idSource: -2, valueType: "int32", ...position }
    }
  });
}

await test("Transaction and Statement are parsed with their options", () => {
  const config = document({
    queryOperation: "Transaction",
    isolationLevel: "Serializable",
    readOnly: true
  });
  new RuntimeConfig(config);
  const save = requireTransactionStreamConfig(config.streams.find(({ id }) => id === 1));
  const insert = requireStatementStreamConfig(config.streams.find(({ id }) => id === 2));
  assert.deepEqual([save.idEndpoint, insert.queryOperation], [1, "Execute"]);
  assert.equal(insert.functionName, "Insert");
  const endpoint = config.endpoints[0] as unknown as Record<string, unknown>;
  assert.deepEqual([endpoint["isolationLevel"], endpoint["readOnly"]], ["Serializable", true]);
});

for (const [endpoint, message] of [
  [{ queryOperation: "Rows", readOnly: true }, /transaction options/u],
  [{ queryOperation: "Execute", isolationLevel: "Serializable" }, /transaction options/u],
  [{ queryOperation: "Transaction", isolationLevel: "Snapshot" }, /isolationLevel/u]
] as const) {
  await test(`options are refused: ${JSON.stringify(endpoint)}`, () => {
    assert.throws(() => document(endpoint), message);
  });
}

await test("calls accept a Transaction, find its cycles and reach the exported graph", () => {
  const graph = (caller: "outer" | "body" | "entry") => {
    const { environment, entries } = makeTransactions(
      [
        { name: "Save", body: () => undefined },
        { name: "Outer", body: () => undefined }
      ],
      (entry) => {
        entry.setTransactionEndpoint({ runTransaction: () => Promise.resolve() });
      }
    );
    const [save] = entries;
    assert.ok(save);
    const streams = environment.runtimeConfig().config().streams;
    // The endpoint function of a Transaction runs as part of its call.
    const id = { outer: 4, body: 2, entry: 1 }[caller];
    const from = streams.find((stream) => stream.id === id);
    assert.ok(from);
    configListenerEnvironment(environment, {
      kind: "stream",
      id: from.id,
      name: from.name,
      initialGeneration: 0
    }).registerSubStreamCall(save);
    environment.subStreamCalls().finish(streams, environment.runtimeStreamIds());
    return runtimeToCanonicalConfig(environment);
  };
  const exported = graph("outer");
  assert.deepEqual(
    exported.streams.find(({ id }) => id === 4),
    {
      ...exported.streams.find(({ id }) => id === 4),
      idCalls: [1]
    }
  );
  assert.equal(exported.endpoints.length, 2);
  assert.ok(!JSON.stringify(exported).includes("postgresql://"));
  assert.throws(() => graph("body"), /Save -> Save/u);
  assert.throws(() => graph("entry"), /Save -> Save/u);
});

await test("metrics of a Statement are labelled by the stream", async () => {
  const metrics = new TestMetrics();
  const errors: Error[] = [];
  const stream = {
    name: "Insert",
    endpointId: () => undefined,
    config: () => ({ queryOperation: "Execute" }),
    runtimeEnvironment: () => ({ log: () => noopLogger, metrics: () => metrics }),
    errorStream: () => ({ emit: (_context: MessageContext, error: Error) => errors.push(error) }),
    setQueryConsumer: () => undefined
  } as unknown as TypedQueryStream<number, number, Error>;
  const consumer = makeStatementConsumer(stream, new QueryHandler(), () => Promise.resolve());
  await consumer.consume(new MessageContext(), 1);
  const labels = { statement: "Insert", operation: "Execute" };
  assert.equal(metrics.counterValue("dataquery_statement_requests_total", labels), 1);
  assert.equal(errors[0]?.name, "TransactionRequired");
});
