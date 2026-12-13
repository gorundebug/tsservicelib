import { Properties } from "@gorundebug/tsservicelib/runtime/config";
import assert from "node:assert/strict";
import test from "node:test";
import { makeCronEndpointConsumer } from "@gorundebug/tsservicelib/datasource/cron";
import { makeTemporalScheduleEndpointConsumer } from "@gorundebug/tsservicelib/datasource/temporal";
import { InputStream } from "@gorundebug/tsservicelib/operators";
import {
  ConsumedStream,
  DataConnectorType,
  MessageContext,
  RuntimeCallerFactory,
  RuntimeTaskRegistry,
  ScheduleBackend,
  ServiceStream,
  TaskPool,
  makeScheduleTrigger,
  stringSerdeType,
  type InputStreamConfig,
  type ScheduleEndpointFunction,
  type StreamContext,
  type CronEndpointConfig,
  type TemporalEndpointConfig,
  type CronDataConnectorConfig,
  type TemporalDataConnectorConfig
} from "@gorundebug/tsservicelib/runtime";
import type { EndpointEnvelope, EndpointResult } from "../src/datasource/temporal/contracts.js";
import { makeTestEnvironment, makeTestSerde } from "./support/environment.js";

const inputConfig: InputStreamConfig = {
  id: 1,
  name: "scheduled",
  properties: new Properties({ requestBudgetMs: 1000 }),
  type: "Input",
  pipeline: "schedule",
  idService: 1,
  idSource: 0,
  idSources: [],
  xPos: 0,
  yPos: 0,
  idEndpoint: 100,
  valueType: "string"
};
const consumerConfig = {
  ...inputConfig,
  id: 2,
  name: "queued",
  type: "Map" as const,
  idSource: 1,
  idEndpoint: 0
};
const resultConfig = { ...consumerConfig, id: 3, name: "result", idSource: 2 };
const endpointConfig = {
  id: 100,
  name: "schedule",
  properties: new Properties(),
  idDataConnector: 10,
  enabled: true,
  schedule: "* * * * *",
  timezone: "UTC",
  overlapPolicy: "Skip" as const,
  missedRunPolicy: "Skip" as const
};
const trigger = makeScheduleTrigger(
  100,
  "schedule",
  "2026-12-12T00:00:00Z",
  "2026-12-12T00:00:00Z",
  ScheduleBackend.Local
);

function fixture(temporal = false, queued = false, withResult = true) {
  const pool = new TaskPool({ name: "schedule-work", executorsCount: 1 });
  const pools = new Map([[pool.name(), pool]]);
  const factory = new RuntimeCallerFactory({
    config: () => environment.runtimeConfig(),
    serviceId: 1,
    taskPools: pools,
    priorityTaskPools: new Map(),
    tasks: new RuntimeTaskRegistry()
  });
  const configuration: CronEndpointConfig | TemporalEndpointConfig = temporal
    ? {
        ...endpointConfig,
        taskQueue: "test",
        temporalExecutionType: "Activity",
        maxConcurrentActivities: 1,
        maxConcurrentWorkflowTasks: 0,
        scheduleId: "schedule",
        workflowExecutionTimeout: 0,
        activityStartToCloseTimeout: 1000,
        activityHeartbeatTimeout: 0,
        maximumAttempts: 1
      }
    : endpointConfig;
  const connector: CronDataConnectorConfig | TemporalDataConnectorConfig = temporal
    ? {
        id: 10,
        name: "scheduler",
        properties: new Properties(),
        type: DataConnectorType.Temporal,
        implementation: "node/temporal",
        address: "127.0.0.1:7233",
        namespace: "default",
        identity: "schedule-test",
        apiKey: "",
        tlsEnabled: false,
        tlsServerName: "",
        tlsCaFile: "",
        tlsCertFile: "",
        tlsKeyFile: "",
        workerStopTimeout: 1000
      }
    : {
        id: 10,
        name: "scheduler",
        properties: new Properties(),
        type: DataConnectorType.Cron,
        implementation: "node/croner"
      };
  const environment = makeTestEnvironment([inputConfig, consumerConfig, resultConfig], {
    ...(queued
      ? {
          callerFactory: factory,
          taskPools: pools,
          pools: [
            { name: pool.name(), executorsCount: 1, queueCapacity: 0, properties: new Properties() }
          ],
          links: [
            {
              from: 1,
              to: 2,
              properties: new Properties(),
              callSemantics: { taskPool: { poolName: pool.name() } }
            }
          ]
        }
      : {}),
    dataConnectors: [connector],
    endpoints: [configuration]
  });
  const input = new InputStream<string, string, Error>(
    inputConfig,
    environment,
    environment.serde(stringSerdeType),
    makeTestSerde()
  );
  const result = new ConsumedStream<string>(
    resultConfig,
    environment,
    environment.serde(stringSerdeType)
  );
  if (withResult) input.setSource(result);
  return { environment, input, result, pool };
}

await test(
  "Schedule lifecycle retains context until an actual queued graph result",
  { timeout: 5000 },
  async (t) => {
    const { environment, input, result, pool } = fixture(false, true);
    const submitted = Promise.withResolvers<MessageContext>();
    const entered = Promise.withResolvers<undefined>();
    const gate = Promise.withResolvers<undefined>();
    const child = new AbortController();
    const owner = new MessageContext(t.signal).withStreamId("queue-owner");
    let ends = 0;
    let deliveries = 0;
    const check = (sc: StreamContext<string, string, Error>): void => {
      assert.equal(sc.stream, input);
      assert.equal(sc.stream.config().properties.int("requestBudgetMs"), 1000);
      assert.equal(sc.logger, environment.log());
    };
    class Queued extends ServiceStream {
      async consume(context: MessageContext): Promise<void> {
        entered.resolve(undefined);
        await gate.promise;
        assert.equal(context.cancelled(), false, "producer return cancelled queued work");
        deliveries++;
        await result.emit(context, "done");
      }
    }
    input.setConsumer(new Queued(consumerConfig, environment));
    const handler: ScheduleEndpointFunction<{ cancel: () => void }, string, string, Error> = {
      beginRequest(context, sc) {
        check(sc);
        return {
          context: context.withExternalCancellation(child.signal),
          state: {
            cancel: () => {
              child.abort();
            }
          }
        };
      },
      async consumeMessage(context, sc) {
        check(sc);
        await sc.collect(context, "work");
        submitted.resolve(context);
      },
      async endRequest(context, sc, error, state) {
        check(sc);
        assert.equal(error, undefined);
        assert.ok(state);
        ends++;
        await sc.collect(owner, "late-work"); // Cleanup cancels work, not the queued completion.
        state.cancel();
      }
    };
    const consumer = makeCronEndpointConsumer(input, handler);
    await pool.start(owner);
    const invocation = Promise.resolve(consumer.consume(owner, trigger));
    try {
      const work = await submitted.promise;
      await entered.promise;
      assert.equal(ends, 0);
      assert.equal(work.cancelled(), false);
      gate.resolve(undefined);
      await invocation;
      assert.equal(ends, 1);
      assert.equal(work.cancelled(), true);
      assert.equal(owner.cancelled(), false);
    } finally {
      gate.resolve(undefined);
      await invocation;
      await pool.stop(owner);
    }
    assert.equal(deliveries, 2, "EndRequest lost its collector");
  }
);

for (const mode of ["begin", "consume", "cancel", "deadline"] as const) {
  await test(`Schedule finalizes once after ${mode} failure`, async (t) => {
    const { input, result } = fixture();
    const cause = new Error(mode);
    const cancellation = new AbortController();
    const parent = new MessageContext(t.signal).withStreamId(mode);
    let consumes = 0;
    let ends = 0;
    const consumer = makeCronEndpointConsumer(input, {
      beginRequest(context) {
        if (mode === "begin") throw cause;
        return {
          context:
            mode === "deadline"
              ? context.bounded(0)
              : context.withExternalCancellation(cancellation.signal),
          state: 42
        };
      },
      consumeMessage() {
        consumes++;
        if (mode === "consume") throw cause;
        cancellation.abort(cause);
      },
      endRequest(_context, _sc, error, state) {
        ends++;
        assert.ok(error);
        assert.equal(state, mode === "begin" ? undefined : 42);
        if (mode !== "deadline") assert.equal(error, cause);
      }
    });
    await assert.rejects(Promise.resolve(consumer.consume(parent, trigger)));
    assert.equal(ends, mode === "begin" ? 0 : 1);
    assert.equal(consumes, mode === "begin" || mode === "deadline" ? 0 : 1);
    assert.equal(parent.cancelled(), false);
    await result.emit(parent, "late-result");
    assert.equal(ends, mode === "begin" ? 0 : 1);
  });
}

await test(
  "one-way Schedule End is submission, not queued graph completion",
  { timeout: 5000 },
  async (t) => {
    const { input, environment, pool } = fixture(false, true, false);
    const gate = Promise.withResolvers<undefined>();
    const entered = Promise.withResolvers<undefined>();
    const context = new MessageContext(t.signal).withStreamId("one-way");
    let processed = false;
    let ended = false;
    class Queued extends ServiceStream {
      async consume(work: MessageContext): Promise<void> {
        entered.resolve(undefined);
        await gate.promise;
        assert.equal(work.cancelled(), false);
        processed = true;
      }
    }
    input.setConsumer(new Queued(consumerConfig, environment));
    const consumer = makeCronEndpointConsumer(input, {
      beginRequest: (work) => ({ context: work, state: undefined }),
      consumeMessage: (work, sc) => sc.collect(work, "queued"),
      endRequest: () => {
        ended = true;
      }
    });
    await pool.start(context);
    try {
      await consumer.consume(context, trigger);
      await entered.promise;
      assert.equal(ended, true);
      assert.equal(processed, false);
    } finally {
      gate.resolve(undefined);
      await pool.stop(context);
    }
    assert.equal(processed, true);
  }
);

await test("Schedule cancels its correlated wait without waiting for a late result", async (t) => {
  const { input, result } = fixture();
  const controller = new AbortController();
  const submitted = Promise.withResolvers<MessageContext>();
  const cause = new Error("owner stopped");
  let ends = 0;
  const consumer = makeCronEndpointConsumer(input, {
    beginRequest: (context) => ({ context, state: 42 }),
    consumeMessage: (context) => {
      submitted.resolve(context);
    },
    endRequest(_context, _sc, error, state) {
      assert.equal(error, cause);
      assert.equal(state, 42);
      ends++;
    }
  });
  const parent = new MessageContext(t.signal)
    .withExternalCancellation(controller.signal)
    .withStreamId("wait-cancel");
  const invocation = Promise.resolve(consumer.consume(parent, trigger));
  const rejected = assert.rejects(invocation, (error) => error === cause);
  const work = await submitted.promise;
  assert.equal(ends, 0);
  controller.abort(cause);
  await rejected;
  await result.emit(work, "late-result");
  assert.equal(ends, 1);
});

await test("Schedule preserves execution and cleanup failures together", async (t) => {
  const { input } = fixture();
  const cause = new Error("execution");
  const cleanup = new Error("cleanup");
  const consumer = makeCronEndpointConsumer(input, {
    beginRequest: (context) => ({ context, state: undefined }),
    consumeMessage: () => {
      throw cause;
    },
    endRequest: () => {
      throw cleanup;
    }
  });
  await assert.rejects(
    Promise.resolve(
      consumer.consume(new MessageContext(t.signal).withStreamId("failure"), trigger)
    ),
    (error) =>
      error instanceof AggregateError && error.cause === cause && error.errors[1] === cleanup
  );
});

await test("Schedule keeps a delivered result when its producer then cancels its context", async (t) => {
  const { input, result, environment } = fixture();
  const cancellation = new AbortController();
  let ends = 0;
  class Immediate extends ServiceStream {
    async consume(context: MessageContext): Promise<void> {
      await result.emit(context, "done");
      cancellation.abort(new Error("producer cleanup"));
    }
  }
  input.setConsumer(new Immediate(consumerConfig, environment));
  const consumer = makeCronEndpointConsumer(input, {
    beginRequest: (context) => ({
      context: context.withExternalCancellation(cancellation.signal),
      state: undefined
    }),
    consumeMessage: (context, sc) => sc.collect(context, "work"),
    endRequest(_context, _sc, error) {
      assert.equal(error, undefined);
      ends++;
    }
  });
  await consumer.consume(new MessageContext(t.signal).withStreamId("delivered"), trigger);
  assert.equal(ends, 1);
});

await test("Temporal Schedule uses the handler lifecycle and actual result", async (t) => {
  const { input, result } = fixture(true);
  const submitted = Promise.withResolvers<MessageContext>();
  let ends = 0;
  const consumer = makeTemporalScheduleEndpointConsumer(input, {
    beginRequest(context, sc) {
      assert.equal(sc.stream, input);
      return { context, state: 42 };
    },
    consumeMessage(context, sc, state, value) {
      assert.equal(state, 42);
      assert.equal(sc.stream, input);
      assert.equal(value.backend, ScheduleBackend.Temporal);
      submitted.resolve(context);
    },
    endRequest(_context, sc, error, state) {
      assert.equal(sc.stream, input);
      assert.equal(state, 42);
      assert.equal(error, undefined);
      ends++;
    }
  }) as unknown as {
    activate(envelope: EndpointEnvelope, parent: MessageContext): Promise<EndpointResult>;
  };
  const envelope: EndpointEnvelope = {
    version: 1,
    endpointId: 100,
    streamId: "temporal",
    messageId: "temporal",
    priority: 0,
    deadlineUnixMillis: 0,
    scheduled: true,
    scheduleId: "schedule",
    scheduledAtUnixMillis: Date.parse(trigger.scheduledAt),
    firedAtUnixMillis: Date.parse(trigger.firedAt),
    payload: new Uint8Array()
  };
  const invocation = consumer.activate(envelope, new MessageContext(t.signal));
  const context = await submitted.promise;
  assert.equal(ends, 0);
  await result.emit(context, "done");
  await invocation;
  assert.equal(ends, 1);
});
