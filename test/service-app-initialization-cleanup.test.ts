import assert from "node:assert/strict";
import { test } from "node:test";

import {
  MessageContext,
  NoopMetricsEngine,
  NoopTracingEngine,
  ServiceApp,
  noopLogger
} from "@gorundebug/tsservicelib/runtime";
import { makeTestEnvironmentWithStore } from "./support/environment.js";

for (const failing of [false, true]) {
  await test(`stop before start releases constructed telemetry, failing=${String(failing)}`, async () => {
    const owner = new MessageContext();
    const calls: string[] = [];
    const failure = new Error("metrics cleanup failed");
    const metrics = new NoopMetricsEngine();
    const tracing = new NoopTracingEngine();
    metrics.shutdown = (context): Promise<void> => {
      assert.equal(context, owner);
      calls.push("metrics");
      return failing ? Promise.reject(failure) : Promise.resolve();
    };
    tracing.shutdown = (context): Promise<void> => {
      assert.equal(context, owner);
      calls.push("tracing");
      return Promise.resolve();
    };
    const { store } = makeTestEnvironmentWithStore([]);
    const app = new ServiceApp(store, 1, {
      metricsEngine: metrics,
      tracingEngine: tracing,
      logsEngine: {
        defaultLogger: () => noopLogger,
        shutdown(context): Promise<void> {
          assert.equal(context, owner);
          calls.push("logs");
          return Promise.resolve();
        }
      }
    });
    const results = await Promise.allSettled([app.stop(owner), app.stop(owner)]);
    assert.deepEqual(calls.toSorted(), ["logs", "metrics", "tracing"]);
    assert.equal(app.runtime().state(), "stopped");
    for (const result of results) {
      assert.equal(result.status, failing ? "rejected" : "fulfilled");
      if (result.status === "rejected") assert.equal(result.reason, failure);
    }
    if (!failing) {
      await app.stop(owner);
      assert.equal(calls.length, 3);
    }
  });
}
