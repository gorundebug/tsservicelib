import { serializeConfigSnapshot } from "@gorundebug/tsservicelib/runtime/config";
/** Explicit native check, NOT part of the default node:test suite.
 * node dist-test/test/native-schedule-workflow.js 127.0.0.1:PORT
 * The caller owns the isolated, disposable Temporal dev server.
 */
import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { resolve } from "node:path";
import { Client, Connection, WorkflowFailedError } from "@temporalio/client";
import { CancelledFailure } from "@temporalio/common";
import { setTimeout as pause } from "node:timers/promises";
import { NativeConnection, Worker, bundleWorkflowCode } from "@temporalio/worker";
import {
  temporalWorkflowInterceptorModules,
  type EndpointWorkflowRequest
} from "@gorundebug/tsservicelib/datasource/temporal";
import { makeDefaultSerdeRegistry, stringSerdeType } from "@gorundebug/tsservicelib/runtime/graph";
import { nativeScheduleConfig } from "./fixtures/native-schedule-config.js";

const address = process.argv[2];
assert.ok(
  address && /^127\.0\.0\.1:[0-9]+$/u.test(address),
  "explicit local Temporal address required"
);
const workflowBundle = await bundleWorkflowCode({
  workflowsPath: resolve("dist-test/test/fixtures/native-schedule-workflow.js"),
  workflowInterceptorModules: temporalWorkflowInterceptorModules()
});
const connection = await Connection.connect({ address });
let native: NativeConnection | undefined;
try {
  native = await NativeConnection.connect({ address });
  const queue = `sdk-native-schedule-${randomUUID()}`;
  const client = new Client({ connection });
  const worker = await Worker.create({ connection: native, taskQueue: queue, workflowBundle });
  await worker.runUntil(async () => {
    for (const mode of ["scheduled", "continuation", "deadline", "cancelled"] as const) {
      const request: EndpointWorkflowRequest = {
        executionType: "Workflow",
        runtimeConfig: serializeConfigSnapshot(nativeScheduleConfig()),
        telemetry: { noopMetrics: true, noopTracing: true },
        activityType: "unused",
        activityStartToCloseTimeout: 1000,
        activityHeartbeatTimeout: 0,
        maximumAttempts: 1,
        priority: 1,
        envelope: {
          version: 1,
          endpointId: 100,
          messageId: "",
          streamId: "",
          priority: 1,
          deadlineUnixMillis: mode === "deadline" ? 1 : 0,
          scheduled: mode !== "continuation",
          scheduleId: "native-schedule",
          scheduledAtUnixMillis: Date.now(),
          firedAtUnixMillis: Date.now(),
          payload: Array.from(
            makeDefaultSerdeRegistry().require(stringSerdeType).serialize("resume")
          )
        }
      };
      const workflowId = `${queue}-${mode}`;
      const handle = await client.workflow.start("nativeScheduleWorkflow", {
        taskQueue: queue,
        workflowId,
        args: [request, mode],
        workflowExecutionTimeout: "30 seconds"
      });
      if (mode === "cancelled") {
        const deadline = Date.now() + 10_000;
        while (
          !(await handle.fetchHistory()).events?.some((event) => event.timerStartedEventAttributes)
        ) {
          assert.ok(Date.now() < deadline, "native computation did not start");
          await pause(20);
        }
        await handle.cancel();
        await assert.rejects(
          handle.result(),
          (error) => error instanceof WorkflowFailedError && error.cause instanceof CancelledFailure
        );
      } else {
        assert.equal(
          await handle.result(),
          mode === "deadline" ? "deadline" : `${mode === "scheduled" ? "work" : "resume"}:done`
        );
      }
      const history = await handle.fetchHistory();
      if (mode !== "deadline")
        assert.ok(history.events?.some((event) => event.timerStartedEventAttributes));
      await Worker.runReplayHistory({ workflowBundle }, history, workflowId);
      process.stdout.write(`${mode}: native execution and replay passed\n`);
    }
  });
} finally {
  await native?.close();
  await connection.close();
}
