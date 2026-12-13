import { deserializeConfigSnapshot } from "@gorundebug/tsservicelib/datasource/temporal/workflow";
import { Properties } from "@gorundebug/tsservicelib/runtime/config";
import { ApplicationFailure, isCancellation, sleep } from "@temporalio/workflow";
import {
  executeTemporalScheduleWorkflowEndpoint,
  TemporalWorkflowEnvironment,
  type EndpointWorkflowRequest
} from "@gorundebug/tsservicelib/datasource/temporal/workflow";
import { InputStream, makeMapStream } from "@gorundebug/tsservicelib/operators";
import {
  ContextDeadlineExceededError,
  makeDefaultSerdeRegistry,
  requireInputStreamConfig,
  requireMapStreamConfig,
  stringSerdeType,
  type ScheduleEndpointFunction,
  type StreamContext
} from "@gorundebug/tsservicelib/runtime/graph";

function check(value: unknown, message: string): asserts value {
  if (!value) throw new Error(message);
}

/** Real isolate fixture. No Node built-ins, mocked Workflow APIs or saved SC. */
export async function nativeScheduleWorkflow(
  request: EndpointWorkflowRequest,
  mode: "scheduled" | "continuation" | "deadline" | "cancelled"
): Promise<string> {
  try {
    const environment = new TemporalWorkflowEnvironment(
      deserializeConfigSnapshot(request.runtimeConfig),
      1,
      makeDefaultSerdeRegistry(),
      request.telemetry
    );
    const inputConfig = requireInputStreamConfig(environment.runtimeConfig().streamById(1));
    const queuedConfig = environment.runtimeConfig().streamById(2);
    const resultConfig = environment.runtimeConfig().streamById(3);
    check(queuedConfig && resultConfig, "missing native graph configuration");
    const serde = environment.serde(stringSerdeType);
    const input = new InputStream(inputConfig, environment, serde, serde);
    let begins = 0;
    let consumes = 0;
    let ends = 0;
    let delivered = 0;
    let computed = false;
    const queued = makeMapStream<string, string>(requireMapStreamConfig(queuedConfig), input, {
      async map(context, _stream, value, out) {
        await sleep(mode === "cancelled" ? 60_000 : 10);
        check(!context.cancelled(), "producer return cancelled queued work");
        check(ends === 0, "EndRequest preceded queued computation");
        delivered++;
        computed = true;
        await out.out(context, `${value}:done`);
      }
    });
    const result = makeMapStream<string, string>(requireMapStreamConfig(resultConfig), queued, {
      map(context, _stream, value, out) {
        return out.out(context, value);
      }
    });
    input.setSource(result);
    const metadata = (sc: StreamContext<string, string, string>): void => {
      check(sc.stream === input, "callback lost actual graph input");
      check(inputConfig.properties.int("requestBudgetMs") === 1000, "lost Properties");
      check(sc.logger === environment.log(), "callback lost logger");
    };
    const handler: ScheduleEndpointFunction<number, string, string, string> = {
      beginRequest(context, sc) {
        metadata(sc);
        begins++;
        return { context, state: 42 };
      },
      async consumeMessage(context, sc, state, trigger) {
        metadata(sc);
        check(state === 42 && trigger.backend === "temporal", "invalid request/trigger");
        consumes++;
        await sc.collect(context, "work");
      },
      async endRequest(context, sc, error, state) {
        metadata(sc);
        check(state === 42, "EndRequest lost state");
        check(
          mode === "deadline" || mode === "cancelled" ? error !== undefined : error === undefined,
          "wrong error"
        );
        if (mode !== "deadline" && mode !== "cancelled")
          check(computed, "EndRequest did not await actual result");
        ends++;
        await sc.collect(context, "late-work");
      }
    };
    let payload: readonly number[] = [];
    try {
      payload = (
        await executeTemporalScheduleWorkflowEndpoint({
          request,
          environment,
          stream: input,
          handler
        })
      ).payload;
      check(mode !== "deadline", "expired request succeeded");
    } catch (error: unknown) {
      if (mode === "cancelled" && isCancellation(error)) {
        check(begins === 1 && consumes === 1 && ends === 1, "cancellation lost lifecycle cleanup");
        check(delivered === 0, "cancelled native work delivered a result");
        throw error;
      }
      if (mode !== "deadline" || !(error instanceof ContextDeadlineExceededError)) throw error;
    }
    check(begins === 1 && ends === 1, "lifecycle did not execute exactly once");
    check(consumes === (mode === "scheduled" ? 1 : 0), "continuation consumed a new trigger");
    check(delivered === (mode === "deadline" ? 0 : 1), "late emission was admitted");
    return mode === "deadline" ? "deadline" : serde.deserialize(Uint8Array.from(payload));
  } catch (error: unknown) {
    if (mode === "cancelled" && isCancellation(error)) throw error;
    throw ApplicationFailure.nonRetryable(error instanceof Error ? error.message : String(error));
  }
}
