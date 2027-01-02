import assert from "node:assert/strict";
import test from "node:test";

import type { EndpointHandler as GrpcSink } from "@gorundebug/tsservicelib/datasink/grpc";
import * as testgrpcsink from "@gorundebug/tsservicelib/datasink/grpc/testgrpcsink";
import type { EndpointHandler as HttpSink } from "@gorundebug/tsservicelib/datasink/http";
import { send } from "@gorundebug/tsservicelib/datasink/http/testhttpsink";
import type { EndpointHandler as GrpcSource } from "@gorundebug/tsservicelib/datasource/grpc";
import * as testgrpcsource from "@gorundebug/tsservicelib/datasource/grpc/testgrpcsource";
import {
  writeJsonResponse,
  type EndpointHandler as HttpSource
} from "@gorundebug/tsservicelib/datasource/http";
import { serve } from "@gorundebug/tsservicelib/datasource/http/testhttpsource";
import { whenIndex } from "@gorundebug/tsservicelib/operators";
import type { RuntimeConfig } from "@gorundebug/tsservicelib/runtime/config";
import {
  ContextDeadlineExceededError,
  MessageContext,
  TransactionDecision
} from "@gorundebug/tsservicelib/runtime";
import {
  TestEnvironment,
  TestSubStream,
  TestTransaction,
  testBranch
} from "@gorundebug/tsservicelib/runtime/teststreams";

const doubled = (_context: MessageContext, value: number): readonly number[] => [value * 2];
const nothing = (): readonly number[] => [];

function httpSource(
  options: { late?: boolean; messageId?: string } = {}
): HttpSource<undefined, unknown, unknown, number, number, string> {
  return {
    beginRequest(context, _stream, data) {
      if (data.request.headers["x-refused"] !== undefined) {
        writeJsonResponse(data.response, 403, { error: "refused" });
        throw new Error("refused");
      }
      return { context, state: undefined };
    },
    async consumeMessage(context, stream, _state, data, result) {
      assert.notEqual(context.streamId(), undefined);
      let body = "";
      for await (const chunk of data.request) body += String(chunk);
      const { value } = JSON.parse(body) as { value: number };
      if (value < 0) {
        await stream.errorCollect(context, "negative");
        throw new Error("negative");
      }
      const register = (): void => {
        result.setResultCallback("one", (_context, _stream, _handlerState, answer, output) => {
          writeJsonResponse(output.response, 200, { result: answer });
          result.done();
          return true;
        });
      };
      if (options.late !== true) register();
      await stream.collect(context, value);
      if (options.late === true) register();
    },
    getMessageId: () => options.messageId ?? "one",
    endRequest(_context, _stream, error, _state, data) {
      if (error instanceof ContextDeadlineExceededError) {
        writeJsonResponse(data.response, 504, { error: "timeout" });
      } else if (error !== undefined) {
        writeJsonResponse(data.response, 400, { error: error.message });
      }
    }
  };
}

const post = (value: number, headers: Record<string, string> = {}) => ({
  method: "POST",
  path: "/",
  headers,
  body: { value }
});

void test("the HTTP source helper serves a request like the runtime", async () => {
  const got = await serve(httpSource(), post(2), doubled);
  assert.equal(got.error, undefined);
  assert.deepEqual(got.collected, [2]);
  assert.equal(got.response?.status, 200);
  assert.deepEqual(JSON.parse(got.response.body), { result: 4 });

  for (const [handler, graph, unknown] of [
    [httpSource(), nothing, []],
    [httpSource({ late: true }), doubled, ["one"]],
    [httpSource({ messageId: "other" }), doubled, ["other"]]
  ] as const) {
    const late = await serve(handler, post(2), graph);
    assert.ok(late.error instanceof ContextDeadlineExceededError);
    assert.equal(late.response?.status, 504);
    assert.deepEqual(late.unknownMessageIds, unknown);
  }

  assert.equal(
    (await serve(httpSource(), post(2, { "x-refused": "1" }), doubled)).response?.status,
    403
  );
  const negative = await serve(httpSource(), post(-1), doubled);
  assert.equal(negative.response?.status, 400);
  assert.deepEqual(negative.errors, ["negative"]);

  const silent = { ...httpSource(), endRequest: () => undefined };
  assert.equal((await serve(silent, post(2), nothing)).response, undefined);
});

const grpcSource = (
  callDone: boolean
): GrpcSource<number[], number, string, number, number, string> => ({
  beginRequest: (context) => ({ context, state: [] }),
  async consumeMessage(context, stream, state, request, result, sender) {
    result.setResultCallback(
      String(request * 2),
      async (answerContext, _stream, _state, value, output) => {
        await output.send(answerContext, `r${String(value)}`);
        return true;
      }
    );
    void sender;
    state.push(request);
    await stream.collect(context, request);
    if (callDone) result.done();
  },
  getMessageId: (_context, _stream, _state, value) => String(value),
  eof(_context, _stream, state) {
    state.push(0);
  },
  endRequest(_context, _stream, error, state) {
    if (error !== undefined) throw error;
    assert.equal(state.at(-1), 0);
  }
});

void test("the gRPC source helper runs every mode", async () => {
  const unary = await testgrpcsource.unary(grpcSource(false), 2, doubled);
  assert.equal(unary.error, undefined);
  assert.deepEqual([unary.collected, unary.responses], [[2], ["r4"]]);
  const client = await testgrpcsource.clientStreaming(grpcSource(false), [2], doubled);
  assert.deepEqual([client.error, client.responses], [undefined, ["r4"]]);
  const server = await testgrpcsource.serverStreaming(grpcSource(true), 2, doubled);
  assert.deepEqual([server.error, server.responses], [undefined, ["r4"]]);
  const bidi = await testgrpcsource.bidiStreaming(grpcSource(true), [2], doubled);
  assert.deepEqual([bidi.error, bidi.responses], [undefined, ["r4"]]);

  const silent = await testgrpcsource.unary(grpcSource(true), 2, nothing);
  assert.ok(silent.error instanceof ContextDeadlineExceededError);
  assert.deepEqual(silent.responses, []);
  const oneWay = await testgrpcsource.unary(grpcSource(false), 2, undefined);
  assert.deepEqual([oneWay.error, oneWay.responses], [undefined, []]);
});

const httpSink: HttpSink<undefined, unknown, unknown, number, number, string> = {
  beginRequest: (context) => ({ context, state: undefined }),
  consumeMessage(context, stream, _state, value, requester) {
    const url = `https://prices.example${stream.endpointConfig.path}?id=1`;
    requester
      .newRequest(context, "PUT", url, JSON.stringify({ value }))
      .headers.set("content-type", "application/json");
  },
  async handleResponse(context, stream, _state, response) {
    if (response.statusCode !== 200) throw new Error(`status ${String(response.statusCode)}`);
    const body = JSON.parse(new TextDecoder().decode(await response.read())) as number;
    await stream.collect(context, body);
  },
  async endRequest(context, stream, error) {
    if (error !== undefined) await stream.errorCollect(context, error.message);
  }
};

void test("the HTTP sink helper sends the request of the handler", async () => {
  const target = { endpoint: { path: "/items" } };
  const got = await send(httpSink, target, 7, (request) => ({
    headers: { "content-type": "application/json" },
    body: String((JSON.parse(request.body) as { value: number }).value + 1)
  }));
  assert.equal(got.error, undefined);
  assert.equal(got.request?.method, "PUT");
  assert.equal(got.request.url, "https://prices.example/items?id=1");
  assert.equal(got.request.headers["content-type"], "application/json");
  assert.deepEqual(got.collected, [8]);

  const failed = await send(httpSink, target, 7, () => ({ status: 500 }));
  assert.equal(failed.error?.message, "status 500");
  assert.deepEqual(failed.errors, ["status 500"]);
  const unavailable = await send(httpSink, target, 7, undefined);
  assert.match(String(unavailable.error), /unavailable/u);
  assert.equal(unavailable.request, undefined);
});

const grpcSink = (
  callDone: boolean
): GrpcSink<undefined, string, string, number, string, string> => ({
  beginRequest: (context) => ({ context, state: undefined }),
  async consumeMessage(context, _stream, _state, value, sender, result) {
    await sender.send(context, `q${String(value)}`);
    if (callDone) result.done();
  },
  async handleResponse(context, stream, _state, response) {
    await stream.collect(context, response);
  },
  async endRequest(context, stream, error) {
    if (error !== undefined) await stream.errorCollect(context, error.message);
  }
});

void test("the gRPC sink helper runs every mode", async () => {
  const unary = await testgrpcsink.unary(grpcSink(false), 1, (request) => `${request}!`);
  assert.deepEqual([unary.error, unary.requests, unary.collected], [undefined, ["q1"], ["q1!"]]);
  const server = await testgrpcsink.serverStreaming(grpcSink(false), 1, () => ["a", "b"]);
  assert.deepEqual(server.collected, ["a", "b"]);
  const client = await testgrpcsink.clientStreaming(grpcSink(true), [1, 2], (all) => all.join());
  assert.deepEqual(client.collected, ["q1,q2"]);
  const bidi = await testgrpcsink.bidiStreaming(grpcSink(true), [1, 2], (all) => all);
  assert.deepEqual(bidi.collected, ["q1", "q2"]);

  const open = await testgrpcsink.clientStreaming(grpcSink(false), [1], () => "never");
  assert.ok(open.error instanceof ContextDeadlineExceededError);
  const failed = await testgrpcsink.unary(grpcSink(false), 1, () => {
    throw new Error("unavailable");
  });
  assert.deepEqual([failed.errors, failed.collected], [["unavailable"], []]);
});

void test("the stubs of declared calls answer like a graph", async () => {
  const context = new MessageContext();
  const seen: number[] = [];
  const collector = {
    out: (_context: MessageContext, value: number): boolean => {
      seen.push(value);
      return true;
    }
  };
  await new TestSubStream(doubled).consume(context, 3, collector);
  assert.deepEqual(seen, [6]);
  await assert.rejects(
    new TestSubStream(nothing).consume(context, 3, collector),
    ContextDeadlineExceededError
  );

  const transaction = new TestTransaction(doubled);
  await transaction.consume(context, 3, { out: () => TransactionDecision.Commit });
  await assert.rejects(
    transaction.consume(context, 3, { out: () => TransactionDecision.Continue }),
    ContextDeadlineExceededError
  );
  assert.deepEqual(transaction.decisions, [
    TransactionDecision.Commit,
    TransactionDecision.Continue
  ]);
});

void test("the test environment delivers a changed configuration", () => {
  const environment = new TestEnvironment();
  const applied: RuntimeConfig[] = [];
  const answer: { error?: Error } = {};
  environment.registerConfigListener({
    verifyConfig: () => answer.error,
    applyConfig: (config) => applied.push(config)
  });
  const config = {} as RuntimeConfig;
  environment.reload(config);
  assert.deepEqual(applied, [config]);
  answer.error = new Error("invalid");
  assert.throws(() => {
    environment.reload(config);
  }, /invalid/u);
  assert.equal(applied.length, 1);

  environment.log().info(new MessageContext(), "hello");
  assert.equal(environment.logs.entries().length, 1);
  assert.equal(whenIndex([testBranch("a"), testBranch("b")], "b"), 1);
});
