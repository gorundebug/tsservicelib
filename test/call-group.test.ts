import assert from "node:assert/strict";
import { test } from "node:test";
import { makeCallGroupStream, makeGroupCall, makeOrderedGroupCall, makeSubStream, makeMapStream, type GroupCall, type MapFunction } from "@gorundebug/tsservicelib/operators";
import { CallGroupStoppedError, CallNotFinishedError, CallNotStartedError, CallResult, ContextDeadlineExceededError, MessageContext, Properties, type CallGroupStreamConfig, type SubStreamConfig, type MapStreamConfig } from "@gorundebug/tsservicelib/runtime";
import { makeTestEnvironment } from "./support/environment.js";

class Results {
  first = new CallResult<number>();
  second = new CallResult<number>();
}

const common = { properties: new Properties(), pipeline: "main", idService: 1, idSources: [], xPos: 0, yPos: 0, valueType: "int32" };
const entry = (id: number, idSource: number): SubStreamConfig => ({ ...common, id, idSource, name: `Sub${String(id)}`, type: "SubStream" });
const body = (id: number, idSource: number): MapStreamConfig => ({ ...common, id, idSource, name: `Map${String(id)}`, type: "Map" });
const echo: MapFunction<number, number> = { map(context, _stream, value, out) { return out.out(context, value); } };

function fixture(mode: "Parallel" | "Sequential", timeout: number, stopEarly: boolean, second: MapFunction<number, number>,
  request?: (ctx: MessageContext, value: number, results: Results) => number | Promise<number>) {
  const cfg: CallGroupStreamConfig = { ...common, id: 6, idSource: 5, name: "Group", type: "CallGroup", callMode: mode, timeout, stopEarly };
  const environment = makeTestEnvironment([entry(1, 2), body(2, 1), entry(3, 4), body(4, 3), entry(5, 6), cfg]);
  const a = makeSubStream<number, number>(entry(1, 2), environment);
  a.setSource(makeMapStream(body(2, 1), a, echo));
  const b = makeSubStream<number, number>(entry(3, 4), environment);
  b.setSource(makeMapStream(body(4, 3), b, second));
  const root = makeSubStream<number, number>(entry(5, 6), environment);
  const outcomes = new Map<number, Results>();
  const firstCall = makeGroupCall<number, Results, number, number>(a, (_ctx, value) => value, result => result.first);
  const secondCall: GroupCall<number, Results> = request && mode === "Sequential"
    ? makeOrderedGroupCall(b, request, result => result.second)
    : makeGroupCall(b, (ctx, value) => request ? request(ctx, value, new Results()) : value, result => result.second);
  const group = makeCallGroupStream<number, Results, number>(cfg, root, {
    done(_ctx, _value, results: Results) { return results.first.ok(); },
    results(ctx, value, results: Results, out) {
      assert.equal(ctx.deadline(), undefined);
      outcomes.set(value, results);
      return out.out(ctx, value);
    }
  }, () => new Results(), firstCall, secondCall);
  root.setSource(group);
  return { environment, group, async invoke(value: number) {
    await root.consume(new MessageContext(), value, { out: (_ctx, result) => { assert.equal(result, value); return true; } });
    const result = outcomes.get(value);
    assert(result);
    return result;
  } };
}

await test("CallGroup ordered calls see earlier outcomes and register edges", async () => {
  const f = fixture("Sequential", 1000, false, echo, (_ctx, value, results) => {
    assert(results.second.err instanceof CallNotFinishedError);
    assert(results.first.value !== undefined);
    return value + results.first.value;
  });
  const result = await f.invoke(5);
  assert(result.first.ok());
  assert.equal(result.second.value, 10);
  f.environment.validateRuntimeTopology();
  assert.deepEqual(f.environment.subStreamCalls().entriesOf(6), [1, 3]);
});

await test("CallGroup keeps results separate and drops later results", async () => {
  const f = fixture("Parallel", 1000, false, { async map(ctx, _stream, value, out) {
    await Promise.resolve();
    await out.out(ctx, value * 2);
    await out.out(ctx, -1);
  } });
  for (const [value, result] of (await Promise.all(Array.from({ length: 20 }, (_, i) => f.invoke(i)))).entries()) {
    assert.equal(result.first.value, value);
    assert.equal(result.second.value, value * 2);
  }
});

for (const stopEarly of [false, true]) {
  await test(`CallGroup cancellation during request (${String(stopEarly)})`, async () => {
    const keepAlive = setTimeout(() => undefined, 2000);
    try {
      const f = fixture("Parallel", 30, stopEarly, { map() { assert.fail("cancelled call started"); } }, async (ctx, value) => {
        if (!ctx.signal().aborted) await new Promise<void>(resolve => { ctx.signal().addEventListener("abort", () => { resolve(); }, { once: true }); });
        return value;
      });
      const result = await f.invoke(7);
      assert(result.first.ok());
      assert(result.second.err instanceof CallNotStartedError);
      assert(result.second.err.cause instanceof (stopEarly ? CallGroupStoppedError : ContextDeadlineExceededError));
    } finally { clearTimeout(keepAlive); }
  });
}

for (const mode of ["Parallel", "Sequential"] as const) {
  for (const stopEarly of [false, true]) {
    await test(`CallGroup running call reports why the group ended (${mode}, ${String(stopEarly)})`, async () => {
      const keepAlive = setTimeout(() => undefined, 2000);
      try {
        const f = fixture(mode, 50, stopEarly, { async map() { await new Promise(resolve => setTimeout(resolve, 10)); } });
        const result = await f.invoke(7);
        assert(result.first.ok());
        const expected = !stopEarly ? ContextDeadlineExceededError : mode === "Parallel" ? CallGroupStoppedError : CallNotStartedError;
        assert(result.second.err instanceof expected, String(result.second.err));
      } finally { clearTimeout(keepAlive); }
    });
  }
  await test(`CallGroup request error fails only its call (${mode})`, async () => {
    const refused = new Error("no such shop");
    const f = fixture(mode, 1000, false, echo, () => { throw refused; });
    const result = await f.invoke(3);
    assert(result.first.ok());
    assert.equal(result.second.err, refused);
  });
}
