import assert from "node:assert/strict";
import test from "node:test";
import { Properties, PropertyError } from "@gorundebug/tsservicelib/runtime/config";

await test("arbitrary typed properties preserve nested values and nanosecond durations", () => {
  const raw = {
    large: (1n << 64n) - 1n,
    custom: { sequence: [true, null, 3, "hello"], delay: "250us" },
    millis: 0.125
  };
  const properties = new Properties(raw);
  raw.large = 1n;
  assert.equal(properties.uint64("large"), (1n << 64n) - 1n);
  assert.equal(properties.int("missing"), undefined);
  const nested = properties.object("custom");
  assert.ok(nested);
  assert.equal(nested.duration("delay"), 250000n);
  assert.equal(properties.duration("millis"), 125000n);
  const sequence = nested.array("sequence");
  assert.ok(sequence);
  const [first, second, , fourth] = sequence;
  assert.ok(first);
  assert.ok(second);
  assert.ok(fourth);
  assert.equal(first.bool(), true);
  assert.equal(second.isNull(), true);
  assert.throws(() => fourth.int(), /custom.sequence\[3\]/);
});
await test("wrong types, nulls and overflow cannot masquerade as absent keys", () => {
  const p = new Properties({
    null: null,
    fraction: 1.5,
    negative: -1,
    quoted: "12",
    overflow: 256,
    tooFine: "0.1ns"
  });
  assert.equal(p.has("null"), true);
  assert.equal(p.isNull("null"), true);
  for (const read of [
    () => p.int("null"),
    () => p.int("fraction"),
    () => p.uint("negative"),
    () => p.int("quoted"),
    () => p.uint8("overflow"),
    () => p.duration("tooFine")
  ])
    assert.throws(read, PropertyError);
});

await test("configuration properties survive the JSON boundary used by Workflow history", async () => {
  const { serializeConfigSnapshot, deserializeConfigSnapshot } =
    await import("@gorundebug/tsservicelib/runtime/config");
  const properties = new Properties({ large: (1n << 64n) - 1n, nested: { delay: "100ns" } });
  const wire = serializeConfigSnapshot({
    services: [],
    streams: [],
    dataConnectors: [],
    endpoints: [],
    links: [],
    modules: [],
    types: [],
    pools: [{ name: "workers", executorsCount: 1, queueCapacity: 0, properties }],
    properties
  });
  const decoded = deserializeConfigSnapshot(JSON.parse(JSON.stringify(wire)) as typeof wire);
  assert.equal(decoded.properties.uint64("large"), (1n << 64n) - 1n);
  const [pool] = decoded.pools;
  assert.ok(pool);
  const nested = pool.properties.object("nested");
  assert.ok(nested);
  assert.equal(nested.duration("delay"), 100n);
});
