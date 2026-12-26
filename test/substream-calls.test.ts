import { Properties } from "@gorundebug/tsservicelib/runtime/config";
import assert from "node:assert/strict";
import { test } from "node:test";

import {
  ConsumedStream,
  configListenerEnvironment,
  int32SerdeType,
  runtimeToCanonicalConfig,
  type CustomEndpointConfig,
  type DataConnectorConfig,
  type DataSource,
  type StreamConfig
} from "@gorundebug/tsservicelib/runtime";

import { makeTestEnvironment } from "./support/environment.js";

function config(id: number, name: string, type: StreamConfig["type"], source = 0): StreamConfig {
  return {
    id,
    name,
    type,
    pipeline: "main",
    idService: 1,
    idSource: source,
    idSources: [],
    xPos: 0,
    yPos: 0,
    properties: new Properties()
  };
}

const orders = { ...config(1, "Orders", "Input"), idEndpoint: 40 };
const decide = config(2, "Decide", "Map", 1);
const search = config(3, "Search", "SubStream", 4);
const searchStep = config(4, "Search Step", "Process", 3);
const price = config(5, "Price", "SubStream", 6);
const priceStep = config(6, "Price Step", "Map", 5);
const recover = config(7, "Recover", "Map", -4);
const streams = [orders, decide, search, searchStep, price, priceStep, recover];

const connector: DataConnectorConfig = {
  id: 50,
  name: "Local",
  type: 4,
  implementation: "custom",
  properties: new Properties()
};
const endpoint: CustomEndpointConfig = {
  enabled: true,
  id: 40,
  name: "Create Order",
  idDataConnector: 50,
  properties: new Properties()
};

function graph() {
  const environment = makeTestEnvironment(streams, {
    dataConnectors: [connector],
    endpoints: [endpoint]
  });
  environment.addDataSource({
    id: connector.id,
    config: () => connector,
    endpoints: () => [{ id: endpoint.id, config: () => endpoint }]
  } as unknown as DataSource);
  for (const stream of streams) {
    environment.registerStream(
      new ConsumedStream(stream, environment, environment.serde(int32SerdeType))
    );
  }
  return {
    environment,
    call: (caller: StreamConfig, entry: StreamConfig): void => {
      configListenerEnvironment(environment, {
        kind: "stream",
        id: caller.id,
        name: caller.name,
        initialGeneration: 0
      }).registerSubStreamCall({ config: () => entry });
    },
    finish: (): void => {
      environment.subStreamCalls().finish(streams, environment.runtimeStreamIds());
    }
  };
}

await test("calls are attributed to streams and exported", () => {
  const { environment, call, finish } = graph();
  call(decide, search);
  call(searchStep, price);
  configListenerEnvironment(
    environment,
    { kind: "endpoint", id: 40, name: "Create Order", initialGeneration: 0 },
    orders
  ).registerSubStreamCall({ config: () => search });
  finish();
  assert.deepEqual(environment.subStreamCalls().entriesOf(orders.id), [search.id]);
  const exported = runtimeToCanonicalConfig(environment);
  const calls = (id: number): unknown =>
    (
      [...exported.streams, ...exported.endpoints].find((node) => node.id === id) as {
        idCalls?: unknown;
      }
    ).idCalls;
  assert.deepEqual(calls(decide.id), [search.id]);
  assert.deepEqual(calls(searchStep.id), [price.id]);
  assert.equal(calls(orders.id), undefined, "the call belongs to the endpoint");
  assert.deepEqual(calls(endpoint.id), [search.id]);
});

const mistakes: [string, [StreamConfig, StreamConfig][], RegExp][] = [
  [
    "twice",
    [
      [decide, search],
      [decide, search]
    ],
    /"Decide" registers the call of SubStream "Search" twice/u
  ],
  ["not an entry", [[decide, searchStep]], /"Search Step", which is not a SubStream/u],
  [
    "foreign entry",
    [[decide, config(90, "Other", "SubStream")]],
    /"Other", which is not a SubStream/u
  ],
  [
    "foreign caller",
    [[config(91, "Ghost", "Map"), search]],
    /"Ghost" that calls SubStream "Search" is not in the graph/u
  ],
  ["itself", [[searchStep, search]], /cycle: Search -> Search/u],
  [
    "two entries",
    [
      [searchStep, price],
      [priceStep, search]
    ],
    /cycle: Price -> Search -> Price/u
  ],
  ["an error output", [[recover, search]], /cycle: Search -> Search/u]
];
for (const [name, calls, message] of mistakes) {
  await test(`mistake stops the startup: ${name}`, () => {
    const { call, finish } = graph();
    for (const [caller, entry] of calls) call(caller, entry);
    assert.throws(finish, message);
  });
}

await test("the service environment has no calling stream", () => {
  const { environment, finish } = graph();
  environment.registerSubStreamCall({ config: () => search });
  assert.throws(finish, /function maker/u);
});

await test("registration after the graph is built is an error", () => {
  const { call, finish } = graph();
  finish();
  assert.throws(() => {
    call(decide, search);
  }, /after the graph was built/u);
});
