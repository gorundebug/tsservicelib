import { configListenerEnvironment } from "@gorundebug/tsservicelib/runtime";
import { Properties } from "@gorundebug/tsservicelib/runtime/config";
import assert from "node:assert/strict";
import { mkdtemp, rm, writeFile, readFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";

import {
  type CanonicalConfig,
  applyEnvironment,
  Context,
  deepMerge,
  loadRuntimeConfig,
  RuntimeConfig,
  RuntimeConfigLoader,
  RuntimeConfigStore,
  ServiceRuntimeEnvironment
} from "@gorundebug/tsservicelib/runtime";
import { TestLog } from "@gorundebug/tsservicelib/runtime/testlog";
import { TestMetrics } from "@gorundebug/tsservicelib/runtime/testmetrics";

function config(revision: number): CanonicalConfig {
  return {
    services: [
      {
        id: 1,
        name: "Order Service",
        color: "#000000",
        environment: "test",
        grpcHost: "127.0.0.1",
        grpcPort: 9201,
        httpHost: "127.0.0.1",
        httpPort: 9091,
        metricsHandler: "/metrics",
        shutdownTimeout: 1_000,
        statusHandler: "/status",
        startupHandler: "/health/startup",
        readinessHandler: "/health/ready",
        livenessHandler: "/health/live",
        kubernetesWorkloadType: "Deployment",
        properties: new Properties()
      }
    ],
    streams: [],
    dataConnectors: [],
    endpoints: [],
    pools: [],
    links: [],
    modules: [],
    types: [],
    properties: new Properties({ revision })
  };
}

for (const throws of [false, true])
  await test(`verification barrier and recovery (throws=${throws})`, () => {
    const initial = new RuntimeConfig(config(0)),
      next = new RuntimeConfig(config(1));
    const store = new RuntimeConfigStore(initial),
      environment = new ServiceRuntimeEnvironment(store, 1);
    environment.setConfigListenerContext(Context.background());
    const calls: string[] = [];
    let reject = true;
    for (const name of ["first", "last"])
      environment.registerConfigListener({
        verifyConfig(snapshot) {
          assert.equal(snapshot, next);
          assert.equal(store.current(), initial);
          calls.push("verify:" + name);
          if (reject && name === "first") {
            if (throws) throw new Error("bad");
            return new Error("bad");
          }
          return undefined;
        },
        applyConfig(snapshot) {
          assert.equal(snapshot, next);
          assert.equal(store.current(), next);
          calls.push("apply:" + name);
        }
      });
    assert.deepEqual(calls, []);
    assert.throws(() => store.publish(next), /verification rejected/);
    assert.equal(store.current(), initial);
    assert.deepEqual(calls, ["verify:first", "verify:last"]);
    calls.length = 0;
    reject = false;
    store.publish(next);
    assert.deepEqual(calls, ["verify:first", "verify:last", "apply:first", "apply:last"]);
    environment.closeConfigListeners();
    assert.throws(
      () =>
        environment.registerConfigListener({
          verifyConfig: () => undefined,
          applyConfig: () => {}
        }),
      /after service stop/
    );
  });
await test("apply exception propagates through reload", async () => {
  const store = new RuntimeConfigStore(new RuntimeConfig(config(0)));
  const environment = new ServiceRuntimeEnvironment(store, 1);
  environment.setConfigListenerContext(Context.background());
  environment.registerConfigListener({
    verifyConfig: () => undefined,
    applyConfig: () => {
      throw new Error("impossible");
    }
  });
  await assert.rejects(
    store.reload(async () => new RuntimeConfig(config(1))),
    /ApplyConfig violated/
  );
});

// Node's test runner executes files concurrently; transport and event-loop
// stress suites can delay this deliberately short polling loop on loaded CI
// hosts. The loader still polls every 5 ms, while this bound prevents a false
// failure caused only by runner scheduling.
async function waitUntil(predicate: () => boolean, timeoutMs = 15_000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (!predicate()) {
    if (Date.now() >= deadline) throw new Error("condition did not become true");
    await new Promise((resolve) => setTimeout(resolve, 5));
  }
}

await test("config merge clones defaults and applies overlays before typed environment patches", () => {
  const defaults = { service: { host: "default", ports: [1, 2], timeout: 100 } };
  const base = { service: { host: "base" } };
  const values = { service: { timeout: 200 } };
  const merged = deepMerge(deepMerge(defaults, base), values);
  applyEnvironment(
    merged,
    [{ environment: "SERVICE_TIMEOUT", path: ["service", "timeout"], parse: Number }],
    { SERVICE_TIMEOUT: "300" }
  );

  assert.deepEqual(merged, { service: { host: "base", ports: [1, 2], timeout: 300 } });
  assert.deepEqual(defaults, { service: { host: "default", ports: [1, 2], timeout: 100 } });
  const service = merged.service as { readonly ports: number[] };
  assert.notEqual(service.ports, defaults.service.ports);
  service.ports.push(3);
  assert.deepEqual(defaults.service.ports, [1, 2]);
});

await test("config loader applies Docker overrides after user values and before environment", async () => {
  const directory = await mkdtemp(join(tmpdir(), "tsservicelib-config-layers-"));
  const configPath = join(directory, "config.yaml");
  const valuesPath = join(directory, "values.yaml");
  const overridesPath = join(directory, "docker.yaml");
  try {
    await writeFile(configPath, "properties:\n  timeout: 0\n  address: localhost\n");
    await writeFile(valuesPath, "properties:\n  timeout: 5000\n");
    await writeFile(overridesPath, "properties:\n  address: inventoryservice\n");
    const loaded = await loadRuntimeConfig({
      configPath,
      valuesPath,
      overridesPath,
      environment: { SERVICE_TIMEOUT: "6000" },
      patches: [{ environment: "SERVICE_TIMEOUT", path: ["properties", "timeout"], parse: Number }],
      schema: {
        parse: (value: unknown) => ({
          ...config(0),
          properties: new Properties((value as { properties: Record<string, unknown> }).properties)
        })
      }
    });

    assert.equal(loaded.config().properties.int("timeout"), 6000);
    assert.equal(loaded.config().properties.string("address"), "inventoryservice");
  } finally {
    await rm(directory, { recursive: true, force: true });
  }
});

await test("config loader publishes stable snapshots and retains the last valid one", async () => {
  const directory = await mkdtemp(join(tmpdir(), "tsservicelib-config-loader-"));
  const valuesPath = join(directory, "overrides.yaml");
  const runtimeOverridesPath = join(directory, "runtime-overrides.yaml");
  const metrics = new TestMetrics();
  const logs = new TestLog();
  const store = new RuntimeConfigStore(new RuntimeConfig(config(0)));
  await writeFile(valuesPath, "1\n");
  await writeFile(runtimeOverridesPath, "0\n");
  const loader = new RuntimeConfigLoader({
    paths: [valuesPath, runtimeOverridesPath],
    pollIntervalMs: 5,
    store,
    service: "Order Service",
    metrics,
    logger: logs.defaultLogger(),
    async load(): Promise<RuntimeConfig> {
      const value = (await readFile(valuesPath, "utf8")).trim();
      const runtimeOverride = (await readFile(runtimeOverridesPath, "utf8")).trim();
      if (value === "invalid") throw new Error("invalid config");
      return new RuntimeConfig(config(Number(value) + Number(runtimeOverride)));
    }
  });

  try {
    await loader.start(Context.background());
    assert.equal(store.current().config().properties.int("revision"), 1);

    await writeFile(valuesPath, "2\n");
    await waitUntil(() => store.current().config().properties.int("revision") === 2);
    assert.equal(
      metrics.counterValue("service_config_reloads_total", {
        service: "Order Service",
        event: "success"
      }),
      1
    );

    await writeFile(runtimeOverridesPath, "10\n");
    await waitUntil(() => store.current().config().properties.int("revision") === 12);
    assert.equal(
      metrics.counterValue("service_config_reloads_total", {
        service: "Order Service",
        event: "success"
      }),
      2
    );

    await writeFile(valuesPath, "invalid\n");
    await waitUntil(
      () =>
        metrics.counterValue("service_config_reloads_total", {
          service: "Order Service",
          event: "error"
        }) === 1
    );
    assert.equal(store.current().config().properties.int("revision"), 12);
    assert.equal(logs.entriesAtLevel("error").length, 1);

    await writeFile(valuesPath, "3\n");
    await waitUntil(() => store.current().config().properties.int("revision") === 13);
    assert.equal(
      metrics.counterValue("service_config_reloads_total", {
        service: "Order Service",
        event: "success"
      }),
      3
    );

    await loader.stop(Context.background());
    await writeFile(valuesPath, "4\n");
    await new Promise((resolve) => setTimeout(resolve, 20));
    assert.equal(store.current().config().properties.int("revision"), 13);
    await loader.stop(Context.background());
  } finally {
    await loader.stop(Context.background());
    await rm(directory, { recursive: true, force: true });
  }
});

// Compile-time boundary: business makers cannot read service/runtime configs.
type BusinessEnvironment =
  import("../src/runtime/environment/runtime-environment.js").ServiceEnvironment;
const hiddenConfiguration: Extract<
  keyof BusinessEnvironment,
  "serviceConfig" | "runtimeConfig"
> extends never
  ? true
  : false = true;
assert.equal(hiddenConfiguration, true);

await test("node-scoped listener records rejection and applied generation", () => {
  const initial = new RuntimeConfig(config(0)),
    candidate = new RuntimeConfig(config(1));
  const store = new RuntimeConfigStore(initial),
    metrics = new TestMetrics();
  const env = new ServiceRuntimeEnvironment(
    store,
    1,
    undefined,
    undefined,
    undefined,
    undefined,
    metrics
  );
  let reject = true;
  configListenerEnvironment(env,
    { kind: "stream", id: 7, name: "map", initialGeneration: initial.generation() }
  ).registerConfigListener(
    { verifyConfig: () => (reject ? new Error("bad") : undefined), applyConfig: () => {} }
  );
  const labels = {
    service: "Order Service",
    node_kind: "stream",
    node: "map",
    node_id: "7",
    listener: "0"
  };
  assert.throws(() => store.publish(candidate), /verification rejected/);
  // Registration and rejection before start must not lose telemetry.
  env.setConfigListenerContext(Context.background());
  assert.equal(
    metrics.counterValue("service_config_listener_updates_total", {
      ...labels,
      phase: "verify",
      event: "error"
    }),
    1
  );
  assert.equal(
    metrics.gaugeValue("service_config_listener_observed_generation", labels),
    candidate.generation()
  );
  assert.equal(
    metrics.gaugeValue("service_config_listener_applied_generation", labels),
    initial.generation()
  );
  reject = false;
  store.publish(candidate);
  assert.equal(
    metrics.gaugeValue("service_config_listener_applied_generation", labels),
    candidate.generation()
  );
});
