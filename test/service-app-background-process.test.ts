import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import { test } from "node:test";

for (const graphOnly of [false, true]) {
  for (const kind of ["fifo", "priority", "delay", "parallel"] as const) {
    for (const brokenLogger of [false, true]) {
      await test(`ServiceApp ${graphOnly ? "graph" : "full"} ${kind} keeps background failure fatal, brokenLogger=${String(brokenLogger)}`, () => {
        const child = spawnSync(
          process.execPath,
          [
            "--input-type=module",
            "-e",
            `
        import { Context, MessageContext, ServiceApp, RuntimeConfig, RuntimeConfigStore,
          NoopMetricsEngine, noopLogger } from '@gorundebug/tsservicelib/runtime';
        import { Properties } from '@gorundebug/tsservicelib/runtime/config';
        const kind = ${JSON.stringify(kind)};
        const config = {
          services: [{ id: 1, name: 'orders', color: '#000000', properties: new Properties(),
            environment: 'test', grpcHost: '127.0.0.1', grpcPort: 0,
            httpHost: '127.0.0.1', httpPort: 0, metricsHandler: '/metrics',
            shutdownTimeout: 1000, statusHandler: '/status', startupHandler: '/health/startup',
            readinessHandler: '/health/ready', livenessHandler: '/health/live',
            kubernetesWorkloadType: 'Deployment',
            defaultCallSemantics: kind === 'fifo' ? {taskPool: {poolName: 'workers'}}
              : kind === 'priority' ? {priorityTaskPool: {poolName: 'workers', priority: 0}}
              : {functionCall: {async: false}} }],
          pools: [{name: 'workers', executorsCount: 1, queueCapacity: 0, properties: new Properties()}],
          streams: [], dataConnectors: [], endpoints: [], links: [], modules: [], types: [], properties: new Properties()
        };
        const logger = {...noopLogger, error(context) {
          console.log('error-owner:' + context.streamId());
          if (${JSON.stringify(brokenLogger)}) throw new Error('logger-failure');
        }};
        const app = new ServiceApp(new RuntimeConfigStore(new RuntimeConfig(config)), 1,
          {logger, metricsEngine: new NoopMetricsEngine()});
        await app.${graphOnly ? "startGraph" : "start"}(new MessageContext().withStreamId('service-owner'));
        const callback = () => { throw new Error('service-background-original'); };
        const context = new MessageContext().withStreamId('task-owner');
        if (kind === 'fifo') app.environment().taskPool('workers').addTask(context, callback);
        else if (kind === 'priority') app.environment().priorityTaskPool('workers').addTask(context, 0, callback);
        else if (kind === 'delay') app.environment().delay(context, 0, callback);
        else app.runtime().tasks().admitDetachedWithContext(context, async () => callback());
        setTimeout(() => console.log('unexpected-process-survival'), 50);
      `
          ],
          { encoding: "utf8", timeout: 3000 }
        );
        assert.equal(child.error, undefined);
        assert.equal(child.signal, null);
        assert.equal(child.status, 1, `${child.stdout}\n${child.stderr}`);
        assert.match(child.stderr, /service-background-original/);
        assert.match(child.stdout, /error-owner:task-owner/);
        assert.doesNotMatch(child.stdout, /unexpected-process-survival/);
      });
    }
  }
}
