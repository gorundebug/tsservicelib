import { Properties } from "@gorundebug/tsservicelib/runtime/config";
import type { CanonicalConfig, InputStreamConfig } from "@gorundebug/tsservicelib/runtime/graph";
import {
  DataConnectorType,
  type TemporalDataConnectorConfig,
  type TemporalEndpointConfig
} from "@gorundebug/tsservicelib/runtime/graph";

export function nativeScheduleConfig(): CanonicalConfig {
  const connector: TemporalDataConnectorConfig = {
    id: 10,
    name: "scheduler",
    properties: new Properties(),
    type: DataConnectorType.Temporal,
    implementation: "node/temporal",
    address: "127.0.0.1:7233",
    namespace: "default",
    identity: "native-schedule",
    apiKey: "",
    tlsEnabled: false,
    tlsServerName: "",
    tlsCaFile: "",
    tlsCertFile: "",
    tlsKeyFile: "",
    workerStopTimeout: 1000
  };
  const endpoint: TemporalEndpointConfig = {
    id: 100,
    name: "schedule",
    properties: new Properties(),
    idDataConnector: 10,
    enabled: true,
    schedule: "* * * * *",
    timezone: "UTC",
    overlapPolicy: "Skip",
    missedRunPolicy: "Skip",
    taskQueue: "unused",
    temporalExecutionType: "Workflow",
    scheduleId: "native-schedule",
    maxConcurrentActivities: 0,
    maxConcurrentWorkflowTasks: 1,
    workflowExecutionTimeout: 30000,
    activityStartToCloseTimeout: 1000,
    activityHeartbeatTimeout: 0,
    maximumAttempts: 1
  };
  const input: InputStreamConfig = {
    id: 1,
    name: "scheduled",
    type: "Input",
    pipeline: "native-schedule",
    idService: 1,
    idSource: 0,
    idSources: [],
    xPos: 0,
    yPos: 0,
    properties: new Properties({ requestBudgetMs: 1000 }),
    idEndpoint: 100,
    valueType: "string"
  };
  return {
    services: [
      {
        id: 1,
        name: "native-schedule",
        color: "#000000",
        environment: "test",
        grpcHost: "",
        grpcPort: 0,
        httpHost: "",
        httpPort: 0,
        metricsHandler: "/metrics",
        shutdownTimeout: 1000,
        statusHandler: "/status",
        startupHandler: "/health/startup",
        readinessHandler: "/health/ready",
        livenessHandler: "/health/live",
        kubernetesWorkloadType: "Deployment",
        defaultCallSemantics: { taskPool: { poolName: "workflow-pool" } },
        properties: new Properties()
      }
    ],
    streams: [
      input,
      { ...input, id: 2, name: "queued", type: "Map", idSource: 1 },
      { ...input, id: 3, name: "reply", type: "Map", idSource: 2 }
    ],
    pools: [
      { name: "workflow-pool", executorsCount: 2, queueCapacity: 8, properties: new Properties() }
    ],
    dataConnectors: [connector],
    endpoints: [endpoint],
    links: [
      { from: 1, to: 2, properties: new Properties() },
      { from: 2, to: 3, properties: new Properties() },
      { from: 3, to: 1, properties: new Properties() }
    ],
    modules: [],
    types: [],
    properties: new Properties()
  };
}
