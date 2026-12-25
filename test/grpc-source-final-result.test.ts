/** EndRequest decides the final result of a gRPC source, as in the Go reference. */
import assert from "node:assert/strict";
import { test } from "node:test";

import {
  create,
  fromBinary,
  toBinary,
  type DescMethod,
  type DescService
} from "@bufbuild/protobuf";
import { TimestampSchema, type Timestamp } from "@bufbuild/protobuf/wkt";
import { Client, credentials } from "@grpc/grpc-js";
import {
  makeGrpcBidiStreamingEndpointConsumer,
  makeGrpcClientStreamingEndpointConsumer,
  makeGrpcNoStreamingEndpointConsumer,
  makeGrpcServerStreamingEndpointConsumer,
  type EndpointHandler
} from "@gorundebug/tsservicelib/datasource/grpc";
import { makeInputStream } from "@gorundebug/tsservicelib/operators";
import {
  Context,
  errorSerdeType,
  type GrpcDataConnectorConfig,
  type GrpcEndpointConfig,
  type InputStreamConfig
} from "@gorundebug/tsservicelib/runtime";
import { Properties } from "@gorundebug/tsservicelib/runtime/config";

import { makeTestEnvironment, registerTestSerdeType } from "./support/environment.js";

const input: InputStreamConfig = {
  id: 1,
  name: "input",
  properties: new Properties(),
  type: "Input",
  pipeline: "main",
  idService: 1,
  idSource: 0,
  idSources: [],
  xPos: 0,
  yPos: 0,
  idEndpoint: 100,
  valueType: "timestamp"
};

const connector: GrpcDataConnectorConfig = {
  id: 10,
  name: "echo",
  properties: new Properties(),
  type: 2,
  implementation: "grpc/grpc-js",
  connectionsCount: 1
};

type Handler = EndpointHandler<undefined, Timestamp, Timestamp, Timestamp, Timestamp, Error>;

const modes = {
  unary: { kind: "unary", type: "NoStreaming", make: makeGrpcNoStreamingEndpointConsumer },
  server: {
    kind: "server_streaming",
    type: "ServerStreaming",
    make: makeGrpcServerStreamingEndpointConsumer
  },
  client: {
    kind: "client_streaming",
    type: "ClientStreaming",
    make: makeGrpcClientStreamingEndpointConsumer
  },
  bidi: {
    kind: "bidi_streaming",
    type: "BidirectionalStreaming",
    make: makeGrpcBidiStreamingEndpointConsumer
  }
} as const;
type Mode = keyof typeof modes;

function descriptors(mode: Mode): readonly [DescService, DescMethod] {
  const service = {
    kind: "service",
    typeName: "test.EchoService",
    name: "EchoService",
    file: TimestampSchema.file,
    methods: [],
    method: {}
  } as unknown as DescService;
  const method = {
    kind: "rpc",
    name: "Echo",
    localName: "echo",
    parent: service,
    methodKind: modes[mode].kind,
    input: TimestampSchema,
    output: TimestampSchema
  } as unknown as DescMethod;
  service.methods.push(method);
  service.method["echo"] = method;
  return [service, method];
}

let nextPort = 19_233;

/** Calls the endpoint over a real connection and returns the received values. */
async function call(mode: Mode, handler: Partial<Handler>): Promise<readonly Timestamp[]> {
  const port = nextPort;
  nextPort += 1;
  const endpoint: GrpcEndpointConfig = {
    id: 100,
    name: "echo",
    properties: new Properties(),
    idDataConnector: 10,
    grpcMethodType: modes[mode].type,
    methodName: "Echo"
  };
  const environment = makeTestEnvironment([input], {
    dataConnectors: [connector],
    endpoints: [endpoint],
    service: { grpcPort: port }
  });
  registerTestSerdeType<Timestamp>(
    environment,
    "timestamp",
    (value): value is Timestamp => typeof value === "object" && value !== null
  );
  environment.serdeRegistry().registerStreamErrorType(input.id, errorSerdeType);
  const [service, method] = descriptors(mode);
  modes[mode].make(
    makeInputStream<Timestamp, Timestamp, Error>(input, environment),
    service,
    method,
    {
      beginRequest: (context) => ({ context, state: undefined }),
      consumeMessage: () => undefined,
      getMessageId: () => "echo",
      eof: () => undefined,
      endRequest: (_context, _stream, error) => {
        if (error !== undefined) throw error;
      },
      ...handler
    }
  );
  const source = environment.dataSourceById(10);
  assert.ok(source);
  await source.start(Context.background());
  const client = new Client(`127.0.0.1:${String(port)}`, credentials.createInsecure());
  const path = "/test.EchoService/Echo";
  const encode = (value: Timestamp): Buffer => Buffer.from(toBinary(TimestampSchema, value));
  const decode = (bytes: Buffer): Timestamp => fromBinary(TimestampSchema, bytes);
  const request = create(TimestampSchema, { seconds: 7n });
  const options = { deadline: Date.now() + 2_000 };
  try {
    return await new Promise((resolve, reject) => {
      const received: Timestamp[] = [];
      const single = (error: Error | null, value?: Timestamp): void => {
        if (error !== null) reject(error);
        else resolve(value === undefined ? [] : [value]);
      };
      if (mode === "unary") {
        client.makeUnaryRequest(path, encode, decode, request, options, single);
      } else if (mode === "client") {
        const stream = client.makeClientStreamRequest(path, encode, decode, options, single);
        stream.on("error", () => undefined);
        stream.write(request);
        stream.end();
      } else {
        let stream;
        if (mode === "server") {
          stream = client.makeServerStreamRequest(path, encode, decode, request, options);
        } else {
          const bidi = client.makeBidiStreamRequest(path, encode, decode, options);
          bidi.write(request);
          bidi.end();
          stream = bidi;
        }
        stream.on("data", (value: Timestamp) => received.push(value));
        stream.on("error", reject);
        stream.on("end", () => {
          resolve(received);
        });
      }
    });
  } finally {
    client.close();
    await source.stop(Context.background().bounded(1_000));
  }
}

await test("unary source without a result answers with an empty message", async () => {
  assert.equal((await call("unary", {}))[0]?.seconds, 0n);
});

for (const mode of ["unary", "server", "client", "bidi"] as const) {
  const consumeMessage = (): never => {
    throw new Error("consume failed");
  };

  await test(`${mode} EndRequest that returns normally recovers the request`, async () => {
    let observed: Error | undefined;
    const received = await call(mode, {
      consumeMessage,
      endRequest: (_context, _stream, error) => {
        observed = error;
      }
    });
    assert.equal(observed?.message, "consume failed");
    assert.deepEqual(
      received.map((value) => value.seconds),
      mode === "unary" || mode === "client" ? [0n] : []
    );
  });

  await test(`${mode} EndRequest replaces the error of the request`, async () => {
    await assert.rejects(
      call(mode, {
        consumeMessage,
        endRequest: () => {
          throw new Error("replacement");
        }
      }),
      /replacement/u
    );
  });
}
