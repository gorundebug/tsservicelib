import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";
import { Context, MessageContext } from "@gorundebug/tsservicelib/runtime";
import { JoinStorageType, type JoinStorageGroup } from "@gorundebug/tsservicelib/runtime/config";
import {
  StringSerde,
  makeStreamKeyValueSerde,
  makeStreamSerde
} from "@gorundebug/tsservicelib/runtime/serde";
import { makeTestEnvironment } from "./support/environment.js";

for (const kind of [JoinStorageType.RocksDB, JoinStorageType.Aerospike]) {
  const hosts = process.env["JOIN_TEST_AEROSPIKE"];
  await test(
    `native ${kind === JoinStorageType.RocksDB ? "RocksDB" : "Aerospike"} join retains and retires serialized generations`,
    {
      skip: kind === JoinStorageType.Aerospike && !hosts
    },
    async () => {
      const path = await mkdtemp(join(tmpdir(), "sa-native-join-"));
      const environment = makeTestEnvironment([]);
      const valueSerde = makeStreamSerde(new StringSerde());
      const serializer = makeStreamKeyValueSerde(valueSerde, valueSerde);
      const config = { name: () => "native-join", ttlMs: () => 30_000, renewTTL: () => false };
      const group: JoinStorageGroup = kind === JoinStorageType.RocksDB
        ? { rocksdb: { path } }
        : { aerospike: { hosts: hosts ?? "localhost:3000", namespace: "test", set: "service_architect_join", username: "", password: "", timeoutMs: 2000 } };
      const options = { serializer: () => serializer };
      const make = async () => {
        const storage = environment.createKeyValueJoinStorage(group, config, undefined!, options);
        assert.ok(storage);
        await storage.start(Context.background());
        return storage;
      };
      let storage = await make();
      try {
        await storage.joinValue(new MessageContext(), "order", 0, "first", (groups, error) => {
          assert.equal(error, undefined);
          assert.deepEqual(groups, [["first"]]);
          return false;
        });
        await storage.joinValue(new MessageContext(), "order", 2, "third", (groups, error) => {
          assert.equal(error, undefined);
          assert.deepEqual(groups, [["first"], [], ["third"]]);
          return false;
        });
        await storage.joinValue(new MessageContext(), "order", 1, "second", (groups, error) => {
          assert.equal(error, undefined);
          assert.deepEqual(groups, [["first"], ["second"], ["third"]]);
          return true;
        });
        await storage.joinValue(new MessageContext(), "restart", 0, "old", (_, error) => {
          assert.equal(error, undefined);
          return false;
        });
        await storage.stop(Context.background());
        storage = await make();
        await storage.joinValue(new MessageContext(), "restart", 1, "new", (groups, error) => {
          assert.equal(error, undefined);
          assert.deepEqual(groups, [[], ["new"]]);
          return true;
        });
      } finally {
        await storage.stop(Context.background());
        await rm(path, { recursive: true, force: true });
      }
    }
  );
}
