import { createHash, randomUUID } from "node:crypto";
import { mkdir } from "node:fs/promises";
import { join } from "node:path";
import type { RocksDatabase } from "@harperfast/rocksdb-js";
import type { Client } from "aerospike";
import type { AerospikeJoinStorageConfig, JoinStorageGroup } from "../config/types.js";
import type { RuntimeEnvironment } from "../environment/runtime-environment.js";
import { KeyedJoinStorage } from "./hash-map-join-storage.js";
import type { JoinStorage, JoinStorageConfig, JoinStorageOptions } from "./join-storage.js";
import type { JoinPayload } from "./join-payload-codec.js";
import { StoreStoppedError } from "./storage.js";

abstract class DatabasePayload<T> implements JoinPayload {
  protected client: T | undefined;
  readonly #operations = new Set<Promise<unknown>>();
  #stopping = false;

  public newId(): string {
    return randomUUID();
  }

  public async start(): Promise<void> {
    this.client = await this.open();
  }

  public async stop(): Promise<void> {
    this.#stopping = true;
    await Promise.allSettled(this.#operations);
    if (this.client !== undefined) {
      await this.close(this.client);
      this.client = undefined;
    }
  }

  protected async run<R>(operation: (client: T) => R | Promise<R>): Promise<R> {
    if (this.#stopping || this.client === undefined) throw new StoreStoppedError();
    const result = Promise.resolve(operation(this.client));
    this.#operations.add(result);
    try {
      return await result;
    } finally {
      this.#operations.delete(result);
    }
  }

  protected abstract open(): Promise<T>;
  protected abstract close(client: T): void | Promise<void>;
  public abstract get(id: string): Promise<Uint8Array>;
  public abstract put(id: string, value: Uint8Array, ttlMs: number): Promise<void>;
  public abstract delete(id: string): Promise<void>;
}

class RocksDBJoinPayload extends DatabasePayload<RocksDatabase> {
  readonly #path: string;
  public constructor(root: string, service: string, stream: string) {
    super();
    if (root.length === 0) throw new Error("RocksDB path must not be empty");
    const id = createHash("sha256").update(`${service}\0${stream}`).digest("hex").slice(0, 32);
    this.#path = join(root, `join-${id}`);
  }

  protected async open(): Promise<RocksDatabase> {
    const { RocksDatabase } = await import("@harperfast/rocksdb-js");
    await mkdir(this.#path, { recursive: true, mode: 0o700 });
    const db = RocksDatabase.open(this.#path, { encoding: "binary", disableWAL: true });
    try {
      await db.clear();
      return db;
    } catch (error) {
      db.close();
      throw error;
    }
  }

  protected close(db: RocksDatabase): void {
    db.destroy();
  }

  public get(id: string): Promise<Uint8Array> {
    return this.run(async (db) => {
      const value = await db.getBinary(id);
      if (!(value instanceof Uint8Array)) throw new Error("join payload not found");
      return Uint8Array.from(value);
    });
  }

  public put(id: string, value: Uint8Array, _ttlMs: number): Promise<void> {
    return this.run((db) => db.put(id, Buffer.from(value)));
  }

  public delete(id: string): Promise<void> {
    return this.run((db) => db.remove(id));
  }
}

let aerospikeClients = 0;

class AerospikeJoinPayload extends DatabasePayload<Client> {
  readonly #hosts: string;
  readonly #namespace: string;
  readonly #set: string;
  readonly #user: string;
  readonly #password: string;
  readonly #timeout: number;

  public constructor(config: AerospikeJoinStorageConfig) {
    super();
    this.#hosts = config.hosts;
    this.#namespace = config.namespace;
    this.#set = config.set;
    this.#user = config.username;
    this.#password = config.password;
    this.#timeout = config.timeoutMs;
  }

  private key(id: string) {
    return { ns: this.#namespace, set: this.#set, key: id };
  }
  private policy() {
    return { totalTimeout: this.#timeout, socketTimeout: this.#timeout, maxRetries: 0 };
  }

  protected async open(): Promise<Client> {
    const module = await import("aerospike");
    const client = await module.connect({
      hosts: this.#hosts,
      connTimeoutMs: this.#timeout,
      ...(this.#user ? { user: this.#user, password: this.#password } : {})
    });
    aerospikeClients += 1;
    const probe = `probe-${this.newId()}`;
    try {
      await client.put(this.key(probe), { payload: Buffer.from([0]) }, { ttl: 60 }, this.policy());
      await client.remove(this.key(probe), this.policy());
      return client;
    } catch (error) {
      this.close(client);
      throw error;
    }
  }

  protected close(client: Client): void {
    aerospikeClients -= 1;
    client.close(aerospikeClients === 0);
  }

  public get(id: string): Promise<Uint8Array> {
    return this.run(async (client) => {
      const record = await client.get(this.key(id), { ...this.policy(), readTouchTtlPercent: -1 });
      const value = record.bins["payload"];
      if (!(value instanceof Uint8Array)) throw new Error("invalid join payload");
      return Uint8Array.from(value);
    });
  }

  public put(id: string, value: Uint8Array, ttlMs: number): Promise<void> {
    return this.run(async (client) => {
      const ttl = Math.min(2 ** 32 - 3, Math.ceil(Math.max(0, ttlMs) / 1000 + 60));
      await client.put(this.key(id), { payload: Buffer.from(value) }, { ttl }, this.policy());
    });
  }

  public delete(id: string): Promise<void> {
    return this.run(async (client) => {
      try {
        await client.remove(this.key(id), this.policy());
      } catch (error) {
        if (!(typeof error === "object" && error !== null && "code" in error && error.code === 2))
          throw error;
      }
    });
  }
}

export function makeExternalJoinStorage<K>(
  group: JoinStorageGroup,
  environment: RuntimeEnvironment,
  config: JoinStorageConfig,
  options: JoinStorageOptions<K>
): JoinStorage<K> {
  if (group.rocksdb !== undefined) {
    return new KeyedJoinStorage(environment, config, "rocksdb",
      new RocksDBJoinPayload(group.rocksdb.path, environment.serviceConfig().name, config.name()),
      options.serializer);
  }
  if (group.aerospike !== undefined) {
    return new KeyedJoinStorage(environment, config, "aerospike",
      new AerospikeJoinPayload(group.aerospike), options.serializer);
  }
  throw new Error("external join storage configuration is required");
}
