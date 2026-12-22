import { createHash, randomUUID } from "node:crypto";
import { mkdir } from "node:fs/promises";
import { join } from "node:path";
import { KeyedJoinStorage } from "./hash-map-join-storage.js";
import { StoreStoppedError } from "./storage.js";
class DatabasePayload {
    client;
    #operations = new Set();
    #stopping = false;
    newId() {
        return randomUUID();
    }
    async start() {
        this.client = await this.open();
    }
    async stop() {
        this.#stopping = true;
        await Promise.allSettled(this.#operations);
        if (this.client !== undefined) {
            await this.close(this.client);
            this.client = undefined;
        }
    }
    async run(operation) {
        if (this.#stopping || this.client === undefined)
            throw new StoreStoppedError();
        const result = Promise.resolve(operation(this.client));
        this.#operations.add(result);
        try {
            return await result;
        }
        finally {
            this.#operations.delete(result);
        }
    }
}
class RocksDBJoinPayload extends DatabasePayload {
    #path;
    constructor(root, service, stream) {
        super();
        if (root.length === 0)
            throw new Error("RocksDB path must not be empty");
        const id = createHash("sha256").update(`${service}\0${stream}`).digest("hex").slice(0, 32);
        this.#path = join(root, `join-${id}`);
    }
    async open() {
        const { RocksDatabase } = await import("@harperfast/rocksdb-js");
        await mkdir(this.#path, { recursive: true, mode: 0o700 });
        const db = RocksDatabase.open(this.#path, { encoding: "binary", disableWAL: true });
        try {
            await db.clear();
            return db;
        }
        catch (error) {
            db.close();
            throw error;
        }
    }
    close(db) {
        db.destroy();
    }
    get(id) {
        return this.run(async (db) => {
            const value = await db.getBinary(id);
            if (!(value instanceof Uint8Array))
                throw new Error("join payload not found");
            return Uint8Array.from(value);
        });
    }
    put(id, value, _ttlMs) {
        return this.run((db) => db.put(id, Buffer.from(value)));
    }
    delete(id) {
        return this.run((db) => db.remove(id));
    }
}
let aerospikeClients = 0;
class AerospikeJoinPayload extends DatabasePayload {
    #hosts;
    #namespace;
    #set;
    #user;
    #password;
    #timeout;
    constructor(config) {
        super();
        this.#hosts = config.hosts;
        this.#namespace = config.namespace;
        this.#set = config.set;
        this.#user = config.username;
        this.#password = config.password;
        this.#timeout = config.timeoutMs;
    }
    key(id) {
        return { ns: this.#namespace, set: this.#set, key: id };
    }
    policy() {
        return { totalTimeout: this.#timeout, socketTimeout: this.#timeout, maxRetries: 0 };
    }
    async open() {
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
        }
        catch (error) {
            this.close(client);
            throw error;
        }
    }
    close(client) {
        aerospikeClients -= 1;
        client.close(aerospikeClients === 0);
    }
    get(id) {
        return this.run(async (client) => {
            const record = await client.get(this.key(id), { ...this.policy(), readTouchTtlPercent: -1 });
            const value = record.bins["payload"];
            if (!(value instanceof Uint8Array))
                throw new Error("invalid join payload");
            return Uint8Array.from(value);
        });
    }
    put(id, value, ttlMs) {
        return this.run(async (client) => {
            const ttl = Math.min(2 ** 32 - 3, Math.ceil(Math.max(0, ttlMs) / 1000 + 60));
            await client.put(this.key(id), { payload: Buffer.from(value) }, { ttl }, this.policy());
        });
    }
    delete(id) {
        return this.run(async (client) => {
            try {
                await client.remove(this.key(id), this.policy());
            }
            catch (error) {
                if (!(typeof error === "object" && error !== null && "code" in error && error.code === 2))
                    throw error;
            }
        });
    }
}
export function makeExternalJoinStorage(group, environment, config, options) {
    if (group.rocksdb !== undefined) {
        return new KeyedJoinStorage(environment, config, "rocksdb", new RocksDBJoinPayload(group.rocksdb.path, environment.serviceConfig().name, config.name()), options.serializer);
    }
    if (group.aerospike !== undefined) {
        return new KeyedJoinStorage(environment, config, "aerospike", new AerospikeJoinPayload(group.aerospike), options.serializer);
    }
    throw new Error("external join storage configuration is required");
}
//# sourceMappingURL=join-payload.js.map