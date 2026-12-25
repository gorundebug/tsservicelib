import { errorFromUnknown, isTaskCancellation, reportUnhandledTaskError } from "../errors.js";
import { err, str } from "../environment/log.js";
import { decodeJoinValues, encodeJoinValues } from "./join-payload-codec.js";
import { StoreAlreadyStartedError, StoreStoppedError } from "./storage.js";
const SHRINK_FACTOR = 4;
/** Event-loop implementation of Go's two-generation HashMapJoinStorage. */
export class KeyedJoinStorage {
    environment;
    payload;
    serializer;
    #config;
    #current = new Map();
    #previous = new Map();
    #metricsEnabled;
    #count;
    #evictionsTotal;
    #errorsTotal;
    #highWaterMark = 0;
    #rotationTimer;
    #started = false;
    #stopped = false;
    #activeTTLJoins = 0;
    #stopCompletion;
    #releaseStop;
    constructor(environment, config, name, payload, serializer) {
        this.environment = environment;
        this.payload = payload;
        this.serializer = serializer;
        if (config.ttlMs() <= 0)
            throw new Error(`join ${config.name()} requires a positive TTL`);
        this.#config = config;
        const metrics = environment.metrics();
        this.#metricsEnabled = metrics.enabled();
        const scope = metrics.scope(`${name}_join_storage`, {
            service: environment.serviceConfig().name,
            name: config.name()
        });
        this.#count = scope.gauge("count", "Elements count stored in a join storage");
        this.#evictionsTotal = scope.counter("evictions_total", "Total number of items evicted from join storage by TTL");
        this.#errorsTotal = scope.counter("errors_total", "Join storage operation failures");
        if (this.#metricsEnabled)
            this.#count.set(0);
    }
    size() {
        return this.#current.size + this.#previous.size;
    }
    start(context) {
        if (this.#stopped)
            throw new StoreStoppedError();
        if (this.#started)
            throw new StoreAlreadyStartedError();
        this.#started = true;
        if (this.payload !== undefined) {
            return this.payload.start().then(() => this.armRotation(context));
        }
        this.armRotation(context);
    }
    stop(context) {
        void context;
        if (this.#stopCompletion !== undefined)
            return this.#stopCompletion;
        this.#stopped = true;
        if (this.#rotationTimer !== undefined) {
            clearTimeout(this.#rotationTimer);
            this.#rotationTimer = undefined;
        }
        // Go's rotation write lock waits for TTL-bearing JoinValue readers,
        // not for expiry callbacks or zero-TTL calls. Stop ends maintenance;
        // individual groups and their accepted expiry callbacks remain alive.
        this.#stopCompletion =
            this.#activeTTLJoins === 0
                ? Promise.resolve()
                : new Promise((resolve) => {
                    this.#releaseStop = resolve;
                });
        if (this.payload !== undefined) {
            this.#stopCompletion = this.#stopCompletion.then(async () => {
                for (const items of [this.#current, this.#previous]) {
                    for (const item of items.values())
                        item.cancelDeadline();
                    items.clear();
                }
                if (this.#metricsEnabled)
                    this.#count.set(0);
                await this.payload?.stop();
            });
        }
        return this.#stopCompletion;
    }
    async joinValue(context, key, index, value, callback) {
        if (!Number.isSafeInteger(index) || index < 0) {
            throw new RangeError(`join value index must be a non-negative integer, got ${String(index)}`);
        }
        const ttl = this.effectiveTTL(context);
        const renewTTL = this.#config.renewTTL();
        if (ttl <= 0) {
            await this.reportError(context, callback, new Error("Join requires a live context deadline or positive TTL"));
            return;
        }
        if (ttl > 0) {
            if (this.#stopCompletion !== undefined)
                await this.#stopCompletion;
            if (this.payload !== undefined && this.#stopped) {
                await this.reportError(context, callback, new StoreStoppedError());
                return;
            }
            this.#activeTTLJoins += 1;
        }
        try {
            for (;;) {
                const located = this.findLive(key);
                const item = located?.item ?? this.createItem(context, key, index, callback, ttl);
                const operation = item.tail.then(async () => {
                    const currentLocation = this.locate(key, item);
                    if (item.processed || this.expired(item) || currentLocation === undefined)
                        return false;
                    let failure;
                    let values = [];
                    try {
                        values = this.payload === undefined ? item.values : await this.readValues(item);
                        while (values.length <= index)
                            values.push([]);
                        values[index]?.push(value);
                        if (this.payload !== undefined)
                            await this.writeValues(key, item, values, ttl, renewTTL);
                    }
                    catch (error) {
                        failure = errorFromUnknown(error);
                    }
                    item.processed = failure !== undefined || (await callback(values, undefined));
                    const locationAfterCallback = this.locate(key, item);
                    if (item.processed) {
                        item.cancelDeadline();
                        try {
                            if (this.payload !== undefined)
                                await this.deleteValues(item);
                        }
                        catch (error) {
                            const cleanup = errorFromUnknown(error);
                            failure =
                                failure === undefined
                                    ? cleanup
                                    : new AggregateError([failure, cleanup], "join storage failures");
                        }
                        if (failure !== undefined)
                            await this.reportError(context, callback, failure);
                        if (locationAfterCallback !== undefined)
                            this.removeAt(key, item, locationAfterCallback);
                    }
                    else if (locationAfterCallback !== undefined && renewTTL && ttl > 0) {
                        if (locationAfterCallback === "previous")
                            this.#previous.delete(key);
                        // The first value's context and callback keep owning the expiry:
                        // its timer sees the renewed deadline and waits for the rest.
                        item.deadline = Date.now() + ttl;
                        this.#current.set(key, item);
                    }
                    return true;
                });
                item.tail = operation.then(() => undefined, () => undefined);
                if (await operation)
                    return;
            }
        }
        finally {
            if (ttl > 0) {
                this.releaseAdmission();
            }
        }
    }
    releaseAdmission() {
        this.#activeTTLJoins -= 1;
        if (this.#activeTTLJoins === 0) {
            this.#releaseStop?.();
            this.#releaseStop = undefined;
        }
    }
    effectiveTTL(context) {
        return context.remainingMs() ?? this.#config.ttlMs();
    }
    expired(item) {
        return item.deadline !== undefined && item.deadline <= Date.now();
    }
    findLive(key) {
        const current = this.#current.get(key);
        if (current !== undefined)
            return this.expired(current) ? undefined : { item: current };
        const previous = this.#previous.get(key);
        if (previous !== undefined && !this.expired(previous))
            return { item: previous };
        return undefined;
    }
    createItem(context, key, index, callback, ttl) {
        const item = {
            values: this.payload === undefined ? Array.from({ length: index + 1 }, () => []) : [],
            payloadId: this.payload?.newId(),
            payloadSaved: false,
            deadlineCallback: callback,
            deadline: ttl > 0 ? Date.now() + ttl : undefined,
            processed: false,
            cancelDeadline: () => undefined,
            tail: Promise.resolve()
        };
        const replaced = this.#current.get(key);
        if (this.#previous.delete(key) && this.#metricsEnabled)
            this.#count.dec();
        this.#current.set(key, item);
        if (this.#metricsEnabled && replaced === undefined)
            this.#count.inc();
        if (ttl > 0)
            this.armDeadline(context, key, item, ttl);
        return item;
    }
    armDeadline(context, key, item, ttl) {
        let retired = false;
        const expire = () => {
            if (retired)
                return;
            item.cancelDeadline();
            const operation = item.tail.then(async () => {
                if (item.processed || (this.payload !== undefined && this.#stopped))
                    return;
                // An admitted callback may renew the item while its old timer waits.
                // A context deadline is absolute; only the configured TTL can renew.
                if (context.deadline() === undefined && item.deadline !== undefined) {
                    const remaining = item.deadline - Date.now();
                    if (remaining > 0) {
                        item.cancelDeadline();
                        this.armDeadline(context, key, item, remaining);
                        return;
                    }
                }
                item.processed = true;
                if (this.payload !== undefined)
                    this.#activeTTLJoins += 1;
                try {
                    let values;
                    try {
                        values = this.payload === undefined ? item.values : await this.readValues(item);
                        if (this.payload !== undefined)
                            await this.deleteValues(item);
                    }
                    catch (error) {
                        await this.reportError(context, item.deadlineCallback, errorFromUnknown(error));
                        return;
                    }
                    await item.deadlineCallback(values, undefined);
                }
                finally {
                    const location = this.locate(key, item);
                    if (location !== undefined)
                        this.removeAt(key, item, location, context);
                    if (this.payload !== undefined)
                        this.releaseAdmission();
                }
            });
            item.tail = operation.catch((error) => {
                if (!isTaskCancellation(error, context.signal()))
                    reportUnhandledTaskError(error);
            });
        };
        if (context.deadline() !== undefined) {
            const signal = context.signal();
            const aborted = () => {
                expire();
            };
            signal.addEventListener("abort", aborted, { once: true });
            item.cancelDeadline = () => {
                if (retired)
                    return;
                retired = true;
                signal.removeEventListener("abort", aborted);
            };
            if (signal.aborted)
                expire();
            return;
        }
        const timer = setTimeout(expire, Math.max(0, Math.ceil(ttl)));
        if (typeof timer === "object" && "unref" in timer)
            timer.unref();
        item.cancelDeadline = () => {
            if (retired)
                return;
            retired = true;
            clearTimeout(timer);
        };
    }
    locate(key, item) {
        if (this.#current.get(key) === item)
            return "current";
        if (this.#previous.get(key) === item)
            return "previous";
        return undefined;
    }
    removeAt(key, item, location, evictionContext) {
        const storage = location === "current" ? this.#current : this.#previous;
        if (storage.get(key) !== item)
            return;
        storage.delete(key);
        if (this.#metricsEnabled) {
            this.#count.dec();
            if (evictionContext !== undefined)
                this.#evictionsTotal.inc(evictionContext);
        }
    }
    armRotation(context) {
        const ttl = this.#config.ttlMs();
        if (this.#stopped || ttl <= 0)
            return;
        this.#rotationTimer = setTimeout(() => {
            this.rotate(context);
            this.armRotation(context);
        }, Math.max(1, Math.ceil(ttl)));
        this.#rotationTimer.unref();
    }
    rotate(context) {
        const total = this.#current.size + this.#previous.size;
        const shouldRotate = this.#highWaterMark === 0 || total * SHRINK_FACTOR < this.#highWaterMark;
        if (total > this.#highWaterMark)
            this.#highWaterMark = total;
        if (!shouldRotate)
            return;
        this.#highWaterMark = total;
        let rescued = 0;
        for (const [key, item] of this.#previous) {
            if (!this.#current.has(key)) {
                this.#current.set(key, item);
                rescued += 1;
            }
        }
        const evicted = this.#previous.size - rescued;
        this.#previous.clear();
        for (const [key, item] of this.#current)
            this.#previous.set(key, item);
        this.#current.clear();
        if (this.#metricsEnabled && evicted > 0) {
            this.#count.sub(evicted);
            this.#evictionsTotal.add(context, evicted);
        }
    }
    async readValues(item) {
        if (this.payload === undefined)
            return item.values;
        if (!item.payloadSaved || item.payloadId === undefined)
            return [];
        if (this.serializer === undefined)
            throw new Error("missing join serializer");
        return decodeJoinValues(await this.payload.get(item.payloadId), this.serializer);
    }
    async writeValues(key, item, values, ttl, renew) {
        if (this.payload === undefined) {
            item.values = values;
            return;
        }
        if (this.serializer === undefined || item.payloadId === undefined)
            throw new Error("missing join serializer");
        const data = encodeJoinValues(key, values, this.serializer);
        const remaining = Math.max(0, (item.deadline ?? Date.now()) - Date.now(), renew ? ttl : 0);
        item.payloadSaved = true;
        await this.payload.put(item.payloadId, data, remaining);
    }
    async deleteValues(item) {
        if (this.payload === undefined || !item.payloadSaved || item.payloadId === undefined)
            return;
        await this.payload.delete(item.payloadId);
        item.payloadSaved = false;
    }
    async reportError(context, callback, error) {
        this.#errorsTotal.inc(context);
        this.environment
            .log()
            .error(context, "join storage failure", str("stream", this.#config.name()), err(error));
        await callback([], error);
    }
}
export class HashMapJoinStorage extends KeyedJoinStorage {
    constructor(environment, config) {
        super(environment, config, "hashmap");
    }
}
//# sourceMappingURL=hash-map-join-storage.js.map