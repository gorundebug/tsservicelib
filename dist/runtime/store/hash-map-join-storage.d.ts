import type { Context, MessageContext } from "../context.js";
import type { RuntimeEnvironment } from "../environment/runtime-environment.js";
import type { JoinStorage, JoinStorageConfig, JoinValueCallback } from "./join-storage.js";
import { type JoinPayload, type JoinSerializer } from "./join-payload-codec.js";
/** Event-loop implementation of Go's two-generation HashMapJoinStorage. */
export declare class KeyedJoinStorage<K> implements JoinStorage<K> {
    #private;
    private readonly environment;
    private readonly payload?;
    private readonly serializer?;
    constructor(environment: RuntimeEnvironment, config: JoinStorageConfig, name: string, payload?: JoinPayload | undefined, serializer?: JoinSerializer<K> | undefined);
    size(): number;
    start(context: Context): void | Promise<void>;
    stop(context: Context): Promise<void>;
    joinValue(context: MessageContext, key: K, index: number, value: unknown, callback: JoinValueCallback): Promise<void>;
    private releaseAdmission;
    private effectiveTTL;
    private expired;
    private findLive;
    private createItem;
    private armDeadline;
    private locate;
    private removeAt;
    private armRotation;
    private rotate;
    private readValues;
    private writeValues;
    private deleteValues;
    private reportError;
}
export declare class HashMapJoinStorage<K> extends KeyedJoinStorage<K> {
    constructor(environment: RuntimeEnvironment, config: JoinStorageConfig);
}
//# sourceMappingURL=hash-map-join-storage.d.ts.map