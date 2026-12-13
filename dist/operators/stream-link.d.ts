import type { StreamConfig } from "../runtime/config/types.js";
import type { RuntimeEnvironment } from "../runtime/environment/runtime-environment.js";
import type { RuntimeStream } from "../runtime/stream.js";
/**
 * Package-internal equivalent of Go's streamLink. Internal graph edges keep
 * the identity and live configuration of the operator that owns them.
 */
export declare abstract class StreamLink implements RuntimeStream {
    #private;
    protected constructor(stream: RuntimeStream);
    get id(): number;
    get name(): string;
    get transformationName(): string;
    runtimeEnvironment(): RuntimeEnvironment;
    config(): StreamConfig;
}
//# sourceMappingURL=stream-link.d.ts.map