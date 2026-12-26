import type { ServiceEnvironment, RuntimeEnvironment, ConfigListenerIdentity } from "./runtime-environment.js";
import type { SubStreamCaller } from "../substream-calls.js";
/**
 * Generated maker binding; no mutable global current-node state.
 * Listeners belong to the identity. SubStream calls belong to the stream the
 * maker serves: the maker of an endpoint function passes it separately because
 * several streams can share an endpoint.
 */
export declare function configListenerEnvironment(environment: RuntimeEnvironment, identity: ConfigListenerIdentity, stream?: SubStreamCaller): ServiceEnvironment;
//# sourceMappingURL=config-listener-environment.d.ts.map