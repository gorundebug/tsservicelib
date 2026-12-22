import type { JoinStorageGroup } from "../config/types.js";
import type { RuntimeEnvironment } from "../environment/runtime-environment.js";
import type { JoinStorage, JoinStorageConfig, JoinStorageOptions } from "./join-storage.js";
export declare function makeExternalJoinStorage<K>(group: JoinStorageGroup, environment: RuntimeEnvironment, config: JoinStorageConfig, options: JoinStorageOptions<K>): JoinStorage<K>;
//# sourceMappingURL=join-payload.d.ts.map