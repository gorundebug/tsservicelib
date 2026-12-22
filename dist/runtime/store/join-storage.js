import { JoinStorageType, joinStorageType } from "../config/types.js";
import { HashMapJoinStorage } from "./hash-map-join-storage.js";
export function makeJoinStorage(group, environment, config) {
    switch (joinStorageType(group)) {
        case JoinStorageType.HashMap:
            return new HashMapJoinStorage(environment, config);
        default:
            throw new Error(`join storage type ${String(joinStorageType(group))} is not supported`);
    }
}
//# sourceMappingURL=join-storage.js.map