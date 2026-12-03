import {
    rBlobStoreFactory, rCatalogFactory, rDbFactory, rDeployGateFactory, rFileMapFactory, rSchemaFactory, rTableGroupFactory,
} from "@hhs3/rdb";
import type { Replica } from "@hhs3/replica";
import { rSetFactory } from "@hhs3/std_types";

export function registerRdbTypes(replica: Replica): void {
    replica.registerType('hhs/rdb_v1', rDbFactory);
    replica.registerType('hhs/rschema_v1', rSchemaFactory);
    replica.registerType('hhs/rcatalog_v1', rCatalogFactory);
    replica.registerType('hhs/rtable_group_v1', rTableGroupFactory);
    replica.registerType('hhs/rdeploy_gate_v1', rDeployGateFactory);
    replica.registerType('hhs/rblob_store_v1', rBlobStoreFactory);
    replica.registerType('hhs/rfile_map_v1', rFileMapFactory);
    replica.registerType('hhs/rset_v1', rSetFactory);
}
