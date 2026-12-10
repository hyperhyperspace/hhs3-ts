import { testing } from "@hhs3/util";

import { schemaModelTests } from "./schema_model_tests.js";
import { canonicalTests } from "./canonical_tests.js";
import { formatPredicateTests } from "./format_predicate_tests.js";
import { payloadFormatTests } from "./payload_format_tests.js";
import { rowIdTests } from "./row_id_tests.js";
import { rschemaTests } from "./rschema_tests.js";
import { rschemaForkTests } from "./rschema_fork_tests.js";
import { catalogTests } from "./catalog_tests.js";
import { rdeployGateTests } from "./rdeploy_gate_tests.js";
import { instantiateTests } from "./instantiate_tests.js";
import { rdbCatalogTests } from "./rdb_catalog_tests.js";
import { rtableGroupTests } from "./rtable_group_tests.js";
import { rtableLwwTests } from "./rtable_lww_tests.js";
import { rtableVoidMemoTests } from "./rtable_void_memo_tests.js";
import { verdictReadsTests } from "./verdict_reads_tests.js";
import { rtableBundleTests } from "./rtable_bundle_tests.js";
import { rtableEnforceTests } from "./rtable_enforce_tests.js";
import { rtableXGroupTests } from "./rtable_xgroup_tests.js";
import { rtableObserveGateTests } from "./rtable_observe_gate_tests.js";
import { preparedEntryTests } from "./prepared_entry_tests.js";
import { observedCutTests } from "./observed_cut_tests.js";
import { rtablePermTests } from "./rtable_perm_tests.js";
import { rtableIdentityTests } from "./rtable_identity_tests.js";
import { rfilesTests } from "./rfiles_tests.js";
import { replayTests } from "./replay_tests.js";
import { rtableQueryTests } from "./rtable_query_tests.js";
import { rtableDeployTests } from "./rtable_deploy_tests.js";
import { columnIncarnationTests } from "./column_incarnation_tests.js";
import { rdbSyncTests } from "./rdb_sync_tests.js";
import { rdbFullSyncTests } from "./rdb_full_sync_tests.js";
import { usersPeerTests } from "./users_peer_tests.js";
import { opDeltaTests } from "./op_delta_tests.js";
import { deltaBoundTests } from "./delta_bound_tests.js";
import { groupDeltaParityTests } from "./delta_parity/group_parity_tests.js";
import { phase1RegressionTests } from "./phase1_regressions.js";
import { touchRuleTests } from "./touch_rule_tests.js";
import { observerFrameTests } from "./observer_frame_tests.js";
import { parseTestFilters } from "./delta_parity/parity.js";

async function main() {

    const allTests = new Map<string, Array<{ name: string, invoke: () => Promise<void> }>>();

    const filters = parseTestFilters(process.argv.slice(2));

    allTests.set(schemaModelTests.title, schemaModelTests.tests);
    allTests.set(canonicalTests.title, canonicalTests.tests);
    allTests.set(formatPredicateTests.title, formatPredicateTests.tests);
    allTests.set(payloadFormatTests.title, payloadFormatTests.tests);
    allTests.set(rowIdTests.title, rowIdTests.tests);
    allTests.set(rschemaTests.title, rschemaTests.tests);
    allTests.set(rschemaForkTests.title, rschemaForkTests.tests);
    allTests.set(catalogTests.title, catalogTests.tests);
    allTests.set(rdeployGateTests.title, rdeployGateTests.tests);
    allTests.set(instantiateTests.title, instantiateTests.tests);
    allTests.set(rdbCatalogTests.title, rdbCatalogTests.tests);
    allTests.set(rtableGroupTests.title, rtableGroupTests.tests);
    allTests.set(rtableLwwTests.title, rtableLwwTests.tests);
    allTests.set(rtableVoidMemoTests.title, rtableVoidMemoTests.tests);
    allTests.set(verdictReadsTests.title, verdictReadsTests.tests);
    allTests.set(rtableBundleTests.title, rtableBundleTests.tests);
    allTests.set(rtableEnforceTests.title, rtableEnforceTests.tests);
    allTests.set(rtableXGroupTests.title, rtableXGroupTests.tests);
    allTests.set(rtableObserveGateTests.title, rtableObserveGateTests.tests);
    allTests.set(preparedEntryTests.title, preparedEntryTests.tests);
    allTests.set(observedCutTests.title, observedCutTests.tests);
    allTests.set(rtablePermTests.title, rtablePermTests.tests);
    allTests.set(rtableIdentityTests.title, rtableIdentityTests.tests);
    allTests.set(rfilesTests.title, rfilesTests.tests);
    allTests.set(replayTests.title, replayTests.tests);
    allTests.set(rtableQueryTests.title, rtableQueryTests.tests);
    allTests.set(rtableDeployTests.title, rtableDeployTests.tests);
    allTests.set(columnIncarnationTests.title, columnIncarnationTests.tests);
    allTests.set(rdbSyncTests.title, rdbSyncTests.tests);
    allTests.set(rdbFullSyncTests.title, rdbFullSyncTests.tests);
    allTests.set(usersPeerTests.title, usersPeerTests.tests);
    allTests.set(opDeltaTests.title, opDeltaTests.tests);
    allTests.set(deltaBoundTests.title, deltaBoundTests.tests);
    allTests.set(groupDeltaParityTests.title, groupDeltaParityTests.tests);
    allTests.set(phase1RegressionTests.title, phase1RegressionTests.tests);
    allTests.set(touchRuleTests.title, touchRuleTests.tests);
    allTests.set(observerFrameTests.title, observerFrameTests.tests);

    console.log('Running tests for Hyper Hyper Space v3 rdb module' + (filters.length > 0 ? ' (applying filter: ' + filters.toString() + ')' : '') + '\n');

    for (const [title, tests] of allTests.entries()) {
        console.log(title);

        for (const test of tests) {

            let match = true;
            for (const filter of filters) {
                match = match && (test.name.indexOf(filter) >= 0);
            }

            if (match) {
                // A default per-test timeout so a hung test fails the run
                // instead of blocking CI. Delta-parity sweeps legitimately run
                // long, so they get a wider bound. NOTE: the void guard's
                // in-flight fail-safe (group.ts) is what catches a dropped
                // VerdictEvaluation — that spins purely in microtasks and would never
                // reach this timer; the timer covers everything that does yield.
                const timeoutMs = title.indexOf('DELTA_PARITY') >= 0 ? 600_000 : 60_000;
                testing.exitIfFailed(await testing.run(test.name, test.invoke, { timeoutMs }));
            } else {
                await testing.skip(test.name);
            }
        }

        console.log();
    }
}

main();
