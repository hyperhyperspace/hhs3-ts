import { dag, ForkPosition, Position } from "../src/index.js";

import { assertTrue, run } from "@hyper-hyper-space/hhs3_util/dist/test.js";

import {
    appendNodesToDag,
    createBranchingDag,
    createD1,
    createD3,
    createRandomBranchingDags,
    createRandomDag,
    createRandomDags,
    createRandomDisconnectedDags,
    createReplicaDag,
    createSideBranchDag,
    pickPositionPairs
} from "./utils/dag_create.js";
import { B64Hash, sha256 } from "@hyper-hyper-space/hhs3_crypto";
import { set } from "@hyper-hyper-space/hhs3_util";
import { json } from "@hyper-hyper-space/hhs3_json";

import { draw, graph, label } from "./utils/dag_diagram.js";
import { MemLevelIndexStore } from "../src/idx/level/level_idx_mem_store.js";

const pp = (ns: Set<B64Hash>) => Array.from(ns).map(label).sort();

const showForkPosition = (fp: ForkPosition) => {
    console.log("common:        ", pp(fp.common));
    console.log("commonFrontier:", pp(fp.commonFrontier));
    console.log("forkA:         ", pp(fp.forkA));
    console.log("forkB:         ", pp(fp.forkB));
};

const showBranches = (a: Position, b: Position) => {
    console.log("branch a", pp(a));
    console.log("branch b", pp(b));
};

const forkPositionsMatch = (f1: ForkPosition, f2: ForkPosition) => {
    if (!set.eq(f1.common, f2.common)) {
        return false;
    }

    if (!set.eq(f1.commonFrontier, f2.commonFrontier)) {
        return false;
    }

    if (!set.eq(f1.forkA, f2.forkA)) {
        return false;
    }

    if (!set.eq(f1.forkB, f2.forkB)) {
        return false;
    }

    return true;
};

const topoDagPairConstr: [() => dag.Dag, () => dag.Dag] = [
    () => {
        const store = new dag.store.MemDagStorage();
        const index = dag.idx.flat.createFlatIndex(
            store,
            new dag.idx.flat.mem.MemFlatIndexStore()
        );
        return dag.create(store, index, sha256);
    },
    () => {
        const store = new dag.store.MemDagStorage();
        const index = dag.idx.topo.createDagTopoIndex(
            store,
            new dag.idx.topo.mem.MemTopoIndexStore()
        );
        return dag.create(store, index, sha256);
    }
];

export const levelDagPairConstr: [() => dag.Dag, () => dag.Dag] = [
    () => {
        const store = new dag.store.MemDagStorage();
        const index = dag.idx.topo.createDagTopoIndex(
            store,
            new dag.idx.topo.mem.MemTopoIndexStore()
        );
        return dag.create(store, index, sha256);
    },
    () => {
        const store = new dag.store.MemDagStorage();
        const index = dag.idx.level.createDagLevelIndex(
            store,
            new dag.idx.level.mem.MemLevelIndexStore({ levelFactor: 4 })
        );
        return dag.create(store, index, sha256);
    }
];

// const mediumForkingDags = createRandomForkingDags(seed+1, 1000);
// const largeForkingDags = createRandomForkingDags(seed+2, 5000);

function stats(values: number[]): { avg: number; p85: number } {
    if (values.length === 0) {
        throw new Error("Array must not be empty");
    }

    // average
    const avg = values.reduce((sum, v) => sum + v, 0) / values.length;

    // percentile
    const sorted = [...values].sort((a, b) => a - b);
    const rank = 0.85 * (sorted.length - 1);
    const lower = Math.floor(rank);
    const upper = Math.ceil(rank);

    // linear interpolation if needed
    const p85 =
        lower === upper
            ? sorted[lower]
            : sorted[lower] + (sorted[upper] - sorted[lower]) * (rank - lower);

    return { avg, p85 };
}

export const testForkingDags = async (
    cases: { dags: Array<[dag.Dag, dag.Dag]>; branches: Array<[Position, Position]> },
    options?: { timings: boolean; timingLabels?: [string, string] }
) => {
    const timings1 = new Array<number>();
    const timings2 = new Array<number>();
    for (let i = 0; i < cases.dags.length; i++) {
        const [d1, d2] = cases.dags[i];
        const [a, b] = cases.branches[i];
        const start1 = performance.now();
        const f1 = await d1.findForkPosition(a, b);
        const end1 = performance.now();
        const start2 = performance.now();
        const f2 = await d2.findForkPosition(a, b);
        const end2 = performance.now();

        timings1.push(end1 - start1);
        timings2.push(end2 - start2);

        const commonMatches = set.eq(f1.common, f2.common);
        const commonFrontierMatches = set.eq(f1.commonFrontier, f2.commonFrontier);
        const forkAMatches = set.eq(f1.forkA, f2.forkA);
        const forkBMatches = set.eq(f1.forkB, f2.forkB);

        const match = commonMatches && commonFrontierMatches && forkAMatches && forkBMatches;

        if (!match) {
            console.log("branches:");
            showBranches(a, b);
            console.log("fork position for d1:");
            showForkPosition(f1);
            console.log("fork position for d2:");
            showForkPosition(f2);
            console.log("saving failing graph to g.dot, g.png");

            const levelTags = new Map<B64Hash, string>();
            const levels = new Set<number>();

            const idxStore = d2.getIndex().getIndexStore();

            if (idxStore instanceof MemLevelIndexStore) {
                for await (const e of d2.loadAllEntries()) {
                    const level = (await idxStore.getEntryInfo(e.hash)).level;
                    levelTags.set(e.hash, "L" + level);
                    if (level < Number.MAX_SAFE_INTEGER) {
                        levels.add(level);
                    }
                }

                for (const level of levels) {
                    const filter = async (h: B64Hash) =>
                        (await idxStore.getEntryInfo(h)).level >= level;
                    const prev = async (h: B64Hash) => idxStore.getPreds(level, h);

                    await draw(d1, "d_" + level, { filter: filter, prev: prev });
                }
            }

            await draw(d1, "d", { namedSets: [["a", a], ["b", b]], tags: levelTags });
        }

        assertTrue(commonMatches, "common mismatch for i=" + i);
        assertTrue(commonFrontierMatches, "commonFrontier mismatch for i=" + i);
        assertTrue(forkAMatches, "forkA mismatch for i=" + i);
        assertTrue(forkBMatches, "forkB mismatch for i=" + i);

        process.stdout.write(".");
    }

    const stats1 = stats(timings1);
    const stats2 = stats(timings2);

    if (options?.timings) {
        console.log();
        console.log(
            (options?.timingLabels !== undefined ? options?.timingLabels[0] : "Baseline") +
                " timings: avg=" +
                stats1.avg.toFixed(1) +
                ", p85=" +
                stats1.p85.toFixed(1)
        );
        console.log(
            (options?.timingLabels !== undefined ? options?.timingLabels[1] : "Tested") +
                " timings:   avg=" +
                stats2.avg.toFixed(1) +
                ", p85=" +
                stats2.p85.toFixed(1)
        );
        console.log("avg speedup ", (stats1.avg / stats2.avg).toFixed(1) + "X");
    }

    process.stdout.write("\n");
};

const createSuite = (tag: string, title: string, constrs: [() => dag.Dag, () => dag.Dag]) => ({
    title: "[" + tag + "] " + title,
    tests: [
        {
            name: "[" + tag + "_00] Testing forking on small random branching DAGs",
            invoke: async () => {
                const seed = 93;
                console.log("Generating test cases");
                const cases = await createRandomBranchingDags(constrs, seed, 1000, {
                    progressBar: true
                });
                console.log("Testing");
                await testForkingDags(cases);
            }
        },
        {
            name: "[" + tag + "_01] Testing forking on medium random branching DAGs",
            invoke: async () => {
                console.log("Generating test cases");
                const seed = 666;
                const cases = await createRandomBranchingDags(constrs, seed, 2000, {
                    progressBar: true
                });
                console.log("Testing");
                await testForkingDags(cases);
            }
        },
        {
            name: "[" + tag + "_02] Testing forking on large random branching DAGs",
            invoke: async () => {
                console.log("Generating test cases");
                const seed = 999;
                const cases = await createRandomBranchingDags(constrs, seed, 20000, {
                    progressBar: true
                });
                console.log("Testing");
                await testForkingDags(cases);
            }
        },
        {
            name: "[" + tag + "_03] Testing forking on small random DAGs",
            invoke: async () => {
                const seed = 33;
                console.log("Generating test cases");
                const cases = await createRandomDags(constrs, seed, 1000, {
                    progressBar: true
                });
                console.log("Testing");
                await testForkingDags(cases);
            }
        },
        {
            name: "[" + tag + "_04] Testing forking on medium random DAGs",
            invoke: async () => {
                console.log("Generating test cases");
                const seed = 66;
                const cases = await createRandomDags(constrs, seed, 5000, {
                    progressBar: true
                });
                console.log("Testing");
                await testForkingDags(cases);
            }
        },
        {
            name: "[" + tag + "_05] Testing forking on large random DAGs",
            invoke: async () => {
                console.log("Generating test cases");
                const seed = 99;
                const cases = await createRandomDags(constrs, seed, 20000, {
                    progressBar: true
                });
                console.log("Testing");
                await testForkingDags(cases);
            }
        },
        {
            name: "[" + tag + "_06] Testing forking on small disconnected DAGs w/connected branches",
            invoke: async () => {
                console.log("Generating test cases");
                const seed = 31;
                const cases = await createRandomDisconnectedDags(constrs, seed, 1000, {
                    connectedBranches: true,
                    progressBar: true
                });
                console.log("Testing");
                await testForkingDags(cases);
            }
        },
        {
            name: "[" + tag + "_07] Testing forking on medium disconnected DAGs w/connected branches",
            invoke: async () => {
                console.log("Generating test cases");
                const seed = 61;
                const cases = await createRandomDisconnectedDags(constrs, seed, 5000, {
                    connectedBranches: true,
                    progressBar: true
                });
                console.log("Testing");
                await testForkingDags(cases);
            }
        },
        {
            name: "[" + tag + "_08] Testing forking on large disconnected DAGs w/connected branches",
            invoke: async () => {
                console.log("Generating test cases");
                const seed = 91;
                const cases = await createRandomDisconnectedDags(constrs, seed, 20000, {
                    connectedBranches: true,
                    progressBar: true
                });
                console.log("Testing");
                await testForkingDags(cases);
            }
        },
        {
            name: "[" + tag + "_09] Testing forking on small disconnected DAGs w/disconnected branches",
            invoke: async () => {
                console.log("Generating test cases");
                const seed = 31;
                const cases = await createRandomDisconnectedDags(constrs, seed, 1000, {
                    connectedBranches: false,
                    progressBar: true
                });
                console.log("Testing");
                await testForkingDags(cases);
            }
        },
        {
            name: "[" + tag + "_10] Testing forking on medium disconnected DAGs w/disconnected branches",
            invoke: async () => {
                console.log("Generating test cases");
                const seed = 61;
                const cases = await createRandomDisconnectedDags(constrs, seed, 5000, {
                    connectedBranches: false,
                    progressBar: true
                });
                console.log("Testing");
                await testForkingDags(cases);
            }
        },
        {
            name: "[" + tag + "_11] Testing forking on large disconnected DAGs w/disconnected branches",
            invoke: async () => {
                console.log("Generating test cases");
                const d1 = topoDagPairConstr[0]();

                const seed = 91;
                const cases = await createRandomDisconnectedDags(constrs, seed, 20000, {
                    connectedBranches: false,
                    progressBar: true
                });
                console.log("Testing");
                await testForkingDags(cases);
            }
        }
    ]
});

const topoSuite = createSuite(
    "FORK_TOPO",
    "Test Topological Fork Analysis Solution",
    topoDagPairConstr
);
const levelSuite = createSuite(
    "FORK_LEVEL",
    "Test Level-index Fork Analysis Solution",
    levelDagPairConstr
);

// The tests below are for the level index only. They use histories where
// entries get far from the first one, so that the index has entries of several
// levels, and positions with a short branch that hangs from an old entry: the
// walk at one level finds such a branch on its own, and needs the level above
// to tell whether the entry it hangs from is in both histories.

const newTopoDag = levelDagPairConstr[0];

const newLevelDag = (levelFactor: number): [dag.Dag, MemLevelIndexStore] => {
    const store = new dag.store.MemDagStorage();
    const indexStore = new dag.idx.level.mem.MemLevelIndexStore({ levelFactor: levelFactor });
    return [dag.create(store, dag.idx.level.createDagLevelIndex(store, indexStore), sha256), indexStore];
};

// The fork position of each pair by the level index, against the topo index's.
const testForkParity = async (topo: dag.Dag, level: dag.Dag, pairs: Array<[Position, Position]>) => {
    for (const [a, b] of pairs) {
        const expected = await topo.findForkPosition(a, b);
        const actual = await level.findForkPosition(a, b);

        const match = forkPositionsMatch(expected, actual);

        if (!match) {
            console.log("branches:");
            showBranches(a, b);
            console.log("fork position for the topo index:");
            showForkPosition(expected);
            console.log("fork position for the level index:");
            showForkPosition(actual);
        }

        assertTrue(match, "fork position mismatch between the topo and the level index");
    }
};

levelSuite.tests.push(
    {
        name: "[FORK_LEVEL_12] A side entry that hangs far below the common frontier (small chains)",
        invoke: async () => {

            // A main chain m[0] <- m[1] <- ... and a side entry written after
            // m[at], that nothing follows. The fork position of {side, m[a]}
            // and {m[b]}, with at < a < b: the side entry is all the first
            // position alone has, and it hangs from m[at], that both have.
            const check = async (levelFactor: number, length: number, at: number, a: number, b: number) => {

                const [d] = newLevelDag(levelFactor);

                const m = new Array<B64Hash>();
                let side: B64Hash | undefined = undefined;

                for (let k = 0; k < length; k++) {
                    m.push(await d.append({ k: k }, {}, new Set<B64Hash>(k === 0 ? [] : [m[k - 1]])));
                    if (k === at) {
                        side = await d.append({ side: k }, {}, new Set<B64Hash>([m[k]]));
                    }
                }

                const f = await d.findForkPosition(new Set<B64Hash>([side!, m[a]]), new Set<B64Hash>([m[b]]));

                const where = " (level factor " + levelFactor + ", chain of " + length + ", side entry after " + at + ", positions {side, " + a + "} and {" + b + "})";

                if (!(set.eq(f.commonFrontier, new Set([m[a]])) && set.eq(f.common, new Set([m[at], m[a]])) && set.eq(f.forkA, new Set([side!])) && set.eq(f.forkB, new Set([m[a + 1]])))) {
                    console.log("side entry:", label(side!), "m[" + at + "]:", label(m[at]), "m[" + a + "]:", label(m[a]), "m[" + (a + 1) + "]:", label(m[a + 1]));
                    showForkPosition(f);
                }

                assertTrue(set.eq(f.commonFrontier, new Set([m[a]])), "commonFrontier mismatch" + where);
                assertTrue(set.eq(f.common, new Set([m[at], m[a]])), "common mismatch" + where);
                assertTrue(set.eq(f.forkA, new Set([side!])), "forkA mismatch" + where);
                assertTrue(set.eq(f.forkB, new Set([m[a + 1]])), "forkB mismatch" + where);
            };

            // The shortest chain where an entry of level 1 lies between the side
            // entry and the reach of the walk at level 0: 2f + 2 entries.
            for (const levelFactor of [2, 4, 8, 64]) {
                await check(levelFactor, 2 * levelFactor + 2, 0, 2 * levelFactor, 2 * levelFactor + 1);
            }

            // At the level factor the stores use, further from the first entry.
            await check(64, 200, 10, 150, 199);
            await check(64, 400, 70, 300, 399);
        }
    },
    {
        name: "[FORK_LEVEL_13] An entry against the ones written shortly before it (small histories written by syncing replicas)",
        invoke: async () => {

            // What a projection pass asks about its start and its end. The
            // later entry often has the earlier one in its history, and with it
            // a few entries of another replica that hang from an older one.
            const check = async (levelFactor: number, seed: number, size: number, last: number, before: number) => {

                const topo = newTopoDag();
                const [level] = newLevelDag(levelFactor);

                const entries = await createReplicaDag([topo, level], seed, size, { syncRate: 0.3 });

                const pairs = new Array<[Position, Position]>();

                for (let i = Math.max(1, size - last); i < size; i++) {
                    for (let k = Math.max(0, i - before); k < i; k++) {
                        pairs.push([new Set<B64Hash>([entries[k]]), new Set<B64Hash>([entries[i]])]);
                    }
                }

                await testForkParity(topo, level, pairs);
            };

            await check(4, 13, 200, 200, 20);
            await check(8, 23, 200, 200, 20);

            // The level factor the stores use: the last 60 entries of the history.
            await check(64, 1, 482, 60, 20);
        }
    },
    {
        name: "[FORK_LEVEL_14] Positions of several entries (small histories written by syncing replicas, small chains with side branches)",
        invoke: async () => {

            for (const levelFactor of [4, 8, 64]) {

                const topo = newTopoDag();
                const [level] = newLevelDag(levelFactor);

                const entries = await createReplicaDag([topo, level], 1, 500, { syncRate: 0.3 });

                await testForkParity(topo, level, pickPositionPairs(entries, 2002, 300, 40));
            }

            // At a level factor of 64 a chain this short has too few entries of
            // level 1 to tell anything: [FORK_LEVEL_15] has a long one.
            for (const levelFactor of [4, 8]) {

                const topo = newTopoDag();
                const [level] = newLevelDag(levelFactor);

                const entries = await createSideBranchDag([topo, level], 5, 500, { reach: 3 * levelFactor });

                await testForkParity(topo, level, pickPositionPairs(entries, 3003, 300, 3 * levelFactor));
            }
        }
    },
    {
        name: "[FORK_LEVEL_15] Positions of several entries at the level factor the stores use (long chain with side branches, small number of positions)",
        invoke: async () => {

            const topo = newTopoDag();
            const [level, indexStore] = newLevelDag(64);

            // No side branch is merged back, so that the entries of the chain
            // get far enough from the first one for a level 2: 4,096 steps.
            console.log("Generating a long chain with side branches");
            const entries = await createSideBranchDag([topo, level], 7, 9000, { reach: 200, mergeRate: 0 });

            let levels = 0;
            for (const e of entries) {
                const entryLevel = (await indexStore.getEntryInfo(e)).level;
                if (entryLevel < Number.MAX_SAFE_INTEGER && entryLevel > levels) {
                    levels = entryLevel;
                }
            }

            assertTrue(levels >= 2, "the history has no entry of level 2");

            console.log("Testing fork position parity");
            await testForkParity(topo, level, pickPositionPairs(entries, 4004, 400, 200));
        }
    }
);

export { topoSuite, levelSuite };

