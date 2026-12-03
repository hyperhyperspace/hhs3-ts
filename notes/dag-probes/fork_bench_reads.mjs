// The histories and the question of dag's [FORK_BENCH] benchmarks (test/forking_benchmarks.ts): a trunk, then two long
// branches, and the fork position of the two branch ends. For the topo index and the level index it reports index reads
// per call (exact) and time per call (median of REPS calls per history, then the average and the 85th percentile over
// histories, as the benchmark prints them).
// Run from <tree>/modules/dag:  TREE=<tree> LF=4 CASE=0 REPS=15 node --import ../../register.mjs fork_bench_reads.mjs
const T = process.env.TREE;
const { createRandomBranchingDags, createRandomDags, createRandomDisconnectedDags } = await import(`${T}/modules/dag/test/utils/dag_create.ts`);
const { dag } = await import(`${T}/modules/dag/src/index.ts`);
const { sha256 } = await import(`${T}/modules/crypto/dist/index.js`);
const LF = Number(process.env.LF ?? 4), REPS = Number(process.env.REPS ?? 15);
// seed, size and number of histories of FORK_BENCH_00 .. _03
const CASES = [[93, 10000, 20], [94, 20000, 10], [95, 50000, 5], [93, 100000, 4]];
const [seed, size, count] = CASES[Number(process.env.CASE ?? 0)];
const instances = Number(process.env.COUNT ?? count);

const topoStores = [], levelStores = [];
const constrs = [
    () => { const st = new dag.store.MemDagStorage(); const ix = new dag.idx.topo.mem.MemTopoIndexStore(); topoStores.push(ix); return dag.create(st, dag.idx.topo.createDagTopoIndex(st, ix), sha256); },
    () => { const st = new dag.store.MemDagStorage(); const ix = new dag.idx.level.mem.MemLevelIndexStore({ levelFactor: LF }); levelStores.push(ix); return dag.create(st, dag.idx.level.createDagLevelIndex(st, ix), sha256); },
];
// GEN=random | disconnected: the histories of the suite's [FORK_LEVEL_03..11] tests instead (every entry after one to five
// entries picked among all earlier ones; always 20 histories). SEED= SIZE= set them.
const GEN = process.env.GEN ?? 'branching';
const gseed = Number(process.env.SEED ?? seed), gsize = Number(process.env.SIZE ?? size);
const cases = GEN === 'random' ? await createRandomDags(constrs, gseed, gsize)
    : GEN === 'disconnected' ? await createRandomDisconnectedDags(constrs, gseed, gsize, { connectedBranches: process.env.CONNECTED === '1' })
    : await createRandomBranchingDags(constrs, gseed, gsize, { instanceCount: instances });

let reads = 0;
for (const ix of topoStores) { const gp = ix.getPreds, gt = ix.getTopoIndex; ix.getPreds = (n) => { reads++; return gp(n); }; ix.getTopoIndex = (n) => { reads++; return gt(n); }; }
for (const ix of levelStores) { const gp = ix.getPreds, gi = ix.getEntryInfo; ix.getPreds = (l, n) => { reads++; return gp(l, n); }; ix.getEntryInfo = (n) => { reads++; return gi(n); }; }

const median = (v) => [...v].sort((x, y) => x - y)[v.length >> 1];
const p85 = (v) => { const s = [...v].sort((x, y) => x - y); const r = 0.85 * (s.length - 1), lo = Math.floor(r), hi = Math.ceil(r); return lo === hi ? s[lo] : s[lo] + (s[hi] - s[lo]) * (r - lo); };
const avg = (v) => v.reduce((x, y) => x + y, 0) / v.length;
const eq = (x, y) => x.size === y.size && [...x].every((h) => y.has(h));

const out = { topo: { ms: [], reads: [] }, level: { ms: [], reads: [] } }; let differ = 0; const sizes = [];
for (let i = 0; i < cases.dags.length; i++) {
    const [d1, d2] = cases.dags[i]; const [a, b] = cases.branches[i]; sizes.push(a.size + '+' + b.size);
    let f1, f2;
    for (const [name, d] of [['topo', d1], ['level', d2]]) {
        const ms = [];
        for (let r = 0; r < REPS; r++) { reads = 0; const t0 = performance.now(); const f = await d.findForkPosition(a, b); ms.push(performance.now() - t0); if (name === 'topo') f1 = f; else f2 = f; }
        out[name].ms.push(median(ms)); out[name].reads.push(reads);
    }
    if (!(eq(f1.commonFrontier, f2.commonFrontier) && eq(f1.common, f2.common) && eq(f1.forkA, f2.forkA) && eq(f1.forkB, f2.forkB))) differ++;
}
const line = (name) => `${name.padEnd(6)} reads per call: avg ${Math.round(avg(out[name].reads))}, max ${Math.max(...out[name].reads)} | ms per call: avg ${avg(out[name].ms).toFixed(2)}, p85 ${p85(out[name].ms).toFixed(2)}`;
console.log(`${GEN}, ${gsize} entries, ${cases.dags.length} histories, factor ${LF}; entries in the two positions: ${sizes.join(' ')}`);
console.log('  ' + line('topo'));
console.log('  ' + line('level'));
console.log(`  level against topo: ${(avg(out.topo.reads) / avg(out.level.reads)).toFixed(1)}x fewer reads, ${(avg(out.topo.ms) / avg(out.level.ms)).toFixed(1)}x faster; answers that differ: ${differ}`);
