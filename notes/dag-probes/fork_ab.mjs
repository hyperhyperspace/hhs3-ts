// Two versions of the level index's fork code in one process, on the same index store, calls interleaved.
// The histories and the question are those of dag's [FORK_BENCH] benchmarks. It removes the noise of comparing
// two processes: any difference left is the code's.
// Run from <base>/modules/dag:  BASE=<tree> FIX=<tree> LF=4 CASE=0 REPS=40 node --import ../../register.mjs fork_ab.mjs
const BASE = process.env.BASE, FIX = process.env.FIX;
const { createBranchingDag } = await import(`${BASE}/modules/dag/test/utils/dag_create.ts`);
const { dag } = await import(`${BASE}/modules/dag/src/index.ts`);
const { sha256 } = await import(`${BASE}/modules/crypto/dist/index.js`);
const versions = [
    ['today', (await import(`${BASE}/modules/dag/dist/index.js`)).dag.idx.level.findForkPositionUsingLevelIndex],
    ['fix', (await import(`${FIX}/modules/dag/dist/index.js`)).dag.idx.level.findForkPositionUsingLevelIndex],
];
const LF = Number(process.env.LF ?? 4), REPS = Number(process.env.REPS ?? 40);
// seed, size and number of histories of FORK_BENCH_00 .. _03
const CASES = [[93, 10000, 20], [94, 20000, 10], [95, 50000, 5], [93, 100000, 4]];
const [seed, size, count] = CASES[Number(process.env.CASE ?? 0)];
// the PRNG of test/utils/dag_create.ts, which is not exported
let state = seed >>> 0; const nextInt = (min, max) => { state = (1664525 * state + 1013904223) >>> 0; return Math.floor((state / 0x100000000) * (max - min + 1)) + min; };

const median = (v) => [...v].sort((x, y) => x - y)[v.length >> 1];
const avg = (v) => v.reduce((x, y) => x + y, 0) / v.length;
const eq = (x, y) => x.size === y.size && [...x].every((h) => y.has(h));
const ms = { today: [], fix: [] }, rd = { today: [], fix: [] }; let differ = 0;

for (let i = 0; i < count; i++) {
    const st = new dag.store.MemDagStorage(); const ix = new dag.idx.level.mem.MemLevelIndexStore({ levelFactor: LF });
    const d = dag.create(st, dag.idx.level.createDagLevelIndex(st, ix), sha256);
    const [a, b] = await createBranchingDag(d, nextInt(0, 2000000000), size);
    for (let w = 0; w < 5; w++) for (const [, f] of versions) await f(ix, a, b);
    const t = { today: [], fix: [] };
    for (let r = 0; r < REPS; r++) {
        const order = r % 2 === 0 ? versions : [versions[1], versions[0]];
        for (const [name, f] of order) { const t0 = performance.now(); await f(ix, a, b); t[name].push(performance.now() - t0); }
    }
    ms.today.push(median(t.today)); ms.fix.push(median(t.fix));
    // reads, counted in a separate pass
    let reads = 0; const gp = ix.getPreds, gi = ix.getEntryInfo;
    ix.getPreds = (l, n) => { reads++; return gp(l, n); }; ix.getEntryInfo = (n) => { reads++; return gi(n); };
    const res = {};
    for (const [name, f] of versions) { reads = 0; res[name] = await f(ix, a, b); rd[name].push(reads); }
    if (!['commonFrontier', 'common', 'forkA', 'forkB'].every((k) => eq(res.today[k], res.fix[k]))) differ++;
}
const ratios = ms.today.map((x, i) => ms.fix[i] / x);
console.log(`${size} entries, ${count} histories, factor ${LF}: reads per call ${Math.round(avg(rd.today))} today, ${Math.round(avg(rd.fix))} with the fix | ms per call ${avg(ms.today).toFixed(2)} today, ${avg(ms.fix).toFixed(2)} with the fix | fix against today, per history: median ${((median(ratios) - 1) * 100).toFixed(1)}%, from ${((Math.min(...ratios) - 1) * 100).toFixed(1)}% to ${((Math.max(...ratios) - 1) * 100).toFixed(1)}% | answers that differ: ${differ}`);
