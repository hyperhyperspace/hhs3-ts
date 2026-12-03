// A shape made to cost the prototype as much as possible: a main chain, and one entry that merges K stale side
// entries, each hanging from a different old stretch of the chain. A position near that merge reaches K old
// higher-level entries through entries of level 0 only. Projected in full, all K go to the level above;
// reduced to a minimal cover, one does.
// Both versions of the fork code run on the same index store. Reads per call, and whether the answer is the topo index's.
// BASE=<tree> FIX=<tree> LF=64 N=20000 M=15000 GAP=97 node fork_stale_merge.mjs
const BASE = process.env.BASE, FIX = process.env.FIX;
const { dag } = await import(`${BASE}/modules/dag/dist/index.js`);
const { sha256 } = await import(`${BASE}/modules/crypto/dist/index.js`);
const fixFork = (await import(`${FIX}/modules/dag/dist/index.js`)).dag.idx.level.findForkPositionUsingLevelIndex;
const baseFork = dag.idx.level.findForkPositionUsingLevelIndex;
const LF = Number(process.env.LF ?? 64), N = Number(process.env.N ?? 20000), M = Number(process.env.M ?? 15000), GAP = Number(process.env.GAP ?? 97);
const eq = (x, y) => x.size === y.size && [...x].every((h) => y.has(h));
const same = (x, y) => ['commonFrontier', 'common', 'forkA', 'forkB'].every((k) => eq(x[k], y[k]));

console.log(`factor ${LF}, main chain of ${N} entries, entry ${M} merges K stale side entries (one every ${GAP} entries back)`);
for (const K of (process.env.KS ?? '0,5,30,100').split(',').map(Number)) {
    const st = new dag.store.MemDagStorage(); const ix = new dag.idx.level.mem.MemLevelIndexStore({ levelFactor: LF });
    const level = dag.create(st, dag.idx.level.createDagLevelIndex(st, ix), sha256);
    const ts = new dag.store.MemDagStorage(); const tix = new dag.idx.topo.mem.MemTopoIndexStore();
    const topo = dag.create(ts, dag.idx.topo.createDagTopoIndex(ts, tix), sha256);
    const add = async (payload, after) => { const h = await level.append(payload, {}, after); await topo.append(payload, {}, after); return h; };
    const main = [];
    for (let k = 0; k < N; k++) {
        const after = new Set(k === 0 ? [] : [main[k - 1]]);
        if (k === M) for (let j = 1; j <= K; j++) after.add(await add({ side: j }, new Set([main[M - j * GAP - 3]])));
        main.push(await add({ k }, after));
    }
    let reads = 0; const gp = ix.getPreds, gi = ix.getEntryInfo;
    ix.getPreds = (l, n) => { reads++; return gp(l, n); }; ix.getEntryInfo = (n) => { reads++; return gi(n); };
    let treads = 0; const tgp = tix.getPreds, tgt = tix.getTopoIndex;
    tix.getPreds = (n) => { treads++; return tgp(n); }; tix.getTopoIndex = (n) => { treads++; return tgt(n); };
    console.log(`  K = ${K}`);
    for (const [name, a, b] of [
        ['an entry 10 before the merge and one 10 after', M - 10, M + 10],
        ['the merge entry and one 10 after', M, M + 10],
        ['entries 10 and 20 after the merge', M + 10, M + 20],
        ['entries 200 and 210 after the merge', M + 200, M + 210],
        ['the merge entry and the last entry', M, N - 1],
        ['entries 2000 before the merge and the last', M - 2000, N - 1],
    ]) {
        const A = new Set([main[a]]), B = new Set([main[b]]);
        treads = 0; const want = await topo.findForkPosition(A, B); const tr = treads;
        reads = 0; const r1 = await baseFork(ix, A, B); const n1 = reads;
        reads = 0; const r2 = await fixFork(ix, A, B); const n2 = reads;
        console.log(`    ${name.padEnd(46)} reads: topo ${String(tr).padStart(6)} | level today ${String(n1).padStart(6)}${same(r1, want) ? '      ' : ' WRONG'} | level with the fix ${String(n2).padStart(6)}${same(r2, want) ? '' : ' WRONG'}`);
    }
}
