// One case: a main chain m0..m(N-1) and a side entry s written after m(A). Fork position of {s, m(B)} and {m(C)},
// flat index against level index. TREE= LF= N= A= B= C=
const T = process.env.TREE;
const { dag } = await import(`${T}/modules/dag/dist/index.js`);
const { sha256 } = await import(`${T}/modules/crypto/dist/index.js`);
const LF = Number(process.env.LF ?? 64), N = Number(process.env.N ?? 130), a = Number(process.env.A ?? 0), b = Number(process.env.B ?? N - 2), c = Number(process.env.C ?? N - 1);
const mk = (level) => { const st = new dag.store.MemDagStorage(); return dag.create(st, level ? dag.idx.level.createDagLevelIndex(st, new dag.idx.level.mem.MemLevelIndexStore({ levelFactor: LF })) : dag.idx.flat.createFlatIndex(st, new dag.idx.flat.mem.MemFlatIndexStore()), sha256); };
const flat = mk(false), level = mk(true); const m = []; let s; const name = new Map();
for (let k = 0; k < N; k++) {
    const after = k === 0 ? new Set() : new Set([m[k - 1]]);
    const h = await flat.append({ k }, {}, after); await level.append({ k }, {}, after); m.push(h); name.set(h, 'm' + k);
    if (k === a) { s = await flat.append({ side: a }, {}, new Set([h])); await level.append({ side: a }, {}, new Set([h])); name.set(s, 's'); }
}
const show = (p) => '{' + [...p].map((h) => name.get(h)).sort().join(',') + '}';
const A = new Set([s, m[b]]), B = new Set([m[c]]);
const ff = await flat.findForkPosition(A, B), fl = await level.findForkPosition(A, B);
const eq = (x, y) => x.size === y.size && [...x].every((h) => y.has(h));
const ok = eq(ff.commonFrontier, fl.commonFrontier) && eq(ff.common, fl.common) && eq(ff.forkA, fl.forkA) && eq(ff.forkB, fl.forkB);
console.log(`factor ${LF}, main chain m0..m${N - 1}, side entry s after m${a}; fork position of {s, m${b}} and {m${c}}: ${ok ? 'same' : 'DIFFERENT'}`);
if (!ok) { console.log(`    flat:  commonFrontier ${show(ff.commonFrontier)} common ${show(ff.common)} forkA ${show(ff.forkA)} forkB ${show(ff.forkB)}`); console.log(`    level: commonFrontier ${show(fl.commonFrontier)} common ${show(fl.common)} forkA ${show(fl.forkA)} forkB ${show(fl.forkB)}`); }
