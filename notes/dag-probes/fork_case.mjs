// One case at the production level factor: the fork position of two single entries of an rdb-shaped
// history (3 replicas, each writing after its whole frontier, syncing before 30% of writes), 14,000 entries.
// The flat and topo indexes arbitrate. TREE=<tree>
const T = process.env.TREE;
const { dag } = await import(`${T}/modules/dag/dist/index.js`);
const { sha256 } = await import(`${T}/modules/crypto/dist/index.js`);
const { json } = await import(`${T}/modules/json/dist/index.js`);
const SIZE = 14000, REPLICAS = 3, SYNC = 0.3, seed = 1;
const mk = (f) => { const st = new dag.store.MemDagStorage(); return dag.create(st, f(st), sha256); };
const topo = mk((st) => dag.idx.topo.createDagTopoIndex(st, new dag.idx.topo.mem.MemTopoIndexStore()));
const flat = mk((st) => dag.idx.flat.createFlatIndex(st, new dag.idx.flat.mem.MemFlatIndexStore()));
const level = mk((st) => dag.idx.level.createDagLevelIndex(st, new dag.idx.level.mem.MemLevelIndexStore({ levelFactor: 64 })));
function prng(seed) { let s = seed >>> 0; return () => { s = (s + 0x6D2B79F5) >>> 0; let t = s; t = Math.imul(t ^ (t >>> 15), t | 1); t ^= t + Math.imul(t ^ (t >>> 7), t | 61); return ((t ^ (t >>> 14)) >>> 0) / 4294967296; }; }
const rnd = prng(seed * 104729), int = (lo, hi) => lo + Math.floor(rnd() * (hi - lo + 1));
const order = new Map(), nodes = [], prevs = [];
const frontiers = Array.from({ length: REPLICAS }, () => new Set());
for (let i = 0; i < SIZE; i++) {
    const r = int(0, REPLICAS - 1);
    if (rnd() < SYNC) { const o = int(0, REPLICAS - 1); frontiers[r] = await topo.findMinimalCover(new Set([...frontiers[r], ...frontiers[o]])); }
    const after = frontiers[r];
    const meta = {};
    if (rnd() < 0.85) meta.rows = json.toSet(['row' + int(0, 30)]);
    if (rnd() < 0.002) meta.ref = json.toSet(['r1']);
    if (rnd() < 0.1) meta.barrier = json.toSet(['t']);
    const h = await topo.append({ i, seed }, meta, after); await level.append({ i, seed }, meta, after); await flat.append({ i, seed }, meta, after);
    order.set(h, i); nodes.push(h); prevs.push([...after].map((p) => order.get(p)));
    frontiers[r] = new Set([h]);
    if (rnd() < 0.05) int(0, REPLICAS - 1);   // keeps the random sequence of the parity probe
}
const idx = (s) => [...s].map((h) => order.get(h)).sort((x, y) => x - y).join(',');
const A = new Set([nodes[7742]]), B = new Set([nodes[7815]]);
for (const [name, d] of [['flat', flat], ['topo', topo], ['level', level]]) {
    const f = await d.findForkPosition(A, B);
    console.log(name.padEnd(6), 'commonFrontier', idx(f.commonFrontier), '| common', idx(f.common), '| forkA', idx(f.forkA), '| forkB', idx(f.forkB));
}
console.log('parents:', [7706, 7707, 7708, 7723, 7724, 7745, 7742, 7815].map((i) => `${i}<-[${prevs[i]}]`).join('  '));
