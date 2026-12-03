// Index reads (getPreds + getEntryInfo) per findForkPosition, on a history written by three syncing replicas.
// TREE= LF= SIZE= SYNC= QUERIES=
const T = process.env.TREE;
const { dag } = await import(`${T}/modules/dag/dist/index.js`);
const { sha256 } = await import(`${T}/modules/crypto/dist/index.js`);
const LF = Number(process.env.LF ?? 64), SIZE = Number(process.env.SIZE ?? 12000), SYNC = Number(process.env.SYNC ?? 0.3), QUERIES = Number(process.env.QUERIES ?? 400);
const SHAPE = process.env.SHAPE ?? 'replicas';
function prng(seed) { let s = seed >>> 0; return () => { s = (s + 0x6D2B79F5) >>> 0; let t = s; t = Math.imul(t ^ (t >>> 15), t | 1); t ^= t + Math.imul(t ^ (t >>> 7), t | 61); return ((t ^ (t >>> 14)) >>> 0) / 4294967296; }; }
const rnd = prng(4242), int = (lo, hi) => lo + Math.floor(rnd() * (hi - lo + 1));
const idxStore = new dag.idx.level.mem.MemLevelIndexStore({ levelFactor: LF });
let reads = 0;
const gp = idxStore.getPreds, gi = idxStore.getEntryInfo;
idxStore.getPreds = (l, n) => { reads++; return gp(l, n); };
idxStore.getEntryInfo = (n) => { reads++; return gi(n); };
const st = new dag.store.MemDagStorage(); const d = dag.create(st, dag.idx.level.createDagLevelIndex(st, idxStore), sha256);
const hashes = [], frontiersAt = [];
if (SHAPE === 'replicas') {
    const R = 3; const fr = Array.from({ length: R }, () => new Set());
    while (hashes.length < SIZE) {
        const r = int(0, R - 1);
        if (rnd() < SYNC) { const o = int(0, R - 1); fr[r] = await d.findMinimalCover(new Set([...fr[r], ...fr[o]])); }
        const h = await d.append({ i: hashes.length }, {}, fr[r]); hashes.push(h); fr[r] = new Set([h]);
        frontiersAt.push(fr.map((f) => new Set(f)));
    }
} else if (SHAPE === 'branchy') {
    // each entry after one to three of the last twelve
    hashes.push(await d.append({ i: 0 }, {}, new Set())); frontiersAt.push([new Set([hashes[0]]), new Set([hashes[0]]), new Set([hashes[0]])]);
    while (hashes.length < SIZE) {
        const n = hashes.length; const after = new Set(); for (let k = int(1, 3); k > 0; k--) after.add(hashes[Math.max(0, n - 1 - int(0, 12))]);
        const h = await d.append({ i: n }, {}, await d.findMinimalCover(after)); hashes.push(h);
        frontiersAt.push([new Set([h]), new Set([hashes[Math.max(0, n - 3)]]), new Set([h])]);
    }
} else {
    // a chain
    let last; while (hashes.length < SIZE) { last = await d.append({ i: hashes.length }, {}, last ? new Set([last]) : new Set()); hashes.push(last); frontiersAt.push([new Set([last]), new Set([last]), new Set([last])]); }
}
const N = hashes.length;
const run = async (name, pick) => {
    let total = 0, max = 0; const all = [];
    for (let q = 0; q < QUERIES; q++) { const [A, B] = pick(); reads = 0; await d.findForkPosition(A, B); total += reads; all.push(reads); if (reads > max) max = reads; }
    all.sort((x, y) => x - y);
    console.log(`  ${name.padEnd(46)} reads per call: median ${all[all.length >> 1]}, mean ${Math.round(total / QUERIES)}, max ${max}`);
};
console.log(`factor ${LF}, ${SHAPE}, ${N} entries`);
await run('two single entries up to 40 apart', () => { const i = int(41, N - 1); return [new Set([hashes[i - int(1, 40)]]), new Set([hashes[i]])]; });
await run('two single entries up to 1000 apart', () => { const i = int(1001, N - 1); return [new Set([hashes[i - int(1, 1000)]]), new Set([hashes[i]])]; });
await run('two single entries anywhere', () => [new Set([hashes[int(0, N - 1)]]), new Set([hashes[int(0, N - 1)]])]);
await run('two replicas\' frontiers at one time', () => { const f = frontiersAt[int(100, N - 1)]; return [f[0], f[1]]; });
await run('one replica\'s frontier, 200 entries apart', () => { const i = int(300, N - 1); return [frontiersAt[i - 200][0], frontiersAt[i][0]]; });
await run('an old entry and the latest frontier', () => [new Set([hashes[int(0, N >> 2)]]), frontiersAt[N - 1][0]]);
