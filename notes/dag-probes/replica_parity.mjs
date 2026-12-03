// Histories shaped the way rdb writes them: a few replicas, each appending after everything it has seen
// (its whole frontier), and syncing with another now and then. Positions are frontiers the replicas had.
// Compares the level index with the flat index: minimal cover, fork position, and both filtered covers.
// TREE=<tree> LF=<level factor> SIZE=<entries> SEEDS=<n> SYNC=<probability a write first syncs> REPLICAS=<n>
const T = process.env.TREE;
const { dag } = await import(`${T}/modules/dag/dist/index.js`);
const { sha256 } = await import(`${T}/modules/crypto/dist/index.js`);
const { json } = await import(`${T}/modules/json/dist/index.js`);
const LF = Number(process.env.LF ?? 64), SIZE = Number(process.env.SIZE ?? 400), SEEDS = Number(process.env.SEEDS ?? 6);
const SYNC = Number(process.env.SYNC ?? 0.3), REPLICAS = Number(process.env.REPLICAS ?? 3), CASES = Number(process.env.CASES ?? 60);
const flatDag = () => { const st = new dag.store.MemDagStorage(); return dag.create(st, dag.idx.flat.createFlatIndex(st, new dag.idx.flat.mem.MemFlatIndexStore()), sha256); };
const levelDag = () => { const st = new dag.store.MemDagStorage(); return dag.create(st, dag.idx.level.createDagLevelIndex(st, new dag.idx.level.mem.MemLevelIndexStore({ levelFactor: LF })), sha256); };
function prng(seed) { let s = seed >>> 0; return () => { s = (s + 0x6D2B79F5) >>> 0; let t = s; t = Math.imul(t ^ (t >>> 15), t | 1); t ^= t + Math.imul(t ^ (t >>> 7), t | 61); return ((t ^ (t >>> 14)) >>> 0) / 4294967296; }; }
const eq = (a, b) => a.size === b.size && [...a].every((x) => b.has(x));
const st = { minimalCover: [0, 0], fork: [0, 0], cover: [0, 0], concurrentCover: [0, 0] }; const show = [];
for (let seed = 1; seed <= SEEDS; seed++) {
    const rnd = prng(seed * 104729), int = (lo, hi) => lo + Math.floor(rnd() * (hi - lo + 1));
    const a = flatDag(), b = levelDag();
    const nodes = [], anc = new Map(), order = new Map();
    const maximal = (s) => new Set([...s].filter((x) => ![...s].some((y) => y !== x && anc.get(y).has(x))));
    const frontiers = Array.from({ length: REPLICAS }, () => new Set());
    const snapshots = [];
    for (let i = 0; i < SIZE; i++) {
        const r = int(0, REPLICAS - 1);
        if (rnd() < SYNC) { const o = int(0, REPLICAS - 1); frontiers[r] = maximal(new Set([...frontiers[r], ...frontiers[o]])); }
        const after = frontiers[r];
        const meta = {};
        const row = 'row' + int(0, 30);
        if (rnd() < 0.85) meta.rows = json.toSet([row]);
        if (rnd() < 0.02) meta.ref = json.toSet(['r1']);
        if (rnd() < 0.1) meta.barrier = json.toSet(['t']);
        const h = await a.append({ i, seed }, meta, after); await b.append({ i, seed }, meta, after);
        const mine = new Set([h]); for (const p of after) for (const x of anc.get(p)) mine.add(x);
        anc.set(h, mine); order.set(h, i); nodes.push(h);
        frontiers[r] = new Set([h]);
        if (rnd() < 0.2) snapshots.push(new Set(frontiers[int(0, REPLICAS - 1)]));
    }
    const idx = (s) => [...s].map((h) => order.get(h)).sort((x, y) => x - y);
    const all = maximal(new Set(frontiers.flatMap((f) => [...f])));
    const positions = [all, ...frontiers.filter((f) => f.size > 0), ...snapshots.filter((s) => s.size > 0)];
    const pick = () => positions[int(0, positions.length - 1)];
    const filters = [{ containsValues: { ref: ['r1'] } }, { containsValues: { rows: ['row3'] } }, { containsValues: { rows: ['nope'] } }, { containsValues: { ref: ['r1'], barrier: ['t'] } }, { containsKeys: ['barrier'] }, { containsKeys: ['rows'] }];
    const pred = async (hash) => (hash.charCodeAt(0) + hash.charCodeAt(1)) % 3 !== 0;
    for (let c = 0; c < CASES; c++) {
        const A = pick(), B = pick();
        const P = c % 3 === 0 ? new Set([...A, ...B]) : maximal(new Set([...A, ...B]));
        st.minimalCover[0]++; if (!eq(await a.findMinimalCover(P), await b.findMinimalCover(P))) { st.minimalCover[1]++; if (show.length < 4) show.push(`seed ${seed}: minimal cover of ${idx(P)}`); }
        const ff = await a.findForkPosition(A, B), fl = await b.findForkPosition(A, B);
        st.fork[0]++; if (!(eq(ff.commonFrontier, fl.commonFrontier) && eq(ff.common, fl.common) && eq(ff.forkA, fl.forkA) && eq(ff.forkB, fl.forkB))) { st.fork[1]++; if (show.length < 4) show.push(`seed ${seed}: fork of ${idx(A)} and ${idx(B)}: forkA level ${idx(fl.forkA)} flat ${idx(ff.forkA)}, forkB level ${idx(fl.forkB)} flat ${idx(ff.forkB)}, common level ${idx(fl.common)} flat ${idx(ff.common)}`); }
        const f = filters[c % filters.length], p = c % 2 === 0 ? undefined : pred;
        st.cover[0]++; if (!eq(await a.findCoverWithFilter(A, f, p), await b.findCoverWithFilter(A, f, p))) { st.cover[1]++; if (show.length < 8) show.push(`seed ${seed}: cover from ${idx(A)} ${JSON.stringify(f)} predicate ${p !== undefined}`); }
        st.concurrentCover[0]++; if (!eq(await a.findConcurrentCoverWithFilter(A, B, f, p), await b.findConcurrentCoverWithFilter(A, B, f, p))) { st.concurrentCover[1]++; if (show.length < 8) show.push(`seed ${seed}: concurrent cover from ${idx(A)} to ${idx(B)} ${JSON.stringify(f)} predicate ${p !== undefined}`); }
    }
}
console.log(`levelFactor ${LF} size ${SIZE} replicas ${REPLICAS} sync ${SYNC} walkBudget ${process.env.WALK_BUDGET ?? '-'}: ` + Object.entries(st).map(([k, [n, bad]]) => `${k} ${bad}/${n} differ`).join(', '));
if (process.env.SHOW) for (const s of show) console.log('   ', s.slice(0, 400));
