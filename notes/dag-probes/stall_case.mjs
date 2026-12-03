// Does a lookup on the unchanged level index (factor 64) finish? One case from replica_parity.mjs:
// seed 1, three replicas syncing before 90% of writes, 500 entries; lookup from entry 365 for rows:row3
// with a predicate. Counts the index reads the level index makes and reports every million.
import { writeSync } from 'node:fs';
const T = process.env.TREE;
const { dag } = await import(`${T}/modules/dag/dist/index.js`);
const { sha256 } = await import(`${T}/modules/crypto/dist/index.js`);
const { json } = await import(`${T}/modules/json/dist/index.js`);
const LF = Number(process.env.LF ?? 64), SIZE = 500, REPLICAS = 3, SYNC = 0.9, seed = 1;
const flat = (() => { const st = new dag.store.MemDagStorage(); return dag.create(st, dag.idx.flat.createFlatIndex(st, new dag.idx.flat.mem.MemFlatIndexStore()), sha256); })();
const idxStore = new dag.idx.level.mem.MemLevelIndexStore({ levelFactor: LF });
let reads = 0; const t0 = Date.now();
for (const m of ['getPreds', 'getSuccs', 'getEntryInfo']) { const orig = idxStore[m]; idxStore[m] = async (...a) => { if (++reads % 1000000 === 0) writeSync(2, `  ${reads / 1e6} million index reads, ${Math.round((Date.now() - t0) / 1000)} s\n`); return orig(...a); }; }
const level = (() => { const st = new dag.store.MemDagStorage(); return dag.create(st, dag.idx.level.createDagLevelIndex(st, idxStore), sha256); })();
function prng(seed) { let s = seed >>> 0; return () => { s = (s + 0x6D2B79F5) >>> 0; let t = s; t = Math.imul(t ^ (t >>> 15), t | 1); t ^= t + Math.imul(t ^ (t >>> 7), t | 61); return ((t ^ (t >>> 14)) >>> 0) / 4294967296; }; }
const rnd = prng(seed * 104729), int = (lo, hi) => lo + Math.floor(rnd() * (hi - lo + 1));
const nodes = [], anc = new Map(), order = new Map();
const maximal = (s) => new Set([...s].filter((x) => ![...s].some((y) => y !== x && anc.get(y).has(x))));
const frontiers = Array.from({ length: REPLICAS }, () => new Set());
for (let i = 0; i < SIZE; i++) {
    const r = int(0, REPLICAS - 1);
    if (rnd() < SYNC) { const o = int(0, REPLICAS - 1); frontiers[r] = maximal(new Set([...frontiers[r], ...frontiers[o]])); }
    const after = frontiers[r];
    const meta = {};
    const row = 'row' + int(0, 30);
    if (rnd() < 0.85) meta.rows = json.toSet([row]);
    if (rnd() < 0.02) meta.ref = json.toSet(['r1']);
    if (rnd() < 0.1) meta.barrier = json.toSet(['t']);
    const h = await flat.append({ i, seed }, meta, after); await level.append({ i, seed }, meta, after);
    const mine = new Set([h]); for (const p of after) for (const x of anc.get(p)) mine.add(x);
    anc.set(h, mine); order.set(h, i); nodes.push(h);
    frontiers[r] = new Set([h]);
    if (rnd() < 0.2) int(0, REPLICAS - 1);
}
reads = 0;
const idx = (s) => [...s].map((h) => order.get(h)).sort((x, y) => x - y).join(',');
const pred = async (hash) => (hash.charCodeAt(0) + hash.charCodeAt(1)) % 3 !== 0;
const from = new Set([nodes[365]]), f = { containsValues: { rows: ['row3'] } };
const want = await flat.findCoverWithFilter(from, f, pred);
writeSync(2, `flat index: lookup from entry 365 for rows:row3 with the predicate = entries ${idx(want)}\n`);
// what the level index's walk hands to its last step
const all = [...anc.get(nodes[365])].filter((h) => order.get(h) <= 365);
writeSync(2, `asking the level index (factor ${LF}) for the same lookup...\n`);
const got = await level.findCoverWithFilter(from, f, pred);
writeSync(2, `level index: entries ${idx(got)} after ${reads} index reads\n`);
