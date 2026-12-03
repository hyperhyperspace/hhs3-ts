// The level index's fork position against the definition, computed here from ancestor bitsets.
// TREE=<tree> LF=<factor> SHAPE=side|replicas|branchy|twobranch SIZE= SEEDS= QUERIES= KIND=single|minimal|raw|all SPAN= SHOW=
// With FLAT=1 the flat index is checked against the definition too (slow on long histories).
const T = process.env.TREE;
const { dag } = await import(`${T}/modules/dag/dist/index.js`);
const { sha256 } = await import(`${T}/modules/crypto/dist/index.js`);
const LF = Number(process.env.LF ?? 4), SHAPE = process.env.SHAPE ?? 'side', SIZE = Number(process.env.SIZE ?? 200);
const SEEDS = Number(process.env.SEEDS ?? 10), QUERIES = Number(process.env.QUERIES ?? 200), KIND = process.env.KIND ?? 'all';
const SPAN = Number(process.env.SPAN ?? 3 * LF), SHOW = Number(process.env.SHOW ?? 3), FLAT = process.env.FLAT === '1';
const SEED0 = Number(process.env.SEED0 ?? 1);
// ablation of the prototype: PROTO=full (project without reducing), PROTO=shared (report shared entries), PROTO=none
if (process.env.PROTO !== undefined) globalThis.__proto = { full: process.env.PROTO === 'full' || process.env.PROTO === 'both', shared: process.env.PROTO === 'shared' || process.env.PROTO === 'both' };

function prng(seed) { let s = seed >>> 0; return () => { s = (s + 0x6D2B79F5) >>> 0; let t = s; t = Math.imul(t ^ (t >>> 15), t | 1); t ^= t + Math.imul(t ^ (t >>> 7), t | 61); return ((t ^ (t >>> 14)) >>> 0) / 4294967296; }; }

const stats = { cases: 0, wrong: 0, commonFrontier: 0, common: 0, forkA: 0, forkB: 0, flatWrong: 0 };
const byKind = {};
const shown = [];

for (let seed = SEED0; seed < SEED0 + SEEDS; seed++) {
    const rnd = prng(seed * 7919 + 13), int = (lo, hi) => lo + Math.floor(rnd() * (hi - lo + 1));
    const W = Math.ceil(SIZE / 32);
    const idxStore = new dag.idx.level.mem.MemLevelIndexStore({ levelFactor: LF });
    const st = new dag.store.MemDagStorage(); const level = dag.create(st, dag.idx.level.createDagLevelIndex(st, idxStore), sha256);
    let flat; if (FLAT) { const fs = new dag.store.MemDagStorage(); flat = dag.create(fs, dag.idx.flat.createFlatIndex(fs, new dag.idx.flat.mem.MemFlatIndexStore()), sha256); }
    const hashes = [], num = new Map(), preds = [], anc = [];
    const has = (bits, i) => (bits[i >>> 5] >>> (i & 31)) & 1;
    const maximal = (list) => list.filter((x) => !list.some((y) => y !== x && has(anc[y], x)));
    const add = async (after) => {
        const i = hashes.length; const afterSet = new Set(after.map((p) => hashes[p]));
        const h = await level.append({ i, seed }, {}, afterSet); if (flat) await flat.append({ i, seed }, {}, afterSet);
        const bits = new Uint32Array(W); bits[i >>> 5] |= (1 << (i & 31));
        for (const p of after) { const pb = anc[p]; for (let w = 0; w < W; w++) bits[w] |= pb[w]; }
        hashes.push(h); num.set(h, i); preds.push(after); anc.push(bits);
        return i;
    };

    if (SHAPE === 'side') {
        // a main chain; now and then a short side branch off a recent main entry, sometimes merged back
        let last = await add([]); const main = [last]; let pending = [];
        while (hashes.length < SIZE) {
            if (rnd() < 0.2) {
                let tip = main[Math.max(0, main.length - 1 - int(0, SPAN))];
                for (let k = int(1, 3); k > 0 && hashes.length < SIZE; k--) tip = await add([tip]);
                if (rnd() < 0.5) pending.push(tip);
            } else {
                const after = maximal([last, ...pending]); pending = [];
                last = await add(after); main.push(last);
            }
        }
    } else if (SHAPE === 'replicas') {
        const R = 3, SYNC = Number(process.env.SYNC ?? 0.3); const fr = Array.from({ length: R }, () => []);
        while (hashes.length < SIZE) {
            const r = int(0, R - 1);
            if (rnd() < SYNC) { const o = int(0, R - 1); fr[r] = maximal([...new Set([...fr[r], ...fr[o]])]); }
            fr[r] = [await add(fr[r])];
        }
    } else if (SHAPE === 'branchy') {
        await add([]);
        while (hashes.length < SIZE) {
            const n = hashes.length; const after = new Set(); for (let k = int(1, 3); k > 0; k--) after.add(Math.max(0, n - 1 - int(0, 12)));
            await add(maximal([...after]));
        }
    } else if (SHAPE === 'twobranch') {
        await add([]);
        while (hashes.length < SIZE) {
            const n = hashes.length; const after = [n >= 2 && rnd() < 0.5 ? n - 2 : n - 1]; if (rnd() < 0.05 && !after.includes(n - 1)) after.push(n - 1);
            await add(maximal(after));
        }
    } else if (SHAPE === 'forest') {
        // several roots; chains that grow from them, branch and merge; a new root now and then
        const tips = [await add([]), await add([]), await add([])];
        while (hashes.length < SIZE) {
            const x = rnd();
            if (x < 0.01) tips.push(await add([]));
            else if (x < 0.08) { const n = hashes.length; tips.push(await add([Math.max(0, n - 1 - int(0, SPAN))])); }
            else if (x < 0.16 && tips.length > 1) { const i = int(0, tips.length - 1); let j = int(0, tips.length - 2); if (j >= i) j++; const m = await add(maximal([tips[i], tips[j]])); tips[i] = m; tips.splice(j, 1); }
            else { const i = int(0, tips.length - 1); tips[i] = await add([tips[i]]); }
        }
    } else throw new Error('unknown shape ' + SHAPE);

    const N = hashes.length;
    const succs = Array.from({ length: N }, () => []); for (let i = 0; i < N; i++) for (const p of preds[i]) succs[p].push(i);
    const hist = (list) => { const bits = new Uint32Array(W); for (const x of list) { const b = anc[x]; for (let w = 0; w < W; w++) bits[w] |= b[w]; } return bits; };
    const define = (A, B) => {
        const hA = hist(A), hB = hist(B);
        const commonFrontier = [], common = [], forkA = [], forkB = [];
        for (let i = 0; i < N; i++) {
            const inA = has(hA, i), inB = has(hB, i);
            if (inA && inB) {
                if (!succs[i].some((s) => has(hA, s) && has(hB, s))) commonFrontier.push(i);
                if (succs[i].some((s) => (has(hA, s) ^ has(hB, s)))) common.push(i);
            } else if (inA || inB) {
                const other = inA ? hB : hA, mine = inA ? hA : hB;
                if (preds[i].length === 0 || preds[i].some((p) => has(other, p) && has(mine, p))) (inA ? forkA : forkB).push(i);
            }
        }
        return { commonFrontier, common, forkA, forkB };
    };
    const nums = (s) => [...s].map((h) => num.get(h)).sort((x, y) => x - y);
    const same = (x, y) => x.length === y.length && x.every((v, k) => v === y[k]);
    const near = () => { const i = int(0, N - 1); return [i, Math.min(N - 1, Math.max(0, i + int(-SPAN, SPAN)))]; };
    const some = (c) => { const out = new Set(); const base = int(0, N - 1); for (let k = c; k > 0; k--) out.add(Math.min(N - 1, Math.max(0, base + int(-SPAN, SPAN)))); return [...out]; };

    for (let q = 0; q < QUERIES; q++) {
        const kinds = KIND === 'all' ? ['single', 'minimal', 'raw'] : [KIND]; const kind = kinds[q % kinds.length];
        let A, B;
        if (kind === 'single') { const [i, j] = rnd() < 0.7 ? near() : [int(0, N - 1), int(0, N - 1)]; A = [i]; B = [j]; }
        else if (kind === 'minimal') { A = maximal(some(int(1, 3))); B = maximal(some(int(1, 3))); if (rnd() < 0.5) B = maximal([...new Set([...B, N - 1 - int(0, Math.min(N - 1, SPAN))])]); }
        else { A = some(int(1, 3)); B = some(int(1, 3)); if (rnd() < 0.5) B = [...new Set([...B, N - 1 - int(0, Math.min(N - 1, SPAN))])]; }
        const want = define(A, B);
        const Ah = new Set(A.map((x) => hashes[x])), Bh = new Set(B.map((x) => hashes[x]));
        const got = await level.findForkPosition(Ah, Bh);
        const g = { commonFrontier: nums(got.commonFrontier), common: nums(got.common), forkA: nums(got.forkA), forkB: nums(got.forkB) };
        stats.cases++; byKind[kind] ??= { cases: 0, wrong: 0 }; byKind[kind].cases++;
        let bad = false;
        for (const f of ['commonFrontier', 'common', 'forkA', 'forkB']) if (!same(g[f], want[f])) { stats[f]++; bad = true; }
        if (bad) {
            stats.wrong++; byKind[kind].wrong++;
            if (shown.length < SHOW && (process.env.SHOWFIELD === undefined || !same(g[process.env.SHOWFIELD], want[process.env.SHOWFIELD]))) shown.push(`seed ${seed} ${kind} A [${A}] B [${B}]\n      want commonFrontier [${want.commonFrontier}] common [${want.common}] forkA [${want.forkA}] forkB [${want.forkB}]\n      got  commonFrontier [${g.commonFrontier}] common [${g.common}] forkA [${g.forkA}] forkB [${g.forkB}]`);
        }
        if (flat) {
            const fgot = await flat.findForkPosition(Ah, Bh);
            const fg = { commonFrontier: nums(fgot.commonFrontier), common: nums(fgot.common), forkA: nums(fgot.forkA), forkB: nums(fgot.forkB) };
            if (['commonFrontier', 'common', 'forkA', 'forkB'].some((f) => !same(fg[f], want[f]))) stats.flatWrong++;
        }
    }
}
const kinds = Object.entries(byKind).map(([k, v]) => `${k} ${v.wrong}/${v.cases}`).join(', ');
console.log(`factor ${LF} ${SHAPE} size ${SIZE} seeds ${SEEDS}: wrong ${stats.wrong} of ${stats.cases} (${kinds}) | by field: commonFrontier ${stats.commonFrontier} common ${stats.common} forkA ${stats.forkA} forkB ${stats.forkB}${FLAT ? ' | flat index wrong: ' + stats.flatWrong : ''}`);
for (const s of shown) console.log('   ' + s);
