// Small cases where the level index's fork position differs from the flat index's.
// MODE=tip: a chain with one side entry that nothing is written after.
// MODE=replicas: histories as createReplicaDag (dag/test/utils/dag_create.ts) builds them, same PRNG and order.
// TREE= LF= MODE=
const T = process.env.TREE;
const { dag } = await import(`${T}/modules/dag/dist/index.js`);
const { sha256 } = await import(`${T}/modules/crypto/dist/index.js`);
const LF = Number(process.env.LF ?? 4), MODE = process.env.MODE ?? 'tip';
const mk = (level) => { const st = new dag.store.MemDagStorage(); return dag.create(st, level ? dag.idx.level.createDagLevelIndex(st, new dag.idx.level.mem.MemLevelIndexStore({ levelFactor: LF })) : dag.idx.flat.createFlatIndex(st, new dag.idx.flat.mem.MemFlatIndexStore()), sha256); };
const eq = (a, b) => a.size === b.size && [...a].every((x) => b.has(x));
const same = (x, y) => eq(x.commonFrontier, y.commonFrontier) && eq(x.common, y.common) && eq(x.forkA, y.forkA) && eq(x.forkB, y.forkB);

if (MODE === 'tip') {
    // main chain m0..m(N-1); the side entry s is written after m(a) and nothing follows it
    const MAXN = Number(process.env.MAXN ?? 80);
    let found;
    search: for (let N = 3; N <= MAXN; N++) {
        for (let a = 0; a < N - 2; a++) {
            const flat = mk(false), level = mk(true); const m = []; let s; const name = new Map();
            for (let k = 0; k < N; k++) {
                const after = k === 0 ? new Set() : new Set([m[k - 1]]);
                const h = await flat.append({ k }, {}, after); await level.append({ k }, {}, after); m.push(h); name.set(h, 'm' + k);
                if (k === a) { s = await flat.append({ side: a }, {}, new Set([h])); await level.append({ side: a }, {}, new Set([h])); name.set(s, 's'); }
            }
            const show = (p) => '{' + [...p].map((h) => name.get(h)).sort().join(',') + '}';
            for (let b = a + 1; b < N - 1; b++) for (const c of [b + 1, N - 1]) {
                const A = new Set([s, m[b]]), B = new Set([m[c]]);
                const ff = await flat.findForkPosition(A, B), fl = await level.findForkPosition(A, B);
                if (!same(ff, fl)) { found = `factor ${LF}: main chain of ${N} entries (m0..m${N - 1}), a side entry s written after m${a}. Fork position of {s, m${b}} and {m${c}}:\n    flat:  commonFrontier ${show(ff.commonFrontier)} common ${show(ff.common)} forkA ${show(ff.forkA)} forkB ${show(ff.forkB)}\n    level: commonFrontier ${show(fl.commonFrontier)} common ${show(fl.common)} forkA ${show(fl.forkA)} forkB ${show(fl.forkB)}`; break search; }
            }
        }
    }
    console.log(found ?? `factor ${LF}: no difference with a main chain of up to ${MAXN} entries`);
} else {
    class PRNG { constructor(seed) { this.state = seed >>> 0; } next() { this.state = (1664525 * this.state + 1013904223) >>> 0; return this.state / 0x100000000; } nextInt(min, max) { return Math.floor(this.next() * (max - min + 1)) + min; } }
    const SIZE = Number(process.env.SIZE ?? 300), SEEDS = Number(process.env.SEEDS ?? 30), SYNC = Number(process.env.SYNC ?? 0.3), REPLICAS = 3, SPAN = Number(process.env.SPAN ?? 60);
    let best;
    for (let seed = 1; seed <= SEEDS; seed++) {
        const prng = new PRNG(seed); const flat = mk(false), level = mk(true); const e = [], preds = new Map(), anc = new Map();
        const minimal = (s) => new Set([...s].filter((x) => ![...s].some((y) => y !== x && anc.get(y).has(x))));
        const frontiers = Array.from({ length: REPLICAS }, () => new Set());
        for (let i = 0; i < SIZE; i++) {
            const r = prng.nextInt(0, REPLICAS - 1);
            if (prng.next() < SYNC) { const o = prng.nextInt(0, REPLICAS - 1); frontiers[r] = minimal(new Set([...frontiers[r], ...frontiers[o]])); }
            const after = frontiers[r];
            const h = await flat.append({ id: i + ':' + seed }, {}, after); await level.append({ id: i + ':' + seed }, {}, after);
            const mine = new Set([h]); for (const p of after) for (const x of anc.get(p)) mine.add(x); anc.set(h, mine);
            e.push(h); frontiers[r] = new Set([h]);
            // single entries: the new entry against each of the last SPAN
            for (let k = Math.max(0, i - SPAN); k < i; k++) {
                if (best && i >= best.j) break;
                const A = new Set([e[k]]), B = new Set([h]);
                const ff = await flat.findForkPosition(A, B), fl = await level.findForkPosition(A, B);
                if (!same(ff, fl)) {
                    const idx = (p) => '{' + [...p].map((x) => e.indexOf(x)).sort((x, y) => x - y).join(',') + '}';
                    best = { j: i, text: `factor ${LF}: createReplicaDag seed ${seed}, sync rate ${SYNC}, ${i + 1} entries. Fork position of entry ${k} and entry ${i} (${anc.get(h).has(e[k]) ? 'the first is in the history of the second' : 'neither is in the other history'}):\n    flat:  commonFrontier ${idx(ff.commonFrontier)} common ${idx(ff.common)} forkA ${idx(ff.forkA)} forkB ${idx(ff.forkB)}\n    level: commonFrontier ${idx(fl.commonFrontier)} common ${idx(fl.common)} forkA ${idx(fl.forkA)} forkB ${idx(fl.forkB)}` };
                }
            }
        }
    }
    console.log(best ? best.text : `factor ${LF}: no difference among single entries up to ${SPAN} apart, ${SEEDS} seeds of ${SIZE} entries, sync rate ${SYNC}`);
}
