// findMinimalCover and findForkPosition: flat and level indexes against the definitions, by history shape and level factor.
import { load } from './gen_dag.mjs';
const T = process.env.TREE; const { generate } = await load(T);
const SEEDS = Number(process.env.SEEDS ?? 40), SIZE = Number(process.env.SIZE ?? 160);
const eq = (a, b) => a.size === b.size && [...a].every((x) => b.has(x));
const by = new Map(); const show = [];
for (let seed = 1; seed <= SEEDS; seed++) {
    const { a, b, nodes, anc, int } = await generate(seed, SIZE);
    const key = `shape ${process.env.SHAPE ?? seed % 4} levelFactor ${process.env.LF ?? [2, 4, 8, 64][seed % 4]} size ${SIZE}`;
    const st = by.get(key) ?? { cases: 0, mcFlat: 0, mcLevel: 0, forkLevelMinimalInputs: 0, forkFlatMinimalInputs: 0 }; by.set(key, st);
    const idx = (s) => [...s].map((h) => nodes.indexOf(h)).sort((x, y) => x - y);
    const maximal = (s) => new Set([...s].filter((x) => ![...s].some((y) => y !== x && anc.get(y).has(x))));
    for (let c = 0; c < Number(process.env.CASES ?? 80); c++) {
        const P = new Set(); for (let k = int(1, 5); k > 0; k--) P.add(nodes[int(0, nodes.length - 1)]);
        const def = maximal(P);
        st.cases++;
        const mf = await a.findMinimalCover(P), ml = await b.findMinimalCover(P);
        if (!eq(mf, def)) st.mcFlat++;
        if (!eq(ml, def)) { st.mcLevel++; if (show.length < 8) show.push(`${key} seed ${seed}: minimal cover of ${idx(P)}: level ${idx(ml)}, by definition ${idx(def)}`); }
        const A = maximal(P); const Q = new Set(); for (let k = int(1, 3); k > 0; k--) Q.add(nodes[int(0, nodes.length - 1)]); const B = maximal(Q);
        const ff = await a.findForkPosition(A, B), fl = await b.findForkPosition(A, B);
        const same = (x, y) => eq(x.commonFrontier, y.commonFrontier) && eq(x.common, y.common) && eq(x.forkA, y.forkA) && eq(x.forkB, y.forkB);
        if (!same(ff, fl)) { st.forkLevelMinimalInputs++; if (show.length < 8) show.push(`${key} seed ${seed}: fork of ${idx(A)} and ${idx(B)}: forkA level ${idx(fl.forkA)} flat ${idx(ff.forkA)}; forkB level ${idx(fl.forkB)} flat ${idx(ff.forkB)}; common level ${idx(fl.common)} flat ${idx(ff.common)}`); }
    }
}
for (const [k, v] of by) console.log(k, JSON.stringify(v)); if (process.env.SHOW) for (const s of show) console.log('  ', s);
