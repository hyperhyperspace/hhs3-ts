// The level index's fork position and minimal cover against the flat index and against the definitions,
// for the kinds of positions the tag-index cover hands them.
import { load } from './gen_dag.mjs';
const T = process.env.TREE; const { generate } = await load(T);
const SEEDS = Number(process.env.SEEDS ?? 40), SIZE = Number(process.env.SIZE ?? 160);
const eq = (a, b) => a.size === b.size && [...a].every((x) => b.has(x));
const stats = { cases: 0, cfLevelVsFlat: 0, cfLevelVsDef: 0, cfFlatVsDef: 0, faLevelVsFlat: 0, faLevelVsDef: 0, faFlatVsDef: 0, mcLevelVsDef: 0 };
const show = [];
for (let seed = 1; seed <= SEEDS; seed++) {
    const { a, b, nodes, anc, int } = await generate(seed, SIZE);
    const idx = (s) => [...s].map((h) => nodes.indexOf(h)).sort((x, y) => x - y);
    const hist = (p) => { const s = new Set(); for (const n of p) for (const x of anc.get(n)) s.add(x); return s; };
    const maximal = (s) => new Set([...s].filter((x) => ![...s].some((y) => y !== x && anc.get(y).has(x))));
    const preds = new Map(); for (const n of nodes) preds.set(n, new Set());
    // direct predecessors, from the ancestor sets: p is a parent of n when no other ancestor of n has p below it... take them from the store instead
    for (const n of nodes) { const e = await a.loadEntry(n); preds.set(n, new Set(Object.keys(e.header.prevEntryHashes))); }
    for (let c = 0; c < 60; c++) {
        const kind = c % 4;
        const A = new Set(); for (let k = int(1, 3); k > 0; k--) A.add(nodes[int(0, nodes.length - 1)]);
        const hA = hist(A);
        const B = new Set();
        const inA = [...hA];
        if (kind === 0) for (let k = int(1, 3); k > 0; k--) B.add(nodes[int(0, nodes.length - 1)]);          // anything
        if (kind === 1) for (let k = int(1, 3); k > 0; k--) B.add(inA[int(0, inA.length - 1)]);              // inside A's history, maybe one below another
        if (kind === 2) { for (const x of maximal(new Set([inA[int(0, inA.length - 1)], inA[int(0, inA.length - 1)]]))) B.add(x); } // inside A's history, none below another
        if (kind === 3) { for (const x of A) if (int(0, 1)) B.add(x); B.add(inA[int(0, inA.length - 1)]); }   // shares entries with A
        const minimalInputs = process.env.MINIMAL === '1';
        const Ain = minimalInputs ? maximal(A) : A, Bin = minimalInputs ? maximal(B) : B;
        const hB = hist(B);
        const inter = new Set([...hA].filter((x) => hB.has(x)));
        const cfDef = maximal(inter);
        const onlyA = new Set([...hA].filter((x) => !hB.has(x)));
        const faDef = new Set([...onlyA].filter((x) => preds.get(x).size === 0 || [...preds.get(x)].some((p) => inter.has(p))));
        const fl = await a.findForkPosition(Ain, Bin), lv = await b.findForkPosition(Ain, Bin);
        stats.cases++;
        const bad = [];
        if (!eq(lv.commonFrontier, fl.commonFrontier)) { stats.cfLevelVsFlat++; }
        if (!eq(lv.commonFrontier, cfDef)) { stats.cfLevelVsDef++; bad.push('commonFrontier level ' + idx(lv.commonFrontier) + ' def ' + idx(cfDef)); }
        if (!eq(fl.commonFrontier, cfDef)) { stats.cfFlatVsDef++; }
        if (!eq(lv.forkA, fl.forkA)) { stats.faLevelVsFlat++; }
        if (!eq(lv.forkA, faDef)) { stats.faLevelVsDef++; bad.push('forkA level ' + idx(lv.forkA) + ' def ' + idx(faDef)); }
        if (!eq(fl.forkA, faDef)) { stats.faFlatVsDef++; }
        const P = new Set([...A, ...B]);
        if (!eq(await b.findMinimalCover(P), maximal(P))) stats.mcLevelVsDef++;
        if (bad.length > 0 && show.length < 6) show.push(`seed ${seed} kind ${kind} A ${idx(Ain)} B ${idx(Bin)}: ${bad.join('; ')}`);
    }
}
console.log(`MINIMAL=${process.env.MINIMAL ?? 0}`, JSON.stringify(stats)); for (const s of show) console.log('  ', s);
