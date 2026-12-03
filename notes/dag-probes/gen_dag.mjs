// Shared generator for the parity probes: the same random history in a flat-index DAG and a level-index DAG.
export async function load(T) {
    const { dag } = await import(`${T}/modules/dag/dist/index.js`);
    const { sha256 } = await import(`${T}/modules/crypto/dist/index.js`);
    const { json } = await import(`${T}/modules/json/dist/index.js`);
    const flatDag = () => { const st = new dag.store.MemDagStorage(); return dag.create(st, dag.idx.flat.createFlatIndex(st, new dag.idx.flat.mem.MemFlatIndexStore()), sha256); };
    const levelDag = (levelFactor) => { const st = new dag.store.MemDagStorage(); return dag.create(st, dag.idx.level.createDagLevelIndex(st, new dag.idx.level.mem.MemLevelIndexStore({ levelFactor })), sha256); };
    function prng(seed) { let s = seed >>> 0; return () => { s = (s + 0x6D2B79F5) >>> 0; let t = s; t = Math.imul(t ^ (t >>> 15), t | 1); t ^= t + Math.imul(t ^ (t >>> 7), t | 61); return ((t ^ (t >>> 14)) >>> 0) / 4294967296; }; }
    async function generate(seed, SIZE) {
        const rnd = prng(seed * 7919);
        const int = (lo, hi) => lo + Math.floor(rnd() * (hi - lo + 1));
        const shape = process.env.SHAPE !== undefined ? Number(process.env.SHAPE) : seed % 4;                       // 0 mostly linear, 1 branchy, 2 random, 3 two long branches then merges
        const a = flatDag(), b = levelDag(process.env.LF !== undefined ? Number(process.env.LF) : [2, 4, 8, 64][seed % 4]);
        const nodes = [], anc = new Map();
        const once = int(0, SIZE - 1);
        for (let i = 0; i < SIZE; i++) {
            let after = new Set();
            if (nodes.length > 0) {
                const last = nodes[nodes.length - 1];
                const pick = () => nodes[shape === 2 ? int(0, nodes.length - 1) : Math.max(0, nodes.length - 1 - int(0, shape === 0 ? 3 : 12))];
                if (shape === 0 && rnd() < 0.9) after.add(last);
                else if (shape === 3) { const side = nodes.length >= 2 && rnd() < 0.5 ? nodes[nodes.length - 2] : last; after.add(side); if (rnd() < 0.05) after.add(last); }
                else { const fan = int(1, 3); for (let j = 0; j < fan; j++) after.add(pick()); }
                after = new Set([...after].filter((p) => ![...after].some((q) => q !== p && anc.get(q).has(p))));
            }
            const meta = {};
            const ks = [];
            if (rnd() < 0.5) ks.push('common');
            if (rnd() < 0.04) ks.push('rare');
            if (i === once) ks.push('once');
            if (ks.length > 0 || rnd() < 0.1) meta.k = json.toSet(ks);
            if (rnd() < 0.3) meta.j = json.toSet(['x' + int(0, 2)]);
            const h = await a.append({ i, seed }, meta, after);
            const h2 = await b.append({ i, seed }, meta, after);
            if (h !== h2) throw new Error('hash mismatch');
            const mine = new Set([h]); for (const p of after) for (const x of anc.get(p)) mine.add(x);
            anc.set(h, mine); nodes.push(h);
        }
        return { a, b, nodes, anc, rnd, int };
    }
    return { generate, dag };
}
