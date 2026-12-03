// On a plain chain, which pairs (i, j) get a wrong minimal cover? TREE= LF= N= J=<comma list of j to scan>
const T = process.env.TREE;
const { dag } = await import(`${T}/modules/dag/dist/index.js`);
const { sha256 } = await import(`${T}/modules/crypto/dist/index.js`);
const LF = Number(process.env.LF ?? 4), N = Number(process.env.N ?? 80);
const st = new dag.store.MemDagStorage();
const d = dag.create(st, dag.idx.level.createDagLevelIndex(st, new dag.idx.level.mem.MemLevelIndexStore({ levelFactor: LF })), sha256);
const e = [];
for (let j = 0; j < N; j++) e.push(await d.append({ j }, {}, j === 0 ? new Set() : new Set([e[j - 1]])));
const ranges = (xs) => { const out = []; let a = null, b = null; for (const x of xs) { if (a === null) { a = b = x; } else if (x === b + 1) { b = x; } else { out.push(a === b ? `${a}` : `${a}-${b}`); a = b = x; } } if (a !== null) out.push(a === b ? `${a}` : `${a}-${b}`); return out.join(' '); };
const STEP = Number(process.env.STEP ?? 1);
for (const j of (process.env.J ?? '').split(',').filter(Boolean).map(Number)) {
    const bad = [];
    for (let i = 0; i < j; i += STEP) { const c = await d.findMinimalCover(new Set([e[i], e[j]])); if (!(c.size === 1 && c.has(e[j]))) bad.push(i); }
    console.log(`factor ${LF}, chain of ${N}: with entry ${j}, the minimal cover keeps the earlier entry for i = ${bad.length ? ranges(bad.map((x) => x / STEP)).split(' ').map((r) => r.split('-').map((x) => Number(x) * STEP).join('-')).join(' ') : 'none'}${STEP > 1 ? ` (every ${STEP}th i tried)` : ''}`);
}
