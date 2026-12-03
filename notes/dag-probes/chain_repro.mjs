// The smallest plain chain on which the level index answers wrong.
// A chain e0 <- e1 <- ... has no concurrency, so the right answers are known without a reference:
//   minimal cover of {e_i, e_j}, i < j  =  {e_j}
//   fork position of {e_i} and {e_j}    =  commonFrontier {e_i}, common {e_i}, forkA {}, forkB {e_(i+1)}
// TREE=<tree> LF=<level factor> MAX=<entries>
const T = process.env.TREE;
const { dag } = await import(`${T}/modules/dag/dist/index.js`);
const { sha256 } = await import(`${T}/modules/crypto/dist/index.js`);
const LF = Number(process.env.LF ?? 4), MAX = Number(process.env.MAX ?? 300);
const idxStore = new dag.idx.level.mem.MemLevelIndexStore({ levelFactor: LF });
const st = new dag.store.MemDagStorage();
const d = dag.create(st, dag.idx.level.createDagLevelIndex(st, idxStore), sha256);
const e = []; const eq = (a, b) => a.size === b.size && [...a].every((x) => b.has(x));
const idx = (s) => [...s].map((h) => e.indexOf(h)).sort((x, y) => x - y).join(',');
const level = (h) => { const l = idxStore.props.get(h).level; return l > 1e9 ? 'root' : l; };
let firstCover, firstFork, coverBad = 0, forkBad = 0, pairs = 0;
for (let j = 0; j < MAX; j++) {
    e.push(await d.append({ j }, {}, j === 0 ? new Set() : new Set([e[j - 1]])));
    for (let i = 0; i < j; i++) {
        pairs++;
        const cover = await d.findMinimalCover(new Set([e[i], e[j]]));
        if (!eq(cover, new Set([e[j]]))) { coverBad++; firstCover ??= `chain of ${j + 1}: minimal cover of entries ${i} and ${j} = {${idx(cover)}} (levels ${level(e[i])} and ${level(e[j])})`; }
        const f = await d.findForkPosition(new Set([e[i]]), new Set([e[j]]));
        const ok = eq(f.commonFrontier, new Set([e[i]])) && eq(f.common, new Set([e[i]])) && f.forkA.size === 0 && eq(f.forkB, new Set([e[i + 1]]));
        if (!ok) { forkBad++; firstFork ??= `chain of ${j + 1}: fork of entry ${i} and entry ${j}: commonFrontier {${idx(f.commonFrontier)}} common {${idx(f.common)}} forkA {${idx(f.forkA)}} forkB {${idx(f.forkB)}}`; }
    }
}
console.log(`factor ${LF}, chains up to ${MAX} entries, ${pairs} pairs: minimal cover wrong for ${coverBad}, fork position wrong for ${forkBad}`);
console.log('  first wrong minimal cover:', firstCover ?? 'none'); console.log('  first wrong fork position:', firstFork ?? 'none');
