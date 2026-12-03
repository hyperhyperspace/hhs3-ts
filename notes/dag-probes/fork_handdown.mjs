// What level 1 hands down to level 0 on the smallest case (main chain m0..m5 at factor 2, s after m0; {s, m4} against {m5}).
const T = process.env.TREE;
const { dag } = await import(`${T}/modules/dag/dist/index.js`);
const { sha256 } = await import(`${T}/modules/crypto/dist/index.js`);
const idxStore = new dag.idx.level.mem.MemLevelIndexStore({ levelFactor: 2 });
const st = new dag.store.MemDagStorage(); const d = dag.create(st, dag.idx.level.createDagLevelIndex(st, idxStore), sha256);
const m = []; let s; const name = new Map();
for (let k = 0; k < 6; k++) { const h = await d.append({ k }, {}, k === 0 ? new Set() : new Set([m[k - 1]])); m.push(h); name.set(h, 'm' + k); if (k === 0) { s = await d.append({ side: 0 }, {}, new Set([h])); name.set(s, 's'); } }
const show = (p) => '{' + [...p].map((h) => name.get(h)).sort().join(',') + '}';
const lv = (h) => { const l = idxStore.props.get(h).level; return l > 1e9 ? 'root' : l; };
console.log('levels:', [...name].map(([h, n]) => n + ':' + lv(h)).join(' '));
const at = dag.idx.level.findForkPositionAtLevel;
for (const [label, a1] of [['A projected as today, reduced: {m4}', new Set([m[4]])], ['A projected in full: {m0,m4}', new Set([m[0], m[4]])]]) {
    const r = await at(idxStore, 1, a1, new Set([m[4]]));
    console.log(`level 1, ${label}, B projected: {m4}`);
    console.log('   hands down:', Object.entries(r).filter(([k]) => k !== 'level').map(([k, v]) => `${k} ${show(v)}`).join(' '));
}
const r0 = await d.findForkPosition(new Set([s, m[4]]), new Set([m[5]]));
console.log('level 0 answer:', Object.entries(r0).map(([k, v]) => `${k} ${show(v)}`).join(' '));
