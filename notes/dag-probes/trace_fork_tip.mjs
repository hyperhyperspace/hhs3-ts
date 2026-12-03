const T = process.env.TREE;
const { dag } = await import(`${T}/modules/dag/dist/index.js`);
const { sha256 } = await import(`${T}/modules/crypto/dist/index.js`);
const LF = Number(process.env.LF ?? 2), N = Number(process.env.N ?? 6);
const idxStore = new dag.idx.level.mem.MemLevelIndexStore({ levelFactor: LF });
const st = new dag.store.MemDagStorage(); const d = dag.create(st, dag.idx.level.createDagLevelIndex(st, idxStore), sha256);
const m = []; let s; const name = new Map();
for (let k = 0; k < N; k++) { const h = await d.append({ k }, {}, k === 0 ? new Set() : new Set([m[k - 1]])); m.push(h); name.set(h, 'm' + k); if (k === 0) { s = await d.append({ side: 0 }, {}, new Set([h])); name.set(s, 's'); } }
const lv = (h) => { const l = idxStore.props.get(h).level; return l > 1e9 ? 'root' : l; };
globalThis.__name = (h) => name.get(h) + '/L' + lv(h);
console.log('entries and levels:', [...name].map(([h, n]) => n + ':' + lv(h)).join(' '));
globalThis.__trace = true;
const f = await d.findForkPosition(new Set([s, m[N - 2]]), new Set([m[N - 1]]));
