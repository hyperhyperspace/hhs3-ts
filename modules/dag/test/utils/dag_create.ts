import { B64Hash, sha256 } from "@hyper-hyper-space/hhs3_crypto";
import { MetaProps, Position } from "../../src/dag_defs.js";
import { Dag, position } from "../../src/dag.js";
import { draw, label } from "./dag_diagram.js";
import { dag } from "../../src/index.js";
import { MultiMap } from "@hyper-hyper-space/hhs3_util";
import { json } from "@hyper-hyper-space/hhs3_json";

const createDeterministicMeta = (nodeIndex: number, prng: PRNG): MetaProps => ({
    bucket: json.toSet([Boolean(nodeIndex % 4).toString()]),
    parity: json.toSet(nodeIndex % 2 === 0 ? 'even' : 'odd'),
    tier: json.toSet([prng.nextInt(0, 3).toString()]),
    tag: json.toSet([`tag-${prng.nextInt(0, 1_000_000)}`])
});

export async function createD1(dag: Dag): Promise<[Position, Position]> {
    const a = await dag.append({'a': 1}, {});
    const b1 = await dag.append({'b1': 1}, {'p1': json.toSet(['1'])} , position(a));
    const b2 = await dag.append({'b2': 1}, {'p1': json.toSet(['1']), 'p2': json.toSet(['2'])}, position(a));
    const c1 = await dag.append({'c1': 1}, {'p1': json.toSet(['1']), 'p2': json.toSet(['3'])}, position(b1));

    return [new Set([b2]), new Set([c1])];
}

export async function createD2(dag: Dag): Promise<[Position, Position]> {
    const a = await dag.append({'a': 1}, {});
    const b1 = await dag.append({'b1': 1}, {}, position(a));
    const b2 = await dag.append({'b2': 1}, {}, position(a));
    const c1 = await dag.append({'c1': 1}, {}, position(b1));
    const c2 = await dag.append({'c2': 1}, {}, position(b2));
    
    return [new Set([b2]), new Set([c1, c2])];
}

export async function createD3(dag: Dag): Promise<{ [key: string]: B64Hash }> {
    const a = await dag.append({'a': 1}, {});
    const b1 = await dag.append({'b1': 1}, {'p1': json.toSet(['1'])}, position(a));
    const b2 = await dag.append({'b2': 1}, {'p1': json.toSet(['1']), 'p2': json.toSet(['2'])}, position(a));
    const c1 = await dag.append({'c1': 1}, {'p1': json.toSet(['1']), 'p2': json.toSet(['3'])}, position(b1));
    const d1 = await dag.append({'d1': 1}, {'p1': json.toSet(['1']), 'p2': json.toSet(['4'])}, position(c1));
    const d2 = await dag.append({'d2': 1}, {'p1': json.toSet(['1']), 'p2': json.toSet(['5'])}, position(c1));

    return {'a': a, 'b1': b1, 'b2': b2, 'c1': c1, 'd1': d1, 'd2': d2};
}

export async function createD4(dag: Dag): Promise<{ [key: string]: B64Hash }> {
    const a = await dag.append({'a': 1}, {});
    const b1 = await dag.append({'b1': 1}, {}, position(a));
    const b2 = await dag.append({'b2': 1}, {}, position(a));
    const c1 = await dag.append({'c1': 1}, {}, position(b1));
    const c2 = await dag.append({'c2': 1}, {}, position(b2));
    
    return {'a': a, 'b1': b1, 'b2': b2, 'c1': c1, 'c2': c2};
}

export async function createRandomBranchingDags(constrs: [()=>dag.Dag, ()=>dag.Dag], seed: number, size: number, options?: { progressBar?: boolean, instanceCount?: number }): Promise<{ dags: Array<[dag.Dag, dag.Dag]>, branches: Array<[Position, Position]>}> {

    const dags: Array<[dag.Dag, dag.Dag]> = [];
    const branches: Array<[Position, Position]> = [];

    const seeds = new PRNG(seed);

    for (let i=0; i<(options?.instanceCount || 20); i++) {

        const d1 = constrs[0]();
        const d2 = constrs[1]();


        const [b1, b2] = await createBranchingDag(d1, seeds.nextInt(0, 2000000000), size);

        await dag.copy(d1, d2);

        dags.push([d1, d2]);
        branches.push([b1, b2]);
        if (options?.progressBar) {
            process.stdout.write(".");
        }
    }

    if (options?.progressBar) {
        process.stdout.write("\n");
    }

    return {dags: dags, branches: branches};
}

export async function createBranchingDag(dag: Dag, seed: number, size: number): Promise<[Position, Position]> {

    const prng = new PRNG(seed);

    await appendNodesToDag(dag, prng.nextInt(0, 2000000), size * 0.2, await dag.getFrontier());

    const seeds = [prng.nextInt(0, 2000000), prng.nextInt(0, 2000000)];

    return (await appendBranchesToDag(dag, seeds, [size * .4, size * .4], await dag.getFrontier())) as [Position, Position];
}

export async function appendBranchesToDag(dag: Dag, seeds: Array<number>, sizes: Array<number>, start: Position): Promise<Array<Position>> {

    const frontiers = new Array<Position>();

    for (let i=0; i<seeds.length; i++) {
        const seed = seeds[i];
        const size = sizes[i];

        frontiers.push(await appendNodesToDag(dag, seed, size, new Set([...start])));
    }

    return frontiers;

}

export async function appendNodesToDag(dag: Dag, seed: number, size: number, start: Position): Promise<Position> {

    const prng = new PRNG(seed);

    let frontier = new Set([...start]);

    let i=0;

    while (i<size) {

        let after = new Set<B64Hash>();

        if (prng.next() < 0.5) {
            after = frontier;
            frontier = new Set<B64Hash>()
        } else {
            for (const f of frontier) {
                const x = prng.next();
                if (x < 0.7) {
                    after.add(f);
                    frontier.delete(f);
                }
            }

            if (after.size === 0) {
                after = frontier;
                frontier = new Set<B64Hash>();
            }
        }

        let limit = prng.nextInt(i+1, i+7);

        if (limit > size) {
            limit = size;
        }

        while (i<limit) {
            const nodeIndex = i;
            const id = nodeIndex + ":" + prng.nextInt(0, 2000000000);
            const meta = createDeterministicMeta(nodeIndex, prng);
            const n = await dag.append({id: id}, meta, after);
            frontier.add(n);

            i = i + 1;
        }


    }

    return frontier;

}

export async function createRandomDisconnectedDags(constrs: [()=>dag.Dag, ()=>dag.Dag], seed: number, size: number, options?: {connectedBranches?: boolean, progressBar?: boolean}): Promise<{ dags: Array<[dag.Dag, dag.Dag]>, branches: Array<[Position, Position]>}> {
    const dags: Array<[dag.Dag, dag.Dag]> = [];
    const branches: Array<[Position, Position]> = [];

    const seeds = new PRNG(seed);

    for (let i=0; i<20; i++) {

        const d1 = constrs[0]();
        const d2 = constrs[1]();

        const [b1, b2] = await createRandomDag(d1, seeds.nextInt(0, 2000000000), size/2);
        const [c1, c2] = await createRandomDag(d1, seeds.nextInt(0, 2000000000), size/2);

        await dag.copy(d1, d2);

        dags.push([d1, d2]);

        if (options?.connectedBranches) {
            branches.push([new Set([...b1, ...c1]), new Set([...b2, ...c2])]);
        } else {
            branches.push([b1, c2]);
        }

        
        if (options?.progressBar) {
            process.stdout.write(".");
        }
    }

    if (options?.progressBar) {
        process.stdout.write("\n");
    }

    return {dags: dags, branches: branches};
}

export async function createRandomDags(constrs: [()=>dag.Dag, ()=>dag.Dag], seed: number, size: number, options?: { progressBar?: boolean, addMeta?: boolean }): Promise<{ dags: Array<[dag.Dag, dag.Dag]>, branches: Array<[Position, Position]>}> {
    const dags: Array<[dag.Dag, dag.Dag]> = [];
    const branches: Array<[Position, Position]> = [];

    const seeds = new PRNG(seed);

    for (let i=0; i<20; i++) {

        const d1 = constrs[0]();
        const d2 = constrs[1]();

        const [b1, b2] = await createRandomDag(d1, seeds.nextInt(0, 2000000000), size, {addMeta: options?.addMeta ?? false});

        await dag.copy(d1, d2);

        dags.push([d1, d2]);
        branches.push([b1, b2]);
        if (options?.progressBar) {
            process.stdout.write(".");
        }
    }

    if (options?.progressBar) {
        process.stdout.write("\n");
    }

    return {dags: dags, branches: branches};
}

export async function createRandomDag(dag: Dag, seed: number, size: number, options?: {addMeta: boolean}): Promise<[Position, Position]> {

    const prng = new PRNG(seed);

    const preds = new MultiMap<B64Hash, B64Hash>();

    let i = 0;
    let nodes = new Array<B64Hash>();
    
    while (i<size) {

        let after = new Set<B64Hash>();

        if (nodes.length > 0) {
            const fanout = prng.nextInt(1, 5);

            for (let j=0; j<fanout; j++) {
                const k = prng.nextInt(0, nodes.length-1);
                after.add(nodes[k]);
            }
        }

        after = minimalCover(after, preds);
        const nodeIndex = i;
        const id = nodeIndex + ":" + prng.nextInt(0, 2000000000);
        const meta = options?.addMeta ? createDeterministicMeta(nodeIndex, prng) : {};
        const n = await dag.append({id: id}, meta, after);

        nodes.push(n);

        for (const pred of after) {
            preds.add(n, pred);
        }

        i = i + 1;
    }

    const fanout1 = prng.nextInt(1, 7);
    const fanout2 = prng.nextInt(1, 7);

    const branch1 = new Set<B64Hash>();
    const branch2 = new Set<B64Hash>();

    for (let i=0; i<fanout1; i++) {
        branch1.add(nodes[prng.nextInt(0, nodes.length-1)]);
    }

    for (let i=0; i<fanout2; i++) {
        branch2.add(nodes[prng.nextInt(0, nodes.length-1)]);
    }

    //return [minimalCover(branch1, preds), minimalCover(branch2, preds)]
    return [branch1, branch2]
}

// A history as replicas write it: each replica appends after everything it has
// seen (its whole frontier), and before some of its writes it first takes in
// what another replica has seen. The result is a long history with many
// merges, where entries get far from the first one. Every entry is appended to
// each of the given DAGs. Returns the entries in the order written.
export async function createReplicaDag(dags: Array<Dag>, seed: number, size: number, options?: { replicas?: number, syncRate?: number }): Promise<Array<B64Hash>> {

    const prng = new PRNG(seed);

    const replicas = options?.replicas ?? 3;
    const syncRate = options?.syncRate ?? 0.9;

    const preds = new MultiMap<B64Hash, B64Hash>();
    const entries = new Array<B64Hash>();

    const frontiers = new Array<Set<B64Hash>>();
    for (let r = 0; r < replicas; r++) {
        frontiers.push(new Set<B64Hash>());
    }

    for (let i = 0; i < size; i++) {

        const r = prng.nextInt(0, replicas - 1);

        if (prng.next() < syncRate) {
            const other = prng.nextInt(0, replicas - 1);
            frontiers[r] = minimalCover(new Set<B64Hash>([...frontiers[r], ...frontiers[other]]), preds);
        }

        const after = frontiers[r];
        const id = i + ":" + seed;

        let n: B64Hash | undefined = undefined;
        for (const d of dags) {
            n = await d.append({id: id}, {}, after);
        }

        if (n === undefined) {
            throw new Error("createReplicaDag needs at least one DAG");
        }

        for (const pred of after) {
            preds.add(n, pred);
        }

        entries.push(n);
        frontiers[r] = new Set<B64Hash>([n]);
    }

    return entries;
}

// Positions of 2 to maxSize entries, picked among the given ones. The entries
// of a position can be far apart, and one can be in another's history.
export function pickPositions(entries: Array<B64Hash>, seed: number, count: number, maxSize: number = 4): Array<Position> {

    const prng = new PRNG(seed);
    const positions = new Array<Position>();

    for (let i = 0; i < count; i++) {
        const p = new Set<B64Hash>();
        const n = prng.nextInt(2, maxSize);
        for (let j = 0; j < n; j++) {
            p.add(entries[prng.nextInt(0, entries.length - 1)]);
        }
        positions.push(p);
    }

    return positions;
}

// A main chain with short side branches. Now and then one to three entries are
// written after an entry of the main chain that is up to `reach` entries old,
// and a share of these branches (`mergeRate`, a half by default) is merged back
// by the next entry of the chain. The result has many short branches that hang
// from old entries: some are in the history of what follows, some are not.
// Every entry is appended to each of the given DAGs. Returns the entries in the
// order written.
//
// A merged branch is a shortcut to the first entry, so with merges the entries
// of the chain stay closer to it. With a `mergeRate` of 0, the n-th entry of the
// chain is n steps away from the first one.
export async function createSideBranchDag(dags: Array<Dag>, seed: number, size: number, options?: { reach?: number, mergeRate?: number }): Promise<Array<B64Hash>> {

    const prng = new PRNG(seed);

    const reach = options?.reach ?? 200;
    const mergeRate = options?.mergeRate ?? 0.5;

    const entries = new Array<B64Hash>();
    const main = new Array<B64Hash>();

    // The ends of the side branches that the next entry of the chain merges.
    let toMerge = new Array<B64Hash>();

    const append = async (after: Set<B64Hash>) => {

        const id = entries.length + ":" + seed;

        let n: B64Hash | undefined = undefined;
        for (const d of dags) {
            n = await d.append({id: id}, {}, after);
        }

        if (n === undefined) {
            throw new Error("createSideBranchDag needs at least one DAG");
        }

        entries.push(n);

        return n;
    };

    main.push(await append(new Set<B64Hash>()));
    main.push(await append(new Set<B64Hash>([main[0]])));

    while (entries.length < size) {

        if (prng.next() < 0.2) {

            // A side branch never starts at the last entry of the chain, so
            // its end and that last entry are not in each other's history.
            let end = main[Math.max(0, main.length - 2 - prng.nextInt(0, reach))];

            const length = prng.nextInt(1, 3);
            for (let j = 0; j < length && entries.length < size; j++) {
                end = await append(new Set<B64Hash>([end]));
            }

            if (prng.next() < mergeRate) {
                toMerge.push(end);
            }
        } else {
            main.push(await append(new Set<B64Hash>([main[main.length - 1], ...toMerge])));
            toMerge = [];
        }
    }

    return entries;
}

// Pairs of positions of 1 to maxSize entries each. The entries of a pair are
// all picked within `span` entries, in the order written, of one entry. One
// can be in another's history, also within a position.
export function pickPositionPairs(entries: Array<B64Hash>, seed: number, count: number, span: number, maxSize: number = 3): Array<[Position, Position]> {

    const prng = new PRNG(seed);
    const pairs = new Array<[Position, Position]>();

    for (let i = 0; i < count; i++) {

        const base = prng.nextInt(0, entries.length - 1);

        const pick = () => {
            const p = new Set<B64Hash>();
            const n = prng.nextInt(1, maxSize);
            for (let j = 0; j < n; j++) {
                const k = base + prng.nextInt(-span, span);
                p.add(entries[Math.min(entries.length - 1, Math.max(0, k))]);
            }
            return p;
        };

        pairs.push([pick(), pick()]);
    }

    return pairs;
}

const minimalCover = (nodes: Set<B64Hash>, preds: MultiMap<B64Hash, B64Hash>) => {

    const maxCover = new Set<B64Hash>([...nodes]);

    const pending = new Set<B64Hash>([...nodes]);
    const visited = new Set<B64Hash>();
    
    while (pending.size > 0) {
        const n = pending.values().next().value!;
        pending.delete(n);
        visited.add(n);

        for (const pred of preds.get(n)) {
            maxCover.delete(pred);
            if (!visited.has(pred)) {
                pending.add(pred);
            }
        }
    }
    
    return maxCover;

};


class PRNG {
    private state: number;

    constructor(seed: number) {
        this.state = seed >>> 0; // force uint32
    }

    // Returns float in [0, 1)
    next(): number {
        // LCG parameters from Numerical Recipes
        this.state = (1664525 * this.state + 1013904223) >>> 0;
        return this.state / 0x100000000;
    }

    // Returns integer in [min, max]
    nextInt(min: number, max: number): number {
        return Math.floor(this.next() * (max - min + 1)) + min;
    }

    // Returns float in [min, max)
    nextFloat(min: number, max: number): number {
        return this.next() * (max - min) + min;
    }
}


export const createD1s = async () => {

    const dags: Array<dag.Dag> = [];

    const store1 = new dag.store.MemDagStorage();
    const topoIndex = dag.idx.topo.createDagTopoIndex(store1, new dag.idx.topo.mem.MemTopoIndexStore());
    const d1Topo = dag.create(store1, topoIndex, sha256)

    const store2 = new dag.store.MemDagStorage();
    const flatIndex = dag.idx.flat.createFlatIndex(store2, new dag.idx.flat.mem.MemFlatIndexStore());

    const d1Flat = dag.create(store2, flatIndex, sha256);

    await createD1(d1Topo);
    const bs = await createD1(d1Flat);

    return [[d1Topo, d1Flat],bs];
}