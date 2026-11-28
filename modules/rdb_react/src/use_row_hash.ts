import { useEffect, useMemo, useRef, useState } from "react";

import type { QuerySource } from "@hyper-hyper-space/hhs3_rdb_adapter";

import { useProjection } from "./context.js";

// A row's row hash, through the provider's source (QuerySource.watchRowHash):
// undefined until the row has one, and for good for an insert that ingestion
// refused. A row written on this device gets its hash at the settle of its
// ingestion. `id` may be undefined, for a component that renders before its
// row exists.
export function useRowHash(table: string, id: number | undefined): string | undefined {
    const source = useProjection();
    const [found, setFound] = useState<{ source: QuerySource; table: string; id: number; rowHash: string }>();
    useEffect(() => {
        if (id === undefined) return undefined;
        return source.watchRowHash(table, id, (rowHash) => { setFound({ source, table, id, rowHash }); });
    }, [source, table, id]);
    // A hash found for another row is not this one's.
    return found !== undefined && found.source === source && found.table === table && found.id === id ? found.rowHash : undefined;
}

type Found = { source: QuerySource; table: string; hashes: ReadonlyMap<number, string> };

const NONE: ReadonlyMap<number, string> = new Map();

// The row hashes of a list of rows of one table: the listed ids that have one
// so far. Each listed id with no hash yet is watched while it is listed, and a
// change of the list watches again those still waiting. The map stays the same
// object until what it holds changes: a hash is added, or an id that has one
// leaves the list.
export function useRowHashes(table: string, ids: readonly number[]): ReadonlyMap<number, string> {
    const source = useProjection();
    const key = [...new Set(ids)].sort((a, b) => a - b).join(",");
    const [found, setFound] = useState<Found>(() => ({ source, table, hashes: NONE }));
    // The hashes found so far, for the effect to skip. Written where the state
    // is set, never during render.
    const latest = useRef<Found>(found);
    useEffect(() => {
        const current = (): ReadonlyMap<number, string> =>
            latest.current.source === source && latest.current.table === table ? latest.current.hashes : NONE;
        const stops = listedIds(key).filter((id) => !current().has(id)).map((id) =>
            source.watchRowHash(table, id, (rowHash) => {
                const next: Found = { source, table, hashes: new Map(current()).set(id, rowHash) };
                latest.current = next;
                setFound(next);
            }));
        return () => { for (const stop of stops) stop(); };
    }, [source, table, key]);
    const hashes = found.source === source && found.table === table ? found.hashes : NONE;
    const pairs = listedIds(key).flatMap((id) => {
        const rowHash = hashes.get(id);
        return rowHash === undefined ? [] : [[id, rowHash] as const];
    });
    // The pairs' content, so the map is rebuilt only when it changes.
    const content = pairs.map(([id, rowHash]) => `${id} ${rowHash}`).join("\n");
    // eslint-disable-next-line react-hooks/exhaustive-deps -- `content` is what `pairs` holds
    return useMemo(() => (pairs.length === 0 ? NONE : new Map(pairs)), [content]);
}

function listedIds(key: string): number[] {
    return key === "" ? [] : key.split(",").map(Number);
}
