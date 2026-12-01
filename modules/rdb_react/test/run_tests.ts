import "./register_dom.js";

import { Component, createElement, StrictMode, Suspense, useEffect, useState, type ReactNode } from "react";
import { createRoot, type Root } from "react-dom/client";
import { act } from "react";

import { testing } from "@hyper-hyper-space/hhs3_util";
import { assertEquals, assertTrue } from "@hyper-hyper-space/hhs3_util/dist/test.js";
import { MemoryTarget, QueryEngine, type ProjectedRow, type QuerySnapshot, type QuerySource } from "@hyper-hyper-space/hhs3_rdb_adapter";

import { ProjectionProvider, useQuery, useRowHash, useRowHashes, useWriter } from "../src/index.js";

async function notesTable(target: MemoryTarget): Promise<void> {
    await target.apply("g", [{
        kind: "create-table", table: "notes", schemaName: "notes", anonymous: false, syncTable: "notes_sync", primaryKey: "id",
        columns: [
            { name: "title", def: { type: "string", nullable: true, pub: true, readonly: false } },
            { name: "folder_id", def: { type: "integer", nullable: true, pub: true, readonly: false } },
        ],
    }, {
        kind: "create-table", table: "folders", schemaName: "folders", anonymous: false, syncTable: "folders_sync", primaryKey: "id",
        columns: [{ name: "name", def: { type: "string", nullable: false, pub: true, readonly: false } }],
    }], [], new Set(["c"]));
}

async function messageTables(target: MemoryTarget): Promise<void> {
    await target.apply("g", [{
        kind: "create-table", table: "profiles", schemaName: "profiles", anonymous: false, syncTable: "profiles_sync", primaryKey: "id",
        columns: [{ name: "name", def: { type: "string", nullable: false, pub: true, readonly: false } }],
    }, {
        kind: "create-table", table: "messages", schemaName: "messages", anonymous: false, syncTable: "messages_sync", primaryKey: "id",
        columns: [
            { name: "body", def: { type: "string", nullable: false, pub: true, readonly: false } },
            { name: "author_id", def: { type: "integer", nullable: false, pub: true, readonly: false } },
        ],
    }], [], new Set(["c"]));
}

function mount(node: ReturnType<typeof createElement>): { root: Root; host: HTMLElement } {
    const host = document.createElement("div");
    document.body.appendChild(host);
    const root = createRoot(host);
    return { root, host };
}

async function settle(): Promise<void> {
    await act(async () => {
        await new Promise((resolve) => setTimeout(resolve, 30));
    });
}

// Renders a tree under the engine's provider, in Strict Mode when asked.
async function show(engine: QueryEngine, node: ReturnType<typeof createElement>, strict = false): Promise<{ root: Root; host: HTMLElement }> {
    const host = document.createElement("div");
    document.body.appendChild(host);
    const root = createRoot(host);
    const tree = createElement(ProjectionProvider, { source: engine }, node);
    await act(async () => { root.render(strict ? createElement(StrictMode, null, tree) : tree); });
    return { root, host };
}

// The table of each query the target runs from now on. With a latency, each
// query takes that long, as on an asynchronous store.
function countQueries(target: MemoryTarget, latencyMs = 0): string[] {
    const tables: string[] = [];
    const original = target.executeQuery.bind(target);
    target.executeQuery = async (plan) => {
        tables.push(plan.table);
        if (latencyMs > 0) await new Promise((resolve) => setTimeout(resolve, latencyMs));
        return original(plan);
    };
    return tables;
}

// What the engine holds: its monitors and its query sets.
function held(engine: QueryEngine): string {
    const inside = engine as unknown as { monitors: Map<string, unknown>; sets: Set<unknown> };
    return `${inside.monitors.size} monitors, ${inside.sets.size} sets`;
}

// Settles a local insert of `notes` as ingestion would: its outbox rows leave
// and its mapping is written (HIP-29's settle). Named apart from settle(),
// which only waits.
async function mapInsert(target: MemoryTarget, localId: number, rowId: string): Promise<void> {
    const consumed = (await target.drainChanges()).changes
        .filter((change) => change.table === "notes" && change.localId === localId).map((change) => change.id);
    await target.commitIngest({ consumed, inserts: [{ table: "notes", localId, rowId, uuid: `u-${rowId}`, status: "active" }] });
}

// The row of each row hash lookup the target answers from now on.
function countLookups(target: MemoryTarget): string[] {
    const asked: string[] = [];
    const original = target.rowIdentityForLocalId.bind(target);
    target.rowIdentityForLocalId = async (table, id) => {
        asked.push(`${table}#${id}`);
        return original(table, id);
    };
    return asked;
}

// How many rows the engine waits for the hash of.
function waiting(engine: QueryEngine): number {
    return (engine as unknown as { waiters: Map<string, unknown> }).waiters.size;
}

const tests: { name: string; invoke: () => Promise<void> }[] = [
    {
        name: "[REACT01] a fresh query with the same values keeps one monitor, and an unrelated write does not render",
        invoke: async () => {
            const target = new MemoryTarget({ captureChanges: true });
            await notesTable(target);
            let queries = 0;
            const original = target.executeQuery.bind(target);
            target.executeQuery = async (plan) => { queries++; return original(plan); };
            const engine = new QueryEngine(target);
            let opened = 0;
            const monitor = engine.monitor.bind(engine);
            engine.monitor = ((query: Parameters<QueryEngine["monitor"]>[0]) => {
                opened++;
                return monitor(query);
            }) as QueryEngine["monitor"];
            let renders = 0;
            function List() {
                const snapshot = useQuery(engine.selectFrom("notes").where("folder_id = :id", { id: 1 }));
                renders++;
                return createElement("div", null, snapshot.data.map((row) => String(row.title)).join(","));
            }
            function App() {
                const [tick, setTick] = useState(0);
                return createElement("div", null,
                    createElement("button", { onClick: () => setTick(tick + 1) }, String(tick)),
                    createElement(List),
                );
            }
            const { root, host } = mount(createElement(ProjectionProvider, { source: engine }, createElement(App)));
            await act(async () => { root.render(createElement(ProjectionProvider, { source: engine }, createElement(App))); });
            await settle();
            const afterReady = opened;
            assertEquals(afterReady, 1, "one monitor");
            const rendered = renders;
            await act(async () => {
                const button = host.querySelector("button");
                button?.dispatchEvent(new MouseEvent("click", { bubbles: true }));
            });
            assertEquals(opened, afterReady, "the same fingerprint reuses the monitor");
            const quiet = queries;
            target.localInsert("folders", { name: "box" });
            await settle();
            assertEquals(queries, quiet, "another table does not query");
            assertEquals(renders, rendered + 1, "the click rendered once and the other table did not");
            await act(async () => { root.unmount(); });
            const parked = queries;
            target.localInsert("notes", { title: "later", folder_id: 1 });
            await settle();
            assertEquals(queries, parked, "unmount releases the monitor");
            engine.close();
        },
    },
    {
        name: "[REACT02] a local write renders, and the matching project-back does not render again",
        invoke: async () => {
            const target = new MemoryTarget({ captureChanges: true });
            await notesTable(target);
            let renders = 0;
            function List() {
                const snapshot = useQuery(engine.selectFrom("notes").select("title"));
                renders++;
                return createElement("div", null, snapshot.data.map((row) => String(row.title)).join(","));
            }
            const engine = new QueryEngine(target);
            const { root, host } = mount(createElement(ProjectionProvider, { source: engine }, createElement(List)));
            await act(async () => { root.render(createElement(ProjectionProvider, { source: engine }, createElement(List))); });
            await settle();
            let id = 0;
            await act(async () => { id = target.localInsert("notes", { title: "hello", folder_id: 1 }); });
            await settle();
            assertEquals(host.textContent, "hello", "the local write is on screen");
            const painted = renders;
            // Settle the insert, as ingestion would, with its mapping: a projection doesn't apply over a pending change (HIP-29).
            await target.commitIngest({ consumed: (await target.drainChanges()).changes.map((c) => c.id),
                inserts: [{ table: "notes", localId: id, rowId: "row-hello", uuid: "u1", status: "active" }] });
            await act(async () => {
                await target.apply("g", [], [{
                    kind: "upsert-row", table: "notes", rowId: "row-hello", values: { title: "hello", folder_id: 1 },
                }], new Set(["d"]));
            });
            await settle();
            assertEquals(renders, painted, "the matching project-back does not render");
            assertEquals(host.textContent, "hello", "the row stays");
            await act(async () => { root.unmount(); });
            engine.close();
        },
    },
    {
        name: "[REACT03] strict mode settles at one subscription, and a query set keeps the unchanged array",
        invoke: async () => {
            const target = new MemoryTarget({ captureChanges: true });
            await messageTables(target);
            const author = target.localInsert("profiles", { name: "ada" });
            target.localInsert("messages", { body: "hi", author_id: author });
            let queries = 0;
            const original = target.executeQuery.bind(target);
            target.executeQuery = async (plan) => { queries++; return original(plan); };
            const engine = new QueryEngine(target);
            const seen: { profiles?: ProjectedRow[]; messages?: ProjectedRow[] } = {};
            function Board() {
                const profilesQuery = engine.selectFrom("profiles").select("name");
                const snapshot = useQuery({
                    messages: engine.selectFrom("messages").select("body").where("author_id IN :ids", { ids: profilesQuery.col("id") }),
                    profiles: profilesQuery,
                }) as QuerySnapshot<{ [name: string]: ProjectedRow[] }>;
                seen.profiles = snapshot.data.profiles;
                seen.messages = snapshot.data.messages;
                return createElement("div", null, snapshot.data.messages.map((row) => String(row.body)).join(","));
            }
            const { root, host } = mount(createElement(StrictMode, null,
                createElement(ProjectionProvider, { source: engine }, createElement(Board))));
            await act(async () => {
                root.render(createElement(StrictMode, null,
                    createElement(ProjectionProvider, { source: engine }, createElement(Board))));
            });
            await settle();
            assertEquals(host.textContent, "hi", "the message is rendered");
            const quiet = queries;
            const messagesBefore = seen.messages;
            target.localUpdate("profiles", author, { name: "ada lovelace" });
            await settle();
            assertEquals(seen.messages, messagesBefore, "a profile edit keeps the messages array");
            assertTrue(queries > quiet, "the profile query ran");
            const profilesBefore = seen.profiles;
            const beforeMessage = queries;
            target.localInsert("messages", { body: "again", author_id: author });
            await settle();
            assertTrue(queries > beforeMessage, "the new message re-queries messages");
            assertEquals(seen.profiles, profilesBefore, "the profiles array is kept");
            assertTrue(host.textContent?.includes("again") === true, "both messages are on screen");
            await act(async () => { root.unmount(); });
            const parked = queries;
            target.localInsert("messages", { body: "gone", author_id: author });
            await settle();
            assertEquals(queries, parked, "strict mode did not leave a second subscription");
            engine.close();
        },
    },
    {
        name: "[REACT04] a render React throws away leaves nothing in the engine",
        invoke: async () => {
            const target = new MemoryTarget({ captureChanges: true });
            await notesTable(target);
            const queries = countQueries(target);
            const engine = new QueryEngine(target);
            // A child that never finishes loading: React shows the fallback and
            // throws away its render of Screen, which never mounts.
            const never = new Promise<void>(() => {});
            function Pending(): null { throw never; }
            function Screen() {
                useQuery(engine.selectFrom("notes").where("folder_id = :id", { id: 1 }));
                useQuery({ notes: engine.selectFrom("notes"), folders: engine.selectFrom("folders") });
                return createElement("div", null, createElement(Pending));
            }
            const { root, host } = await show(engine, createElement(Suspense, { fallback: "wait" }, createElement(Screen)));
            await settle();
            assertEquals(host.textContent, "wait", "the screen never mounted");
            assertEquals(held(engine), "0 monitors, 0 sets", "its queries left nothing in the engine");
            await act(async () => { root.unmount(); });
            target.localInsert("notes", { title: "later", folder_id: 1 });
            target.localInsert("folders", { name: "box" });
            await settle();
            assertEquals(queries.length, 0, "and no query ever ran for them");
            assertEquals(held(engine), "0 monitors, 0 sets", "nor is anything there once the tree is gone");
            engine.close();
        },
    },
    {
        name: "[REACT05] strict mode runs no query twice, and nothing is left in the engine after unmount",
        invoke: async () => {
            const mountBoard = async (strict: boolean) => {
                const target = new MemoryTarget({ captureChanges: true });
                await messageTables(target);
                const author = target.localInsert("profiles", { name: "ada" });
                target.localInsert("messages", { body: "hi", author_id: author });
                const queries = countQueries(target);
                const engine = new QueryEngine(target);
                function Board() {
                    const profiles = engine.selectFrom("profiles").select("name");
                    const snapshot = useQuery({
                        messages: engine.selectFrom("messages").select("body").where("author_id IN :ids", { ids: profiles.col("id") }),
                        profiles,
                    });
                    return createElement("div", null, snapshot.data.messages!.map((row) => String(row.body)).join(","));
                }
                const { root, host } = await show(engine, createElement(Board), strict);
                await settle();
                const shown = host.textContent;
                const mounted = held(engine);
                await act(async () => { root.unmount(); });
                await settle();
                engine.close();
                return { shown, queries: [...queries].sort().join(","), mounted, left: held(engine) };
            };
            const plain = await mountBoard(false);
            const strict = await mountBoard(true);
            assertEquals(`${plain.shown} ${strict.shown}`, "hi hi", "both show the message");
            assertEquals(strict.queries, plain.queries, "strict mode runs the same queries as a plain mount");
            assertEquals(`${plain.mounted} | ${strict.mounted}`, "2 monitors, 1 sets | 2 monitors, 1 sets", "while mounted: one set and its two monitors");
            assertEquals(`${plain.left} | ${strict.left}`, "0 monitors, 0 sets | 0 monitors, 0 sets", "and nothing after unmount");
        },
    },
    {
        name: "[REACT06] a second component showing a query set already on screen never renders loading",
        invoke: async () => {
            const target = new MemoryTarget({ captureChanges: true });
            await messageTables(target);
            target.localInsert("profiles", { name: "ada" });
            const engine = new QueryEngine(target);
            const second: boolean[] = [];
            function Panel(props: { name: string }) {
                const snapshot = useQuery({ profiles: engine.selectFrom("profiles").select("name") });
                if (props.name === "second") second.push(snapshot.loading);
                return createElement("div", null, `${props.name}:${snapshot.loading ? "loading" : snapshot.data.profiles!.length} `);
            }
            let open = () => {};
            function App() {
                const [both, setBoth] = useState(false);
                open = () => setBoth(true);
                return createElement("div", null,
                    createElement(Panel, { name: "first" }),
                    both ? createElement(Panel, { name: "second" }) : null);
            }
            const { root, host } = await show(engine, createElement(App));
            await settle();
            await act(async () => { open(); });
            await settle();
            assertEquals(host.textContent, "first:1 second:1 ", "both panels show the profile");
            assertEquals(JSON.stringify([...new Set(second)]), "[false]", "the second one never rendered loading");
            await act(async () => { root.unmount(); });
            engine.close();
        },
    },
    {
        name: "[REACT07] one component leaving as another arrives with the same query keeps the monitor: no loading, no query",
        invoke: async () => {
            const target = new MemoryTarget({ captureChanges: true });
            await notesTable(target);
            target.localInsert("notes", { title: "a", folder_id: 1 });
            const queries = countQueries(target);
            const engine = new QueryEngine(target);
            const query = () => engine.selectFrom("notes").where("folder_id = :id", { id: 1 });
            const arriving: boolean[] = [];
            function Leaving() {
                const snapshot = useQuery(query());
                return createElement("i", null, String(snapshot.data.length));
            }
            function Arriving() {
                const snapshot = useQuery(query());
                arriving.push(snapshot.loading);
                return createElement("b", null, String(snapshot.data.length));
            }
            let swap = () => {};
            function App() {
                const [swapped, setSwapped] = useState(false);
                swap = () => setSwapped(true);
                return swapped ? createElement(Arriving) : createElement(Leaving);
            }
            const { root, host } = await show(engine, createElement(App));
            await settle();
            const before = queries.length;
            await act(async () => { swap(); });
            await settle();
            assertEquals(host.innerHTML, "<b>1</b>", "the arriving component shows the note");
            assertEquals(JSON.stringify([...new Set(arriving)]), "[false]", "and never rendered loading");
            assertEquals(queries.length, before, "no query ran");
            await act(async () => { root.unmount(); });
            await settle();
            assertEquals(held(engine), "0 monitors, 0 sets", "nothing is left after unmount");
            engine.close();
        },
    },
    {
        name: "[REACT08] a component that mounts and leaves before its first result leaves nothing in the engine",
        invoke: async () => {
            const target = new MemoryTarget({ captureChanges: true });
            await messageTables(target);
            const author = target.localInsert("profiles", { name: "ada" });
            target.localInsert("messages", { body: "hi", author_id: author });
            // Queries that take a while, as on an asynchronous store.
            const queries = countQueries(target, 10);
            const engine = new QueryEngine(target);
            function Guarded(props: { leave: () => void }) {
                const profiles = engine.selectFrom("profiles").select("name");
                useQuery(engine.selectFrom("messages").select("body").where("author_id IN :ids", { ids: profiles.col("id") }));
                useEffect(() => { props.leave(); }, []);
                return createElement("div", null, "guarded");
            }
            function App() {
                const [page, setPage] = useState("guarded");
                return page === "guarded"
                    ? createElement(Guarded, { leave: () => setPage("login") })
                    : createElement("div", null, page);
            }
            const { root, host } = await show(engine, createElement(App));
            await settle();
            await settle();
            assertEquals(host.textContent, "login", "the page redirected as soon as it mounted");
            assertEquals(held(engine), "0 monitors, 0 sets", "its query and the one it read through are gone");
            const before = queries.length;
            target.localInsert("profiles", { name: "bob" });
            target.localInsert("messages", { body: "again", author_id: author });
            await settle();
            await settle();
            assertEquals(queries.length, before, "later writes to either table run no query");
            await act(async () => { root.unmount(); });
            engine.close();
        },
    },
    {
        name: "[REACT09] a mount renders twice: loading, then the rows",
        invoke: async () => {
            const target = new MemoryTarget({ captureChanges: true });
            await notesTable(target);
            target.localInsert("notes", { title: "a", folder_id: 1 });
            const engine = new QueryEngine(target);
            const renders: string[] = [];
            function List() {
                const snapshot = useQuery(engine.selectFrom("notes"));
                renders.push(snapshot.loading ? "loading" : String(snapshot.data.length));
                return createElement("div", null, String(snapshot.data.length));
            }
            const { root } = await show(engine, createElement(List));
            await settle();
            assertEquals(JSON.stringify(renders), '["loading","1"]', "subscribing after the first render causes no render of its own");
            await act(async () => { root.unmount(); });
            engine.close();
        },
    },
    {
        name: "[REACT10] useWriter() throws when the provider's source can't write",
        invoke: async () => {
            const target = new MemoryTarget({ captureChanges: true });
            await notesTable(target);
            const engine = new QueryEngine(target);
            // A source with every read of the engine, and no openWriter.
            const source: QuerySource = {
                selectFrom: (table) => engine.selectFrom(table),
                monitor: (query) => engine.monitor(query),
                rowHash: (table, id) => engine.rowHash(table, id),
                localId: (table, rowHash) => engine.localId(table, rowHash),
                watchRowHash: (table, id, onHash, options) => engine.watchRowHash(table, id, onHash, options),
                tableNames: (member) => engine.tableNames(member),
                whenTableGroupReady: (member, options) => engine.whenTableGroupReady(member, options),
                lookupKey: (publicKey) => engine.lookupKey(publicKey),
                ownKeyId: () => engine.ownKeyId(),
                canWrite: () => false,
                opEvents: (opts) => engine.opEvents(opts),
                onOpEvents: (listener) => engine.onOpEvents(listener),
            };
            const caught: unknown[] = [];
            class Boundary extends Component<{ children?: ReactNode }, { failed: boolean }> {
                state = { failed: false };
                static getDerivedStateFromError() { return { failed: true }; }
                componentDidCatch(error: unknown) { caught.push(error); }
                render() { return this.state.failed ? createElement("div", null, "failed") : this.props.children; }
            }
            function Form() {
                useWriter();
                return createElement("div", null, "form");
            }
            const host = document.createElement("div");
            document.body.appendChild(host);
            const root = createRoot(host);
            await act(async () => {
                root.render(createElement(ProjectionProvider, { source }, createElement(Boundary, null, createElement(Form))));
            });
            assertTrue(caught.length > 0 && String(caught[0]).includes("can't write"), `the render throws: ${String(caught[0])}`);
            await act(async () => { root.unmount(); });
            engine.close();
        },
    },
    {
        name: "[REACT11] an insert through useWriter() re-renders a useQuery over that table",
        invoke: async () => {
            const target = new MemoryTarget({ captureChanges: true });
            await notesTable(target);
            // the writer record a projection leaves: the tables' group has an identity provider
            await target.recordWriter({ writerKeyId: await target.registerKey("default", "WRITER", "PK"), hashSuite: "sha-256", author: "auto" });
            const engine = new QueryEngine(target);
            let save: (() => Promise<number>) | undefined;
            function Notes() {
                const writer = useWriter();
                const snapshot = useQuery(engine.selectFrom("notes").select("title"));
                save = () => writer.insert("notes", { title: "written", folder_id: 1 });
                return createElement("div", null, snapshot.data.map((row) => String(row.title)).join(","));
            }
            const { root, host } = await show(engine, createElement(Notes));
            await settle();
            assertEquals(host.textContent, "", "no notes yet");
            await act(async () => { await save!(); });
            await settle();
            assertEquals(host.textContent, "written", "the insert renders");
            await act(async () => { root.unmount(); });
            engine.close();
        },
    },
    {
        name: "[REACT12] useRowHash renders undefined, then the row's hash after the settle that maps it, and later settles render nothing",
        invoke: async () => {
            const target = new MemoryTarget({ captureChanges: true });
            await notesTable(target);
            const id = target.localInsert("notes", { title: "a", folder_id: 1 });
            const engine = new QueryEngine(target);
            const renders: string[] = [];
            function Hash() {
                const hash = useRowHash("notes", id);
                renders.push(hash ?? "none");
                return createElement("div", null, hash ?? "none");
            }
            const { root, host } = await show(engine, createElement(Hash));
            await settle();
            assertEquals(JSON.stringify(renders), '["none"]', "no hash yet");
            await act(async () => { await mapInsert(target, id, "RA"); });
            await settle();
            assertEquals(`${host.textContent} ${JSON.stringify(renders)}`, 'RA ["none","RA"]', "the settle renders the hash");
            const other = target.localInsert("notes", { title: "b", folder_id: 1 });
            await act(async () => { await mapInsert(target, other, "RB"); });
            await settle();
            assertEquals(renders.length, 2, "a later settle of another row renders nothing");
            await act(async () => { root.unmount(); });
            engine.close();
        },
    },
    {
        name: "[REACT13] useRowHashes gives the listed rows' hashes as they come, keeps its map while no hash is added, and stops watching a row that leaves the list",
        invoke: async () => {
            const target = new MemoryTarget({ captureChanges: true });
            await notesTable(target);
            await target.apply("g", [], [{ kind: "upsert-row", table: "notes", rowId: "N1", values: { title: "projected", folder_id: 1 } }], new Set(["d"]));
            const projected = (await target.localIdForRowHash("notes", "N1"))!;
            const fresh = target.localInsert("notes", { title: "new", folder_id: 1 });
            const engine = new QueryEngine(target);
            const asked = countLookups(target);
            const maps: ReadonlyMap<number, string>[] = [];
            let setIds: (ids: number[]) => void = () => {};
            function Hashes() {
                const [ids, set] = useState<number[]>([projected, fresh]);
                setIds = set;
                const hashes = useRowHashes("notes", ids);
                maps.push(hashes);
                return createElement("div", null, [...hashes].map(([id, hash]) => `${id}=${hash}`).join(","));
            }
            const { root, host } = await show(engine, createElement(Hashes));
            await settle();
            assertEquals(host.textContent, `${projected}=N1`, "the projected row's hash, after its lookup");
            await act(async () => { await mapInsert(target, fresh, "RF"); });
            await settle();
            assertEquals(host.textContent, `${projected}=N1,${fresh}=RF`, "and the new row's, after its settle");

            const third = target.localInsert("notes", { title: "third", folder_id: 1 });
            const before = maps[maps.length - 1];
            await act(async () => { setIds([projected, fresh, third]); });
            await settle();
            assertTrue(maps.length > 0 && maps[maps.length - 1] === before, "a listed id with no hash yet keeps the same map");
            assertEquals(waiting(engine), 1, "and is waited for");

            await act(async () => { setIds([projected, fresh]); });
            await settle();
            assertEquals(waiting(engine), 0, "a row that leaves the list is no longer waited for");
            const renders = maps.length;
            const lookups = asked.length;
            await act(async () => { await mapInsert(target, third, "RT"); });
            await settle();
            assertEquals(`${maps.length - renders} ${asked.length - lookups}`, "0 0", "its settle renders nothing and looks nothing up");
            await act(async () => { root.unmount(); });
            engine.close();
        },
    },
    {
        name: "[REACT14] mounting and unmounting before any settle leaves no wait, with and without Strict Mode",
        invoke: async () => {
            for (const strict of [false, true]) {
                const target = new MemoryTarget({ captureChanges: true });
                await notesTable(target);
                const a = target.localInsert("notes", { title: "a", folder_id: 1 });
                const b = target.localInsert("notes", { title: "b", folder_id: 1 });
                const engine = new QueryEngine(target);
                function Both() {
                    const one = useRowHash("notes", a);
                    const many = useRowHashes("notes", [a, b]);
                    return createElement("div", null, `${one ?? "none"} ${many.size}`);
                }
                const mode = strict ? "in Strict Mode" : "without Strict Mode";
                const { root, host } = await show(engine, createElement(Both), strict);
                await settle();
                assertEquals(`${host.textContent} ${waiting(engine)}`, "none 0 2", `${mode}, both rows wait`);
                await act(async () => { root.unmount(); });
                assertEquals(waiting(engine), 0, `${mode}, unmounting leaves no wait`);
                const asked = countLookups(target);
                await mapInsert(target, a, "RA");
                await new Promise((resolve) => setTimeout(resolve, 30));
                assertEquals(asked.length, 0, `${mode}, and a settle looks nothing up`);
                engine.close();
            }
        },
    },
    {
        name: "[REACT15] a hook used outside ProjectionProvider throws an error that names the provider, whichever hook it is",
        invoke: async () => {
            const caught: unknown[] = [];
            class Boundary extends Component<{ children?: ReactNode }, { failed: boolean }> {
                state = { failed: false };
                static getDerivedStateFromError() { return { failed: true }; }
                componentDidCatch(error: unknown) { caught.push(error); }
                render() { return this.state.failed ? createElement("div", null, "failed") : this.props.children; }
            }
            function Form() {
                useWriter();
                return createElement("div", null, "form");
            }
            function Hash() {
                useRowHash("notes", 1);
                return createElement("div", null, "hash");
            }
            const messages: string[] = [];
            for (const Hook of [Form, Hash]) {
                caught.length = 0;
                const { root } = mount(createElement(Boundary, null, createElement(Hook)));
                await act(async () => { root.render(createElement(Boundary, null, createElement(Hook))); });
                messages.push(caught[0] instanceof Error ? caught[0].message : String(caught[0]));
                await act(async () => { root.unmount(); });
            }
            const expected = "rdb_react's hooks must be used inside ProjectionProvider";
            assertEquals(messages.join(" | "), `${expected} | ${expected}`, "useWriter and useRowHash");
        },
    },
];

async function main() {
    const filters = process.argv.slice(2);
    console.log("Running tests for Hyper Hyper Space v3 react module"
        + (filters.length > 0 ? " (applying filter: " + filters.toString() + ")" : "") + "\n");
    for (const test of tests) {
        let match = true;
        for (const filter of filters) match = match && test.name.indexOf(filter) >= 0;
        if (match) testing.exitIfFailed(await testing.run(test.name, test.invoke));
        else await testing.skip(test.name);
    }
    console.log();
}

main();
