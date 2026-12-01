# React bindings (`@hyper-hyper-space/hhs3_rdb_react`)

React 18+ bindings for [reactive projection queries](../rdb_adapter#reactive-queries). Components subscribe to the queries they render over a projected database (`RdbProjection` or a standalone `QueryEngine` on `SqliteTarget` / `IdbTarget` / `MemoryTarget`) via `useSyncExternalStore`.

```tsx
import { ProjectionProvider, useProjection, useQuery } from '@hyper-hyper-space/hhs3_rdb_react';

function RoomMessages({ roomId, beforeId }: { roomId: number; beforeId?: number }) {
  const source = useProjection();

  let messages = source
    .selectFrom('chat_messages')
    .select('body', 'author_key_id', 'sent_at')
    .where('room_id = :roomId AND deleted = FALSE', { roomId })
    .orderBy('sent_at', 'desc')
    .limit(50);

  if (beforeId !== undefined) messages = messages.before(beforeId);

  const profiles = source
    .selectFrom('user_profiles')
    .select('key_id', 'display_name')
    .where('key_id IN :keys', { keys: messages.col('author_key_id') });

  const { data, loading, error } = useQuery({ messages, profiles });
  if (loading) return null;
  if (error !== undefined) throw error;

  // data.messages and data.profiles are ProjectedRow[]
  // ...
}
```

The example throws `error` to an error boundary. A query of a table the target doesn't have is refused with `unknown-table` ([rdb_adapter's Refused queries](../rdb_adapter#refused-queries)), which is what a component that queries a member group's tables before the group's first sync would show. A binding that takes its table names from `source.tableNames(member)`, which gives `{}` until the tables exist, never queries them before. An app waits for its groups once, on its startup screen, before it renders such components: `await source.whenTableGroupReady(member)` gives a group's table names once it has them, and rejects after a timeout, 30 s by default ([rdb_adapter's Row identity and table names](../rdb_adapter#row-identity-and-table-names)).

## API

- **`<ProjectionProvider source={source}>`** puts any `QuerySource` in React context — an in-process `RdbProjection`, or a `QueryEngine` opened over a local target.
- **`useProjection(): QuerySource`** returns that `QuerySource` (throws if rendered outside `ProjectionProvider`). Besides queries, a source answers `canWrite()`, at once, so a component can show or hide its edit controls as it renders; `lookupKey(publicKey)` and `ownKeyId()`; and the op events of rows no query shows, through `onOpEvents` ([rdb_adapter's Event monitoring](../rdb_adapter#event-monitoring)).
- **`useQuery(query)`** takes either a single `TableQuery` or a `{ [name: string]: TableQuery }` query set and returns its `QuerySnapshot`:
  - `data`: `ProjectedRow[]` for a single query, or `{ [name: string]: ProjectedRow[] }` for a query set;
  - `events`: the ingestion failures and concurrency void/reinstate flips about rows the query shows, in the delivery that follows their commit. A query set carries the events of its members. The rules are in [rdb_adapter's Events in a snapshot](../rdb_adapter#events-in-a-snapshot);
  - `loading`: `true` until the initial query completes;
  - `error`: populated if the query failed.
- **`useRowHash(table, id): string | undefined`** gives a row's row hash, through the source's `watchRowHash`. It is `undefined` until the row has one: a row written on this device gets it at the settle of its ingestion. It stays `undefined` for an insert that ingestion refused. `id` may be `undefined`, for a component that renders before its row exists. The rules are in [rdb_adapter's Row identity and table names](../rdb_adapter#row-identity-and-table-names).
- **`useRowHashes(table, ids): ReadonlyMap<number, string>`** gives the hashes of a list of rows: the listed ids that have one so far. It watches each listed id with no hash yet while the id is listed. The map stays the same object until what it holds changes: a hash is added, or an id that has one leaves the list.
- **`useWriter(): RowWriter`** opens a writer from the provider's source, the `RowWriter` of [rdb_adapter's Writing](../rdb_adapter#writing), and throws when that source can't write (`isWritableTarget`). It is kept in a memo keyed by the source, so callbacks built on it don't change between renders. Opening a writer starts nothing, so React may run the memo twice or throw it away. A write through it re-renders the `useQuery`s over its table, as any local write does.

## How it behaves on render

- **Keyed by value fingerprint, not object identity.** `TableQuery` instances and parameter arrays or sets can be built inline during render. `useQuery` computes the canonical value fingerprint of the query (or query set) and retains the same `QuerySubscription` as long as the fingerprint does not change. Changing a bound parameter or `.before(id)` / `.after(id)` switches to the monitor for the new fingerprint and releases the old one.
- **A render starts nothing.** `useQuery` makes its subscription during render, which only remembers the query. The query starts when React subscribes, after the screen update. A render React throws away leaves nothing in the engine: Strict Mode's second render, a transition that is abandoned, a tree that suspends before it mounts.
- **The first screen update of a query shows `loading`,** unless a mounted component already shows the same query. Then its rows are there on the first render, and the same goes for each member of a query set.
- **Strict Mode safe.** Strict Mode unmounts and remounts a new component in one go, which keeps its monitors: no query runs twice, and nothing is left after the real unmount.
- **Handing over.** When one component leaves as another that shows the same query arrives, in the same update, the monitor keeps running and the arriving component never shows `loading`. A component whose query changes and keeps its `.col()` upstream keeps that upstream's monitor too.
- **Referentially stable snapshots and rows.** When a local write is later confirmed by a matching `apply()` project-back, or when an unrelated table or off-page row changes, the snapshot reference does not change and the component does not re-render. In a query set `{ messages, profiles }`, if `messages` updates without changing the set of `author_key_id` values, `data.profiles` keeps the exact same array reference.

The rules behind this are in [rdb_adapter's Subscriptions and snapshot identity](../rdb_adapter#subscriptions-and-snapshot-identity).

## Test

```
npm test
```

**HIPs:** [5](../../hips/0005-reactive-queries.md), [20](../../hips/0020-unified-write-api.md)
