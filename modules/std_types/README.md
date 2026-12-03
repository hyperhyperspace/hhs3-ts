# Standard Types

A collection of reusable [Monotone View Types](../mvt) for Hyper Hyper Space v3. These are ready-made, general-purpose replicable data types that application developers can use directly or compose into larger structures.

## Conceptual model

Every type in this module is a [Monotone View Type](../mvt) built on an append-only **history DAG**. State is never mutated in place — operations are appended, and reads are **time-travelling**: a `View` is taken at an `(at, from)` version pair and deterministically resolves what the type looks like at that point in history, including under concurrent forks.

Conflict resolution is delegated to the [DAG module](../dag), which provides three primitives the types compose:

- **Coverings** (`findCoverWithFilter` / `findConcurrentCoverWithFilter`): find the most recent operations of a kind in the past of — or concurrent with — a given version. Views use coverings to answer "what is the current grant?" or "is this element in the set?" without scanning the whole DAG.
- **Barriers**: operations (revoke, delete-cap, barrier add/delete, ref-advance) that **void** concurrent operations when observed from a later frontier. Barriers give deterministic concurrent conflict resolution — a peer that forks before a barrier sees a different (valid) history than one that observes from after it.
- **Fork analysis** (`findForkPosition` / `computeMeet`): compare two versions to find shared history and the **meet** (greatest lower bound). Used by `computeDelta` to restrict re-checks to the region where change can actually reach.

Types can also compose via **state references**: an object records which version of another object's DAG it is observing, and queries that object at the pinned version when resolving its own view. This is a general, causally consistent composition mechanism — each type's history stays in its own DAG, but a consumer can depend on another type's state at a specific point in causal time without merging the two histories. Compositional authorization in a permissioned `RSet` (which references an `RCap` via `capabilityRef` and ref-advance) is one instance of this pattern. See [Permissioned RSet](#permissioned-rset-references-and-compositional-authorization) below.

### Admission and use

An op is checked twice. **Admission** validates it causally where it is inserted, at `(at, at)` on its own object and on any object it references. **Use** re-checks it whenever a view reads it, at `(at, from)`, where a barrier concurrent with `at` and visible from `from` can void it. Admission is never moved onto `(at, from)`: what an op may do is fixed when it is written, and what later history makes of it is decided at use. A ref-advance is the one op admitted at another version, the one it imports (see [Who may ref-advance](#who-may-ref-advance)). In rdb, whose observe gates can read more than the group being advanced, that holds for the advanced group only: the gate reads it at the imported version, and everything else it reads at `(at, at)`, as any op's admission does.

A fact — a capability holding, a capability definition, a set element — holds at `(at, from)` when both of these are true:

1. The cover of its ops in the past of `at` has a live positive op and no live negative op. A void op is skipped and does not hide the ops below it.
2. No live negative op is concurrent with `at` and visible from `from`. A negative op is later than a multi-head `at` only when it is after every head.

This is rdb's row-liveness rule ([CAPABILITIES.md](../rdb/CAPABILITIES.md)) applied to a slot. An rdb delete kills one witness row, and a re-grant inserts a new row. An RCap revoke clears the whole `(capability, grantee)` slot, and a re-grant writes the same slot again. So while a verdict cycle is being solved, an undecided grant that dominates a live revoke leaves the slot undecided rather than revoked: if the grant turns out live, the revoke is no longer in the cover.

Some facts never void, by design:

- **Identities.** An `add-identity` is permanent once admitted. Losing the enroll capability concurrently does not unwind the key, and `lookupKey` reads keys without liveness, so a signature check never depends on a later void. Rdb reads identity-provider keys the same way.
- **Creators.** An `RCap` creator holds every capability and cannot be revoked, so a creator's grant or revoke is never unauthorized. `create-cap` and `delete-cap` are creator-only, so capability definitions are read with two values and never enter a verdict evaluation.
- **Genesis.** The initial capabilities, and a set's create entry with its initial elements, which are not authored.

Verdict cycles are solved per read. `hasCapability` mints one `VerdictEvaluation` ([mvt](../mvt)) per top-level call, walks sequentially inside it, and throws if the answer is still undecided outside the component being solved. An evaluation is never shared across parallel walks. Set ops never form a cycle with each other: a delete's authority is an `RCap` fact, not the element's presence, so membership is a boolean read over `RCap` verdicts.

## Code organization

Each type lives in its own directory under `src/types/<type>/` and is split into a consistent set of files. See [src/types/rcap/](./src/types/rcap/) and [src/types/rset/](./src/types/rset/) for the two types currently provided:

- **`<type>.ts`** — main file: configuration, data model, the `RObject` / `SyncableObject` implementation, and operation entry points.
- **`interfaces.ts`** — the public `RCap` / `RCapView` (or `RSet` / `RSetView`) interfaces that the other files depend on, keeping split files decoupled from the concrete impl class.
- **`view.ts`** — the version-scoped `View` implementation (membership / authorization queries at an `(at, from)` pair).
- **`payload.ts`** — operation payload types and their JSON format / validation schemas.
- **`validate.ts`** — insertion-time payload validation.
- **`delta.ts`** — `computeDelta` and delta data types.

`view.ts` and `delta.ts` depend only on `interfaces.ts`, not on the concrete impl class in `<type>.ts`, so there is no import cycle with the main file.

Both types are `RObject`s and expose `subscribe(callback: (version: Version) => void): Promise<void>` for reactivity, delegating to MVT's shared subscription machinery — see [mvt Reactivity](../mvt#reactivity). Await `subscribe` (the DAG listener is armed when it resolves), then read.

`RSet` additionally has **`hash.ts`**, a shared helper for element hashing used by the main file, validation, and the view.

## Available types

### `RCap` — Replicable Capability System

An identity-scoped capability system for controlling access to MVT operations. `RCap` manages a set of named capabilities and tracks which identities hold them, with full support for concurrent grant/revoke resolution through MVT barrier semantics.

Key features:

- **Named capabilities**: defined at creation time, with optional `managedBy` lists for internal delegation (e.g. an `admin` capability can control who may grant/revoke `write`).
- **Multiple irrevocable creators**: creators always hold all capabilities and cannot be revoked (this will be refined later).
- **Identity registry**: public keys are stored once via `add-identity` operations and looked up by `KeyId`, keeping signed payloads small.
- **Grant / revoke with barrier semantics**: `revoke` is a barrier operation, ensuring that concurrent uses of a revoked capability are correctly invalidated when observed from later versions.
- **Mutable capability set**: `create-cap` and `delete-cap` operations allow adding and removing capability names after creation. A capability is one slot. A `delete-cap` turns it off, so nobody holds it, and a re-create turns the same slot back on without clearing the grants and revokes of that pair.
- **Transitive authorization (admissibility)**: `hasCapability(X, cap)` answers whether an operation appended at the view's position that requires `X` to hold `cap` would be *admissible* when observed from the view's `from` frontier. Each grantor's authority is evaluated **at the version where its grant was made** — so revoking a grantor's authority does **not** retroactively void grants it already made (**use-before-revoke**), while a revoke that is *concurrent* with the use still voids it (**concurrent-void**, a use-anchored barrier). The recursive walk uses a **see-through liveness predicate** so unauthorized or authority-voided grants *and* revokes are skipped instead of masking the last live operation. Each grant and revoke has its own verdict, keyed by the op and the `from` frontier, so a holder revoking their own cap loses it and a delegation chain may revisit a holder at an earlier position. Ops whose verdicts depend on each other are solved together to their well-founded verdicts (`@hhs3/mvt` `VerdictEvaluation`); a revoke ring that nothing outside it decides is void, so every holder on it keeps the cap. When the view position is a multi-hash frontier, a revoke is concurrent with it unless the revoke is after *every* head. There is no separate grant-anchored search: a live revoke in the cover clears the whole slot, and a revoke after every head is later than the use (**use-before-revoke**).

Source: [`src/types/rcap/rcap.ts`](./src/types/rcap/rcap.ts), [`interfaces.ts`](./src/types/rcap/interfaces.ts), [`view.ts`](./src/types/rcap/view.ts), [`payload.ts`](./src/types/rcap/payload.ts), [`validate.ts`](./src/types/rcap/validate.ts), [`delta.ts`](./src/types/rcap/delta.ts)

#### Delta computation

`computeDelta(start, end)` reports what observably changed between two versions: identity additions, capability existence changes, and grant flips. Requires `end` to extend `start` (throws otherwise). The computation has two phases. First, it walks the DAG history to collect **candidates** — entries that might have caused a change in the interval between `start` and `end`. Second, for each candidate it compares the result at `start` and at `end` by querying two views: `getView(start, start)` and `getView(end, end)`. A grant that appears only at `end`, an identity added in the interval, or a capability that existed at `start` but not at `end` — each shows up as a delta entry only when the two views disagree.

Why not walk forward from `start`? Because **barriers** (revoke, delete-cap) can void grants that were valid at `start` when observed from `end`, even when the voiding barrier sits on a concurrent branch that forked after `start`. A forward walk from `start` would miss those entries entirely. The walk therefore goes **backward from `end`**, collecting every entry that could still influence what `end` observes — including barriers on branches that diverged after `start`.

The bounded strategy walks with mvt's `walkRevisionBound`. The bound starts at the **meet** (greatest lower bound) of the fork points between `start` and `end`. Every entry above it is walked. An entry below it can still change without being new: a revoke on a side branch of `start`, concurrent with it, kills it through Kill 2, and a new entry can void that revoke. So the bound also drops below every revoke of `start` that is concurrent with it and whose verdict differs between `start` and `end`, and the walk resumes from there. A revoke reaches concurrent entries only through Kill 2, which reads live revokes, so its effect changed when its verdict did, with one exception. A revoke that is void because its ring collapsed (`undecided-cycle`) was undecided for the ops solved with it, and what they decided depends on the ring it collapsed in, which no verdict records. Such a revoke lowers the bound whenever it is collapsed at either horizon, even at both. In `[CAP_BOUND06]`, three revokes form a ring and collapse at `start`. At `end` a new revoke decides one of them void, which turns another live, below the meet. A delete-cap is creator-only and always live, so it never lowers the bound. RCap references no other object.

A capability that reappears (re-created after a delete) turns its slot back on, so the grants written before its delete hold again. The delta therefore also compares every grant pair of that capability, walked or not.

`revisionBound` is the floor below which no `(start, end)` change can reach. A composing consumer (a permissioned `RSet`) reads it through `computeRevisionBound(start, end)`, which runs the same walk without building the delta.

**Known limitations / future work:**

- **Native DAG meet** (performance): `computeMeet` folds `O(k)` indexed `findForkPosition` calls; a native N-ary meet at the index level would compute the greatest lower bound directly.

### `RSet` — Replicable Set

A set data type with full MVT support. See the [MVT module documentation](../mvt#concrete-type-rset) for a detailed description and usage examples. Its permissioned mode depends on [RCap](#rcap--replicable-capability-system), which is documented first for that reason.

Key features:

- **Simple sets**: add/delete operations over JSON literals, with configurable redundancy acceptance.
- **Nested object sets**: elements can themselves be `RObject`s, with operations transparently routed through the parent DAG via `NestedScopedDag`. A nested set can be permissioned. Its changes are reported by the outermost set's delta, and the bounded delta strategy supports only some nestings (see *Nested sets* under [Delta computation](#delta-computation-1)).
- **Barrier operations**: optional barrier add/delete for fine-grained concurrency control. A set with `supportBarrierDelete` makes every delete a barrier: the delete removes the element when it is in the cover at `at`, or concurrent with `at` and visible from `from` (not after every head). A set without the flag removes an element only by a delete that dominates the add. A barrier add joins the set when it is concurrent with `at`.
- **Version-scoped views**: `RSetView` computes set membership at any `(at, from)` version pair, correctly handling concurrent operations and barriers.
- **Permissioned mode**: when created with a `capabilityRef` and `capRequirements`, the set becomes RCap-gated — add/delete operations require signed payloads from identities holding the appropriate capabilities. See [Permissioned RSet](#permissioned-rset-references-and-compositional-authorization) and [RCap](#rcap--replicable-capability-system) below.

Source: [`src/types/rset/rset.ts`](./src/types/rset/rset.ts), [`interfaces.ts`](./src/types/rset/interfaces.ts), [`view.ts`](./src/types/rset/view.ts), [`payload.ts`](./src/types/rset/payload.ts), [`validate.ts`](./src/types/rset/validate.ts), [`delta.ts`](./src/types/rset/delta.ts), [`hash.ts`](./src/types/rset/hash.ts)

### Permissioned RSet: references and compositional authorization

A permissioned `RSet` does not embed permissions in its own DAG. At creation it stores a **`capabilityRef`**: the id of an **RCap root** (created with `createObject` / `fetchObject`, not a nested handle) whose DAG holds grants, revokes, and identities. The set only records, in its own history, **which version of that `RCap`** it is using when it validates or re-checks operations.

**Ref-advance** is the operation that updates that pointer. Each ref-advance is an entry in the **RSet** DAG with payload `ref-advance`, a `refId` (the `RCap` id), and `refVersion` (a set of hashes: a frontier or version of the `RCap` DAG). Ref-advances are **monotonic**: later ref-advances subsume earlier ones for the same reference, so only the cover of ref-advances in the past of a position matters. See also [Reference helpers](../mvt#reference-helpers-refsts) in the MVT module.

For each DAG entry E in a permissioned `RSet`, view-time authorization queries the referenced `RCap` compositionally:

```text
RCap.getView(rcapAt, rcapFrom)
```

- **`rcapAt`**: RCap version at the entry's position in the RSet DAG, computed by `resolveRefVersionAtPosition(entryPosition, rsetView.from, isLive)`. The **live** ref-advances in the entry's past are included: a void ref-advance (see *Who may ref-advance* below) contributes no version and does not hide the live ones below it. Ref-advances are also **barrier** operations in the RSet: if E is **concurrent** to a barrier ref-advance that moves the set to a newer `RCap` version, E must be checked against that newer version, not an older one the peer could still see by forking before the ref-advance. This is BFT protection in the observer.
- **`rcapFrom`**: RCap version from ref-advances already in the **history of the RSet view's frontier** — `resolveRefVersionAtPosition(rsetView.from, rsetView.from)`. Every ref-advance counts here, live or void, as it does in the public `resolveRefVersion`. Using the same position for both arguments skips RSet-side concurrent barrier widening (that widening is handled on `rcapAt` per entry). This version is passed as the **`from`** argument to `RCap.getView`, so barriers **inside the RCap** (e.g. a concurrent revoke on another branch of the RCap) can revise authorization at `rcapAt`.

Insertion-time validation of adds and deletes (`checkPayloadAuth`) still uses unrevised views (`getView(at, at)` on both objects). View-time membership re-checks use the compositional pair above.

See **PSET10** (sequential revoke does not void past adds), **PSET17–18** (concurrent RSet ref-advance), and **PSET20** (sequential RSet ref-advance + concurrent RCap branch).

#### Who may ref-advance

Two fields of `capRequirements` say who may advance the reference: `refAdvance`, a list of `RCap` capabilities (default `[]`), and `refAdvanceCreators` (default `true`). An author may advance when `refAdvanceCreators` is set and they are an `RCap` creator, or when they hold some capability in `refAdvance`. With the defaults, only creators can advance. With the flag off, a creator passes only when the list is non-empty, since a creator holds every capability.

- **At admission** the rule is checked on `RCap.getView(v, v)`, with `v` the version the ref-advance imports. Monotonicity puts `v` at or above every version its parents observe. A revoke in the past of `v` rejects the advance, and a grant in its past admits it (PSET30–32).
- **At use** each view gives a ref-advance a verdict from its `from`: the same rule on `RCap.getView(cut, rcapFrom)`. The `cut` is the version the advance publishes, folded with the ref-advances in its past and widened by every live concurrent ref-advance whose version is strictly above it (mvt's `widenRefAtUpward`, the walk rdb uses for observes). Advances to incomparable versions never consult each other. A revoke of the author concurrent with the cut and visible from `rcapFrom` makes the advance **void** (PSET33–35). Verdicts are computed once per view, and concurrent reads share them (PSET36).

#### Delta computation

`computeDelta(start, end)` reports element membership changes (`added` / `removed`) and, for permissioned sets, per-entry authorization flips (`validityChanges`). Requires `end` to extend `start` (throws otherwise). It compares, at `(start, start)` and `(end, end)`, every element a walked entry touches and the authorization of every walked add and delete. There are two strategies, chosen with `setDeltaStrategy`: `bounded`, the default, and `full`, which walks the whole history of `end`.

The bounded strategy walks with mvt's `walkRevisionBound`. For a **plain** set the bound is the **meet** of the fork points: a plain set has no verdicts, so only entries above the meet can change membership.

For a **permissioned** set, an entry below the meet can flip too, because the `end` view observes the referenced `RCap` from a later `rcapFrom`. The set declares the `RCap` as a reference read at the horizon, and the bound drops further:

1. **Below every unstable ref-advance.** `RCap`'s own bound is taken between `rcapFrom` at `start` and at `end`, through `RCap.computeRevisionBound`. A ref-advance is *stable* iff its published `RCap` version is at or below that bound. The bound drops below the lowest unstable ref-advance on each branch of the meet's history, and below every unstable ref-advance of `start` the walk reaches, including one on a side branch whose version widens a concurrent entry's `rcapAt`.
2. **Below every barrier add or delete of `start`** concurrent with it whose authorization differs between `start` and `end`. The delta's own views read nothing concurrent, so this doesn't change the reported changes. It keeps the bound sound for views at an earlier `at`, which do read concurrent barriers.
3. **Below every ref-advance of `start`** concurrent with it that is live at only one of `start` and `end`. A stable ref-advance can still turn void through its widened cut, and then every entry after it and concurrent with it reads a different fold (SET_BOUND05). The delta doesn't report the ref-advance itself; its effect shows in the adds and deletes whose authorization changes.

Below the bound, every entry's `rcapAt` is at or below `RCap`'s bound, and every ref-advance keeps its verdict, so an entry's authorization reads the same from `start` and from `end`.

**Nested sets.** `computeDelta` runs on the outermost set; calling it on a nested set throws. A walked entry that carries a nested op goes, unwrapped, to that nested object's accumulator, and the delta reports each nested object's changes in its `nested` map, keyed by the nested object's id (its element hash), at any depth: `delta.nested.get(child)?.nested.get(grandchild)`.

The full strategy handles nested sets at any depth, permissioned or not (DELTA11–13). The bounded strategy throws when a walked entry reaches a permissioned nested set, at any depth, or a nested object that isn't an `RSet`. A nested set's entries carry their meta under `inner-<hash>-…`, so the root walk sees neither its barriers nor its ref-advances, and the bound can't account for them. A nested set without a capability ref has no verdicts and needs neither. Since bounded is the default, a set that holds permissioned sets needs `setDeltaStrategy('full')`.

`revisionBound` is the floor below which no `(start, end)` change — membership or authorization — can reach; a sync peer can trust shared state below it without re-checking.

**Known limitations / future work:**

- **Native DAG meet** (performance): shared with `RCap` — `computeMeet` folds `O(k)` `findForkPosition` calls.
- **Bounded delta over permissioned nested sets**: rejected, see *Nested sets* above. Supporting it needs the walk to see a nested set's barriers and ref-advances, and to take its `RCap`'s bound.
- **Sync of permissioned nested sets**: `extractForeignDeps` declares only the set's own `capabilityRef`, so the sync layer's dependency gate never sees the `RCap` that a nested set's entries read. Untested: whether such an entry is deferred or rejected when the `RCap` entries it reads are missing.
- **Delta parity over nesting**: the parity sweeps don't generate nested sets. Nested deltas are covered by DELTA11–13 and SET_BOUND04 only.

## Authorship helpers

Generic building-block utilities for types that need payload-level signing and verification, analogous to how `refs.ts` in the MVT module provides helpers for inter-object references.

Public keys are stored once by the type (e.g. in a creation payload or identity registry) and looked up by `KeyId` during verification — they are not embedded in every payload.

Provides: `signPayload`, `verifyPayloadSignature`, `extractAuthor`, `isAuthoredPayload`, `computeKeyId`, `serializePublicKeyToBase64`, `deserializePublicKeyFromB64`.

Source: [`src/authorship.ts`](./src/authorship.ts)

## Testing

Nine test suites exercise the module:

- **Simple set tests** (`test/simple_set_tests.ts`): creation with initial elements, add/delete, redundancy policies, barrier add/delete, concurrent add-delete resolution, and payload validation.
- **Nested set tests** (`test/nested_set_tests.ts`): nested `RSet`-within-`RSet` scenarios, including creation of inner sets, adding/deleting elements in inner sets, concurrent operations across nesting levels, and fork detection through the causal DAG.
- **Authorship tests** (`test/authorship_tests.ts`): sign/verify round-trips, tampered payloads, missing keys, and `extractAuthor`/`isAuthoredPayload` type guards.
- **RCap tests** (`test/rcap_tests.ts`): all RCap operations (create, grant, revoke, create-cap, delete-cap, add-identity), barrier semantics for revoke and delete-cap, the one-slot capability, creator irrevocability, `managedBy` delegation, and transitive revocation.
- **Permissioned set tests** (`test/permissioned_set_tests.ts`): RCap-gated `RSet` integration covering authorized/unauthorized add and delete, signed convenience methods, ref-advance authorization, predicate-aware peeling for void entries, compositional `RCap.getView(at, from)` for per-entry authorization (PSET20), transitive revocation through `managedBy` chains, and `extractForeignDeps`.
- **Delta unit tests** (`test/delta_set_tests.ts`, `test/delta_cap_tests.ts`): hand-written scenarios for `computeDelta` semantics and revision-bound behavior.
- **Subscribe tests** (`test/subscribe_tests.ts`): `RObject.subscribe` reactivity — nested-object notification, lazy activation (the physical DAG is observed only while a subscriber is registered), and the register-then-read consumer contract.
- **Delta parity tests** (`test/delta_parity/`): deterministic `computeDelta` parity tests that build pseudo-random RCap/RSet histories from a PRNG seed and assert `bounded` and `full` strategies agree on normalized changes (same check as CAP_DELTA05 / DELTA05). Included in `npm run test` using the **smoke** profile (2 seeds, 20 ops, 40 pairs/seed). A heavier **extended** profile (8 seeds, 80 ops, 200 pairs/seed) runs via `npm run test:parity`. The `_SHAPED` sweeps build the skeletons of known bounded-delta counterexamples with randomized content; the random generators rarely produce them. Filter with `DELTA_PARITY` (all), `DELTA_PARITY_RCAP`, `DELTA_PARITY_RCAP_SHAPED`, `DELTA_PARITY_RSET_PLAIN`, `DELTA_PARITY_RSET_PERM`, `DELTA_PARITY_RSET_SHAPED`, or branchy variants `DELTA_PARITY_BRANCHY_*` (branchy suites skip unless `--profile extended`). Override size: `npm run test -- DELTA_PARITY --profile extended`, or `--seeds <seed> --ops <n> --max-pairs <k>`.
- **Permissioned sync integration tests** (`replica/test/replica_permissioned_sync_tests.ts`): end-to-end tests through the full Replica + mesh stack — see the [replica module](../replica) for details.

To run the unit tests:

```
npm run test
```

from `modules/std_types`, or from the workspace root:

```
npm run test --workspace=modules/std_types
```

## Building

From the workspace root:

```
npm install
npm run build
```

**HIPs:** [7](../../hips/0007-ideal-concurrency.md), [8](../../hips/0008-rset-gated-ref-advances.md), [13](../../hips/0013-rcap-rset-bound-walk.md)
