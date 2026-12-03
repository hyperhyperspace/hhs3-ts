# The DAG's level index gives wrong answers

Note (2026-12-02), written while prototyping a metadata index for filtered covers. Code references are to the tree at `db1cab2`. The probes are in [`dag-probes/`](dag-probes).

## Summary

The level index is the DAG's default index, and every store uses it with a level factor of 64. It answers two questions: the minimal cover of a position, and the fork position of two positions. Both can come back wrong:

1. **The minimal cover keeps an entry that is in another's history.** On a plain chain, with no concurrency at all, from 8,194 entries on at factor 64. The cause is known and a one-line change fixes every case tried. Open.
2. **The fork position names the wrong entries.** With one side branch, from 130 entries on at factor 64, and on a 482-entry history written by three syncing replicas. The cause is in what one level hands down to the level below. Fixed on 2026-12-02, in the commit that adds this note, with tests `[FORK_LEVEL_12]` to `[FORK_LEVEL_15]`.
3. **A minimal cover that never finished.** Fixed in `3274841`.

The flat index is the reference throughout. It agreed, in every case, with ancestor sets computed independently by the probes.

## Terms

- **History** of an entry: the entry and everything before it, through its parents.
- **Position**: a set of entries, standing for their history.
- **Minimal cover** of a position (`findMinimalCover`): its entries that are not in the history of another of its entries.
- **Fork position** of positions A and B (`findForkPosition`): `commonFrontier`, the latest entries in both histories; `common`, the entries in both histories that have a direct successor in only one; `forkA`, the earliest entries in A's history only (those with a parent in both histories, or with no parent); `forkB`, the same for B.
- **Level**: each entry gets a level from its distance to the nearest root. With factor `f`, distances that are multiples of `f` are level 1, multiples of `f²` level 2, and so on. The index keeps, per level, links between entries of that level or above that skip the entries of lower levels between them.
- **Topo index**: the order in which a store appended its entries.

## 1. The minimal cover keeps an ancestor

### The smallest case

A chain `e0 ← e1 ← … ← e9` at factor 2. The minimal cover of `{e1, e9}` comes back as `{e1, e9}`. It is `{e9}`: `e1` is in `e9`'s history.

The first wrong answer on a chain of factor `f` is at `2f² + 2` entries, for the pair `e1` and the last entry:

| Factor | First wrong on a chain of | Pair |
|---|---|---|
| 2 | 10 entries | e1, e9 |
| 4 | 34 entries | e1, e33 |
| 8 | 130 entries | e1, e129 |
| 64 | 8,194 entries | e1, e8193 |

At factor 64, on a chain of 8,300 entries, the minimal cover of `{e_i, e8193}` keeps `e_i` for every `i` from 1 to 4,032.

The pattern, read off factor 4: the earlier entry is kept when it sits two or more level-2 entries behind the later one, and not in the last level-1 stretch before the next level-2 entry. With `e65`, the kept ranges are 1–12, 17–28 and 33–44.

### The cause

Links above level 0 are written in one direction only. `addToLevelIndex` (`level_idx.ts:42-75`) gives a new entry `n` its level-`i+1` predecessor links (`addPred(i+1, n, p)`), and never writes the matching successor link on `p`. It computes `n`'s own level-`i+1` successors instead, from `n`'s successors, and a new entry has none. So the stores hold successor links for level 0 only.

`findMinimalCover` asks which entries of the position can be reached from the parents of the others. It works level by level: it projects the start entries up and the target entries **forward** to the next level, solves there, and comes back down. The forward step (`projectForwardIntoNextLevelFaster`) reads successor links. At level 1 and above there are none, so the target projects to nothing, the level above reports nothing reachable, and the level-0 walk, which only follows level-0 entries, stops at the first level-1 entry.

A trace of the smallest case shows it: at level 1 the target `e2` projects forward to nothing, where it should give `e4`.

### A candidate fix

One line in `addToLevelIndex`, after the `addPred(i+1, n, predInNextLevel)`:

```ts
await index.addSucc(i+1, predInNextLevel, n, ...tx);
```

With it, in a scratch copy:

- chains up to 260 entries at factors 2, 4 and 8: 0 wrong of 33,670 pairs each (before: 28,872, 23,112 and 11,256);
- the 8,300-entry chain at factor 64: right;
- histories written by three syncing replicas, 300 entries, factors 4 and 8, 180 cases each: minimal cover and both filtered covers agree with the flat index (before, at factor 4: 24 and 11 wrong);
- dag's suites that reach this code pass (its `small` set, `COVER`, `META`, `TOUCH`).

It does not change the fork position (section 2).

What a real fix still needs:

- **Existing stores have no such links.** A store written before the fix answers wrong until its index is rebuilt. The SQL and IndexedDB stores need a new schema version, or a pass that writes the missing links.
- **Tests on chains and on replica-written histories**, at factors 4, 8 and 64 (see *Why the suites pass*).
- **Cost.** One more row per higher-level link, and the forward step now has links to follow.

### Who asks

A wrong answer needs a position with two entries far apart, one in the other's history. A filtered cover on a plain chain is not affected, because its walk keeps one match. These callers pass such positions:

- `findCoverWithFilter` and `findConcurrentCoverWithFilter`, whose last step is the minimal cover of the matches kept. With concurrent writers the matches can be far apart.
- `std_types/src/types/rcap/view.ts:213`: is this grant before that revoke?
- `rdb/src/rtable/touch.ts:109` and `:150`: a position joined with an observed version.
- `rdb/src/rtable_group/group.ts:508`: the latest of a parameter's updates.
- `rdb/src/rschema/rschema.ts:214`, `mvt/src/refs.ts:272` and `:400`, `rdb/src/rfiles/walk.ts:18-19`: normalizing a version.

I did not check what each of these does with a wrong answer.

## 2. The fork position names the wrong entries

### The smallest cases

**A chain with one side entry.** Main chain `m0 ← … ← m5` at factor 2, and an entry `s` written after `m0` that nothing follows. Fork position of `{s, m4}` and `{m5}`:

| | commonFrontier | common | forkA | forkB |
|---|---|---|---|---|
| flat | m4 | m0, m4 | s | m5 |
| level | m4 | m4 | **m0** | m5 |

The level index reports `m0`, which is in both histories, as the earliest entry A alone has, and leaves it out of `common`. The first wrong answer is on a main chain of `2f + 2` entries: 6 at factor 2, 10 at factor 4, 18 at factor 8, **130 at factor 64**. At factor 64, with `s` written after `m70` on a main chain of 400, the fork position of `{s, m300}` and `{m399}` has an empty `forkA`, where it is `{s}`.

**Histories written by syncing replicas**, with single entries where the first is in the second's history. This is what a projection pass asks about its start and its end. The histories are those of `createReplicaDag` (`dag/test/utils/dag_create.ts`) with a sync rate of 0.3:

| Factor | History | Fork position of | flat | level |
|---|---|---|---|---|
| 4 | seed 13, 15 entries | entries 13 and 14 | common {8, 13}, forkB {11, 14} | common {13}, forkB {14} |
| 8 | seed 23, 38 entries | entries 29 and 37 | common {27, 29}, forkB {30, 33} | common {29}, forkB {33} |
| 64 | seed 1, 482 entries | entries 464 and 481 | common {461, 464}, forkB {465, 470} | common {464}, forkB {465} |

In each, the level index misses an entry that only the second position has (11, 30, 470), written by another replica after an older common entry, and misses that older entry in `common` (8, 27, 461).

Before the stall was fixed I also saw, at factor 64, one wrong fork position in 150 on a 14,000-entry history of this kind (entries 7742 and 7815), and 23 of 960 on 200-entry chains with side branches.

### The mechanism

Traced on the first case. The walk at level 0 marks each entry as reached from A only, from B only, or known to be in both.

- A = `{s, m4}` is projected up to the next level as `{m4}` alone. The projection is reduced to its minimal cover (`projectIntoNextLevel` with `minimal: true`, `level_idx.ts:570`), and `m0`, which `s` leads to, is below `m4`.
- So the levels above compare `{m4}` with `{m4}` and say nothing about `m0`.
- Back at level 0, the walk goes `m5`, `m4`, `m3`. It marks `m3` as in both, and does not queue `m2`: an entry of a higher level is left to the level above (`:716`). The mark "in both" stops there.
- The walk then takes `s`, and reaches `m0` from `s`. `m0` carries only the mark "reached from A". It has no parent, so it is reported in `forkA`, and not in `common`.

In words: when a branch that only one side has hangs from an old common entry, the walk reaches that old entry from the one side only. The mark that it is common was dropped at the first higher-level entry on the common side, and the level above was never told about it.

### Who asks

- `mvt/src/revision_bound.ts`: `requireExtendingFork` (`:73`) refuses when `forkA` is not empty; `computeStopSet` (`:296`) takes `common` and `commonFrontier` as the border where a backward walk stops; `isStrictlyAfter` (`:308`) reads `forkA`; `computeGLB` (`:313`) reads `commonFrontier`.
- `mvt/src/delta.ts:31`: the meet of `fork.common`.
- `mvt/src/refs.ts:254`, `rdb/src/rschema/delta.ts:201`, `rdb/src/rfiles/walk.ts:20`.

`common`, `forkA` and `forkB` were wrong in the cases above. `commonFrontier` can be wrong too, though rarely with positions that are minimal covers: when each side has a short branch that meets the same old common entry, that entry gets A's mark and B's mark and no "in both" mark, and is reported as on the frontier. At factor 4, one case wanted `{74}` and got `{55, 74}`. An entry missing from `common` is missing from the stop set, so a backward walk would not stop at it. I did not check what a projection pass does then.

### The cause

The walk at each level steps only through entries of that level, and leaves what is behind an entry of a higher level to the level above. So within a run of lower-level entries, "no mark from the other side" means "not in the other side's history" only if the walk entered that run from every higher-level entry above it that is in either history.

The level above made sure of that only around a fork it saw itself: a higher-level entry that one side alone has, directly above one that both have. For such a fork it hands down the common entry and all its successors (`common`, `forkA`, `forkB` and `forkSiblings`), and the walk below starts from all of them.

A branch with no higher-level entry in it is invisible to the level above: the side entry `s`, or a few writes of a replica that the other side has not seen. The walk below finds such a branch on its own and follows it down to an entry both sides have, with one side's mark only. Two things kept the level above from helping, and the fix needs both:

- **It was not asked.** `findForkPositionAtLevel` projected A and B up with `minimal: true`. The higher-level entry under the branch (`m0`) is in the history of another projected entry (`m4`), so it was dropped.
- **It could not answer.** Given `{m0, m4}` and `{m4}`, level 1 finds `m0` in both histories and hands down nothing about it: `common` needs a one-sided mark, `commonFrontier` needs the "in both" mark to be absent, and `forkSiblings` needs a fork. `LevelForkPosition` had no way to say "an entry you passed me is in both histories".

How far the "in both" mark got before the fix: to the first higher-level entry below the lowest entry handed down. On a chain at factor 64, a side entry after `m10` with positions `{s, m150}` and `{m199}` was wrong, and one after `m70` was right.

### The fix

In `findForkPositionAtLevel` (`level_idx.ts`):

- A and B are projected up in full (`minimal: false`).
- `LevelForkPosition` has a new set, `shared`: the entries of A or B that the walk finds in both histories. Their successors that are in both histories go in `forkSiblings`, as for a `common` entry, and the level below queues `shared` as it queues `common`.

Only the query changes. Nothing stored changes, so a store written before the fix needs no rebuild. The fix does not depend on section 1: the fork position reads no successor links.

What was checked, on a scratch copy before the change went in the tree:

- Against the definition computed from ancestor sets (`fork_def_parity.mjs`): 0 wrong of 412,500 cases, at factors 2 to 64, on chains with side branches, replica-written histories, two long branches with merges, branchy histories and histories with several first entries. The tree at `db1cab2` is wrong in 8% of the cases at factors 2 to 16 and in 4% at factor 64.
- Either half alone does not fix it. At factor 4 on chains with side branches, of 1,800 cases: 160 wrong before, 162 with the full projection only, 109 with `shared` only, 0 with both.
- The cases of this section, and the 14,000-entry one, come out right.

Cost, in index reads per call (`fork_bench_reads.mjs`, `fork_ab.mjs`, `fork_cost.mjs`, `fork_stale_merge.mjs`):

- On the histories of dag's `[FORK_BENCH]` benchmarks (a trunk and two long branches, 10,000 to 100,000 entries): up 0.5% or less at factor 4, the same at factor 64. Timed in one process with calls interleaved, the two versions are within noise of each other.
- On replica-written histories at factor 64: up 0.2%. On branchy histories: up 1 to 4%.
- The worst shape tried is one entry that merges many stale side entries, each hanging from a different old stretch. For a question right at that merge the reads go up by as much as 35% (100 stale entries: 60,562 to 81,046). Away from the merge nothing changes. The level index is already slow there before the fix: the topo index answers the same question in 123 reads.

The extra cost grows with the number of higher-level entries the positions reach through lower-level entries, not with the length of the history.

This is not a proof. There is an argument by induction over the levels (the top level walks everything, and each level below enters every run from all sides once `shared` is handed down), and the randomized checks above.

## 3. A minimal cover that never finished (fixed)

`projectForwardIntoNextLevelFaster` walked forward with its queue ordered highest topo index first, so it took an entry once per path that reached it. On a 500-entry history written by three replicas syncing before nine writes in ten, at factor 64, one filtered cover made 178 million index reads without finishing. Fixed in `3274841` by taking the lowest first. `[COVER_12]` is its test.

## Why the suites pass

dag's randomized tests compare the level index with the topo and flat indexes, but mostly on histories from `createRandomDag`, which picks each entry's parents among all earlier entries. Every entry then stays within 6 to 9 steps of the first one. An entry's level comes from that distance, so at factor 8 none of 999 entries, and 4 of 9,999, has a level above 0. The levels are hardly exercised. A chain of 1,000 has 124 entries above level 0.

No suite I found ran factor 64, which every store uses, on a history long enough to have a level-2 entry (4,096 steps from the first one).

For the fork position, `[FORK_LEVEL_12]` to `[FORK_LEVEL_15]` now do: chains with one side entry at factors 2, 4, 8 and 64, replica-written histories and chains with side branches at factors 4, 8 and 64, and a 9,000-entry chain with side branches at factor 64 that has a level-2 entry. Each fails on the tree at `db1cab2`, and all four run in the root test run. The minimal cover has no such tests yet.

A merge of an old branch is a shortcut to the first entry, so a history with many such merges stays close to it however long it gets. `createSideBranchDag` (`dag/test/utils/dag_create.ts`) takes a `mergeRate` for that reason: at 0, the n-th entry of its main chain is n steps from the first.

## To reproduce

From `modules/dag`, after `npm run build`. `TREE` is the checkout to load.

```
# 1. minimal cover on plain chains: the first wrong pair, per factor
TREE=/Users/santi/Hyper/hhs3-ts LF=4 MAX=260 node ../../notes/dag-probes/chain_repro.mjs
# at factor 64: which earlier entries are kept beside entry 8193
TREE=/Users/santi/Hyper/hhs3-ts LF=64 N=8300 J=8193 node ../../notes/dag-probes/chain_pairs.mjs

# 2. fork position: a chain with one side entry, at factor 64
TREE=/Users/santi/Hyper/hhs3-ts LF=64 N=130 A=0 node ../../notes/dag-probes/fork_tip_case.mjs
# the smallest such chain for a factor
TREE=/Users/santi/Hyper/hhs3-ts LF=4 MODE=tip node ../../notes/dag-probes/fork_repro.mjs
# replica-written histories, single entries: the smallest history that differs
TREE=/Users/santi/Hyper/hhs3-ts LF=64 MODE=replicas SIZE=490 SEEDS=1 SYNC=0.3 SPAN=40 node ../../notes/dag-probes/fork_repro.mjs
```

The commands under 2 show the wrong answers on a checkout of `db1cab2`. On a tree with the fix they print that the two indexes agree.

```
# 2. fork position against the definition, on a shape, a factor and a kind of position
TREE=/Users/santi/Hyper/hhs3-ts LF=64 SHAPE=replicas SIZE=12000 SEEDS=2 QUERIES=1500 SPAN=200 node ../../notes/dag-probes/fork_def_parity.mjs
# what level 1 hands down to level 0 on the smallest case
TREE=/Users/santi/Hyper/hhs3-ts node ../../notes/dag-probes/fork_handdown.mjs
```

- `fork-shared.patch` is the prototype of the fix of section 2. It is against `db1cab2` and does not apply to a tree with the fix. It has a switch for each half (`PROTO=full`, `PROTO=shared` or `PROTO=none` with `fork_def_parity.mjs`). The fix in the tree is the same without the switch.
- `fork_bench_reads.mjs`, `fork_ab.mjs`, `fork_cost.mjs` and `fork_stale_merge.mjs` count index reads and time calls, before and after the fix. Each says at its top how to run it. `fork_ab.mjs` and `fork_stale_merge.mjs` take two trees, one without the fix.
- `successor-links.patch` is the candidate fix of section 1.
- `trace.patch` adds the trace lines to `level_idx.ts`. With it applied and dag built, `trace_chain.mjs` and `trace_fork_tip.mjs` print the two traces above. It is against `db1cab2` too, as the trace of section 2 is.
- `mc_parity.mjs`, `fork_parity.mjs`, `replica_parity.mjs` and `replica_parity_long.mjs` compare the level index with the flat or topo index over random histories of several shapes.

## Suggested order

1. Tests first: plain chains, a chain with a side entry, and `createReplicaDag` histories, each at factors 4, 8 and 64, against the flat index, for minimal cover and fork position. Done for the fork position, against the topo index. The ones for the minimal cover are still to write, and fail today.
2. The successor links (section 1), with the decision on existing stores.
3. The fork position (section 2). Done.
