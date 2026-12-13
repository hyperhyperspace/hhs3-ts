# Hyper Improvement Proposals

A HIP proposes a change to Hyper Hyper Space: to its design, its implementation, or how we work. [HIP-1](0001-hips.md) describes the process and the format.

| HIP | Title | Type | Status |
|---|---|---|---|
| [1](0001-hips.md) | Hyper Improvement Proposals | process | active |
| [2](0002-rpack-rhost.md) | rpack and rhost | design | implemented |
| [3](0003-schema-composability.md) | Schema composability and parameters | design | implemented |
| [4](0004-import-patches.md) | Imported schema DAGs and local patches | design | implemented |
| [5](0005-reactive-queries.md) | Reactive queries and React bindings | design | implemented |
| [6](0006-observed-cut-revocation.md) | Observed-cut revocation: `ALL` with 3-valued widening | design | superseded |
| [7](0007-ideal-concurrency.md) | Ideal concurrency (`ANY`) for barrier checks | design | implemented |
| [8](0008-rset-gated-ref-advances.md) | RSet ref-advances as gated observes | design | implemented |
| [9](0009-observe-floor.md) | Fixing the observe floor | implementation | superseded |
| [10](0010-floor-cursor-cache.md) | Floor cursor cache | implementation | withdrawn |
| [11](0011-single-pass-widening-bound.md) | Single-pass widening bound for RTableGroup | implementation | implemented |
| [12](0012-mvt-bound-walk.md) | Lift the bound walk into mvt | implementation | implemented |
| [13](0013-rcap-rset-bound-walk.md) | RCap and RSet adopt the bound walk | implementation | implemented |
| [14](0014-observer-frame-ref.md) | Observer-frame `ALLOW UPDATE REF` | design | implemented |
| [15](0015-certified-checkpoints.md) | Certified checkpoints (finality) | design | draft |
| [16](0016-seniority-order.md) | Seniority order for negation cores | design | draft |
| [17](0017-verdict-cache.md) | Verdict cache across computations | implementation | deferred |
| [18](0018-mvt-ideas.md) | MVT candidate data types | informational | active |
| [19](0019-replicated-spreadsheets.md) | Replicated spreadsheets (prior art toward RCalc) | informational | active |
| [20](0020-unified-write-api.md) | Unified write API for projection targets | design | implemented |
| [21](0021-exists-where-or.md) | `OR` in `EXISTS ... WHERE` | design | implemented |
| [22](0022-concurrent-removals.md) | Concurrent removals of one target | design | draft |
| [23](0023-join-bootstrap.md) | Bootstrapping a joined host under an allow list | design | implemented |
| [24](0024-membership-sidecar.md) | An opaque membership sidecar | design | draft |
| [25](0025-deterministic-verdict-evaluation.md) | Deterministic verdict evaluation | design | draft |
| [26](0026-encrypted-tables.md) | Encrypted tables | design | draft |
| [27](0027-relays.md) | Relays: always-on hosts for databases | design | draft |
| [28](0028-audience-keys.md) | Audience keys | design | draft |
| [29](0029-checkpoint-consistency.md) | Checkpoint consistency | design | implemented |
| [30](0030-cross-group-skew.md) | Skew between groups in a projection target | design | deferred |
| [31](0031-projection-over-pending-changes.md) | Projection over pending changes | design | deferred |
| [32](0032-generic-hashing-and-signing.md) | Generic hashing and signing | design | draft |
| [33](0033-dag-metadata-index.md) | A metadata index for filtered covers | implementation | draft |
| [34](0034-schema-authority-and-forks.md) | Schema authority at the table group, and forks that merge back | design | implemented |
| [35](0035-embedded-schema-entries.md) | Schema entries embedded in the entries that pin them | design | draft |
| [36](0036-merging-back-forks.md) | Getting a fork back to a mergeable state | design | implemented |
| [37](0037-catalogs-signed-by-their-author.md) | Catalogs signed by their author | design | implemented |
| [38](0038-names-rooted-at-keys.md) | Names rooted at keys | design | implemented |
| [39](0039-item-level-diffs.md) | Item-level diffs in rpack | design | implemented |
