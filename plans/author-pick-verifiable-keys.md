# rdb, rdb_runtime: pick only authors the group can verify, and let a new key sign the observe that registers it

- **Status:** implemented 2026-12-03, in the working tree (not committed)
- **Written:** 2026-12-03, against `e4be982`. Line numbers are those of the working tree with the change.
- **Modules:** rdb (`src/rtable_group/group.ts`, `validate_ops.ts`, `gate_graph.ts`, `src/rdb/catalog_update.ts`, tests, README); rdb_runtime (`src/session/authz_suggest.ts`, `ref_auto_update.ts`, tests); rdb_adapter (`src/ingest_chain.ts`, README); rdb_lang (README); rdb_tools (README, re-exports)

## Summary

When a write needs an author, rdb_runtime picks one: for an automatic ref update, for a sign-and-retry of a refused write, and for the `hint: BY $label` line under a refusal. It tested each key with the gate or row restriction the write must pass. rdb's validation also checks that the group can verify the key's signature, through its identity provider, and the runtime never checked that. So the runtime could pick a key that passes the gate, sign the write with it, and have validation refuse the write with `observation has invalid authorship` or `signature from author '…' could not be verified`.

The likeliest case was a key just added to a group that another group takes its identities from. The other group couldn't verify that key until it observed the version that registers it, and that observe was the very write the runtime signed with the new key.

Two things were done:

1. **The runtime makes both checks**, in one function that the observe test and the row test share. A key that validation would refuse is no longer picked, offered for unlocking, or suggested. When the `self` mode of the automatic ref update skips, its message says which check each tested key failed.
2. **rdb verifies an observe of the group that holds the identities against the version it imports**, which is where the observe's gate already reads that group. A key just registered there can sign the observe that makes it known. Before, only a key the observing group already knew could, so a device that held only the new key could never catch the observing group up. The runtime's check for observes makes the same lookup, and groups are caught up with the identities group first.

The first part was planned and implemented alone. The second was an open question of that plan, decided and implemented the same day.

This was found while working on memoblocks. Its own session checks the key when it picks an observe's author (`canKeyAdvanceBinding`, memoblocks `src/session/session.ts:2095`).

## Background

- **Author**: the key that signs a write. A write with no author is anonymous.
- **Identity provider**: a table whose rows map a key id to a public key (`IDENTITY PROVIDER`), which a group names with `USING IDENTITIES`. It is either one of the group's own tables (`USING IDENTITIES identities`) or a table of a group it binds (`USING IDENTITIES users.identities`). A registration is permanent.
- **Binding and observe**: a group that binds another (`BIND users => users`) reads it at the version it has observed. An observe (`UPDATE REF users ON chat`) is a write on the observing group that moves its view of the bound group up to a newer version, the *imported version*. An observe must be monotonic: the imported version is at or above what the observing group observes at the observe's position (`validateRefAdvanceMonotonicity`, `modules/mvt/src/refs.ts:409`).
- **Observe gate**: `ALLOW UPDATE REF users IF …` on the observing group says who may write an observe of `users`. An atom on the gated group's tables, like `users.caps`, reads the imported version; atoms on other bindings and on the group's own tables read the observe's position (`evaluateObserveGate`, `modules/rdb/src/rtable_group/group.ts:712`). A gate that reads `$author` needs a signed observe; any other binding takes an anonymous one.
- **Gate graph**: the order to observe a group's bindings in. A group that a gate reads is observed before the binding that gate guards, so the gate sees its new version (`gateGraphOrder`, `modules/rdb/src/rtable_group/gate_graph.ts:74`). Gates may not read each other in a cycle.
- **Row restriction**: `ALLOW INSERT IF …` and the like on a table, read at the write's position.
- **Write position**: the version of the group a write is made on.
  - An observe that the automatic ref update writes is made at the observing group's frontier.
  - A statement's insert, update, delete or `UPDATE REF` is made at the statement's bound version, `bound.at` (`modules/rdb_lang/src/exec/execute.ts:69`, `:75`).
- **How validation checks an authored write**, in this order:
  1. **Signature.** The author's public key must resolve through the group's identity provider, and the signature must verify against it (`verifyOpAuthorship`, `modules/rdb/src/rtable_group/validate_ops.ts:377`).
     - With a provider in a bound group, the key is looked up in the version of that group the writing group has observed at the write position, before the write (`resolveAuthorKey`, `group.ts:818`).
     - A group with no identity provider refuses every authored write.
  2. **Permission.** The observe gate (`validateObserveGate`, `validate_ops.ts:644`) or the row restriction (`validateRowOpRestrictionAt`, `validate_ops.ts:394`).
- **How the runtime picks an author** (`resolveAuthorForGate`, `modules/rdb_runtime/src/session/authz_suggest.ts:134`):
  - It tests the preferred authors in order. For an automatic ref update, they are the author of the statement that triggered it and then the session's current author. For a refused write, they are the write's author and then the current author.
  - The first preferred author that passes is used if unlocked, or offered for unlocking if locked.
  - When none passes, it scans the keystore (`scanKeystore`, `authz_suggest.ts:122`) and takes the first unlocked key that passes, else the first locked one.
- **Where the runtime picks an author:**
  - **Automatic ref update** (`propagateRefUpdates`, `modules/rdb_runtime/src/session/ref_auto_update.ts:243`). After any local statement that writes to a group, every group of the workspace that binds another is checked, and each binding that is behind is observed (`observeWithResolvedAuthor`, `ref_auto_update.ts:147`). In `auto` mode it scans the keystore. In `self` mode it tests only the preferred authors, and when none passes it skips with a message.
  - **Sign-and-retry of a refused write**, in the REPL (`tryAuthSignRetry`, `modules/rdb_runtime/src/session/sign_retry.ts:97`). It asks to sign as the picked key, unlocks it if needed, and retries once. If the retry fails, the original error is shown.
  - **The hint under a refused write** (`suggestAuthorsForFailure`, `authz_suggest.ts:351`): every key in the keystore that passes.
  - **The creator checks** for `ALTER SCHEMA`, `ALTER CATALOG` and `UPDATE CATALOG`. These are not affected (see *Not changed*).
- **The two tests:** `evaluateObserveGateKey` (`authz_suggest.ts:208`) for observes and `evaluateRowRestrictionKey` (`authz_suggest.ts:240`) for rows. Both checked permission only.

## What went wrong

### Observes: a key just added to the group that holds the identities

```
users:  USING IDENTITIES identities          tables identities, caps
chat:   BIND users => users
        USING IDENTITIES users.identities
        ALLOW UPDATE REF users IF EXISTS (users.caps WHERE grantee = $author)
```

`$admin` is in `users.identities` and `users.caps`, and chat has observed that. Then `$admin` adds `$alice` to both. Until chat observes `users` again, chat's view of `users` doesn't hold `$alice`.

Chat's binding of `users` is now behind, and the runtime picks an author for the observe that catches it up. For `$alice`:
- the gate reads `users.caps` at the imported version, where `$alice` has a cap, so `$alice` passes;
- validation looked up `$alice`'s key in chat's view of `users` before the observe, which doesn't hold it, so the observe was refused with `observation has invalid authorship`.

Two things were wrong here.

**The runtime picked a key validation would refuse.** It tested only the gate, so it picked `$alice` whenever `$alice` was tested first and was unlocked. The most likely place was a device whose current author is `$alice`:
1. A statement by `$alice` writes to a group.
2. The automatic ref update tests `$alice` first, as the statement's author, and signs the observe with that key.
3. Validation refuses the observe, and the statement reports `ref update on chat failed: …`.

It also happened through the keystore scan, when no preferred author passed and `$alice` came before a usable key. If `$admin`'s key was in the same keystore, it would have passed both checks, but it was never tried.

**No key on `$alice`'s device could sign that observe.** Only a key chat already knew could catch chat up, here `$admin`'s. That usually worked: after `$admin`'s statement adds `$alice`, the automatic ref update on `$admin`'s device catches chat up, signed by `$admin`. It failed when `$admin`'s device didn't hold chat, for example a directory group bound by many chats that the admin isn't in. A device with only `$alice`'s key then stayed stuck, and so did `$alice`'s row writes on chat.

The two checks disagreed: the gate asked whether the author was authorized in the version being imported, and the signature check asked whether the author was known before it.

### Rows: a restriction that names keys the provider doesn't hold

```
club:   USING IDENTITIES identities          tables identities, members (key), posts
        posts: ALLOW INSERT IF EXISTS (members WHERE key = $author)
        identities: $alice, $carol           members: $alice, $bob
```

An insert into `posts` by `$carol` is refused (`does not satisfy ALLOW`). The runtime tested the keystore with the restriction, and both `$alice` and `$bob` passed:
- The hint read `hint: BY $alice or $bob`, in keystore order, and an insert `BY $bob` would be refused because club can't verify `$bob`.
- In the REPL, sign-and-retry took the first key that passed. If that was `$bob`, it asked to sign as `$bob`, maybe asked for `$bob`'s passphrase, retried, the retry was refused, and the original error was shown. `$alice` was never offered.

The same happened with the provider in a bound group: `members` is club's own table, the identities come from `users.identities`, and `$bob` is registered in `users` but club hasn't observed that yet. In general, it happened whenever a restriction could pass a key that the identity provider doesn't hold at the write position.

Two common rules can't reach it:
- A restriction that passes every key, such as `ALLOW INSERT IF true`, never refuses, so neither the hint nor the retry runs.
- The default owner-only rule for update and delete (`rowAuthor = $author`) passes only the row's author. That key verified when the row was inserted, and it stays verifiable: a registration is permanent, and a group's view of a bound group only moves forward.

### A group without an identity provider

`evaluateRowRestrictionKey` said yes to any key that passes the restriction in a group with no identity provider, although validation refuses every authored write there. No caller reached this:
- the hint and the retry skip such groups first (`boundGroupVerifiesAuthors`, `authz_suggest.ts:306`);
- an observe gate that reads `$author` needs an identity provider (`anonymousGroupReason`, `validate_ops.ts:348`).

The function is exported, though, and `[RDB_RT15]` called it on such a group and expected yes.

## Design

```
-- rdb: validating an observe O of bound group B on group G,
-- written at position P and importing version V of B
validate(O):
    V must be at or above what G observes of B at P        -- as before
    if O has an author:
        key = B's provider table at V                      -- when G's identity provider is a table of B  (new)
              G's identity provider at P                   -- otherwise, as for a row write
        refuse unless key verifies O's signature
    refuse unless the gate on B passes                     -- B's tables at V, the rest at P, as before

-- rdb_runtime: whether validation would accept a write signed by a key
checkAuthor(permitted, resolveKey):
    if not permitted():                -- the gate or restriction
        return not-permitted
    if resolveKey() is undefined:      -- the lookup validation makes for this write
        return unverifiable            -- also when the group has no identity provider
    return accepted

-- rdb: the order to observe G's bindings in when catching G up
observeOrder(bindings, gates, identity provider):
    start from the gate graph
    if the identity provider is a table of bound group B:
        for each binding H whose gate reads $author:
            put B before H, unless B's own gate reads H, directly or through other gates
    return the bindings in the graph's order
```

### An observe of the identities group is verified at the version it imports

- **It is the question the gate already asks.** The gate reads the gated group at the imported version: was the author authorized in the observed group at the version they import. The signature check now reads the same version: was the author registered there.
- **It applies only to the group that holds the identities.** An observe of any other bound group is verified like a row write, against what the observing group has observed of the identities group at the observe's position. So a new key first observes the identities group, and then signs observes of the other bindings.
- **Bound groups are compared by id, not by alias**, since several aliases can name one group.
- **It keeps out nobody the gate lets in.** Registering a key and capping it are writes on `users`, under `users`' own rules. A key that had both only had to wait for another key to move chat forward, and could then observe. In the standard users schema, registering is an open, anonymous insert.
- **It accepts every observe that was accepted before**, with one exception. The imported version is at or above the observing group's view, and a registration is permanent, so a key found in that view is found in the imported version too. The exception: if the bound group drops its provider table, an authored observe past the drop is now refused. Before, it was accepted, and the observing group could then verify no one. A group can't drop a table it uses as its own identity provider, so this needs a bound group whose provider table only other groups use.
- **Validation stays a fixed function of the write.** The imported version is in the observe, and the validator already reads the bound group at that version for the gate.
- **A back-dated import is handled as before.** A key capped at one version and revoked at the next can import the capped version at a position concurrent with an import of the revoke. The observe is admitted and then void at use, and the observing group's view is the version with the revoke. This was already so for a key registered earlier.
- **File stores already work this way.** A ref-advance of a file store's bound group is admitted at the version it moves to (`FilesAccessControl.validateRefAdvance`, `modules/rdb/src/rfiles/access.ts:227`).

Before it was implemented, the change to the lookup alone was tried on a copy of rdb. The whole rdb suite passed unchanged, so no existing test depended on the refusal.

### The runtime's check

- **Permission comes first.** That way a key that fails both checks is reported as not authorized, which is the useful answer: registering that key wouldn't help. Validation checks the signature first, but whether a key is accepted doesn't depend on the order, only the reason shown does. `$carl` in `[RDB_TOOLS36b]`, with no cap and not registered, still reads `$carl not authorized`.
- **The lookup is validation's.** For a row write it is `resolveAuthorKey` at `bound.at`. For an observe it is `resolveObserveAuthorKey` at the observe's position and imported version, the function validation calls.
- **Only resolvability is checked.** The runtime signs with keys it holds, so a key that resolves verifies.
- **A missing bound group throws.** If the identity provider is in a bound group that isn't in the replica, the lookup throws, as it does in validation (the sync layer defers such a write). The check lets the throw through, as the gate's and restriction's reads of a missing bound group already do.

### The order of observes

The gate graph already puts the identities group first when the other binding's gate reads it, as with `ALLOW UPDATE REF data IF EXISTS (users.caps WHERE grantee = $author)`. A gate that reads only the group's own tables, such as `ALLOW UPDATE REF data IF EXISTS (members WHERE key = $author)`, gave no order, and ties broke by group id. With `data` first, a new key's observe of `data` was skipped until the next statement, because the group hadn't observed the key's registration yet.

`observeOrder` adds that order: the identities group comes before every binding whose gate reads `$author`. The gate graph wins where the two disagree. If the gate on the identities group reads `data`, `data` stays first, and a new key's observe of `data` waits for the next check. The three places that catch a group up use it: the runtime's automatic ref update, the catalog update, and the adapter's ingestion.

## Changes

1. **rdb, `group.ts`:** a new `resolveObserveAuthorKey(refId, keyId, at, imported)` (`:830`). When `refId` is the group that holds the identity provider, it reads the provider table at `imported`. Otherwise it resolves as `resolveAuthorKey` does. Both go through one private function.
2. **rdb, `validate_ops.ts`:** `verifyOpAuthorship` takes the key lookup as an optional argument, and `validateObserveGate` passes `resolveObserveAuthorKey`. Row writes, bundles and deploys are verified as before.
3. **rdb, `gate_graph.ts`:** a new `observeOrder(bindings, canObserve, idProvider)` (`:95`), which follows the pseudo-code above. `catalog_update.ts` uses it in place of `gateGraphOrder(gateGraph(…))`.
4. **rdb_adapter, `ingest_chain.ts`:** `boundMembers` orders a member's bindings with `observeOrder`.
5. **rdb_runtime, `authz_suggest.ts`:**
   - A new type, `AuthorCheck = 'accepted' | 'not-permitted' | 'unverifiable'`, and a new function, `checkAuthor(permitted, resolveKey)`. Both are exported from rdb_runtime, and rdb_tools re-exports them.
   - `evaluateObserveGateKey` and `evaluateRowRestrictionKey` return an `AuthorCheck` through `checkAuthor`, with the lookups named in *The runtime's check*.
   - The `test` that `scanKeystore` and `resolveAuthorForGate` take returns an `AuthorCheck`. A key counts only when the result is `accepted`.
   - The creator tests for `ALTER SCHEMA`, `ALTER CATALOG` and `UPDATE CATALOG` return `accepted` or `not-permitted`.
   - `AuthorCandidate` gains an optional `reason` (`'not-permitted' | 'unverifiable'`), set on the entries of `rejected`.
   - `gateTestForBound` returns the new test.
6. **rdb_runtime, `ref_auto_update.ts`:**
   - `propagateRefUpdates` orders a group's bindings with `observeOrder`.
   - `formatRefAutoUpdateSkipped` names each rejected key with its reason: `$carl not authorized` for `not-permitted`, as before, and `$alice not in chat's identities` for `unverifiable`. Both together read `ref update on chat skipped: $carl not authorized; $alice not in chat's identities`. The `auto` mode's `no keystore identity satisfies gate` doesn't change.
7. **The guards stay.** `boundGroupVerifiesAuthors` still skips a group where no key can pass, which saves the scan.
8. **Docs:**
   - The rdb README's *Identities* section says where an author's key is looked up, and that an observe of the group that holds the provider is verified against the version it imports. This is the full explanation.
   - The rdb_lang README, where it describes `ALLOW UPDATE REF`, and the rdb_tools README, where it describes the ref-auto-update modes, say it in a sentence and link there. The rdb_tools README also says the keystore scan, the hint and sign-and-retry pick an identity the group can verify, what the `self` mode's skip message names, and the order of observes.
   - The rdb_adapter README names the order where it describes ingestion's observes.

## Tests

**rdb** (`test/observer_frame_tests.ts`). Each of these fails with its fix switched off, checked 2026-12-03:

- **`[OBSFRAME23]` An observe of the group that holds the identities is signed by a key registered only in the version it imports.** The observing group's view of `users` is its genesis. In the imported version, `$alice` is registered and capped, `$bob` is registered with no cap, and `$mallory` is capped and never registered.
  - `$alice`'s row write is refused before any observe.
  - `$bob`'s observe is refused by the gate, `$mallory`'s for its authorship, and so is `$alice`'s observe of a version from before her registration.
  - `$alice`'s observe of the version that registers her is accepted and live, and her row write after it is accepted.
  - On an ungated binding whose provider table is read through a table map, `$mallory`'s authored observe is refused and `$bob`'s is accepted.
  - With a second, gated binding, `$alice`'s observe of it is refused before she observes `users`, and accepted after.
- **`[OBSFRAME24]` A new key's import of the version that caps it, raced by an import of its revoke, is admitted and void at use.** `$alice` can't import the version that revokes her. Her import of the earlier version, at the same position as the admin's import of the revoke, is void, and the group's live view is the version with the revoke.
- **`[OBSFRAME25]` The observe order puts the identities group before a binding whose gate reads `$author`, where the gate graph allows.** `observeOrder` on fixed ids: the identities group moves first for a gate that reads `$author`; it doesn't for a gate that doesn't, for the group's own identities table, or with no provider; and it stays last when its own gate reads the other binding, directly or through another gate.

**rdb_runtime** (`test/run_tests.ts`):

- **`[RDB_RT15]`, reworked.** Its group had no identity provider, so no key is accepted there. To keep the case about schema params, the group gets an identity provider that registers `$admin`. Quantity 4 is then `accepted` and quantity 9 is `not-permitted`. A second group, made from the same schema without a provider, covers that case: quantity 4 is `unverifiable`. With the runtime's key check switched off it got `accepted`.
- **`[RDB_RT22]` An automatic ref update of the group that holds the identities is signed by a key registered only in the version it imports.**
  - `users` and `chat` are set up as in *What went wrong*, with `$alice` registered and capped at creation.
  - `$bob`, unlocked, is then registered and capped in `users` with no statement, so chat's view of `users` stays behind.
  - A statement by `$bob` writes to `users`. Chat observes `users` signed by `$bob`, in `auto` and in `self` mode, and `$bob` then writes a row to chat.
  - Before any change the statement reported `ref update on chat failed: observation has invalid authorship`. With only the runtime's check, the observe was signed by `$alice` in `auto` mode and skipped in `self` mode.
- **`[RDB_RT23]` An automatic ref update does not sign with a key the imported version does not register.** `$bob` is capped in `users` and never registered, and is the current author. The statement that writes to `users` is anonymous.
  - In `auto` mode chat observes `users` signed by `$alice`, whom the keystore scan finds.
  - In `self` mode the statement reports `ref update on chat skipped: $bob not in chat's identities`, and chat stays behind.
  - `evaluateObserveGateKey` gives `unverifiable` for `$bob` and `not-permitted` for a key with no cap.
- **`[RDB_RT24]` A refused write's hint and sign-and-retry offer only keys the group can verify.**
  - `club` is set up as in *What went wrong*, with `$bob` created first so that the scan meets `$bob` first.
  - As `$carol`, an insert into `posts` with prompting on and the sign-and-retry declined offers `$alice` and then shows `hint: BY $alice`. With the key check switched off it offered `$bob`.
  - `evaluateRowRestrictionKey` gives `accepted` for `$alice`, `unverifiable` for `$bob` and `not-permitted` for `$carol`.
- **`[RDB_RT25]` One check observes the group that holds the identities before a binding the new key signs for.** `room` binds `users` for its identities and `data`, gated by room's own `members`, whose only row is `$bob`. `$bob` is registered in `users` with no statement. A statement by `$bob` makes room observe `users` and then `data`. Group ids differ from run to run, so with the order switched off this case fails only in the runs where `data`'s id sorts first (seen with `ref update on room failed: no keystore identity satisfies gate`); `[OBSFRAME25]` is the case that always fails there. With the order on it passed 8 runs of 8.

**rdb_tools:** its tests pass unchanged (81 of 81). Every key they expect in a hint or a retry is registered in the group's identities. `[RDB_TOOLS36b]` keeps `$carl not authorized`, since permission is checked first. `[RDB_TOOLS38]` passes `evaluateObserveGateKey` to `scanKeystore`, and both take the new type.

**Suites run on 2026-12-03 with the whole change**, each module rebuilt first: rdb (454 of 454), rdb_runtime (26 of 26), rdb_tools (81 of 81), and every other module built after rdb: rdb_adapter, rdb_adapter_test, rdb_adapter_sqlite, rdb_adapter_idb, rdb_projection, rdb_files_node, rdb_files_web, rdb_lang, rpack, the six rhost modules, rdb_react, rdb_repl and rdb_repl_web. All pass.

## Not changed

- **Row writes, bundles and deploys.** Their author is looked up at the write's position, as before.
- **The creator checks** for `ALTER SCHEMA`, `ALTER CATALOG` and `UPDATE CATALOG`. Schema, catalog and database creators carry their public keys (`SchemaCreator`; a database checks the author of a catalog update against its creators, `modules/rdb/src/rdb/validate_ops.ts:119`). So a creator's key always verifies there.
- **When the automatic ref update runs.** It still runs only after a local statement that writes to a group, never on sync alone.

## Outside this repo

memoblocks picks an observe's author with its own `canKeyAdvanceBinding`, which looks the key up in the observing group's view before the observe. With this change that is stricter than validation: it never picks a key the imported version has just registered. Once memoblocks takes an rdb_runtime with this change, it can use `resolveObserveAuthor` instead.
