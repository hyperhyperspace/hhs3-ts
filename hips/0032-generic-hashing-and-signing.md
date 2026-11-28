# HIP-32: Generic hashing and signing

- **Type:** design
- **Status:** draft
- **Modules:** crypto, dag, mvt, replica, sync, rdb, std_types, rpack, rdb_lang, rdb_runtime, rdb_tools, rdb_repl, rdb_adapter, rdb_projection, rhost, rhost_node, rhost_browser, rhost_client_node, mesh, mesh_rtc, mesh_tracker, mesh_signal
- **Requires:** —
- **Superseded by:** —
- **Implemented in:** —
- **Code references:** to the tree at `4dad2b8`

## Summary

Every hash and every signature names the algorithm that made it, as a prefix. Anyone can then check one without knowing out of band which algorithm a database, a replica or a peer uses, and several algorithms can be used side by side.

Today none of them names its algorithm. The DAG takes its hash algorithm as a parameter, but the layers built on it name SHA-256 directly, in some forty places. Ids, entry hashes, key ids and signatures are all bare base64. So the replica's hash option looks like a choice, but it isn't one. A replica opened with BLAKE3 would hash its entries with BLAKE3, while rdb computes object ids with SHA-256, and sync would then refuse every object it fetches.

This HIP records that state and a direction. What gets a prefix, in what form, and where the algorithm is chosen are open questions.

## Background

- **Hash suite**: a hash algorithm with a name, `sha-256` or `blake3` (`crypto/src/hashing.ts:27-32`, `crypto/src/registry.ts:14-15`). Its `hashToB64` gives the digest in base64, with nothing that names the suite.
- **Signing suite**: a signature algorithm with a name: `ed25519`, `ml-dsa-65`, or the hybrid of the two, `ed25519+ml-dsa-65` (`crypto/src/registry.ts:17-19`).
- **Public key**: names its signing suite. It is serialized as the suite's name, prefixed by its length, then the key's bytes (`crypto/src/identity.ts:9-26`). So a public key already describes itself.
- **Key id**: the hash of a serialized public key, under some hash suite (`crypto/src/identity.ts:37-39`). It names neither the hash suite nor the key's signing suite. Its comment calls it "suite-agnostic" (`:1-3`). The mesh uses key ids as peer ids.
- **Entry, payload hash, entry hash**: a DAG entry's header is `{ payloadHash, prevEntryHashes }`, and the entry hash is the hash of the header (`dag/src/dag.ts:65-82`). The DAG is created with a hash suite, and hashes every entry with it.
- **Object id**: the entry hash of an object's create entry. Objects are rdb's databases, schemas, table groups, catalogs, blob stores, deploy gates and file maps, and std_types' sets and capabilities.
- **Row id**: a row's hash, derived from its uuid and its author (`rdb/src/rtable/hash.ts`).
- **Content hash**: the hash of a value that rdb or rpack addresses or compares: file chunks and links, catalog payloads, schema incarnations, release formats.
- **Signed op**: an op whose payload carries `author`, a key id, and `signature`, the base64 of the signature's bytes (`mvt/src/authorship.ts:21-29`, `:129`). To verify it, the verifier looks up the public key by its key id. The key's signing suite says how to check the signature (`mvt/src/authorship.ts:134-158`, the suite at `:149`).
- **The replica's hash suite**: a `Replica` takes `opts.hashSuite` (`replica/src/replica.ts:48`) and gives it back through `getHashSuite()` (`:233`). rdb's checks read it through their context's `getHashSuite()`.

## Why

### The DAG is generic, and what is built on it is not

The DAG hashes with whatever suite it is given. Sync checks entries with the replica's suite (`sync/src/fetch_init.ts:121`, `sync/src/synchronizer.ts:182`, `:759`, `:1143`).

The layers above don't take the suite from their context. They name SHA-256:
- **Object ids.** Each object computes its id as the hash of its create entry under SHA-256:
  - rdb: `rdb/src/rdb/rdb.ts:118`, `rschema/rschema.ts:63`, `rtable_group/group.ts:132`, `rcatalog/rcatalog.ts:70`, `rblob_store/rblob_store.ts:64`, `rdeploy_gate/rdeploy_gate.ts:56`, `rdeploy_gate/mirror.ts:29`, `:39`, `rfile_map/rfile_map.ts:55`, `rdb/instantiate.ts:64`;
  - std_types: `std_types/src/types/rset/rset.ts:63`, `rcap/rcap.ts:39`.
- **Row ids:** `rdb/src/rtable/hash.ts:14`, `:25`.
- **Content hashes:**
  - rdb: `rdb/src/rfiles/hashes.ts:39-53`, `rfile_map/payload.ts:88`, `rcatalog/payload.ts:131`, `:153`, `rschema/incarnation.ts:28`, `rdb/instantiate.ts:48`;
  - std_types: `std_types/src/types/rset/hash.ts:5`;
  - rpack: `rpack/src/format.ts:86`, `verify.ts:182`.
- **Runtimes and hosts:** `rdb_runtime/src/workspace/workspace.ts:45` (the default) and `:90`, `rdb_runtime/src/keys/memory_key_vault.ts:32`, `rdb_tools/src/workspace/workspace.ts:35`, `rdb_tools/src/rpack/stage.ts:43`, `rhost_node/src/platform.ts:45`, `rhost_browser/src/hosts.ts:14`, `rhost_browser/src/platform.ts:36`.
- **Fallbacks:** rdb_lang uses SHA-256 when its context gives no suite (`rdb_lang/src/compile/catalog.ts:243`, `bind/values.ts:173`).
- **The mesh:** peer ids are key ids hashed with SHA-256 (`mesh/src/kem_authenticator.ts:306`, `:345`, `:421`, `mesh_tracker/src/identity.ts:34`, `:56`, `mesh_signal/src/signal_server.ts:215`, `mesh_rtc/src/codec.ts:130`).

Key ids, by contrast, follow the replica's suite in the following places:
- rdb's checks (`rdb/src/rtable_group/validate_ops.ts:184`, `:412`, `:537`, `rdb/src/rcatalog/validate_ops.ts:122`) and std_types' (`std_types/src/types/rcap/validate.ts:68`, `:105`);
- the projection (`rdb_projection/src/projection.ts:428`), which also records the suite's name in the target's writer record (`:630`);
- the rhost clients. The in-process one hashes with the replica's suite (`rhost/src/client.ts:46`), and the Node one with the suite the writer record names (`rhost_client_node/src/client.ts:218-225`).

### So the replica's option is a trap

Nothing stops a replica from being opened with BLAKE3 (`replica/src/replica.ts:48`). The workspace uses SHA-256 only when it is given no suite (`rdb_runtime/src/workspace/workspace.ts:45`). Such a replica would hash its entries with BLAKE3, while rdb would compute object ids with SHA-256.

When sync fetches an object, it hashes the object's create entry again with the replica's suite, and refuses it when the result isn't the object's id, with "Creation payload hash mismatch" (`sync/src/fetch_init.ts:121-125`). That holds for every object. This is read from the code: no test runs a replica with BLAKE3.

One test names BLAKE3: the writer suite's `WR21` (`rdb_adapter_test/src/writer_suite.ts:692-714`). Its test context hashes key ids with the suite it is given, but creates its DAGs with SHA-256 (`rdb_adapter_test_gen/src/mock_rcontext.ts:30`, against `:48`). The test checks key ids only, and it passes.

### Nothing records which algorithm made a hash

- **Entries and ids.** An entry's header holds its payload hash and its parents' hashes, and nothing else (`dag/src/dag.ts:72`). Ids and hashes are bare base64 (`B64Hash`). Two replicas that disagree on the suite compute different ids for the same entry, and neither can tell why.
- **Key ids.** To check a key id against a public key, the checker must already know which hash suite made it.
- **Signatures.** A signature is bare base64 (`mvt/src/authorship.ts:129`). It is checked with the suite its author's public key names (`:149`), so it can't be checked, or even told apart, before that key is found.
- **The `hashAlgorithm` field.** Some create payloads already carry one:
  - rdb's databases, schemas, table groups and catalogs carry it when one is given (`rdb/src/rtable_group/group.ts:224`);
  - std_types' sets and capabilities always carry it, with `'sha256'` as the default (`std_types/src/types/rset/rset.ts:144`, `rcap/rcap.ts:86`). That isn't the registry's name for SHA-256, which is `'sha-256'` (`crypto/src/registry.ts:14`).

  rpack copies the field and compares it (`rpack/src/released.ts:261`, `rpack/src/write_source.ts:231`), but no code hashes with it.

### The algorithm can't be a local choice

Every party that computes or checks an id must use the same algorithm:
- the replicas that sync a database;
- rpack, building a release offline;
- the peers of the mesh, whose peer ids are key ids. One key hashed with two suites gives two ids, which name two different peers.

## Design

The direction is that hashes and signatures name their algorithm as a prefix. A reader can then check one against what it hashes or signs without knowing the algorithm out of band, and several algorithms can be used side by side. The layers above the DAG take the algorithm from what they work on, not from a constant.

Nothing is released, so changing the form of every id needs no upgrade path for existing stores.

## Open questions

1. **Where the algorithm is chosen.** The options:
   - one algorithm for the whole network, changed only with the protocol;
   - one per database, named in its create entry;
   - one per id, which a prefix allows.

   The existing `hashAlgorithm` field could carry the second option, or be removed.
2. **What gets a prefix.** Entry and payload hashes, object ids, row ids, key ids, content hashes and signatures.
   - A key id may need two names: its hash suite and its key's signing suite.
   - A signature can already be checked with its key's suite. A prefix would make it readable on its own, and would let a reader refuse an algorithm before it looks the key up.
3. **The form.** A text prefix on the base64, for example `sha-256:`, or a binary code before the digest, as multiformats' multihash has it: a number that names the function, then the digest's length, then the digest.
   - Ids are compared as strings and used as map keys.
   - Where code orders them, a prefix changes the order between algorithms. An example is memoblocks' names view, which picks a person's identity row as the one with the smallest hash.
4. **Lengths and patterns.** Some code assumes the current form:
   - the REPL recognizes a full hash as 43 or more base64 characters (`rdb_repl/src/sync/parse.ts:35-36`);
   - key ids are bounded at 256 characters (`mvt/src/authorship.ts:18`);
   - outside this repo, code reads into a hash's characters, as memoblocks' display-name suffix does when it takes 25 bits from an identity row's hash.
5. **Downgrade.** If several algorithms are allowed, which ones a database accepts, and how a reader refuses a weak one.
6. **The replica's `hashSuite` option.** Whether to keep it and pass the suite through every layer, or to remove it in favor of one network-wide algorithm.
