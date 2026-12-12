# rpack: fixes from releasing the memoblocks packs

- **Status:** implemented 2026-12-12, steps 1 to 5, in one commit. Of step 6, the two schema re-releases and the served registry's index are left: they need the memoblocks passphrase and a deploy. See *As implemented*.
- **Written:** 2026-12-12, against `9fd6b24`. Line numbers are from that commit.
- **Reviewed:** 2026-12-12, by an independent review, folded in the same day (see *Review*). It found three existing tests the plan had missed and a bug this plan doesn't fix (*Found in review*).
- **Modules:** rpack (`keys.ts`, `model.ts`, `project.ts`, `commands.ts`, `schema_pack.ts`, `source.ts`, `format_draft.ts`, `registry.ts`, tests, README, IMPLEMENTATION.md); rdb_tools (`bin/rpack.ts`, tests, README). Outside hhs3-ts: mb-user's and mb-chat's schema repositories (one re-release each, which makes the same release), mb-registry (`rpack index`), and `Hyper/FINDINGS.md` (31–34, 36–41, and a new entry).
- **Replaces:** `notes/rpack-issues-from-the-mb-packs.md` (2026-12-12). Its findings and its repro are folded in here. Deleted on landing.

## Summary

Releasing the memoblocks packs on HIP-34–38 with the rpack CLI turned up one bug and nine rough edges, FINDINGS 31–34 and 36–41.

The bug: `rpack stage` refuses the first release of a catalog that imports a schema signed by the catalog's own key. That is `chat_server`'s case. The rough edges:
- names compared as text where they should be compared as keys;
- output that drops a key, or shows it by its id where the repository has a name for it;
- a check that comes only at release, and a `name` in `rpack.json` that nothing checks;
- an import that writes into a source it can't read;
- a schema release that signs without asking;
- a refusal that doesn't say which folder to use.

Every finding was checked against the code at `9fd6b24`. The bug was reproduced twice: with the repro below, and on a copy of `chat_server` with its release taken out, which gives the message FINDINGS 31 quotes. The bug's fix was tried patched in memory: both stage, and the `chat_server` copy deploys `chat` and `user` and loads its sample rows.

The review turned up a second bug, in real releases: a catalog can't release when it imports a fork its own key published, without importing what the fork is on. It needs its own plan (*Found in review*).

The steps below are in landing order, one commit each. Each finding gives the note's number, then FINDINGS'.

## Changes, in landing order

Each step builds, and passes rpack's and rdb_tools' suites, on its own. Where an existing test asserts what a step changes, the step updates it. Each is named in the step.

### 1. A trial run names a real key as its stand-in (note 1, FINDINGS 31)

**Today.**
- A first release is staged in a trial run, with a stand-in for each key it signs with (`rdb_tools/src/rpack/stage.ts:91-101`). There, `$mb` means the stand-in. The schemas the catalog imports keep the real key's signatures.
- After signing, `produceRelease` checks that the release describes the source (`rpack/src/produce.ts:189-190`). It compares the release's model with the draft's:
  - the draft names an import as the source writes it, `$mb:chat`;
  - the release's model is made by `Released.base`, which names each schema by its signer through `KeyDirectory.labels()` (`released.ts:271`, with the directory from `commands.ts:198` and `:549`);
  - `labels().keyId` looks only in `byKeyId` (`keys.ts:171-176`), which holds the stand-in. The real key has no name there, so the schema comes out by its whole id.
- So the check sees two schemas where there is one:

  ```
  the release doesn't describe target-catalog.sql (a bug in rpack): schema #HDWj8sTVKVnY55r/6BKb5YL8a9oFGYPzNyqB5rIqIMA=:chat is only on the first side; schema #HDWj8sTVKVnY55r/6BKb5YL8a9oFGYPzNyqB5rIqIMA=:user is only on the first side; schema $mb:chat is only on the second side; schema $mb:user is only on the second side; group user: its schema differ; group chat: its schema differ
  ```

- An imported schema that the catalog forks inline, `ALTER SCHEMA $dev:thing FORK TO $dev:app/thing`, fails the same way, with one more line: `schema $dev:app/thing is a fork of #…:thing on one side and of $dev:thing on the other`. Its real release works.
- `9fd6b24` fixed the other direction: `resolveKey` takes a real id written in the source to its stand-in, through `standInIds`. Nothing takes a real key back to its stand-in's name.
- These pass today:
  - a catalog under another key that imports `$dev:thing`, where `dev` has no stand-in;
  - `rpack release`, then `rpack stage`, which replays the signed file. That is the workaround, but the sample rows are then only tried after signing.

**Repro**, with a throwaway keystore and registry:

```sh
export RDB_HOME=$(mktemp -d); unset RDB_KEYSTORE
REG=$(mktemp -d); cd "$(mktemp -d)"
echo pw | rkeys create dev --passphrase-stdin

mkdir thing && cd thing
rpack init --schema thing --key dev && rpack new 1.0.0
echo pw | rpack -C work/1.0.0 release --passphrase-stdin
rpack publish --registry "$REG"
cd ..

mkdir app && cd app
rpack init app --key dev && rpack new 1.0.0
cat > work/1.0.0/target-catalog.sql <<'EOF'
IMPORT SCHEMA $dev:thing VERSION '1.0.0';

CREATE CATALOG $dev:app AS (
  TABLEGROUP main USING SCHEMA $dev:thing AT LATEST
);
EOF
rpack -C work/1.0.0 import '$dev:thing' 1.0.0 --registry "$REG"
rpack -C work/1.0.0 stage     # fails: schema #…:thing is only on the first side
```

**Change.** `labels().keyId` names a key that has a stand-in as its stand-in is named:

```ts
labels(): SourceKeyLabels {
    return {
        // In a trial run a key is named as its stand-in is, as resolveKey
        // takes its id to the stand-in.
        keyId: (keyId) => this.byKeyId.get(this.standInIds.get(keyId) ?? keyId)?.label,
        publicKey: (publicKey) => this.byPublicKey.get(publicKey)?.label,
    };
}
```

- The stand-in is looked up first. So a key the developer's own publishers also name, as `memoblocks` for `mb`, is still named as the repository names it.
- `labels().publicKey` needs no such step. It names keys only in a catalog's initial rows (`rdb_lang/src/reverse/source.ts:147`), and in a trial run those carry the stand-in's public key.
- `standInIds` is empty outside a trial run. Only `repoKeys` fills it, with `standIns`, and only `rpack stage` sets that. No other command changes.
- `keys.ts`'s module comment adds that a key with a stand-in is named as the stand-in, as well as meant by it.
- With the fix patched in, both the repro and the inline fork stage.

**Tests:** `[RPACK51]`, `[RDB_TOOLS79]`.

**Docs:** `rpack/IMPLEMENTATION.md`, *Staging* (line 207): a key with a stand-in is named as its stand-in too, so an imported schema the real key signed has the name the source gives it.

### 2. Small fixes (notes 8, 4 and 10, and note 1's wording)

**2a. `rpack publish` shows the key by its id (note 8, FINDINGS 39).**
- **Today:** `publishCommand` (`rdb_tools/bin/rpack.ts:322-332`) passes `publishRelease` no `labels` (`:330`). In the pack repositories, which call the key `mb`, it printed `published #HDWj8sTV:user 1.0.0 to …`. `list`, `inspect` and `verify` there said `$mb:user`: they pass `keyLabels(global)` (`:141`). The repro above shows it too.
- **Change:** `publishCommand` passes `labels: await keyLabels(global)`.

**2b. `rpack.json`'s `name` isn't checked (note 4, FINDINGS 34).**
- **Today:** `parseRpackConfig` takes any non-empty `name` (`rpack/src/project.ts:173`), and so does `initProject` (`commands.ts:349`).
  - The old form, `"mb:user"`, is read, and status's header says `Schema "mb:user"`.
  - Only the source catches it, in two steps. First: `'mb:user' is not a name. A path is written with '/', mb/user, and the key it is under goes before ':', $mb:user`. Then, with the source fixed: `target-schema.sql creates schema 'user', but rpack.json names 'mb:user'`.
  - `"$dev:thing3"` is read the same way.
- **Change:**
  - `parseRpackConfig` refuses a `name` that isn't a path, by `isValidSchemaName`, which is also a catalog's rule (`rdb/src/rcatalog/validate.ts:20`).
  - A name with `:` whose part after it is a path gets `rpack.json: 'name' is the path alone, 'user': the key goes in 'key'`. Any other name, `mb:` and `a:b:c` included, gets `rpack.json: 'name' must be a path, such as 'chat' or 'mb/chat'`.
  - `initProject` checks the name, with the same messages, and then the key's label, before it writes anything. Today it writes `.gitignore`, `releases/` and `work/` before it checks the label (`commands.ts:357-364`).
  - The bin's `init` (`rdb_tools/bin/rpack.ts:217-229`) checks the name before `chooseKey`, which may ask questions and create a key.

**2c. The refusal at a repository's root doesn't name the version folder (note 10, FINDINGS 41).**
- **Today:**
  - At a repository's root, a command that runs in a version folder says `rpack <command> runs inside a version folder: cd work/<version>, or pass -C work/<version>` (`inFolder`, `rdb_tools/bin/rpack.ts:166-172`). It says it even when `work/` holds one folder.
  - Status's own advice for a missing import, `run rpack import '$mb:chat' 1.0.0` (`rpack/src/source.ts:339`), gets that refusal from the root. That is where someone who ran `rpack -C work/1.0.0 status` is standing.
- **Change:**
  - The refusal names the folders `work/` holds. With one: `rpack import runs inside a version folder: cd work/1.0.0, or pass -C work/1.0.0`. With several, the general form, then `The version folders are work/1.0.0, work/1.1.0.` With none, as today.
  - It never picks a folder.
  - Status's advice stays as it is. From the root, the refusal now says where to run it.

**2d. "its schema differ" (note 1, FINDINGS 31).**
- **Today:** `modelDifferences` writes `group ${name}: its ${field} differ` and `FILES ${name}: its ${field} differ` (`rpack/src/model.ts:312`, `:322`). That gives `its schema differ`, `its identity provider differ`, `its ALLOW DEPLOY differ` and `its group differ`. These lines reach a developer in the check after signing, and in `set base`'s refusal (`commands.ts:473-475`).
- **Change:** `group user differs in its schema`, `FILES media differs in its group`, and for params (`:315`) `group user differs in its params`.

**Tests:** `[RDB_TOOLS80]`, `[RPACK52]`, `[RPACK53]`.

### 3. Names compared as keys (notes 2 and 6, FINDINGS 32 and 37)

**Today.**
- **A schema repository** checks the key its source writes against `rpack.json`'s `key` as text (`schema_pack.ts:104-116`). `$<key>` and `$me` pass by name, and `#prefix` by the id the callers pass, `repo.keys.get(config.key)?.keyId`. The callers are `setSchemaBase` (`commands.ts:1337`) and `assembleSchemaDraft` (`:1400`).
  - **A `key` that names no key:** with `"key": "nobody"` and `CREATE SCHEMA $nobody:thing2`, `status` and `build` exit 0, and `rpack log` says nothing.
    - Only `release` refuses, before the passphrase, in `signingLabel` (`commands.ts:140-151`): `rpack.json's key 'nobody' is not a key in your keystore, and publishers.json does not say which key it is`.
    - `rpack init` writes the key to `publishers.json`, so this takes a `key` set by hand. In the pack repositories, `"key": "mb"` was written before `rpack publisher add mb`.
  - **Another name for the repository's own key:** the keystore calls the key `memoblocks`, and the repository calls it `mb`. `$memoblocks:user` is refused as another key's: `target-schema.sql creates a schema under another key than rpack.json's, which signs its releases: write $mb:user or $me:user, or give the key by the start of its id, #HDWj8sTV:user`. It is the same key.
- **A catalog repository** refuses an unknown `key` at `status` and `build` (`source.ts:165-167`). Its message, `rpack.json's key 'nobody' is not in your keystore`, leaves out `publishers.json`.
  - `checkNames` (`commands.ts:573-592`) refuses `$memoblocks` with `$memoblocks is not one of this project's publishers: rpack publisher add memoblocks` (`:586`).
  - That command then refuses too: `the key #HDWj8sTV is already 'mb' in this project: a key has one name in publishers.json` (`:1820`).

**Change.**
- **One check and one message for a `key` that names no key.** The message is `signingLabel`'s, from one function. `readSource` uses it in place of its own (`source.ts:167`).
  - The check is only that `key` names a key, `keys.get(config.key)`, which is `signingLabel`'s first check. It doesn't ask that the keystore hold the key.
  - So someone with the repository's `publishers.json` but without the key still runs `status` and `build`.
- **A schema repository checks its key before reading its source.** The check goes at the top of `assembleSchemaDraft` (`commands.ts:1384`), which `status`, `build`, `release` and the re-release go through. That's where `readSource` checks it for a catalog.
- **`readSchemaSource` compares keys.** It takes the repository's `KeyDirectory` in place of `expectedKeyId`, from both its callers.
  - `$me`, `$<key>` and a `#prefix` of the key pass, as today.
  - A `$name` that is the repository's key under another name is refused with what to write: `target-schema.sql writes $memoblocks:user: this project calls that key $mb, so write $mb:user or $me:user`.
  - A name of another key, or of no key, keeps today's message.
- **`checkNames` says what a repository calls a key.** It takes the `KeyDirectory` too, in both its callers (`commands.ts:597-598`, and a fork's source at `:1393`).
  - Take a `$name` that isn't the repository's, but that the developer's keystore or publishers give to a key the repository names. It is refused with `$memoblocks is your name for the key this project calls $mb: write $mb`.
  - The repository's name for a key is looked up only among its own: `config.key`, through `keys.get(config.key)?.keyId`, and the values of `config.publishers`.
  - Not through `keys.byId`, which gives the keystore's label for a key the repository doesn't name. `$bob`, a key of the developer's that the project doesn't name, keeps the `rpack publisher add` message.
- **Existing test:** `source_tests.ts:94` expects the old message, `rpack.json's key 'carol' is not in your keystore`.

**Tests:** `[RPACK54]`.

### 4. A schema's key in its update.sql, and schemas by key in the registry index (notes 3 and 9, FINDINGS 33 and 40)

**4a. A schema's `status` and `update.sql` drop its key (note 3, FINDINGS 33).**
- **Today:**
  - For `CREATE SCHEMA $mb:user AS (…)`, `status` and `build/update.sql` say `CREATE SCHEMA user VERSION '1.0.0' AS (`, and a later release `ALTER SCHEMA user VERSION …`.
  - `update.sql`'s header says "This file is the release", and rpack refuses a schema source whose name has no key.
  - A catalog's keeps its key: `CREATE CATALOG $mb:chat_server VERSION '1.0.0'` (`format_draft.ts:37`, `:95`).
  - `formatSchemaDraftSql` renders the path alone (`schema_pack.ts:786-787`, and through `renderIdent` at `:803` and `:810`). A fork's lines already carry their keys, as the source writes them.
- **Change:**
  - `SchemaReleaseDraft` (`schema_pack.ts:389-402`) keeps the label of the repository's key. `draftSchemaRelease` already takes it (`:594-597`). `draftForkRelease` (`:525`) sets it too, so every draft has it.
  - `formatSchemaDraftSql` writes `$mb:user` after `CREATE SCHEMA` and `ALTER SCHEMA`, as `$${key}:${path}` without `renderIdent`. That's how a catalog's writes the schemas it alters (`format_draft.ts:76`).
  - A name with a key lexes as one token. `renderIdent` would quote a keyword in the path, and `$mb:hhs/"table"` doesn't lex.
- **Released folders:** `makesSchemaRelease` (`commands.ts:1417-1421`) compares exactly this text with `.released/update.sql`.
  - So after this step, a schema folder released before it says `Released as user-1.0.0-56c6f176; changed since release`. `build` says `work/1.0.0/ no longer makes user-1.0.0-56c6f176: rpack release --force re-releases 1.0.0`.
  - The re-release makes the same release. The create a schema's release signs carries its path alone (`createOf`, `schema_pack.ts:902-912`), so `update.sql`'s text can't change a release.
  - This was also tried at `9fd6b24`, on a scratch schema repository whose `.released/update.sql` was edited this way. Status and build said the above, and `rpack release --force` printed `thing-1.0.0-86c282ef is unchanged: the re-release is the same release. Wrote work/1.0.0/.released/`. The release file stayed as it was.
  - The re-release needs the key's passphrase. mb-user's and mb-chat's schema repositories take it once (step 6), and nothing that imported them changes.

**4b. The registry index lists a catalog release's schemas by path (note 9, FINDINGS 40).**
- **Today:**
  - A catalog release's entry in `index.json` lists the schemas it carries by path: `"schemas": ["chat", "user"]` (`registry.ts:317-318`, `indexEntry` at `:373-386`).
  - Since HIP-34 a path doesn't name a schema. Two keys can each have a `user`, and the entry can't be matched to the schema's own package in the same index.
  - Only `rpack list` shows the field (`:636`).
- **Change:**
  - Each schema is listed as a package is: `{ "key": "<key id>", "name": "chat", "object": "<schema id>" }`, from the create of each schema object the release carries.
  - The entries are sorted by key, path and object, as `comparePackages` (`registry.ts:347-349`) sorts packages. So the same files still give the same bytes.
  - `REGISTRY_INDEX_FORMAT` goes from 3 to 4 (`registry.ts:305`). `parseRegistryIndex` (`:470-524`) checks the new entries, and refuses a format-3 index as `unsupported registry index format 3`.
  - Only a registry read over HTTP reads `index.json`. A folder registry's index is made from its files (`indexOfRegistry`, `:541-545`), and `rpack publish` and `rpack index` write the new format. mb-registry is indexed again once (step 6).
  - `rpack list` shows the schemas by name, sorted: `schemas: $mb:chat, $mb:user`. A name two of them share gets `#<object>`, as `rpack list` already does for packages (`:617`).
- **Existing test:** `[RDB_TOOLS72]` expects format 3 (`rdb_tools/test/rpack_tests.ts:619`).

**Tests:** `[RPACK55]`; `[RPACK32]` and `[RPACK33]` extended.

**Docs:**
- `rpack/IMPLEMENTATION.md:306`: format 4, and each schema's entry.
- `rpack/README.md:241`: a catalog release lists its schemas by key, path and id.

### 5. Import and release (notes 5 and 7, FINDINGS 36 and 38)

**5a. `rpack import` on a source that doesn't parse adds a second import at the top (note 5, FINDINGS 36).**
- **Today:**
  - `rewriteImportStatement` (`registry.ts:843-865`) hands a source that doesn't parse to `upsertImportStatement` (`:870-889`), which puts the `IMPORT SCHEMA` line at the top. `rpack import` exits 0.
  - Once the source parses, status says the schema `is defined twice`, at the original line.
  - In the packs, run before the old names were fixed, it put `IMPORT SCHEMA $memoblocks:chat VERSION '1.0.0';` on line 1, above the header comment, and left the old `IMPORT SCHEMA mb:chat` where it was.
- **Change:**
  - `upsertImportStatement` returns a source that doesn't parse as it is. Its other caller, a fork's merge (`commands.ts:1210`), passes a released source, which parses.
  - `rpack import` still writes the lock and `imports/`, and exits 0. Its line names only the files it wrote (`registry.ts:782`), and a warning follows: `Warning: work/1.0.0/target-catalog.sql doesn't parse (5:1: Expected ')', got ''), so it wasn't changed: its IMPORT SCHEMA $dev:thing should list VERSION '1.0.0'`.
  - A source that parses is updated in place, or gets the statement before its first schema or catalog, as now.
- **Docs:** `rpack/IMPLEMENTATION.md:312`, on what `rpack import` does to the source: a source that doesn't parse is left as it is, with a warning.

**5b. A schema's release doesn't ask (note 7, FINDINGS 38).**
- **Today:**
  - A catalog's release calls `confirm` with its preview (`commands.ts:840-841`). On a terminal the bin prints the preview and asks `Release chat_server-1.0.0? y/n` (`rdb_tools/bin/rpack.ts:285-294`).
  - A schema's re-release asks too (`commands.ts:1641-1646`), and `rdb_tools/README.md:197` says that `release` asks.
  - A schema's release never asks: the passphrase is the only check. `releaseSchemaVersion` (`commands.ts:1509-1546`) makes every release of a schema folder not yet released, 1.1.0 as well as 1.0.0, and never calls `confirm`. Only `--force` goes to the re-release. So this isn't just the first release, as FINDINGS 38 has it.
  - A catalog's release checks the key only after the question: it calls `signingLabel` as it unlocks (`:842`). Someone who doesn't hold the key answers `y`, and is then refused.
  - The catalog's preview is one line, `added 2 groups, added 2 params` (`formatReleaseConfirm`, `format_draft.ts:236-240`). It doesn't name the imports it locks or the key that signs.
- **Change:**
  - `releaseSchemaVersion` calls `signingLabel`, then `confirm` unless `yes`, then unlocks the key. It sets the preview's `lines`, as the re-release does (`format_draft.ts:264-266`): the draft as status prints it (`formatSchemaDraft`), then the key that signs. That's a first release's `CREATE SCHEMA` and a later one's `ALTER SCHEMA`.
  - A catalog's release calls `signingLabel` before `confirm` too. Someone who doesn't hold the key is refused before the question, in either kind of repository.
  - The bin asks `Release user-1.1.0? y/n`, and `n` aborts with nothing written. Without a terminal nothing is asked, as for a catalog.
  - The catalog's preview names its imports and the key that signs, after the count. Each version an import locks is listed with its tag (`origin.packs`), so an import of several versions shows each of them:

    ```
    added 2 groups, added 2 params
    imports $mb:chat 1.0.0 (4aea2a1a), $mb:user 1.0.0 (56c6f176)
    signed by $mb (#HDWj8sTV)
    ```

    A re-release's preview uses the same lines (`format_draft.ts:276`, `:286`).
- **Existing test:** `[RPACK13]` expects the confirm lines to be the status count alone (`release_tests.ts:371-372`, `:386`).
- **Docs:** `rdb_tools/README.md:197`, `release`: a schema's release asks too, after printing its draft. The catalog's preview names its imports and its key. In both, a key you don't hold is refused before the question.

**Tests:** `[RPACK56]`, `[RPACK57]`.

### 6. Outside hhs3-ts, after landing

- **mb-user's and mb-chat's schema repositories**, after step 4: run `rpack -C work/1.0.0 release --force` in each, with the memoblocks passphrase. Each should print `… is unchanged: the re-release is the same release`. There's nothing to publish or import again.
- **mb-registry**, after step 4: run `rpack index`. Then copy the index to wherever the registry is served from, if anywhere.
- **`Hyper/FINDINGS.md`**:
  - 31–34 and 36–41 are fixed, each with its commit. 38 says that every schema release asked nothing, not only the first.
  - A new entry for *Found in review*, open.
- **`notes/rpack-issues-from-the-mb-packs.md`** is deleted, since this plan replaces it.

## Tests

Each new test fails before its step, except the parts that say they pass today. The ids are the next free ones at `9fd6b24`.

- **`[RPACK51]` (step 1)**, in `composability_tests.ts` after `[RPACK50]`.
  - **Setup:** a schema repository under `dev` releases `hhs/thing` 1.0.0 and publishes it to a memory registry. Each catalog below imports `$dev:hhs/thing` 1.0.0 and runs one group on it. Its first release is produced with `standIns: true`, against a vault of stand-ins, as `[RPACK50]` does.
  - **A catalog under `dev`,** with stand-ins for `admin` and `dev`. This fails today with the message in step 1.
  - **The same catalog forking the import inline** to `$dev:app/thing`, with its group on the fork. This fails today with the fork line from step 1.
  - **A catalog under `other` that has `dev` among its publishers,** with stand-ins for `admin`, `other` and `dev`, as when its samples sign as `$dev`. This fails today the same way.
  - **The same catalog, with stand-ins for `admin` and `other` only.** This passes today, and must still pass.
  - In each, the release's group runs the imported schema, or its fork: the release carries its id.
- **`[RDB_TOOLS79]` (step 1)**, in `stage_tests.ts` after `[RDB_TOOLS78]`: step 1's repro through the `rpack` bin. `rpack stage` before the first release exits 0 and deploys `main`.
- **`[RDB_TOOLS80]` (step 2)**, in `rdb_tools/test/rpack_tests.ts`, through the bin:
  - in a repository `rpack init` made, whose `publishers.json` names the key `dev`, `rpack publish` prints `published $dev:thing 1.0.0 to …`;
  - at its root, `rpack status` names `work/1.0.0`. After `rpack new 1.1.0` it names both folders, and runs in neither;
  - `rpack init mb:user --key dev` is refused, and writes nothing.
- **`[RPACK52]` (step 2)**, in `release_tests.ts`:
  - `parseRpackConfig` refuses `"mb:user"`, `"$dev:thing3"` and `"#abc:thing3"` with the message that names the path. It refuses `"a b"`, `"mb:"` and `"a:b:c"` with the general one. It reads `"mb/chat"`.
  - `initProject` refuses `"mb:user"`, and a key label it can't take, and writes nothing.
- **`[RPACK53]` (step 2)**, in `diff_tests.ts`: `modelDifferences` says `group main differs in its schema` for two models whose group runs another schema, and `FILES media differs in its group` for two whose FILES binds another group.
- **`[RPACK54]` (step 3)**, in `publishers_tests.ts`:
  - **A `key` that names no key:** in a schema repository, `status` and `build` refuse with `signingLabel`'s message, before the source is read. A catalog repository refuses with the same message.
  - **A key named by `publishers.json` and not in the keystore:** `status` and `build` run, in either kind of repository.
  - **Another name for the repository's key:** the keystore calls the key `memoblocks`, and the repository calls it `mb`.
    - A schema source that writes `$memoblocks:user` is refused with the message that says to write `$mb:user` or `$me:user`.
    - A catalog source that writes `$memoblocks:chat` gets `$memoblocks is your name for the key this project calls $mb: write $mb`.
  - **A name of another key** keeps today's messages, in both kinds of repository. That includes `$bob`, a key in the developer's keystore that the project doesn't name.
- **`[RPACK55]` (step 4)**, in `release_tests.ts` after `[RPACK26]`, whose case it mirrors:
  - A schema's first release writes `CREATE SCHEMA $alice:hhs/notes VERSION '1.0.0'` to `build/update.sql` and `.released/update.sql`. A later release writes `ALTER SCHEMA $alice:hhs/notes VERSION '1.1.0'`.
  - A schema at `hhs/table` gets `ALTER SCHEMA $alice:hhs/table`, unquoted.
  - The test writes the old text, without the key, into a folder's `.released/update.sql`, as `[RPACK26]` writes its release from before HIP-21. That folder reads as changed since its release.
  - `releaseVersion` with `force` then comes out as the same release, by hash, and rewrites `.released/`.
- **`[RPACK32]` and `[RPACK33]` (step 4)** gain:
  - a catalog release that carries `$alice:hhs/user` and `$bob:hhs/user` lists both, each with its key, path and object, sorted. `listRegistry` shows them by name;
  - `HttpRegistry` refuses an index of format 3.
- **`[RPACK56]` (step 5)**, in `composability_tests.ts` after the import tests. The catalog source has `IMPORT SCHEMA $alice:hhs/comments VERSION '1.0.0';` but lacks its closing `);`.
  - `importSchema` of 1.0.0 leaves the source unchanged, byte for byte, and writes the lock and `imports/`. Its warning names the file and the version.
  - With the `);` back, status passes, with no `defined twice`.
- **`[RPACK57]` (step 5)**, in `composability_tests.ts`, beside the re-release's `confirm` test (`:961`):
  - **A schema's release** calls `confirm` with lines that hold its draft and the key that signs: 1.0.0's `CREATE SCHEMA`, and 1.1.0's `ALTER SCHEMA`.
    - `false` aborts, with no release file, no `.released/`, and `rpack.json` as it was.
    - `yes: true` asks nothing.
  - **A key the keystore doesn't hold** is refused before `confirm` is called, for a schema and for a catalog.
  - **A catalog's release with imports:** the preview names each import with its version and tag, an import of two versions with both, and the key that signs.
- **Existing tests updated:**
  - `source_tests.ts:94`, in step 3: the unknown key's message;
  - `[RDB_TOOLS72]`, in step 4: format 4;
  - `[RPACK13]`, in step 5: the confirm lines after the count.

## Verification

1. **After each step:**
   - `npm run build --workspace=modules/rpack`, since rdb_tools loads rpack from `dist`;
   - in `modules/rpack`, `npx tsc -p tsconfig.json --noEmit` and `npx tsc -p tsconfig.test.json --noEmit`;
   - then rpack's and rdb_tools' suites.
2. **After step 1:**
   - The repro stages.
   - Copy `mb-chat/packs/catalog` and take its release out: delete `releases/chat_server-1.0.0-9e4254d5.rpack`, `work/1.0.0/.released/` and `rpack.json`'s `released`. With an empty throwaway keystore, `rpack -C work/1.0.0 stage` deploys `chat` and `user`, and loads `test-data.sql` as staging the released folder does.
3. **After step 4, on copies:**
   - mb-user's and mb-chat's schema folders say `changed since release`.
   - `rpack release --force` says each is unchanged, and the release files are the same, byte for byte. Status is then clean.
   - `rpack index` on a copy of mb-registry writes format 4.
   - In mb-chat's catalog repository, `rpack list '$mb:chat_server'` with `--registry` set to that copy shows `schemas: $mb:chat, $mb:user`.
4. **After step 5**, on a copy of a catalog repository, run `rpack import` against the case in `[RPACK56]`. There is no second `IMPORT SCHEMA`, and the warning is printed.

## Stop and report

Stop, without patching around it, if any of these turns up:

- **After step 1, a trial run and a real release disagree** for a catalog that imports a schema of its own key: the trial run still fails, or a release fails that its trial run passed. The case in *Found in review* is known, and doesn't count.
- **In step 6, a schema's re-release comes out as a new release, by hash.** That shouldn't happen, since the signed create doesn't hold `update.sql`'s text.
  - If it does, `chat_server` and mb-chat would need new releases too.
  - Stop before publishing anything, and consider having `makesSchemaRelease` accept the text without the key instead.
- **A test outside those this plan names relied on what changes:**
  - a schema's update.sql without its key;
  - the index listing paths;
  - `rpack import` writing into a source that doesn't parse;
  - a schema release not asking, or a catalog's asking before it checks the key.

## As implemented

Steps 1 to 5 landed on `9fd6b24` as planned, but in one commit, not one each. After each step, rpack was built and type-checked, and both suites were run.

| After step | rpack | rdb_tools |
|---|---|---|
| 1 | 51 of 51 | 89 of 89 |
| 2 | 53 of 53 | 90 of 90 |
| 3 | 54 of 54 | 90 of 90 |
| 4 | 55 of 55 | 90 of 90 |
| 5 | 57 of 57 | 90 of 90 |

Steps 3 and 4 each stopped first at an existing test that expected the old behaviour (below). Once it was updated, that step's rpack suite was run again on the step alone, from a snapshot of its files. With step 1's line put back, `[RPACK51]` fails with FINDINGS 31's message.

**More existing tests than the plan named.** The plan named `source_tests.ts:94`, `[RDB_TOOLS72]` and `[RPACK13]`. Four more asserted what changes:
- **`[RDB_TOOLS62]` (step 2):** at the root of a repository with one folder it expected `cd work/<version>`. It now expects `cd work/1.0.0, or pass -C work/1.0.0`.
- **`[RPACK41]` (step 3):** it tested FINDINGS 37's dead end, `$bobby is not one of this project's publishers: rpack publisher add bobby`. It now expects `$bobby is your name for the key this project calls $robert: write $robert`, and still that `publisher add bobby` is refused.
- **`[RPACK44]` (step 4):** `rpack list` of a catalog shows `schemas: $alice:acme/deep/things`.
- **`[RPACK32]` (step 4):** its own checks of the format moved by one. Format 3 is now the earlier format, 5 is another, and the indexes with no packages are format 4.

**Where it differs from the plan:**
- **Step 2b:** init's messages are worded for the command line: `'mb:user' is not a path: rpack init takes the path alone, 'user', and the key with --key`, and `'a b' is not a path, such as 'chat' or 'mb/chat'`. One function, `invalidRepositoryName`, words both these and rpack.json's.
- **Step 2c:** rpack exports `listFolders` for the bin.
- **Step 3:** a catalog whose key `publishers.json` names, and the keystore doesn't hold, gets past the new check.
  - It then stops where it did before: `the catalog writes the public key of $carol, which is not known here`. A catalog's build needs its author's public key, which the keystore or an import gives.
  - So "status and build run" holds for a schema repository. `[RPACK54]` checks both kinds.
- **Step 4b:** rpack exports the index entry's type, `RegistryIndexSchema`.
- **Step 5b:** `signedBy` in `format_draft.ts` writes the key's line for both kinds of release. An import of several versions joins them with ` + `.
- **Test placement:** `[RPACK56]` and `[RPACK57]` are after `[RPACK51]` in `composability_tests.ts`.
- **mb-registry's README:** it gave the index's format, and says format 4 now.

**Verification:**
- **Step 1:** the repro stages and deploys `main`. The `chat_server` copy deploys `chat` and `user` and loads `test-data.sql`.
- **Step 4, on copies:**
  - mb-user's and mb-chat's schema folders say `changed since release`, and `build` names `rpack release --force`.
  - `rpack index` on a copy of mb-registry writes format 4.
  - `rpack list '$mb:chat_server'` in mb-chat's catalog repository shows `schemas: $mb:chat, $mb:user`.
  - The re-release itself needs the passphrase. `[RPACK55]` and a scratch repository show that it makes the same release. So does `createOf`, which signs the path alone.
- **Step 5:** `[RPACK56]` covers the import case.
- **The bin:** rdb_tools' `dist` was rebuilt, so the `rpack` on the PATH has all of it.
- **Other modules:** the rhost modules use only rpack's release-file functions, which didn't change, so their suites weren't run.

**Step 6:**
- **Done:**
  - mb-registry's `index.json` was written again, in format 4.
  - FINDINGS 31–34 and 36–41 are marked fixed, each with its step. 38 says that no schema release asked, at any version. 43 is *Found in review*.
  - The note is deleted.
- **Left:**
  - `rpack -C work/1.0.0 release --force` in `mb-user/packs/schema` and `mb-chat/packs/schema`, with the memoblocks passphrase. Each should say it is unchanged.
  - The copy of mb-registry served at `memoblocks.org/registry/` still has a format-3 `index.json`. Until it is replaced with the new one, the new tools refuse it over HTTP.
  - FINDINGS' entries name their step, not yet the commit.

## Decisions

Proposed, for review:

1. **Where step 1's fix goes:** in `KeyDirectory.labels()`, beside `9fd6b24`'s `standingIn()`, and not in `Released.base` or the check after signing. The directory is the one place that knows a trial run's stand-ins, and every name made in the run goes through it.
2. **Released schema folders after step 4:** re-release them once, which makes the same releases. The alternative is to have `makesSchemaRelease` accept the text without the key. hhs3 is unreleased, and the only such folders are mb-user's and mb-chat's.
3. **The registry index:** a new format, 4, rather than new fields under 3. An older reader then says the format is unknown, rather than that the index is malformed. Only mb-registry has to be indexed again.
4. **An import into a source that doesn't parse:** leave the source alone and warn, rather than look for the `IMPORT SCHEMA` line in text that doesn't parse. The import still succeeds, since the lock and `imports/` are written.
5. **A schema release's preview** is the draft as status prints it: a first release's whole `CREATE SCHEMA`, a later one's `ALTER SCHEMA`.
   - A schema has no count to show.
   - It's also what the re-release preview shows for the releases it rebuilds.
6. **The catalog's preview** gains its imports and its key. This part of step 5 can be dropped without touching the rest.
7. **The refusal at a repository's root** names the folders and never picks one, even when there is only one. Otherwise, adding a second folder would change what the same command does.
8. **The key is checked before the question**, for a catalog's release as well as a schema's, so `y` is never the answer to a release that can't be signed.

## Considered and not taken

- **For step 1, no stand-in for the repository's key when the catalog imports a schema that key signed.** A first release would then need the key's passphrase to stage, which is what the stand-ins avoid.
- **For step 1, comparing models by key id in the check after signing.** Models are keyed by name text throughout rpack. Naming the key consistently is the smaller change, and it also fixes what reports show in a trial run.
- **For step 2c, running in the only version folder.** See decision 7.

## Found in review: an imported fork signed by the catalog's own key

Take a catalog that imports a fork its own key published as a package, without importing what the fork is on. It can't be released. This plan doesn't fix it.

- **The case:**
  - `mb` releases `comms/chat` 1.2.2.
  - `sb`'s schema repository releases a fork of it as `$sb:comms/chat` 1.2.3, and publishes it.
  - A catalog under `sb` imports `$sb:comms/chat` 1.2.3, and not `$mb:comms/chat`, and runs a group on it.
- **The release fails:** `the release doesn't describe target-catalog.sql (a bug in rpack): schema $mb:comms/chat is only on the first side`.
- **Why:**
  - `Released.base` takes a fork whose author is the catalog's for one the catalog made (`released.ts:280`), and adds what it's on to the model as a name of the catalog's.
  - The draft, from a source that imports only the fork, doesn't have that name.
  - The signer alone can't tell a fork the catalog made from one its key published as a package.
- **With step 1:**
  - Today `rpack stage` fails on this case with step 1's message.
  - With step 1, the trial run passes. Its catalog is signed by a stand-in, so the fork isn't taken for the catalog's own.
  - So after step 1, `stage` passes a catalog that `release` then refuses. Before it, both fail.
- **Confirmed** at `9fd6b24` with the CLI, in a throwaway home: the release and the stage as above, and the stage with step 1 patched in.
- **The packs don't hit it:** `chat_server` imports no fork. `[RPACK46]`, which imports a published fork, has its catalog under another key than the fork's.
- **It needs its own plan.** A release has to tell the two kinds of fork apart by something other than the signer, for example by whether the fork's entry came in through the catalog's imports.

## Not in this plan

- **FINDINGS 35**, files from before HIP-34–38 that aren't recognized as such: won't fix, as decided there.
- **FINDINGS 42**, mb-chat naming its release file by its tag: that's on mb-chat's side.
- **The bug in *Found in review*.**
- **A catalog whose key nobody names still stages its first release**, on stand-ins. A trial run doesn't need the key. From step 3, `status` and `build` refuse it in either kind of repository.
- **`rpack log`** doesn't check `rpack.json`'s key.
- **A fork in a catalog release** is listed in the index under the schema it forks, as now. The index reads a release file without resolving schemas.

## Review

An independent review on 2026-12-12 checked the plan against the code. Every point was checked again before it went in.

**Folded in:**
- **Existing tests:** three assert what a step changes. They are `source_tests.ts:94` (step 3), `[RDB_TOOLS72]` (step 4) and `[RPACK13]` (step 5), which the review called `[RPACK16]`.
- **Step 1:**
  - `labels().publicKey` needs no stand-in step.
  - An inline fork of an imported schema is a case of `[RPACK51]`. It was run: the trial run fails today, passes with step 1, and its release works.
- **Step 2b:**
  - The name and the key's label are checked before anything is written, and the bin checks the name before choosing a key.
  - The suggestion after `:` is given only when that part is a path.
- **Step 3:**
  - The key check is `keys.get`, not `held`.
  - `checkNames` finds the repository's name for a key among the repository's own names only.
  - `setSchemaBase` is the other caller of `readSchemaSource`.
- **Step 4:**
  - No `renderIdent` on a name with a key.
  - `draftForkRelease` sets the key.
  - The index's entries are sorted, and `rpack list` adds `#<object>` where two of them share a name.
  - `createOf` signs the path alone, which backs decision 2.
- **Step 5:**
  - Every schema release asks, not only the first.
  - The key is checked before the question, in both kinds of repository.
  - Imports of several versions are listed per version.
  - `IMPLEMENTATION.md`'s line on import gets a clause.
- **The fork case in *Stop and report*.** The review read `released.ts:280` right: the case it describes fails as a release, not as a trial run. Running it confirmed that, and it is now *Found in review*.

**Corrected:** the review gave the wrong reason for dropping `renderIdent`. It said `renderIdent` would quote `$mb:user` whole, but `renderIdent` splits on `.` and `/` and quotes only a segment that is a keyword. The reason to drop it is that a quoted segment after a key, `$mb:hhs/"table"`, doesn't lex.
