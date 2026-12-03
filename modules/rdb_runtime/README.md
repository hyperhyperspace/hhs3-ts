# rdb_runtime

The browser-safe runtime for [Rdb](../rdb): it opens a workspace of Rdb roots over a DAG backend, keeps a session (the current database and group, the author, aliases, keys), and runs [C-SQL](../rdb_lang) in it. Keys come from a key vault the caller provides; the runtime also has what the Node and browser keystores share: sealing a key pair with a passphrase, and the keystore file that moves keys between keystores.

It has no Node-only dependencies, so the same runtime serves the `rdb` command ([rdb_tools](../rdb_tools)), the [browser REPL](https://www.hyperhyperspace.org/db-demo/), [rpack](../rpack) and the hosts of [rhost](../rhost).

The entry point is `RdbRuntime`: `RdbRuntime.open(options)` opens a workspace over a backend, `RdbRuntime.openMemory()` opens one in memory, and `execute(text)` runs a C-SQL script.
