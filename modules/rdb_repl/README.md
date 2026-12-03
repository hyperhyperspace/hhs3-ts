# rdb_repl

The portable part of the [Rdb](../rdb) REPL: a session on top of [rdb_runtime](../rdb_runtime)'s, the backslash meta-commands (`\dt`, `\catalog`, `\dump`, `\delta`, `\project`, `\sync`, …), and the formatting of results as tables, JSON or vertical records.

It has no terminal or Node code of its own, so the same commands and output serve the `rdb` command in [rdb_tools](../rdb_tools), which documents them, and the [browser REPL](https://www.hyperhyperspace.org/db-demo/).
