// The host's folders for `\project files`, on Node. Paths resolve against `cwd`.

import { resolve } from "node:path";

import { NodeDirectory } from "@hhs3/rdb_files_node";
import type { FilesDirectoryFactory } from "@hhs3/rdb_repl";

export function nodeFilesDirectories(cwd: string = process.cwd()): FilesDirectoryFactory {
    return ({ path }) => NodeDirectory.open(resolve(cwd, path));
}
