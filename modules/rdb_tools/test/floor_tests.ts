import { resolve } from "node:path";

import { assertEquals } from "@hyper-hyper-space/hhs3_util/dist/test.js";

import { runBin } from "./run_bin.js";

// Run with this, a bin sees a Node whose Node-API is too old for better-sqlite3 13.
const OLD_NODE = ['--import', resolve(process.cwd(), 'test', 'old_node_api.mjs')];

export const floorTests = [
    {
        name: '[RDB_TOOLS71] on a Node too old for better-sqlite3 13, each tool says which Node it needs and exits 1',
        invoke: async () => {
            for (const bin of ['rdb', 'rpack', 'rhost', 'rkeys'] as const) {
                const run = await runBin(bin, ['--help'], undefined, undefined, OLD_NODE);
                assertEquals(run.code, 1, `${bin} exits 1 (${run.stdout}${run.stderr})`);
                assertEquals(run.stderr,
                    `${bin}: needs Node.js 22.14.0 or later (23.6.0 or later on Node 23); this is Node.js ${process.version}\n`,
                    `${bin} says what it needs`);
                assertEquals(run.stdout, '', `${bin} prints nothing else`);
            }

            const here = await runBin('rdb', ['--help']);
            assertEquals(here.code, 0, `on this Node, rdb --help runs (${here.stdout}${here.stderr})`);
        },
    },
];
