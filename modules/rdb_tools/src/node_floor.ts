// The oldest Node these tools run on. better-sqlite3 13 is built for Node-API
// 10, which Node has from 22.14.0 and 23.6.0, and on an older Node it crashes
// instead of failing (WiseLibs/better-sqlite3#1514). The engines field in
// package.json only warns at install time, so every bin imports this module
// first: it runs before any better-sqlite3 code does, and exits with a message.

import { basename } from "node:path";

const NODE_API_FLOOR = 10;

if (Number(process.versions.napi ?? 0) < NODE_API_FLOOR) {
    const tool = basename(process.argv[1] ?? 'rdb').replace(/\.(js|ts)$/, '');
    process.stderr.write(`${tool}: needs Node.js 22.14.0 or later (23.6.0 or later on Node 23); this is Node.js ${process.version}\n`);
    process.exit(1);
}
