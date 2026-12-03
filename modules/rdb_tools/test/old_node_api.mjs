// Preload for the Node floor test: makes the process report Node-API 9, as
// Node 22.13 and earlier do. better-sqlite3 13 needs version 10.
Object.defineProperty(process.versions, 'napi', { value: '9' });
