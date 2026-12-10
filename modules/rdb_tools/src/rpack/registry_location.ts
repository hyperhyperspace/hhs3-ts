// Where a registry is: a folder on disk, or a URL it is served at. rpack and
// rhost read from either. Publishing and indexing write, so they take a
// folder only.

import { homedir } from "node:os";
import { join, resolve } from "node:path";

import { HttpRegistry, type RegistryFetch, type RegistryReader } from "@hhs3/rpack";

import { NodeProject } from "./node_project.js";

const REGISTRY_ENV = 'HHS_REGISTRY';

// How long a request may take, so a server that stops answering doesn't hang
// the command.
const FETCH_TIMEOUT_MS = 30_000;

// `from` is what named the registry, for messages: --registry, $HHS_REGISTRY
// or rpack.json. The default registry has none.
export type RegistryLocation =
    | { kind: 'dir'; dir: string; from?: string }
    // Ends with '/'.
    | { kind: 'url'; url: string; from: string };

export function defaultRegistryDir(): string {
    return join(homedir(), '.hhs', 'registry');
}

// Text that starts with http:// or https:// is a URL. Anything else is a
// path, relative to `base`.
function locationOf(text: string, base: string, from: string): RegistryLocation {
    if (!/^https?:\/\//i.test(text)) return { kind: 'dir', dir: resolve(base, text), from };
    let url: URL;
    try {
        url = new URL(text);
    } catch {
        throw new Error(`${from}: '${text}' is not a URL`);
    }
    if (url.search !== '' || url.hash !== '') {
        throw new Error(`${from}: a registry's URL is the folder it is served at, with no '?' or '#': ${text}`);
    }
    return { kind: 'url', url: url.href.endsWith('/') ? url.href : `${url.href}/`, from };
}

// The registry a command uses: --registry, then $HHS_REGISTRY, then `registry`
// in the repository's rpack.json (a path there is relative to the repository),
// then ~/.hhs/registry. rhost has no repository, so it passes no `config`.
export function resolveRegistryLocation(
    flag: string | undefined,
    config?: { root: string; registry: string | undefined },
): RegistryLocation {
    if (flag !== undefined) return locationOf(flag, process.cwd(), '--registry');
    const env = process.env[REGISTRY_ENV];
    if (env !== undefined && env !== '') return locationOf(env, process.cwd(), `$${REGISTRY_ENV}`);
    if (config?.registry !== undefined) return locationOf(config.registry, config.root, 'rpack.json');
    return { kind: 'dir', dir: defaultRegistryDir() };
}

function isThisMachine(hostname: string): boolean {
    return hostname === 'localhost' || hostname.endsWith('.localhost') || hostname === '[::1]' || /^127(\.\d{1,3}){3}$/.test(hostname);
}

const timedFetch: RegistryFetch = async (url) => {
    try {
        return await fetch(url, { signal: AbortSignal.timeout(FETCH_TIMEOUT_MS) });
    } catch (err) {
        if (err instanceof Error && err.name === 'TimeoutError') {
            throw new Error(`no answer in ${FETCH_TIMEOUT_MS / 1000} seconds`);
        }
        throw err;
    }
};

// What a command reads `location` through. `warn` gets a line when the URL is
// plain http to another machine: the files are verified whoever serves them,
// but which release a name means is the registry's word.
export function registryReader(location: RegistryLocation, warn: (line: string) => void): RegistryReader {
    if (location.kind === 'dir') return new NodeProject(location.dir);
    const url = new URL(location.url);
    if (url.protocol === 'http:' && !isThisMachine(url.hostname)) {
        warn(`Warning: ${location.url} is not encrypted, so anything on the way can answer in the registry's place. Use https.`);
    }
    return new HttpRegistry(location.url, { fetch: timedFetch });
}

// The folder of `location`, for a command that writes into the registry.
export function registryFolder(location: RegistryLocation, command: string): string {
    if (location.kind === 'dir') return location.dir;
    throw new Error(`${command} writes into a folder, and ${location.from} is a URL (${location.url}): pass --registry <dir>`);
}
