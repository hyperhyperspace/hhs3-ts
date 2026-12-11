// A registry read over HTTP: a base URL with the registry's index.json and
// its release files under it, laid out as in a directory registry. Reading
// only: publishing goes into a directory. It is a RegistryReader, so what
// imports a schema or resolves a catalog from a folder reads it the same way.
//
// Nothing here imports from node, so it runs in a browser too. Requests are
// plain GETs with no headers of their own, which a browser sends to another
// origin without a preflight.

import { compareSemver } from "@hhs3/rdb";

import { isSchemaReleaseFile, parseAnyReleaseFile, releaseTag, type AnyReleaseFile } from "./format.js";
import type { RegistryReader, RpackKind } from "./project.js";
import {
    REGISTRY_INDEX_FILE, parseRegistryIndex,
    type RegistryIndex, type RegistryIndexPackage, type RegistryIndexRelease, type RegistryName,
} from "./registry.js";

// The part of fetch this uses, so a test can stand in for it.
export type RegistryFetch = (url: string) => Promise<{
    ok: boolean;
    status: number;
    statusText: string;
    text(): Promise<string>;
}>;

export type HttpRegistryOptions = {
    // Instead of the global fetch.
    fetch?: RegistryFetch;
};

// A release as the registry gave it. The file's manifest has been checked
// against the index. Its content has not been verified: installing it, or
// verifyRelease, does that.
export type FetchedRelease = {
    name: string;
    kind: RpackKind;
    entry: RegistryIndexRelease;
    fileName: string;
    text: string;
    file: AnyReleaseFile;
};

// Why a fetch gave no response. Node says only 'fetch failed' and keeps the
// reason in the error's cause: a message (an unknown host), or only a code
// (ECONNREFUSED, when every address of the host refused).
function fetchFailure(err: unknown): string {
    const message = err instanceof Error ? err.message : String(err);
    const cause = err instanceof Error ? (err as { cause?: unknown }).cause : undefined;
    let reason = '';
    if (typeof cause === 'string') reason = cause;
    else if (cause instanceof Error) {
        const code = (cause as { code?: unknown }).code;
        reason = cause.message !== '' ? cause.message : typeof code === 'string' ? code : '';
    }
    return reason !== '' && reason !== message ? `${message} (${reason})` : message;
}

export class HttpRegistry implements RegistryReader {
    // Ends with '/'.
    readonly baseUrl: string;
    private readonly fetchFn: RegistryFetch;
    private loading: Promise<RegistryIndex> | undefined;

    constructor(baseUrl: string, options: HttpRegistryOptions = {}) {
        this.baseUrl = baseUrl.endsWith('/') ? baseUrl : `${baseUrl}/`;
        const fetchFn = options.fetch ?? (globalThis as { fetch?: RegistryFetch }).fetch?.bind(globalThis);
        if (fetchFn === undefined) throw new Error('HttpRegistry needs fetch: this runtime has none, and none was given');
        this.fetchFn = fetchFn;
    }

    urlOf(path: string): string {
        return this.baseUrl + path.split('/').map(encodeURIComponent).join('/');
    }

    // A file's text, or undefined when the server says it isn't there (404).
    // Any other failure throws, naming the URL.
    async read(path: string): Promise<string | undefined> {
        const url = this.urlOf(path);
        let res: Awaited<ReturnType<RegistryFetch>>;
        try {
            res = await this.fetchFn(url);
        } catch (err) {
            throw new Error(`${url}: ${fetchFailure(err)}`);
        }
        if (res.status === 404) return undefined;
        if (!res.ok) throw new Error(`${url}: ${res.status} ${res.statusText}`.trimEnd());
        return res.text();
    }

    // The registry's index, fetched once. A failed fetch is not kept, so the
    // next call tries again.
    index(): Promise<RegistryIndex> {
        if (this.loading === undefined) {
            const loading = this.fetchIndex();
            this.loading = loading;
            loading.catch(() => {
                if (this.loading === loading) this.loading = undefined;
            });
        }
        return this.loading;
    }

    // Forgets the index, so the next call fetches it again.
    refresh(): void {
        this.loading = undefined;
    }

    private async fetchIndex(): Promise<RegistryIndex> {
        const url = this.urlOf(REGISTRY_INDEX_FILE);
        const text = await this.read(REGISTRY_INDEX_FILE);
        if (text === undefined) throw new Error(`${url}: there is no registry index here`);
        try {
            return parseRegistryIndex(text);
        } catch (err) {
            throw new Error(`${url}: ${err instanceof Error ? err.message : String(err)}`);
        }
    }

    // The names in a folder, as the index has them: a static host can't list
    // one. '' is the registry itself.
    async list(dir: string): Promise<string[]> {
        const index = await this.index();
        const prefix = dir === '' ? '' : `${dir}/`;
        const names = new Set<string>(dir === '' ? [REGISTRY_INDEX_FILE] : []);
        for (const pkg of index.packages) {
            for (const release of pkg.releases) {
                if (release.file.startsWith(prefix)) names.add(release.file.slice(prefix.length).split('/')[0]);
            }
        }
        return [...names].sort();
    }

    // The index entry of a release of the package a name refers to. `version`
    // is a version, or a version and the start of a tag (1.0.0-6e43) when
    // several releases share it; without it, the highest version.
    async resolve(name: RegistryName, version?: string): Promise<{ name: string; pkg: RegistryIndexPackage; entry: RegistryIndexRelease }> {
        const index = await this.index();
        const found = index.packages.filter((pkg) => pkg.key === name.key && pkg.name === name.path && pkg.releases.length > 0
            && (name.object === undefined || pkg.object.startsWith(name.object)));
        if (found.length === 0) throw new Error(`'${name.text}' is not in the registry`);
        if (found.length > 1) {
            throw new Error(`'${name.text}' names ${found.length} packages in the registry: ${found.map((pkg) => `#${pkg.object.slice(0, 8)}`).join(', ')}; `
                + `add the start of an id, as in ${name.text}#${found[0]!.object.slice(0, 8)}`);
        }
        const pkg = found[0]!;

        let matches: RegistryIndexRelease[];
        let wanted: string;
        if (version === undefined) {
            const highest = [...pkg.releases].sort((a, b) => compareSemver(a.version, b.version)).pop()!;
            matches = pkg.releases.filter((r) => r.version === highest.version);
            wanted = highest.version;
        } else {
            matches = pkg.releases.filter((r) => r.version === version);
            wanted = version;
            const dash = version.lastIndexOf('-');
            if (matches.length === 0 && dash !== -1) {
                const tag = version.slice(dash + 1);
                matches = pkg.releases.filter((r) => r.version === version.slice(0, dash) && tag !== '' && releaseTag(r.release).startsWith(tag));
            }
            if (matches.length === 0) throw new Error(`the registry has no ${name.text} ${version}`);
        }
        if (matches.length > 1) {
            throw new Error(`several releases of '${name.text}' have version ${wanted}: ${matches.map((r) => `${r.version}-${releaseTag(r.release)}`).join(', ')}; add the tag`);
        }
        return { name: name.text, pkg, entry: matches[0]! };
    }

    // Fetches a release and checks that the file is the one the index names:
    // the same package, kind, version and release hash.
    async readRelease(name: RegistryName, version?: string): Promise<FetchedRelease> {
        const { pkg, entry } = await this.resolve(name, version);
        const text = await this.read(entry.file);
        if (text === undefined) throw new Error(`${this.urlOf(entry.file)}: the index lists ${name.text} ${entry.version}, but its file is missing`);
        let file: AnyReleaseFile;
        try {
            file = parseAnyReleaseFile(text);
        } catch (err) {
            throw new Error(`${this.urlOf(entry.file)}: ${err instanceof Error ? err.message : String(err)}`);
        }
        const m = file.manifest;
        const kind: RpackKind = isSchemaReleaseFile(file) ? 'schema' : 'catalog';
        if (m.name !== name.path || m.version !== entry.version || m.release !== entry.release || kind !== pkg.kind) {
            throw new Error(`${this.urlOf(entry.file)}: the file holds ${kind} ${m.name} ${m.version} (#${releaseTag(m.release)}), `
                + `not the ${pkg.kind} ${name.text} ${entry.version} (#${releaseTag(entry.release)}) the index lists`);
        }
        return { name: name.text, kind, entry, fileName: entry.file.slice(entry.file.lastIndexOf('/') + 1), text, file };
    }
}
