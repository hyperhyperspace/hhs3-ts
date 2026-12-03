// A map that keeps its `limit` most recently used entries. Getting or setting
// a key makes it the most recent one, and setting a new key in a full map
// drops the least recently used entry. `has` and `size` do not count as use.

class LruMap<K, V> {

    // In order of use, least recent first.
    private inner: Map<K, V>;

    readonly limit: number;

    constructor(limit: number) {
        if (!Number.isInteger(limit) || limit < 1) {
            throw new Error('LruMap needs a limit of 1 or more, got ' + limit);
        }

        this.inner = new Map();
        this.limit = limit;
    }

    get size(): number {
        return this.inner.size;
    }

    has(key: K): boolean {
        return this.inner.has(key);
    }

    get(key: K): V | undefined {
        const value = this.inner.get(key);

        if (value === undefined && !this.inner.has(key)) {
            return undefined;
        }

        this.inner.delete(key);
        this.inner.set(key, value as V);

        return value;
    }

    set(key: K, value: V): void {
        if (this.inner.has(key)) {
            this.inner.delete(key);
        } else if (this.inner.size >= this.limit) {
            this.inner.delete(this.inner.keys().next().value as K);
        }

        this.inner.set(key, value);
    }
}

export { LruMap };
