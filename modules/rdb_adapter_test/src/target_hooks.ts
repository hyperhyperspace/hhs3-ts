// Hooks around a target, for the suites. A hooked target passes every method
// through to the target it wraps, so a method a later change adds needs no
// wrapper of its own, and runs a hook first for the methods named.
//
// A hook can make a local write in the middle of a cycle (`beforeApply`,
// `beforeSettle`), or throw to stand for a crash at that point
// (`crashBefore`). The same works for any object the orchestrator calls, such
// as a group, so a hook can also make one append throw.

import type { ReactiveChangeTarget, TargetCommitListener } from "@hyper-hyper-space/hhs3_rdb_adapter";

export type Hook = (...args: unknown[]) => void | Promise<void>;

export type MethodHooks = { [method: string]: Hook | undefined };

// Wraps `inner` so that each method named in `hooks` runs its hook first, and
// each named `after:<method>` runs its hook after the call, before the caller
// gets what it returned. A hook run first that throws makes the call throw
// without reaching `inner`.
export function hooked<T extends object>(inner: T, hooks: MethodHooks): T {
    return new Proxy(inner, {
        get(obj, prop, receiver) {
            const value = Reflect.get(obj, prop, receiver);
            if (typeof value !== 'function') return value;
            const before = typeof prop === 'string' ? hooks[prop] : undefined;
            const after = typeof prop === 'string' ? hooks[`after:${prop}`] : undefined;
            if (before === undefined && after === undefined) return value.bind(obj);
            return async (...args: unknown[]) => {
                if (before !== undefined) await before(...args);
                const result = await value.apply(obj, args);
                if (after !== undefined) await after(...args);
                return result;
            };
        },
    });
}

// A target whose commit events can be cut off, as a client process's are
// while its connection to the host is down: `disconnect()` drops every commit
// its listeners would hear, and `reconnect()` lets them through again and
// sends them the reconnect that a client's watch of the host's commits starts
// with. The target itself commits as before.
export function gatedCommits<T extends ReactiveChangeTarget>(inner: T): { target: T; disconnect(): void; reconnect(): void } {
    let connected = true;
    const wrappers = new Map<TargetCommitListener, TargetCommitListener>();
    const target = new Proxy(inner, {
        get(obj, prop, receiver) {
            if (prop === 'addCommitListener') {
                return (listener: TargetCommitListener) => {
                    const wrapper: TargetCommitListener = (commit) => { if (connected) listener(commit); };
                    wrappers.set(listener, wrapper);
                    obj.addCommitListener(wrapper);
                };
            }
            if (prop === 'removeCommitListener') {
                return (listener: TargetCommitListener) => {
                    const wrapper = wrappers.get(listener);
                    if (wrapper === undefined) return;
                    wrappers.delete(listener);
                    obj.removeCommitListener(wrapper);
                };
            }
            const value = Reflect.get(obj, prop, receiver);
            return typeof value === 'function' ? (value as (...args: unknown[]) => unknown).bind(obj) : value;
        },
    });
    return {
        target,
        disconnect: () => { connected = false; },
        reconnect: () => {
            connected = true;
            inner.notifyExternalCommit({ source: 'reconnect' });
        },
    };
}

// Runs `fn` before each `apply` of the target: a change captured while a
// projection pass computes its delta.
export function beforeApply<T extends object>(inner: T, fn: Hook): T {
    return hooked(inner, { apply: fn });
}

// Runs `fn` before each `commitIngest` of the target: a change captured after
// ingestion and before its settle.
export function beforeSettle<T extends object>(inner: T, fn: Hook): T {
    return hooked(inner, { commitIngest: fn });
}

// The error a simulated crash throws.
export class SimulatedCrash extends Error {
    constructor(where: string) {
        super(`simulated crash before ${where}`);
        this.name = 'SimulatedCrash';
    }
}

// A hook that throws a SimulatedCrash on the `nth` call (1-based) of the
// method it is installed on, and lets every other call through. `calls()`
// tells how many calls it has seen.
export function throwOnCall(method: string, nth: number): Hook & { calls(): number } {
    let seen = 0;
    const hook = (async () => {
        seen += 1;
        if (seen === nth) throw new SimulatedCrash(`${method} call ${nth}`);
    }) as Hook & { calls(): number };
    hook.calls = () => seen;
    return hook;
}

// Wraps `inner` so that the `nth` call of `method` throws a SimulatedCrash.
export function crashBefore<T extends object>(inner: T, method: string, nth = 1): T {
    return hooked(inner, { [method]: throwOnCall(method, nth) });
}
