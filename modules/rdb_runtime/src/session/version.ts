import type { B64Hash } from "@hhs3/crypto";
import { Version, version } from "@hhs3/mvt";
import type { HashScope, VersionMember, VersionScope } from "@hhs3/rdb_lang";

import type { RdbSession } from "./session.js";

export async function resolveVersionRef(
    session: RdbSession,
    text: string,
    objectId: B64Hash,
): Promise<Version> {
    const trimmed = text.trim();
    if (trimmed.toLowerCase() === 'latest') {
        return frontierForObjectId(session, objectId);
    }
    if (trimmed.startsWith('#')) {
        const hash = await session.workspace.roots.resolveHash(
            { kind: 'hash', prefix: trimmed.slice(1), span: { start: 0, end: trimmed.length, line: 1, column: 1 } },
            { kind: 'object', objectId },
        );
        return version(hash);
    }
    const hash = session.aliases.get('version', trimmed);
    if (hash === undefined) throw new Error(`Unknown version ref '${trimmed}'`);
    await assertHashInScopedDag(session, hash, { kind: 'object', objectId });
    return version(hash);
}

export async function resolveVersionMember(
    session: RdbSession,
    member: VersionMember,
    hashScope: HashScope,
): Promise<B64Hash> {
    if (member.kind === 'hash') {
        return session.workspace.roots.resolveHash(member, hashScope);
    }
    const hash = session.aliases.get('version', member.text);
    if (hash === undefined) throw new Error(`Unknown version alias '${member.text}'`);
    await assertHashInScopedDag(session, hash, hashScope);
    return hash;
}

export async function assertHashInScopedDag(
    session: RdbSession,
    hash: B64Hash,
    hashScope: HashScope,
): Promise<void> {
    const candidates = await session.workspace.roots.hashCandidates(hashScope);
    if (!candidates.includes(hash)) {
        throw new Error(`Version alias hash '${hash}' is not in this object's history`);
    }
}

// LATEST in a scope. For a schema referred to by name, it is the latest of that
// name: the schema's frontier also holds the entries of every other key's fork.
export async function frontierForScope(scope: VersionScope): Promise<Version> {
    if (scope.kind === 'schema' && scope.schema !== undefined && scope.line !== undefined) {
        return (await scope.schema.getLineVersion(scope.line)) ?? version();
    }
    const object = scope.kind === 'schema'
        ? scope.schema
        : scope.kind === 'group'
            ? scope.group
            : scope.kind === 'table'
                ? scope.table
                : scope.object;
    if (object === undefined) return version();
    return (await object.getScopedDag()).getFrontier();
}

export function hashScopeForVersionScope(scope: VersionScope): HashScope {
    if (scope.kind === 'schema') return { kind: 'object', objectId: scope.id };
    if (scope.kind === 'group') return { kind: 'object', objectId: scope.id };
    if (scope.kind === 'table') return { kind: 'object', objectId: scope.groupId };
    return { kind: 'object', objectId: scope.id };
}

async function frontierForObjectId(session: RdbSession, objectId: B64Hash): Promise<Version> {
    const root = session.workspace.roots.get(objectId);
    const object = root?.object;
    if (object === undefined) throw new Error(`Object '${objectId}' is not loaded`);
    return (await object.getScopedDag()).getFrontier();
}
