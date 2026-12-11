import type { OwnIdentity } from "@hhs3/crypto";
import type {
    AstStatement,
    BoundStatement,
    LangBindContext,
    LangDiagnostic,
    LangExecutionResult,
} from "@hhs3/rdb_lang";
import { bind, execute } from "@hhs3/rdb_lang";

import type { RdbSession } from "./session.js";
import {
    asKey,
    boundGroupVerifiesAuthors,
    boundWithAuthor,
    hasExplicitBy,
    hasExplicitByAst,
    isAuthRetryBound,
    isBindAuthorRequiredFailure,
    isBindAuthorRetryStatement,
    labelForKeyId,
    resolveAuthorForBoundFailure,
    resolveAuthorsForBindStatement,
    type AuthRetryBound,
    type AuthorResolution,
    type BindAuthorRetryStatement,
} from "./authz_suggest.js";
import type { AuthInteractionContext } from "./prompts.js";

export type AuthSignRetryResult = {
    result: LangExecutionResult;
    bound: AuthRetryBound;
};

const AUTH_FAILURE_PATTERNS = [
    'does not satisfy ALLOW',
    'canObserve predicate rejected',
    'canDeploy predicate rejected',
    'must be authored',
    'rowAuthor = $author',
];

function isAuthRelatedFailure(diagnostics: LangDiagnostic[]): boolean {
    return diagnostics.some((d) =>
        d.code === 'VALIDATION_REJECTED'
        && AUTH_FAILURE_PATTERNS.some((pattern) => d.message.includes(pattern)),
    );
}

function formatOpKind(kind: AuthRetryBound['kind']): string {
    switch (kind) {
        case 'insert': return 'Insert';
        case 'update': return 'Update';
        case 'delete': return 'Delete';
        case 'update-ref': return 'Update ref';
    }
}

function formatBindOpKind(stmt: BindAuthorRetryStatement): string {
    switch (stmt.kind) {
        case 'alter-schema': return 'Alter schema';
        case 'alter-catalog': return 'Alter catalog';
        case 'update-catalog': return 'Update catalog';
    }
}

// The context a statement is bound in again, with `author` as the identity
// the session had not selected: `$me` is that key, in a value and in a name.
export function bindContextWithAuthor(context: LangBindContext, author: OwnIdentity): LangBindContext {
    return {
        ...context,
        currentAuthor: () => Promise.resolve(author),
        resolveVariable: (name) =>
            name === 'me' || name === 'author'
                ? Promise.resolve(author)
                : context.resolveVariable(name),
        // the context's own lookups know only the session's identity
        resolveSchema: (ref) => context.resolveSchema(asKey(ref, author.keyId)),
        resolveCatalog: (ref) => context.resolveCatalog(asKey(ref, author.keyId)),
        resolveLogTarget: (ref) => context.resolveLogTarget(asKey(ref, author.keyId)),
    };
}

async function identityForSignRetry(
    session: RdbSession,
    resolution: AuthorResolution,
    auth?: AuthInteractionContext,
): Promise<OwnIdentity | undefined> {
    if (resolution.identity !== undefined) return resolution.identity;

    const locked = resolution.locked;
    if (locked === undefined) return undefined;
    if (auth?.unlockIdentity === undefined) return undefined;

    return auth.unlockIdentity(locked.label);
}

function signRetryAuthorLabel(session: RdbSession, resolution: AuthorResolution): string | undefined {
    if (resolution.identity !== undefined) return labelForKeyId(session, resolution.identity.keyId);
    if (resolution.locked !== undefined) return `$${resolution.locked.label}`;
    return undefined;
}

export async function tryAuthSignRetry(
    session: RdbSession,
    bound: BoundStatement,
    diagnostics: LangDiagnostic[],
    auth?: AuthInteractionContext,
): Promise<AuthSignRetryResult | undefined> {
    if (auth?.canPrompt?.() !== true) return undefined;
    if (session.keyVault === undefined) return undefined;
    if (!isAuthRelatedFailure(diagnostics)) return undefined;
    if (!isAuthRetryBound(bound)) return undefined;
    if (hasExplicitBy(bound)) return undefined;
    if (!boundGroupVerifiesAuthors(bound)) return undefined;

    const resolution = await resolveAuthorForBoundFailure(session, bound);
    const authorLabel = signRetryAuthorLabel(session, resolution);
    if (authorLabel === undefined) return undefined;

    if (auth.confirmSignRetry === undefined) return undefined;
    if (!await auth.confirmSignRetry(authorLabel, formatOpKind(bound.kind))) return undefined;

    const identity = await identityForSignRetry(session, resolution, auth);
    if (identity === undefined) return undefined;

    const signed = boundWithAuthor(bound, identity);
    const retried = await execute(signed);
    if (!retried.ok) return undefined;

    return { result: retried.value, bound: signed };
}

export async function tryBindAuthorRetry(
    session: RdbSession,
    statement: AstStatement,
    diagnostics: LangDiagnostic[],
    context: LangBindContext,
    auth?: AuthInteractionContext,
): Promise<BoundStatement | undefined> {
    if (auth?.canPrompt?.() !== true) return undefined;
    if (session.keyVault === undefined) return undefined;
    if (!isBindAuthorRequiredFailure(diagnostics)) return undefined;
    if (!isBindAuthorRetryStatement(statement)) return undefined;
    if (hasExplicitByAst(statement)) return undefined;

    let resolution: AuthorResolution;
    try {
        resolution = await resolveAuthorsForBindStatement(session, statement, context);
    } catch {
        return undefined;
    }

    const authorLabel = signRetryAuthorLabel(session, resolution);
    if (authorLabel === undefined) return undefined;

    if (auth.confirmSignRetry === undefined) return undefined;
    if (!await auth.confirmSignRetry(authorLabel, formatBindOpKind(statement))) return undefined;

    const identity = await identityForSignRetry(session, resolution, auth);
    if (identity === undefined) return undefined;

    const rebound = await bind(statement, bindContextWithAuthor(context, identity));
    if (!rebound.ok) return undefined;
    return rebound.value;
}
