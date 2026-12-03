export {
    suggestAuthorsForFailure,
    suggestAuthorsForBindFailure,
    scanKeystore,
    evaluateObserveGateKey,
    labelForKeyId,
    formatAuthorHint,
    isBindAuthorRequiredFailure,
    isBindAuthorRetryStatement,
    hasExplicitByAst,
    isAuthRetryBound,
    hasExplicitBy,
    boundWithAuthor,
    resolveAuthorForBoundFailure,
    resolveAuthorsForAlterSchema,
    resolveAuthorsForAlterCatalog,
    resolveAuthorsForUpdateCatalog,
    resolveAuthorsForBindStatement,
    resolveAuthorForGate,
    resolveObserveAuthor,
    evaluateRowRestrictionKey,
    checkAuthor,
    type AuthorCheck,
    type AuthRetryBound,
    type BindAuthorRetryStatement,
    type AuthorCandidate,
    type AuthorResolution,
    type ResolveAuthorOptions,
} from "@hhs3/rdb_runtime";

import type { Interface } from "node:readline/promises";

export type ReplAuthContext = {
    rl?: Interface;
    onProgress?: (line: string) => void;
};
