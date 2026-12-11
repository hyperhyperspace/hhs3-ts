import { json } from "@hhs3/json";

import { combineSpans, DiagnosticBag, err, ok, Result, TextSpan } from "../diagnostics.js";
import {
    AllowOp, AllowRuleExpr, AlterCatalogStatement, AlterSchemaStatement, AstScript, AstStatement, AuthorExpr,
    BundleStatement, BundleWriteStatement, CatalogChangeExpr, CatalogFilesExpr, CatalogGroupExpr, CatalogParamDeclExpr,
    ColumnDecl, ColumnConstraintsExpr, ColumnTypeName, CreateCatalogStatement, CreateDatabaseStatement, CreateSchemaStatement,
    DeleteStatement, GetFileStatement, HashRef, ImportSchemaStatement, InitialRow,
    InsertStatement, KeyOwnerExpr, KeyRef, ListFilesStatement, LogStatement, MigrationRuleExpr, NameOrHashRef, NameRef, OperandExpr, ParamAssignment,
    PutFileStatement,
    PredicateExpr, ReleaseSelector, SchemaParamDeclExpr, SelectStatement, SetViewStatement, TableDecl, TableOption, TableRef,
    UpdateCatalogStatement, UpdateRefStatement, UpdateStatement, ValueExpr, VersionExpr, VersionMember,
} from "./ast.js";
import { lex } from "./lexer.js";
import { Token } from "./tokens.js";

const CMP_OPERATORS = ['=', '!=', '<', '<=', '>', '>='] as const;
type CmpOperator = typeof CMP_OPERATORS[number];

// Parse-time expression tree, before it is sorted into conditions
// (PredicateExpr) and values (OperandExpr).
type Expr =
    | { e: 'or' | 'and'; args: Expr[]; span: TextSpan }
    | { e: 'not'; arg: Expr; span: TextSpan }
    | { e: 'cmp'; op: CmpOperator; left: Expr; right: Expr; span: TextSpan }
    | { e: 'like'; left: Expr; pattern: Expr; escape?: string; span: TextSpan }
    | { e: 'in'; left: Expr; values: Expr[]; span: TextSpan }
    | { e: 'arith'; op: '+' | '-' | '*'; left: Expr; right: Expr; span: TextSpan }
    | { e: 'neg'; arg: Expr; span: TextSpan }
    | { e: 'length'; arg: Expr; span: TextSpan }
    | { e: 'paren'; inner: Expr; span: TextSpan }
    | { e: 'pred'; pred: PredicateExpr; span: TextSpan }
    | { e: 'operand'; operand: OperandExpr; span: TextSpan };

function negate(n: number): number {
    return n === 0 ? 0 : -n;
}

// Parser options.
//   catalogVersionOptional: accept CREATE CATALOG without VERSION (source
//   mode: a release tool supplies the version at bind time through
//   LangBindContext.defaultCatalogVersion).
export type ParseOptions = {
    catalogVersionOptional?: boolean;
};

class Parser {
    private pos = 0;
    private readonly diagnostics = new DiagnosticBag();
    private readonly constants = new Map<string, { value: string | number | boolean; span: TextSpan }>();
    private readonly declaredParams = new Set<string>();
    // How many EXISTS filters enclose the expression being parsed: IN is an
    // operator only inside one, and an EXISTS cannot appear there.
    private existsFilters = 0;

    constructor(
        private readonly source: string,
        private readonly tokens: Token[],
        private readonly options: ParseOptions = {},
    ) {}

    parseScript(): Result<AstScript> {
        const statements: AstStatement[] = [];
        const start = this.peek().span;

        while (!this.isEof()) {
            this.consumeSemicolons();
            if (this.isEof()) break;
            if (this.checkContextual('CONSTANT')) {
                this.parseConstant();
            } else {
                const stmt = this.parseStatement();
                if (stmt !== undefined) statements.push(stmt);
            }
            if (!this.matchPunctuation(';') && !this.isEof()) {
                this.diagnostics.add('PARSE_EXPECTED_TOKEN', "Expected ';' between statements", this.peek().span);
                this.synchronizeStatement();
            }
        }

        const end = statements.length > 0 ? statements[statements.length - 1].span : start;
        const script: AstScript = { kind: 'script', statements, span: combineSpans(start, end) };
        return this.diagnostics.hasErrors() ? err(this.diagnostics.all()) : ok(script);
    }

    // `CONSTANT :name = <literal>;` (script-scoped compile-time constant).
    private parseConstant(): void {
        this.advance();   // CONSTANT
        const tok = this.expectKind('param', ':constant name');
        const name = tok.text.substring(1);
        if (this.constants.has(name)) {
            this.diagnostics.add('PARSE_UNEXPECTED_TOKEN', `Constant ':${name}' is declared twice`, tok.span);
        }
        if (this.declaredParams.has(name)) {
            this.diagnostics.add('PARSE_UNEXPECTED_TOKEN', `Constant ':${name}' cannot share its name with param ':${name}'`, tok.span);
        }
        this.expectOperator('=');
        const valTok = this.peek();
        let value: string | number | boolean | undefined;
        let valSpan = valTok.span;
        if (valTok.kind === 'operator' && valTok.text === '-' && this.peekNext().kind === 'number') {
            this.advance();
            const num = this.advance();
            value = negate(num.value as number);
            valSpan = combineSpans(valTok.span, num.span);
        } else if (valTok.kind === 'string' || valTok.kind === 'number') {
            this.advance();
            value = valTok.value as string | number;
        } else if (valTok.kind === 'keyword' && (valTok.upper === 'TRUE' || valTok.upper === 'FALSE')) {
            this.advance();
            value = valTok.value as boolean;
        } else {
            this.diagnostics.add('PARSE_EXPECTED_TOKEN', `CONSTANT ':${name}' requires a string, number, or boolean literal`, valTok.span);
            if (!this.checkPunctuation(';') && !this.isEof()) this.advance();
            return;
        }
        if (!this.checkPunctuation(';') && !this.isEof()) {
            this.diagnostics.add('PARSE_EXPECTED_TOKEN', `CONSTANT ':${name}' requires a string, number, or boolean literal`, this.peek().span);
            while (!this.checkPunctuation(';') && !this.isEof()) this.advance();
            return;
        }
        if (!this.constants.has(name)) {
            this.constants.set(name, { value, span: combineSpans(tok.span, valSpan) });
        }
    }

    parseStatement(): AstStatement | undefined {
        const tok = this.peek();

        if (this.matchKeyword('CREATE')) {
            const createTok = this.previous();
            if (this.matchKeyword('DATABASE')) return this.parseCreateDatabase(createTok.span);
            if (this.matchKeyword('SCHEMA')) return this.parseCreateSchema(createTok.span);
            if (this.matchKeyword('CATALOG')) return this.parseCreateCatalog(createTok.span);
            if (this.checkKeyword('TABLEGROUP')) {
                return this.removedStatement('CREATE TABLEGROUP was removed: define table groups in a catalog (CREATE CATALOG ... AS (TABLEGROUP ...)) and deploy it with CREATE DATABASE ... USING CATALOG');
            }
            this.expected('DATABASE, SCHEMA or CATALOG');
            return undefined;
        }

        if (this.checkKeyword('ADD')) {
            return this.removedStatement('ADD SCHEMA and ADD TABLEGROUP were removed: a database gets its table groups from its catalog');
        }
        if (this.matchKeyword('ALTER')) {
            const start = this.previous().span;
            if (this.matchKeyword('CATALOG')) return this.parseAlterCatalog(start);
            return this.parseAlterSchema(start);
        }
        if (this.matchKeyword('UPDATE')) {
            const start = this.previous().span;
            if (this.matchKeyword('REF')) return this.parseUpdateRef(start);
            if (this.matchKeyword('CATALOG')) return this.parseUpdateCatalog(start);
            if (this.checkKeyword('SCHEMA')) {
                return this.removedStatement('UPDATE SCHEMA ... ON group was removed: set the version in an ALTER CATALOG release and deploy it with UPDATE CATALOG ... ON database');
            }
            return this.parseUpdate(start);
        }
        if (this.matchKeyword('USE')) {
            const start = this.previous().span;
            this.expectKeyword('DATABASE');
            const database = this.parseNameOrHash();
            return { kind: 'use-database', database, span: combineSpans(start, database.span) };
        }
        if (this.matchKeyword('DELETE')) return this.parseDelete(this.previous().span);
        if (this.matchKeyword('BUNDLE')) return this.parseBundle(this.previous().span);
        if (this.matchKeyword('SET')) {
            const start = this.previous().span;
            if (this.matchKeyword('VIEW')) return this.parseSetView(start);
            this.expected('VIEW');
            return undefined;
        }
        if (this.matchKeyword('INSERT')) return this.parseInsert(this.previous().span);
        if (this.matchKeyword('SELECT')) return this.parseSelect(this.previous().span);
        if (this.matchKeyword('EXPLAIN')) {
            const explainStart = this.previous().span;
            if (!this.matchKeyword('LOG')) {
                this.expected('LOG');
                return undefined;
            }
            const stmt = this.parseLog(this.previous().span);
            stmt.explain = true;
            stmt.span = combineSpans(explainStart, stmt.span);
            return stmt;
        }
        if (this.matchKeyword('LOG')) return this.parseLog(this.previous().span);
        if (this.checkContextual('PUT')) return this.parsePutFile(this.advance().span);
        if (this.checkContextual('GET')) return this.parseGetFile(this.advance().span);
        if (this.checkContextual('LIST')) return this.parseListFiles(this.advance().span);
        if (this.checkContextual('IMPORT')) {
            const importSpan = this.advance().span;
            if (!this.options.catalogVersionOptional) {
                this.diagnostics.add('PARSE_UNEXPECTED_TOKEN', 'IMPORT SCHEMA is only allowed in source mode (target-catalog.sql)', importSpan);
                this.synchronizeStatement();
                return undefined;
            }
            return this.parseImportSchema(importSpan);
        }

        this.diagnostics.add('PARSE_UNEXPECTED_TOKEN', `Unexpected token '${tok.text}'`, tok.span);
        this.synchronizeStatement();
        return undefined;
    }

    diagnosticsList(): DiagnosticBag {
        return this.diagnostics;
    }

    private removedStatement(message: string): undefined {
        this.diagnostics.add('PARSE_UNEXPECTED_TOKEN', message, this.peek().span);
        this.synchronizeStatement();
        return undefined;
    }

    private parseCreateDatabase(start: TextSpan): CreateDatabaseStatement {
        const nameTok = this.expectIdentifierToken('database name');
        let end = nameTok.span;
        let seed: string | undefined;
        let catalog: NameOrHashRef | undefined;
        let release: ReleaseSelector | undefined;
        let creators: ValueExpr[] = [];
        let params: ParamAssignment[] = [];
        let hashAlgorithm: string | undefined;
        let author: AuthorExpr | undefined;
        while (!this.isEof() && !this.checkPunctuation(';')) {
            const hashTok = this.matchHashAlgorithm();
            if (hashTok !== undefined) {
                hashAlgorithm = hashTok.value as string;
                end = hashTok.span;
            } else if (this.matchKeyword('SEED')) {
                const seedTok = this.expectKind('string', 'SEED value');
                seed = seedTok.value as string;
                end = seedTok.span;
            } else if (this.matchKeyword('USING')) {
                this.expectKeyword('CATALOG');
                catalog = this.parseNameOrHash();
                end = catalog.span;
                if (this.matchKeyword('AT')) {
                    release = this.parseReleaseSelector();
                    end = release.span;
                }
            } else if (this.matchKeyword('CREATORS')) {
                const parsed = this.parseCreatorList();
                creators = parsed.creators;
                end = parsed.end;
            } else if (this.matchKeyword('WITH')) {
                this.expectKeyword('PARAMS');
                const parsed = this.parseParamAssignments();
                params = parsed.params;
                end = parsed.end;
            } else if (this.matchKeyword('BY')) {
                author = this.parseAuthor();
                end = author.span;
            } else {
                this.diagnostics.add('PARSE_UNEXPECTED_TOKEN', `Unexpected CREATE DATABASE clause '${this.peek().text}'`, this.peek().span);
                this.advance();
            }
        }
        if (catalog === undefined) {
            this.diagnostics.add('PARSE_EXPECTED_TOKEN', 'CREATE DATABASE requires USING CATALOG catalogRef', combineSpans(start, end));
            catalog = this.nameRef(nameTok.text, nameTok.span);
        }
        const stmt: CreateDatabaseStatement = {
            kind: 'create-database', name: nameTok.text, catalog, creators, params, span: combineSpans(start, end),
        };
        if (seed !== undefined) stmt.seed = seed;
        if (release !== undefined) stmt.release = release;
        if (hashAlgorithm !== undefined) stmt.hashAlgorithm = hashAlgorithm;
        if (author !== undefined) stmt.author = author;
        return stmt;
    }

    private parseCreatorList(): { creators: ValueExpr[]; end: TextSpan } {
        const creators: ValueExpr[] = [];
        this.expectPunctuation('(');
        if (!this.checkPunctuation(')')) {
            do {
                creators.push(this.parseValue());
            } while (this.matchPunctuation(','));
        }
        return { creators, end: this.expectPunctuation(')').span };
    }

    // A semver string, or LATEST / #hash / {version set}.
    private parseReleaseSelector(): ReleaseSelector {
        if (this.checkKind('string')) {
            const tok = this.advance();
            return { kind: 'semver', version: tok.value as string, span: tok.span };
        }
        const version = this.parseVersion();
        return { kind: 'version', version, span: version.span };
    }

    // `(:name = value, ...)`
    private parseParamAssignments(): { params: ParamAssignment[]; end: TextSpan } {
        const params: ParamAssignment[] = [];
        this.expectPunctuation('(');
        while (!this.checkPunctuation(')') && !this.isEof()) {
            const tok = this.expectKind('param', ':param name');
            this.expectOperator('=');
            const value = this.parseValue();
            params.push({ name: tok.text.substring(1), value, span: combineSpans(tok.span, value.span) });
            if (!this.matchPunctuation(',')) break;
        }
        return { params, end: this.expectPunctuation(')').span };
    }

    // `(:name type, ...)`
    private parseParamDecls(): { params: CatalogParamDeclExpr[]; end: TextSpan } {
        const params: CatalogParamDeclExpr[] = [];
        this.expectPunctuation('(');
        while (!this.checkPunctuation(')') && !this.isEof()) {
            const tok = this.expectKind('param', ':param name');
            const name = tok.text.substring(1);
            if (this.constants.has(name)) {
                this.diagnostics.add('PARSE_UNEXPECTED_TOKEN', `Param ':${name}' cannot share its name with constant ':${name}'`, tok.span);
            }
            this.declaredParams.add(name);
            const typeTok = this.advance();
            const type = this.columnTypeFromToken(typeTok);
            params.push({ name, type, span: combineSpans(tok.span, typeTok.span) });
            if (!this.matchPunctuation(',')) break;
        }
        return { params, end: this.expectPunctuation(')').span };
    }

    // `(:name type [DEFAULT literal], ...)`
    private parseSchemaParamDecls(): { params: SchemaParamDeclExpr[]; end: TextSpan } {
        const params: SchemaParamDeclExpr[] = [];
        this.expectPunctuation('(');
        while (!this.checkPunctuation(')') && !this.isEof()) {
            const tok = this.expectKind('param', ':param name');
            const name = tok.text.substring(1);
            if (this.constants.has(name)) {
                this.diagnostics.add('PARSE_UNEXPECTED_TOKEN', `Param ':${name}' cannot share its name with constant ':${name}'`, tok.span);
            }
            this.declaredParams.add(name);
            const typeTok = this.advance();
            const type = this.columnTypeFromToken(typeTok);
            let endSpan = typeTok.span;
            let defaultValue: ValueExpr | undefined;
            if (this.matchKeyword('DEFAULT')) {
                if (this.checkKind('param')) {
                    const pTok = this.peek();
                    const c = this.constants.get(pTok.text.substring(1));
                    if (c === undefined) {
                        this.diagnostics.add('PARSE_EXPECTED_TOKEN', `DEFAULT for param ':${name}' must be a literal`, pTok.span);
                    }
                }
                defaultValue = this.parseValue();
                endSpan = defaultValue.span;
            }
            params.push({
                name,
                type,
                ...(defaultValue !== undefined ? { defaultValue } : {}),
                span: combineSpans(tok.span, endSpan),
            });
            if (!this.matchPunctuation(',')) break;
        }
        return { params, end: this.expectPunctuation(')').span };
    }

    private parseCreateCatalog(start: TextSpan): CreateCatalogStatement {
        const { name, key: nameKey } = this.parseNewName('catalog name');
        let seed: string | undefined;
        let author: AuthorExpr | undefined;
        let version: string | undefined;
        let versionSpan: TextSpan | undefined;
        let params: CatalogParamDeclExpr[] = [];
        let hashAlgorithm: string | undefined;
        while (!this.isEof() && !this.checkPunctuation(';') && !this.checkKeyword('AS')) {
            const hashTok = this.matchHashAlgorithm();
            if (hashTok !== undefined) {
                hashAlgorithm = hashTok.value as string;
            } else if (this.matchKeyword('SEED')) {
                seed = this.expectKind('string', 'SEED value').value as string;
            } else if (this.matchKeyword('BY')) {
                author = this.parseAuthor();
            } else if (this.checkKeyword('CREATORS')) {
                this.diagnostics.add('PARSE_UNEXPECTED_TOKEN',
                    'CREATE CATALOG takes no CREATORS: a catalog is signed by its author (BY ...), and only its author releases it', this.peek().span);
                this.advance();
                this.parseCreatorList();
            } else if (this.checkKeyword('VERSION')) {
                const keyword = this.advance().span;
                const tok = this.expectKind('string', "VERSION '<semver>'");
                version = tok.value as string;
                versionSpan = combineSpans(keyword, tok.span);
            } else if (this.matchKeyword('PARAMS')) {
                params = this.parseParamDecls().params;
            } else {
                this.diagnostics.add('PARSE_UNEXPECTED_TOKEN', `Unexpected CREATE CATALOG clause '${this.peek().text}'`, this.peek().span);
                this.advance();
            }
        }
        const bodyStart = this.expectKeyword('AS').span;
        this.expectPunctuation('(');
        const groups: CatalogGroupExpr[] = [];
        const files: CatalogFilesExpr[] = [];
        while (!this.checkPunctuation(')') && !this.isEof()) {
            if (this.checkContextual('FILES')) {
                files.push(this.parseCatalogFiles(this.advance().span));
            } else {
                const groupStart = this.expectKeyword('TABLEGROUP').span;
                groups.push(this.parseCatalogGroup(groupStart));
            }
            if (!this.matchPunctuation(',')) break;
        }
        let end = this.expectPunctuation(')').span;
        const body = combineSpans(bodyStart, end);
        let note: string | undefined;
        // BY goes after the body, as on every signed statement. It is also
        // taken before AS.
        while (!this.isEof() && !this.checkPunctuation(';')) {
            if (this.matchKeyword('NOTE')) {
                const tok = this.expectKind('string', 'NOTE text');
                note = tok.value as string;
                end = tok.span;
            } else if (this.matchKeyword('BY')) {
                author = this.parseAuthor();
                end = author.span;
            } else if (this.checkKeyword('AT')) {
                this.diagnostics.add('PARSE_UNEXPECTED_TOKEN', 'CREATE CATALOG has no insertion point: the genesis is the first release', this.peek().span);
                this.advance();
            } else {
                this.diagnostics.add('PARSE_UNEXPECTED_TOKEN', `Unexpected CREATE CATALOG clause '${this.peek().text}'`, this.peek().span);
                this.advance();
            }
        }
        if (version === undefined && !this.options.catalogVersionOptional) {
            this.diagnostics.add('PARSE_EXPECTED_TOKEN', "CREATE CATALOG requires VERSION '<semver>'", combineSpans(start, end));
            version = '';
        }
        const stmt: CreateCatalogStatement = { kind: 'create-catalog', name, params, groups, files, body, span: combineSpans(start, end) };
        if (nameKey !== undefined) stmt.nameKey = nameKey;
        if (version !== undefined) stmt.version = version;
        if (versionSpan !== undefined) stmt.versionSpan = versionSpan;
        if (seed !== undefined) stmt.seed = seed;
        if (hashAlgorithm !== undefined) stmt.hashAlgorithm = hashAlgorithm;
        if (note !== undefined) stmt.note = note;
        if (author !== undefined) stmt.author = author;
        return stmt;
    }

    private parseAlterCatalog(start: TextSpan): AlterCatalogStatement {
        const catalog = this.parseNameOrHash();
        let version: string | undefined;
        let params: CatalogParamDeclExpr[] = [];
        let end = catalog.span;
        while (!this.isEof() && !this.checkPunctuation(';') && !this.checkKeyword('AS')
            && !this.checkKeyword('NOTE') && !this.checkKeyword('BY') && !this.checkKeyword('AT')) {
            if (this.matchKeyword('VERSION')) {
                const tok = this.expectKind('string', "VERSION '<semver>'");
                version = tok.value as string;
                end = tok.span;
            } else if (this.matchKeyword('PARAMS')) {
                const parsed = this.parseParamDecls();
                params = parsed.params;
                end = parsed.end;
            } else {
                this.diagnostics.add('PARSE_UNEXPECTED_TOKEN', `Unexpected ALTER CATALOG clause '${this.peek().text}'`, this.peek().span);
                this.advance();
            }
        }
        const changes: CatalogChangeExpr[] = [];
        if (this.matchKeyword('AS')) {
            this.expectPunctuation('(');
            while (!this.checkPunctuation(')') && !this.isEof()) {
                const change = this.parseCatalogChange();
                if (change !== undefined) changes.push(change);
                if (!this.matchPunctuation(',')) break;
            }
            end = this.expectPunctuation(')').span;
        }
        let note: string | undefined;
        let author: AuthorExpr | undefined;
        let at: VersionExpr | undefined;
        while (!this.isEof() && !this.checkPunctuation(';')) {
            if (this.matchKeyword('NOTE')) {
                const tok = this.expectKind('string', 'NOTE text');
                note = tok.value as string;
                end = tok.span;
            } else if (this.matchKeyword('BY')) {
                author = this.parseAuthor();
                end = author.span;
            } else if (this.matchKeyword('AT')) {
                if (this.checkKind('string')) {
                    this.diagnostics.add('PARSE_EXPECTED_TOKEN',
                        'ALTER CATALOG ... AT takes release hashes ({#hash, ...}) or LATEST, not a version string',
                        this.peek().span);
                    this.advance();
                } else {
                    at = this.parseVersion();
                    end = at.span;
                }
            } else {
                this.diagnostics.add('PARSE_UNEXPECTED_TOKEN', `Unexpected ALTER CATALOG clause '${this.peek().text}'`, this.peek().span);
                this.advance();
            }
        }
        if (version === undefined) {
            this.diagnostics.add('PARSE_EXPECTED_TOKEN', "ALTER CATALOG requires VERSION '<semver>'", combineSpans(start, end));
            version = '';
        }
        const stmt: AlterCatalogStatement = { kind: 'alter-catalog', catalog, version, params, changes, span: combineSpans(start, end) };
        if (note !== undefined) stmt.note = note;
        if (author !== undefined) stmt.author = author;
        if (at !== undefined) stmt.at = at;
        return stmt;
    }

    private parseCatalogChange(): CatalogChangeExpr | undefined {
        const start = this.peek().span;
        if (this.matchKeyword('ADD')) {
            if (this.checkContextual('FILES')) {
                this.advance();
                const files = this.parseCatalogFiles(start);
                return { kind: 'add-files', files, span: files.span };
            }
            this.expectKeyword('TABLEGROUP');
            const group = this.parseCatalogGroup(start);
            return { kind: 'add-group', group, span: group.span };
        }
        if (this.matchKeyword('UPDATE')) {
            this.expectKeyword('SCHEMA');
            const schema = this.parseNameOrHash();
            this.expectKeyword('TO');
            const version = this.parseVersion();
            this.expectKeyword('ON');
            const group = this.parseNameOrHash();
            let end = group.span;
            let params: ParamAssignment[] | undefined;
            if (this.matchKeyword('WITH')) {
                this.expectKeyword('PARAMS');
                const parsed = this.parseParamAssignments();
                params = parsed.params;
                end = parsed.end;
            }
            return {
                kind: 'update-schema',
                schema,
                version,
                group,
                ...(params !== undefined ? { params } : {}),
                span: combineSpans(start, end),
            };
        }
        this.diagnostics.add('PARSE_UNEXPECTED_TOKEN',
            `Expected ADD TABLEGROUP, ADD FILES or UPDATE SCHEMA in ALTER CATALOG, got '${this.peek().text}'`, this.peek().span);
        this.advance();
        return undefined;
    }

    private parseUpdateCatalog(start: TextSpan): UpdateCatalogStatement {
        const catalog = this.parseNameOrHash();
        this.expectKeyword('TO');
        const release = this.parseReleaseSelector();
        this.expectKeyword('ON');
        const database = this.parseNameOrHash();
        let end = database.span;
        let params: ParamAssignment[] = [];
        let note: string | undefined;
        let author: AuthorExpr | undefined;
        while (!this.isEof() && !this.checkPunctuation(';')) {
            if (this.matchKeyword('WITH')) {
                this.expectKeyword('PARAMS');
                const parsed = this.parseParamAssignments();
                params = parsed.params;
                end = parsed.end;
            } else if (this.matchKeyword('NOTE')) {
                const tok = this.expectKind('string', 'NOTE text');
                note = tok.value as string;
                end = tok.span;
            } else if (this.matchKeyword('BY')) {
                author = this.parseAuthor();
                end = author.span;
            } else {
                this.diagnostics.add('PARSE_UNEXPECTED_TOKEN', `Unexpected UPDATE CATALOG clause '${this.peek().text}'`, this.peek().span);
                this.advance();
            }
        }
        const stmt: UpdateCatalogStatement = { kind: 'update-catalog', catalog, release, database, params, span: combineSpans(start, end) };
        if (note !== undefined) stmt.note = note;
        if (author !== undefined) stmt.author = author;
        return stmt;
    }

    private parseImportSchema(start: TextSpan): ImportSchemaStatement {
        this.expectKeyword('SCHEMA');
        const { name, key: nameKey } = this.parseNewName('schema name');
        const kw = this.expectKeyword('VERSION').span;
        const versions: string[] = [];
        const first = this.expectKind('string', "VERSION '<semver>'");
        versions.push(first.value as string);
        let end = first.span;
        while (this.matchPunctuation(',')) {
            const next = this.expectKind('string', "VERSION '<semver>'");
            versions.push(next.value as string);
            end = next.span;
        }
        return {
            kind: 'import-schema',
            name,
            ...(nameKey !== undefined ? { nameKey } : {}),
            versions,
            versionsSpan: combineSpans(kw, end),
            span: combineSpans(start, end),
        };
    }

    private parseCreateSchema(start: TextSpan): CreateSchemaStatement {
        const { name, key: nameKey } = this.parseNewName('schema name');
        let author: AuthorExpr | undefined;
        let version: string | undefined;
        let params: SchemaParamDeclExpr[] | undefined;
        let hashAlgorithm: string | undefined;
        while (!this.isEof() && !this.checkPunctuation(';') && !this.checkKeyword('AS')) {
            const hashTok = this.matchHashAlgorithm();
            if (hashTok !== undefined) {
                hashAlgorithm = hashTok.value as string;
            } else if (this.matchKeyword('BY')) {
                author = this.parseAuthor();
            } else if (this.checkKeyword('CREATORS')) {
                this.diagnostics.add('PARSE_UNEXPECTED_TOKEN',
                    'CREATE SCHEMA takes no CREATORS: a schema is signed by its author (BY ...), and anyone may fork it', this.peek().span);
                this.advance();
                this.parseCreatorList();
            } else if (this.matchKeyword('VERSION')) {
                version = this.expectKind('string', "VERSION '<semver>'").value as string;
            } else if (this.matchKeyword('PARAMS')) {
                params = this.parseSchemaParamDecls().params;
            } else {
                this.diagnostics.add('PARSE_UNEXPECTED_TOKEN', `Unexpected CREATE SCHEMA clause '${this.peek().text}'`, this.peek().span);
                this.advance();
            }
        }
        const bodyStart = this.expectKeyword('AS').span;
        this.expectPunctuation('(');
        const tables: TableDecl[] = [];
        while (!this.checkPunctuation(')') && !this.isEof()) {
            tables.push(this.parseTableDecl());
            if (!this.matchPunctuation(',')) break;
        }
        const close = this.expectPunctuation(')');
        // BY goes after the body, as on every signed statement. It is also
        // taken before AS.
        let end = close.span;
        while (!this.isEof() && !this.checkPunctuation(';')) {
            if (this.matchKeyword('BY')) {
                author = this.parseAuthor();
                end = author.span;
            } else {
                this.diagnostics.add('PARSE_UNEXPECTED_TOKEN', `Unexpected CREATE SCHEMA clause '${this.peek().text}'`, this.peek().span);
                this.advance();
            }
        }
        const stmt: CreateSchemaStatement = {
            kind: 'create-schema', name, tables, body: combineSpans(bodyStart, close.span), span: combineSpans(start, end),
        };
        if (nameKey !== undefined) stmt.nameKey = nameKey;
        if (author !== undefined) stmt.author = author;
        if (version !== undefined) stmt.version = version;
        if (params !== undefined) stmt.params = params;
        if (hashAlgorithm !== undefined) stmt.hashAlgorithm = hashAlgorithm;
        return stmt;
    }

    // `HASH ALGORITHM '<name>'` on CREATE statements. HASH and ALGORITHM are
    // contextual, so they stay usable as names elsewhere.
    private matchHashAlgorithm(): Token | undefined {
        const tok = this.peek();
        const next = this.peekNext();
        if (tok.kind !== 'identifier' || tok.quoted || tok.upper !== 'HASH') return undefined;
        if (next.kind !== 'identifier' || next.quoted || next.upper !== 'ALGORITHM') return undefined;
        this.advance();
        this.advance();
        return this.expectKind('string', 'HASH ALGORITHM name');
    }

    private parseTableDecl(): TableDecl {
        const start = this.expectKeyword('TABLE').span;
        return this.parseTableDeclBody(start);
    }

    private parseColumnDecl(): ColumnDecl {
        const start = this.peek().span;
        const name = this.expectIdentifierText('column name');
        if (name === 'uuid') {
            this.diagnostics.add('PARSE_RESERVED_NAME', "column name 'uuid' is reserved", combineSpans(start, this.peek().span));
        }
        const typeInfo = this.parseColumnType();
        const column: ColumnDecl = { name, type: typeInfo.type, nullable: false, pub: false, readonly: false, span: combineSpans(start, typeInfo.span) };
        if (typeInfo.constraints !== undefined) column.constraints = typeInfo.constraints;

        this.parseColumnModifiers(column);

        return column;
    }

    private parseColumnModifiers(column: ColumnDecl): void {
        let end = column.span;
        while (!this.isEof() && !this.checkPunctuation(',') && !this.checkPunctuation(')')) {
            if (this.matchKeyword('NULL')) {
                column.nullable = true;
                end = this.previous().span;
            } else if (this.matchKeyword('DEFAULT')) {
                column.defaultValue = this.parseValue();
                end = column.defaultValue.span;
            } else if (this.matchKeyword('PUB')) {
                column.pub = true;
                end = this.previous().span;
            } else if (this.matchKeyword('READONLY')) {
                column.readonly = true;
                end = this.previous().span;
            } else if (this.matchKeyword('REFERENCES')) {
                const ref = this.expectIdentifierToken('referenced table');
                column.references = ref.text;
                end = ref.span;
            } else if (this.matchKeyword('MIN')) {
                const v = this.parseValue();
                if (column.constraints === undefined) column.constraints = {};
                column.constraints.min = v;
                end = v.span;
            } else if (this.matchKeyword('MAX')) {
                const v = this.parseValue();
                if (column.constraints === undefined) column.constraints = {};
                column.constraints.max = v;
                end = v.span;
            } else {
                break;
            }
        }
        column.span = combineSpans(column.span, end);
    }

    private parseTableOption(): TableOption | undefined {
        if (this.matchKeyword('NO')) {
            const start = this.previous().span;
            this.expectKeyword('CONCURRENT');
            const end = this.expectKeyword('DELETES').span;
            return { kind: 'concurrent-deletes', value: false, span: combineSpans(start, end) };
        }
        if (this.matchKeyword('CONCURRENT')) {
            const start = this.previous().span;
            const end = this.expectKeyword('DELETES').span;
            return { kind: 'concurrent-deletes', value: true, span: combineSpans(start, end) };
        }
        if (this.matchKeyword('IDENTITY')) {
            const start = this.previous().span;
            this.expectKeyword('PROVIDER');
            let keyIdColumn = 'keyId';
            let publicKeyColumn = 'publicKey';
            let end = this.previous().span;
            if (this.matchPunctuation('(')) {
                keyIdColumn = this.expectIdentifierText('key id column');
                this.expectPunctuation(',');
                publicKeyColumn = this.expectIdentifierText('public key column');
                end = this.expectPunctuation(')').span;
            }
            return { kind: 'identity-provider', keyIdColumn, publicKeyColumn, span: combineSpans(start, end) };
        }
        if (this.checkKeyword('ALLOW')) {
            const rule = this.parseAllowRule();
            return { kind: 'allow-rule', ...rule };
        }
        this.diagnostics.add('PARSE_UNEXPECTED_TOKEN', `Unexpected table option '${this.peek().text}'`, this.peek().span);
        this.advance();
        return undefined;
    }

    // `name USING SCHEMA ref [clauses]`, ending at the `,` or `)` that closes
    // the catalog body item.
    private parseCatalogGroup(start: TextSpan): CatalogGroupExpr {
        const name = this.expectIdentifierText('tablegroup name');
        this.expectKeyword('USING');
        this.expectKeyword('SCHEMA');
        const schema = this.parseNameOrHash();
        let schemaVersion: VersionExpr | undefined;
        const bindings: CatalogGroupExpr['bindings'] = [];
        let params: ParamAssignment[] | undefined;
        let idProvider: string | undefined;
        let canDeploy: PredicateExpr | undefined;
        const canObserve: CatalogGroupExpr['canObserve'] = [];
        const initialRows: InitialRow[] = [];
        let end = schema.span;

        while (!this.isEof() && !this.checkPunctuation(';') && !this.checkPunctuation(')') && !this.checkPunctuation(',')) {
            if (this.matchKeyword('AT')) {
                schemaVersion = this.parseVersion();
                end = schemaVersion.span;
            } else if (this.matchKeyword('BIND')) {
                for (;;) {
                    const bindStart = this.peek().span;
                    const bindName = this.expectIdentifierText('binding name');
                    this.expectOperator('=>');
                    const group = this.parseNameOrHash();
                    let bindEnd = group.span;
                    let tables: NonNullable<CatalogGroupExpr['bindings'][number]['tables']> | undefined;
                    if (this.matchPunctuation('(')) {
                        tables = [];
                        while (!this.checkPunctuation(')') && !this.isEof()) {
                            const mapStart = this.peek().span;
                            const from = this.expectIdentifierText('schema table name');
                            this.expectOperator('=>');
                            const toTok = this.expectIdentifierToken('foreign table name');
                            tables.push({ from, to: toTok.text, span: combineSpans(mapStart, toTok.span) });
                            if (!this.matchPunctuation(',')) break;
                        }
                        bindEnd = this.expectPunctuation(')').span;
                    }
                    bindings.push({
                        name: bindName,
                        group,
                        ...(tables !== undefined ? { tables } : {}),
                        span: combineSpans(bindStart, bindEnd),
                    });
                    end = bindEnd;
                    if (!this.continuesBindList()) break;
                    this.advance();
                }
            } else if (this.matchKeyword('USING')) {
                const identities = this.expectIdentifierLike('IDENTITIES');
                if (identities.upper !== 'IDENTITIES') {
                    this.diagnostics.add('PARSE_EXPECTED_TOKEN', `Expected IDENTITIES, got '${identities.text}'`, identities.span);
                }
                const provider = this.expectIdentifierToken('identity provider');
                idProvider = provider.text;
                end = provider.span;
            } else if (this.matchKeyword('ALLOW')) {
                const allowStart = this.previous().span;
                if (this.matchKeyword('DEPLOY')) {
                    this.expectKeyword('IF');
                    canDeploy = this.parsePredicate();
                    end = canDeploy.span;
                } else if (this.matchKeyword('UPDATE') && this.matchKeyword('REF')) {
                    const binding = this.expectIdentifierText('binding name');
                    this.expectKeyword('IF');
                    const predicate = this.parsePredicate();
                    canObserve.push({ binding, predicate, span: combineSpans(allowStart, predicate.span) });
                    end = predicate.span;
                } else {
                    this.diagnostics.add('PARSE_EXPECTED_TOKEN',
                        'Expected ALLOW DEPLOY IF or ALLOW UPDATE REF binding IF on a catalog table group',
                        this.previous().span);
                    this.advance();
                }
            } else if (this.matchKeyword('WITH')) {
                if (this.matchKeyword('PARAMS')) {
                    const parsed = this.parseParamAssignments();
                    params = [...(params ?? []), ...parsed.params];
                    end = parsed.end;
                } else {
                    this.expectKeyword('ROWS');
                    this.expectPunctuation('(');
                    while (!this.checkPunctuation(')') && !this.isEof()) {
                        const row = this.parseInitialRow();
                        initialRows.push(row);
                        end = row.span;
                        if (!this.matchPunctuation(',')) break;
                    }
                    end = this.expectPunctuation(')').span;
                }
            } else {
                this.diagnostics.add('PARSE_UNEXPECTED_TOKEN', `Unexpected TABLEGROUP clause '${this.peek().text}'`, this.peek().span);
                this.advance();
            }
        }

        const group: CatalogGroupExpr = { name, schema, bindings, canObserve, initialRows, span: combineSpans(start, end) };
        if (schemaVersion !== undefined) group.schemaVersion = schemaVersion;
        if (params !== undefined) group.params = params;
        if (idProvider !== undefined) group.idProvider = idProvider;
        if (canDeploy !== undefined) group.canDeploy = canDeploy;
        return group;
    }

    // `name [BIND alias => group] USING IDENTITIES alias.table ALLOW WRITE IF
    // predicate`, ending at the `,` or `)` that closes the catalog body item.
    // FILES (at the item start) and WRITE (after ALLOW) are contextual.
    private parseCatalogFiles(start: TextSpan): CatalogFilesExpr {
        const name = this.expectIdentifierText('files name');
        let binding: CatalogFilesExpr['binding'];
        let idProvider: string | undefined;
        let idProviderSpan: TextSpan | undefined;
        let canWrite: PredicateExpr | undefined;
        let end = this.previous().span;

        while (!this.isEof() && !this.checkPunctuation(';') && !this.checkPunctuation(')') && !this.checkPunctuation(',')) {
            if (this.matchKeyword('BIND')) {
                const bindStart = this.peek().span;
                const bindName = this.expectIdentifierText('binding name');
                this.expectOperator('=>');
                const group = this.parseNameOrHash();
                const parsed = { name: bindName, group, span: combineSpans(bindStart, group.span) };
                if (binding !== undefined) {
                    this.diagnostics.add('PARSE_UNEXPECTED_TOKEN', 'FILES binds exactly one TABLEGROUP', parsed.span);
                }
                binding = binding ?? parsed;
                end = group.span;
                if (this.continuesBindList()) {
                    this.advance();
                    const extra = this.peek().span;
                    this.expectIdentifierText('binding name');
                    this.expectOperator('=>');
                    const other = this.parseNameOrHash();
                    this.diagnostics.add('PARSE_UNEXPECTED_TOKEN', 'FILES binds exactly one TABLEGROUP', combineSpans(extra, other.span));
                    end = other.span;
                }
            } else if (this.matchKeyword('USING')) {
                const identities = this.expectIdentifierLike('IDENTITIES');
                if (identities.upper !== 'IDENTITIES') {
                    this.diagnostics.add('PARSE_EXPECTED_TOKEN', `Expected IDENTITIES, got '${identities.text}'`, identities.span);
                }
                const provider = this.expectIdentifierToken('identity provider');
                idProvider = provider.text;
                idProviderSpan = provider.span;
                end = provider.span;
            } else if (this.matchKeyword('ALLOW')) {
                if (this.checkContextual('WRITE')) {
                    this.advance();
                    this.expectKeyword('IF');
                    canWrite = this.parsePredicate();
                    end = canWrite.span;
                } else {
                    this.diagnostics.add('PARSE_EXPECTED_TOKEN', 'Expected ALLOW WRITE IF on a catalog FILES', this.previous().span);
                    this.advance();
                }
            } else {
                this.diagnostics.add('PARSE_UNEXPECTED_TOKEN', `Unexpected FILES clause '${this.peek().text}'`, this.peek().span);
                this.advance();
            }
        }

        const span = combineSpans(start, end);
        if (idProvider === undefined) {
            this.diagnostics.add('PARSE_EXPECTED_TOKEN', `FILES ${name} requires USING IDENTITIES <group>.<table>`, span);
        }
        if (canWrite === undefined) {
            this.diagnostics.add('PARSE_EXPECTED_TOKEN', `FILES ${name} requires ALLOW WRITE IF <predicate>`, span);
        }
        const files: CatalogFilesExpr = {
            name,
            idProvider: idProvider ?? '',
            idProviderSpan: idProviderSpan ?? span,
            canWrite: canWrite ?? { kind: 'false', span },
            span,
        };
        if (binding !== undefined) files.binding = binding;
        return files;
    }

    // PUT FILE 'local' | STRING 'text' | B64 'data' INTO files [AT 'path']
    // [IN KEY | IN COMMON] [BY author]. PUT, FILE, B64, IN, KEY and COMMON are
    // contextual.
    private parsePutFile(start: TextSpan): PutFileStatement {
        let source: PutFileStatement['source'];
        if (this.checkContextual('FILE')) {
            this.advance();
            source = { kind: 'file', path: this.expectKind('string', "PUT FILE 'local path'").value as string };
        } else if (this.matchKeyword('STRING')) {
            source = { kind: 'string', text: this.expectKind('string', "PUT STRING 'text'").value as string };
        } else if (this.checkContextual('B64')) {
            this.advance();
            source = { kind: 'b64', data: this.expectKind('string', "PUT B64 'base64'").value as string };
        } else {
            this.expected('FILE, STRING or B64 after PUT');
            source = { kind: 'string', text: '' };
        }
        this.expectKeyword('INTO');
        const files = this.parseFilesRef();
        let end = files.span;
        let at: string | undefined;
        let section: 'common' | 'key' = 'common';
        let author: AuthorExpr | undefined;
        while (!this.isEof() && !this.checkPunctuation(';')) {
            if (this.matchKeyword('AT')) {
                const tok = this.expectKind('string', "AT 'path'");
                at = tok.value as string;
                end = tok.span;
            } else if (this.checkContextual('IN')) {
                this.advance();
                const parsed = this.parseSection(false);
                section = parsed.section;
                end = parsed.span;
            } else if (this.matchKeyword('BY')) {
                author = this.parseAuthor();
                end = author.span;
            } else {
                this.diagnostics.add('PARSE_UNEXPECTED_TOKEN', `Unexpected PUT clause '${this.peek().text}'`, this.peek().span);
                this.advance();
            }
        }
        const span = combineSpans(start, end);
        if (at === undefined && source.kind !== 'file') {
            this.diagnostics.add('PARSE_EXPECTED_TOKEN', `PUT ${source.kind === 'string' ? 'STRING' : 'B64'} needs AT 'path'`, span);
        }
        const stmt: PutFileStatement = { kind: 'put-file', source, files, section, span };
        if (at !== undefined) stmt.at = at;
        if (author !== undefined) stmt.author = author;
        return stmt;
    }

    // GET 'path' FROM files [IN KEY [owner] | IN COMMON] [HASH 'prefix'] [AS B64] [TO 'local']
    private parseGetFile(start: TextSpan): GetFileStatement {
        const path = this.expectKind('string', "GET 'path'").value as string;
        this.expectKeyword('FROM');
        const files = this.parseFilesRef();
        let end = files.span;
        const stmt: GetFileStatement = { kind: 'get-file', path, files, section: 'common', asB64: false, span: start };
        while (!this.isEof() && !this.checkPunctuation(';')) {
            if (this.checkContextual('IN')) {
                this.advance();
                const parsed = this.parseSection(true);
                stmt.section = parsed.section;
                if (parsed.owner !== undefined) stmt.owner = parsed.owner;
                end = parsed.span;
            } else if (this.checkContextual('HASH')) {
                this.advance();
                const tok = this.expectKind('string', "HASH 'prefix'");
                stmt.hash = tok.value as string;
                end = tok.span;
            } else if (this.matchKeyword('AS')) {
                const tok = this.expectIdentifierLike('B64');
                if (tok.upper !== 'B64') this.diagnostics.add('PARSE_EXPECTED_TOKEN', `Expected AS B64, got '${tok.text}'`, tok.span);
                stmt.asB64 = true;
                end = tok.span;
            } else if (this.matchKeyword('TO')) {
                const tok = this.expectKind('string', "TO 'local path'");
                stmt.to = tok.value as string;
                end = tok.span;
            } else {
                this.diagnostics.add('PARSE_UNEXPECTED_TOKEN', `Unexpected GET clause '${this.peek().text}'`, this.peek().span);
                this.advance();
            }
        }
        if (stmt.asB64 && stmt.to !== undefined) this.diagnostics.add('PARSE_UNEXPECTED_TOKEN', 'GET ... TO writes the bytes; AS B64 is for inline output', end);
        stmt.span = combineSpans(start, end);
        return stmt;
    }

    // LIST ['prefix'] FROM files [IN COMMON | IN KEY [owner]]
    private parseListFiles(start: TextSpan): ListFilesStatement {
        const prefix = this.checkKind('string') ? this.advance().value as string : undefined;
        this.expectKeyword('FROM');
        const files = this.parseFilesRef();
        let end = files.span;
        const stmt: ListFilesStatement = { kind: 'list-files', files, span: start };
        if (prefix !== undefined) stmt.prefix = prefix;
        while (!this.isEof() && !this.checkPunctuation(';')) {
            if (this.checkContextual('IN')) {
                this.advance();
                const parsed = this.parseSection(true);
                stmt.section = parsed.section;
                if (parsed.owner !== undefined) stmt.owner = parsed.owner;
                end = parsed.span;
            } else {
                this.diagnostics.add('PARSE_UNEXPECTED_TOKEN', `Unexpected LIST clause '${this.peek().text}'`, this.peek().span);
                this.advance();
            }
        }
        stmt.span = combineSpans(start, end);
        return stmt;
    }

    // `files` or `db.files`.
    private parseFilesRef(): NameRef {
        const tok = this.expectIdentifierToken('FILES name');
        const ref = this.nameRef(tok.text, tok.span);
        if (ref.parts.length > 2) this.diagnostics.add('PARSE_EXPECTED_TOKEN', `Expected a FILES name or db.name, got '${tok.text}'`, tok.span);
        return ref;
    }

    // After IN: COMMON, or KEY with an optional $name / #prefix owner.
    private parseSection(withOwner: boolean): { section: 'common' | 'key'; owner?: KeyOwnerExpr; span: TextSpan } {
        const tok = this.peek();
        if (this.checkContextual('COMMON')) {
            this.advance();
            return { section: 'common', span: tok.span };
        }
        if (!this.checkContextual('KEY')) {
            this.expected('KEY or COMMON after IN');
            return { section: 'common', span: tok.span };
        }
        this.advance();
        if (!withOwner) return { section: 'key', span: tok.span };
        if (this.checkKind('variable') || this.checkKind('hash')) {
            const owner = this.advance();
            const expr: KeyOwnerExpr = owner.kind === 'variable'
                ? { kind: 'variable', name: owner.text.substring(1), span: owner.span }
                : { kind: 'hash', prefix: owner.text.substring(1), span: owner.span };
            return { section: 'key', owner: expr, span: combineSpans(tok.span, owner.span) };
        }
        return { section: 'key', owner: { kind: 'current', span: tok.span }, span: tok.span };
    }

    // A bare identifier spelled `word`: a contextual keyword, never a
    // reserved word, so it stays valid as a name elsewhere.
    private checkContextual(word: string): boolean {
        const tok = this.peek();
        return tok.kind === 'identifier' && !tok.quoted && tok.upper === word;
    }

    private parseInitialRow(): InitialRow {
        const startTok = this.expectIdentifierToken('initial row table');
        this.expectPunctuation('(');
        const values: InitialRow['values'] = [];
        while (!this.checkPunctuation(')') && !this.isEof()) {
            const column = this.expectIdentifierText('initial row column');
            this.expectOperator('=');
            values.push({ column, value: this.parseValue() });
            if (!this.matchPunctuation(',')) break;
        }
        const end = this.expectPunctuation(')').span;
        return { table: startTok.text, values, span: combineSpans(startTok.span, end) };
    }

    private parseAlterSchema(start: TextSpan): AlterSchemaStatement {
        this.expectKeyword('SCHEMA');
        const schema = this.parseNameOrHash();
        let fork: string | undefined;
        let forkKey: KeyRef | undefined;
        let version: string | undefined;
        let base: VersionExpr | undefined;
        let params: SchemaParamDeclExpr[] | undefined;
        let end = schema.span;
        // FORK and BASE are contextual, so they stay usable as names elsewhere.
        while (!this.isEof() && !this.checkPunctuation(';') && !this.checkKeyword('AS')
            && !this.checkKeyword('NOTE') && !this.checkKeyword('AT') && !this.checkKeyword('BY')) {
            if (this.checkContextual('FORK')) {
                this.advance();
                this.expectKeyword('TO');
                ({ name: fork, key: forkKey } = this.parseNewName('fork name'));
                end = this.previous().span;
            } else if (this.checkContextual('BASE')) {
                this.advance();
                base = this.parseVersion();
                end = base.span;
            } else if (this.matchKeyword('VERSION')) {
                const tok = this.expectKind('string', "VERSION '<semver>'");
                version = tok.value as string;
                end = tok.span;
            } else if (this.matchKeyword('PARAMS')) {
                const parsed = this.parseSchemaParamDecls();
                params = parsed.params;
                end = parsed.end;
            } else {
                break;
            }
        }
        const rules: MigrationRuleExpr[] = [];
        if (this.matchKeyword('AS')) {
            this.expectPunctuation('(');
            while (!this.checkPunctuation(')') && !this.isEof()) {
                rules.push(this.parseMigrationRule());
                if (!this.matchPunctuation(',')) break;
            }
            end = this.expectPunctuation(')').span;
        } else if (params === undefined && base === undefined) {
            // only new parameters or a base can stand without rules
            this.expectKeyword('AS');
        }
        let note: string | undefined;
        let at: VersionExpr | undefined;
        let author: AuthorExpr | undefined;
        while (!this.isEof() && !this.checkPunctuation(';')) {
            if (this.matchKeyword('NOTE')) {
                const tok = this.expectKind('string', 'NOTE text');
                note = tok.value as string;
                end = tok.span;
            } else if (this.matchKeyword('AT')) {
                at = this.parseVersion();
                end = at.span;
            } else if (this.matchKeyword('BY')) {
                author = this.parseAuthor();
                end = author.span;
            } else {
                this.diagnostics.add('PARSE_UNEXPECTED_TOKEN', `Unexpected ALTER SCHEMA clause '${this.peek().text}'`, this.peek().span);
                this.advance();
            }
        }
        const stmt: AlterSchemaStatement = { kind: 'alter-schema', schema, rules, span: combineSpans(start, end) };
        if (fork !== undefined) stmt.fork = fork;
        if (forkKey !== undefined) stmt.forkKey = forkKey;
        if (base !== undefined) stmt.base = base;
        if (version !== undefined) stmt.version = version;
        if (params !== undefined) stmt.params = params;
        if (note !== undefined) stmt.note = note;
        if (author !== undefined) stmt.author = author;
        if (at !== undefined) stmt.at = at;
        return stmt;
    }

    private parseMigrationRule(): MigrationRuleExpr {
        const start = this.peek().span;
        if (this.matchKeyword('ADD')) {
            if (this.matchKeyword('TABLE')) {
                const table = this.parseTableDeclBody(start);
                return { kind: 'add-table', table, span: table.span };
            }
            this.expectKeyword('COLUMN');
            const { table, column } = this.parseQualifiedColumn();
            const typeInfo = this.parseColumnType();
            const col: ColumnDecl = { name: column, type: typeInfo.type, nullable: false, pub: false, readonly: false, span: combineSpans(start, typeInfo.span) };
            if (typeInfo.constraints !== undefined) col.constraints = typeInfo.constraints;
            this.parseColumnModifiers(col);
            return { kind: 'add-column', table, column: col, span: col.span };
        }
        if (this.matchKeyword('DROP')) {
            if (this.matchKeyword('TABLE')) {
                const tok = this.expectIdentifierToken('table name');
                return { kind: 'drop-table', table: tok.text, span: combineSpans(start, tok.span) };
            }
            this.expectKeyword('COLUMN');
            const q = this.parseQualifiedColumn();
            return { kind: 'drop-column', table: q.table, column: q.column, span: combineSpans(start, q.span) };
        }
        // RESTORE and BACKFILL are contextual, so they stay usable as names.
        if (this.checkContextual('RESTORE')) {
            this.advance();
            if (this.matchKeyword('TABLE')) {
                const tok = this.expectIdentifierToken('table name');
                return { kind: 'restore-table', table: tok.text, span: combineSpans(start, tok.span) };
            }
            this.expectKeyword('COLUMN');
            const q = this.parseQualifiedColumn();
            if (!this.checkContextual('BACKFILL')) {
                return { kind: 'restore-column', table: q.table, column: q.column, span: combineSpans(start, q.span) };
            }
            this.advance();
            const backfill = this.parseValue();
            return { kind: 'restore-column', table: q.table, column: q.column, backfill, span: combineSpans(start, backfill.span) };
        }
        if (this.matchKeyword('SET')) {
            if (this.matchKeyword('CONCURRENT')) {
                this.expectKeyword('DELETES');
                const table = this.expectIdentifierToken('table name');
                const valueTok = this.expectIdentifierLike('boolean');
                const value = valueTok.upper === 'TRUE';
                if (valueTok.upper !== 'TRUE' && valueTok.upper !== 'FALSE') {
                    this.diagnostics.add('PARSE_EXPECTED_TOKEN', 'Expected true or false', valueTok.span);
                }
                return { kind: 'set-concurrent-deletes', table: table.text, value, span: combineSpans(start, valueTok.span) };
            }
            if (this.matchKeyword('FKS')) {
                const table = this.expectIdentifierToken('table name');
                this.expectPunctuation('(');
                const fks: { [column: string]: string } = {};
                while (!this.checkPunctuation(')') && !this.isEof()) {
                    const col = this.expectIdentifierText('FK column');
                    this.expectKeyword('REFERENCES');
                    const ref = this.expectIdentifierToken('referenced table');
                    fks[col] = ref.text;
                    if (!this.matchPunctuation(',')) break;
                }
                const end = this.expectPunctuation(')').span;
                return { kind: 'set-fks', table: table.text, fks, span: combineSpans(start, end) };
            }
            if (this.matchKeyword('ALLOW')) {
                this.expectKeyword('RULES');
                const table = this.expectIdentifierToken('table name');
                this.expectPunctuation('(');
                const allowRules: AllowRuleExpr[] = [];
                while (!this.checkPunctuation(')') && !this.isEof()) {
                    allowRules.push(this.parseAllowRule());
                    if (!this.matchPunctuation(',')) break;
                }
                const end = this.expectPunctuation(')').span;
                this.validateAllowRules(allowRules);
                return { kind: 'set-allow-rules', table: table.text, allowRules, span: combineSpans(start, end) };
            }
        }
        this.diagnostics.add('PARSE_UNEXPECTED_TOKEN', `Unexpected migration rule '${this.peek().text}'`, this.peek().span);
        const tok = this.advance();
        return { kind: 'drop-table', table: tok.text, span: tok.span };
    }

    private parseTableDeclBody(start: TextSpan): TableDecl {
        const name = this.expectIdentifierText('table name');
        const open = this.expectPunctuation('(').span;
        const columns: ColumnDecl[] = [];
        while (!this.checkPunctuation(')') && !this.isEof()) {
            columns.push(this.parseColumnDecl());
            if (!this.matchPunctuation(',')) break;
        }
        let end = this.expectPunctuation(')').span;
        const body = combineSpans(open, end);
        const options: TableOption[] = [];
        while (!this.isEof() && !this.checkPunctuation(',') && !this.checkPunctuation(')') && !this.checkPunctuation(';')) {
            const opt = this.parseTableOption();
            if (opt === undefined) break;
            end = opt.span;
            options.push(opt);
        }
        this.validateAllowRules(options.filter((opt): opt is { kind: 'allow-rule' } & AllowRuleExpr => opt.kind === 'allow-rule'));
        return { name, columns, options, body, span: combineSpans(start, end) };
    }

    private parseUpdateRef(start: TextSpan): UpdateRefStatement {
        const ref = this.parseNameOrHash();
        if (ref.kind === 'name' && ref.parts.length !== 1) {
            this.diagnostics.add('PARSE_EXPECTED_TOKEN', 'Expected bound group reference, not group.table', ref.span);
        }
        this.expectKeyword('TO');
        const version = this.parseVersion();
        this.expectKeyword('ON');
        const group = this.parseNameOrHash();
        let end = group.span;
        let at: VersionExpr | undefined;
        let author: AuthorExpr | undefined;
        while (!this.isEof() && !this.checkPunctuation(';') && !this.checkPunctuation(')')) {
            if (this.matchKeyword('AT')) {
                at = this.parseVersion();
                end = at.span;
            } else if (this.matchKeyword('BY')) {
                author = this.parseAuthor();
                end = author.span;
            } else {
                this.diagnostics.add('PARSE_UNEXPECTED_TOKEN', `Unexpected UPDATE REF clause '${this.peek().text}'`, this.peek().span);
                this.advance();
            }
        }
        const stmt: UpdateRefStatement = { kind: 'update-ref', ref, version, group, span: combineSpans(start, end) };
        if (author !== undefined) stmt.author = author;
        if (at !== undefined) stmt.at = at;
        return stmt;
    }

    private parseInsert(start: TextSpan, defaultGroup?: NameOrHashRef): InsertStatement {
        this.expectKeyword('INTO');
        const table = this.parseTableRef(defaultGroup);
        this.expectPunctuation('(');
        const columns = this.parseIdentifierList('column');
        this.expectPunctuation(')');
        this.expectKeyword('VALUES');
        this.expectPunctuation('(');
        const values: ValueExpr[] = [];
        if (!this.checkPunctuation(')')) {
            do {
                values.push(this.parseValue());
            } while (this.matchPunctuation(','));
        }
        let end = this.expectPunctuation(')').span;
        let at: VersionExpr | undefined;
        let author: AuthorExpr | undefined;
        while (!this.isEof() && !this.checkPunctuation(';') && !this.checkPunctuation(')')) {
            if (this.matchKeyword('AT')) {
                at = this.parseVersion();
                end = at.span;
            } else if (this.matchKeyword('BY')) {
                author = this.parseAuthor();
                end = author.span;
            } else {
                this.diagnostics.add('PARSE_UNEXPECTED_TOKEN', `Unexpected INSERT clause '${this.peek().text}'`, this.peek().span);
                this.advance();
            }
        }
        const stmt: InsertStatement = { kind: 'insert', table, columns, values, span: combineSpans(start, end) };
        if (author !== undefined) stmt.author = author;
        if (at !== undefined) stmt.at = at;
        return stmt;
    }

    private parseUpdate(start: TextSpan, defaultGroup?: NameOrHashRef): UpdateStatement {
        const table = this.parseTableRef(defaultGroup);
        this.expectKeyword('SET');
        const values: UpdateStatement['values'] = [];
        do {
            const column = this.expectIdentifierText('updated column');
            this.expectOperator('=');
            values.push({ column, value: this.parseValue() });
        } while (this.matchPunctuation(','));
        this.expectKeyword('WHERE');
        const rowId = this.parseRowIdPredicate();
        let end = rowId.span;
        let at: VersionExpr | undefined;
        let author: AuthorExpr | undefined;
        while (!this.isEof() && !this.checkPunctuation(';') && !this.checkPunctuation(')')) {
            if (this.matchKeyword('AT')) {
                at = this.parseVersion();
                end = at.span;
            } else if (this.matchKeyword('BY')) {
                author = this.parseAuthor();
                end = author.span;
            } else {
                this.diagnostics.add('PARSE_UNEXPECTED_TOKEN', `Unexpected UPDATE clause '${this.peek().text}'`, this.peek().span);
                this.advance();
            }
        }
        const stmt: UpdateStatement = { kind: 'update', table, values, rowId, span: combineSpans(start, end) };
        if (author !== undefined) stmt.author = author;
        if (at !== undefined) stmt.at = at;
        return stmt;
    }

    private parseDelete(start: TextSpan, defaultGroup?: NameOrHashRef): DeleteStatement {
        this.expectKeyword('FROM');
        const table = this.parseTableRef(defaultGroup);
        this.expectKeyword('WHERE');
        const rowId = this.parseRowIdPredicate();
        let end = rowId.span;
        let at: VersionExpr | undefined;
        let author: AuthorExpr | undefined;
        while (!this.isEof() && !this.checkPunctuation(';') && !this.checkPunctuation(')')) {
            if (this.matchKeyword('AT')) {
                at = this.parseVersion();
                end = at.span;
            } else if (this.matchKeyword('BY')) {
                author = this.parseAuthor();
                end = author.span;
            } else {
                this.diagnostics.add('PARSE_UNEXPECTED_TOKEN', `Unexpected DELETE clause '${this.peek().text}'`, this.peek().span);
                this.advance();
            }
        }
        const stmt: DeleteStatement = { kind: 'delete', table, rowId, span: combineSpans(start, end) };
        if (author !== undefined) stmt.author = author;
        if (at !== undefined) stmt.at = at;
        return stmt;
    }

    private parseBundle(start: TextSpan): BundleStatement {
        this.expectKeyword('ON');
        const group = this.parseNameOrHash();
        this.expectPunctuation('(');
        const writes: BundleWriteStatement[] = [];
        while (!this.checkPunctuation(')') && !this.isEof()) {
            let write: BundleWriteStatement | undefined;
            if (this.matchKeyword('INSERT')) write = this.parseInsert(this.previous().span, group);
            else if (this.matchKeyword('UPDATE')) write = this.parseUpdate(this.previous().span, group);
            else if (this.matchKeyword('DELETE')) write = this.parseDelete(this.previous().span, group);
            else {
                this.diagnostics.add('PARSE_UNEXPECTED_TOKEN', `Unexpected BUNDLE statement '${this.peek().text}'`, this.peek().span);
                this.advance();
            }
            if (write !== undefined) {
                // A bundle is a single signed op with one author; put BY on the
                // BUNDLE, not on individual writes.
                if (write.author !== undefined) {
                    this.diagnostics.add('PARSE_UNEXPECTED_TOKEN', 'BY is not allowed on a bundle inner write; put BY on the BUNDLE', write.author.span);
                    delete write.author;
                }
                writes.push(write);
            }
            this.matchPunctuation(';');
        }
        let end = this.expectPunctuation(')').span;
        let at: VersionExpr | undefined;
        let author: AuthorExpr | undefined;
        while (!this.isEof() && !this.checkPunctuation(';')) {
            if (this.matchKeyword('AT')) {
                at = this.parseVersion();
                end = at.span;
            } else if (this.matchKeyword('BY')) {
                author = this.parseAuthor();
                end = author.span;
            } else {
                this.diagnostics.add('PARSE_UNEXPECTED_TOKEN', `Unexpected BUNDLE clause '${this.peek().text}'`, this.peek().span);
                this.advance();
            }
        }
        const stmt: BundleStatement = { kind: 'bundle', group, writes, span: combineSpans(start, end) };
        if (author !== undefined) stmt.author = author;
        if (at !== undefined) stmt.at = at;
        return stmt;
    }

    private parseSetView(start: TextSpan): SetViewStatement {
        this.expectKeyword('AT');
        const at = this.parseVersion();
        let end = at.span;
        let from: VersionExpr | undefined;

        if (this.matchKeyword('FROM')) {
            from = this.parseVersion();
            end = from.span;
        }

        const stmt: SetViewStatement = { kind: 'set-view', at, span: combineSpans(start, end) };
        if (from !== undefined) stmt.from = from;
        return stmt;
    }

    private parseSelect(start: TextSpan): SelectStatement {
        let projection: '*' | string[];
        if (this.matchOperator('*')) {
            projection = '*';
        } else {
            projection = this.parseIdentifierList('projection');
        }
        this.expectKeyword('FROM');
        const table = this.parseTableRef();
        let where: PredicateExpr | undefined;
        const orderBy: SelectStatement['orderBy'] = [];
        let limit: number | undefined;
        let offset: number | undefined;
        let at: VersionExpr | undefined;
        let from: VersionExpr | undefined;
        let end = table.span;

        while (!this.isEof() && !this.checkPunctuation(';')) {
            if (this.matchKeyword('WHERE')) {
                where = this.parsePredicate();
                end = where.span;
            } else if (this.matchKeyword('ORDER')) {
                this.expectKeyword('BY');
                do {
                    const col = this.expectIdentifierToken('order column');
                    let dir: 'asc' | 'desc' | undefined;
                    if (this.matchKeyword('ASC')) dir = 'asc';
                    else if (this.matchKeyword('DESC')) dir = 'desc';
                    const item: { column: string; dir?: 'asc' | 'desc'; span: TextSpan } = { column: col.text, span: col.span };
                    if (dir !== undefined) item.dir = dir;
                    orderBy.push(item);
                    end = col.span;
                } while (this.matchPunctuation(','));
            } else if (this.matchKeyword('LIMIT')) {
                limit = this.expectInteger('LIMIT');
                end = this.previous().span;
            } else if (this.matchKeyword('OFFSET')) {
                offset = this.expectInteger('OFFSET');
                end = this.previous().span;
            } else if (this.matchKeyword('AT')) {
                at = this.parseVersion();
                end = at.span;
            } else if (this.matchKeyword('FROM')) {
                from = this.parseVersion();
                end = from.span;
            } else {
                this.diagnostics.add('PARSE_UNEXPECTED_TOKEN', `Unexpected SELECT clause '${this.peek().text}'`, this.peek().span);
                this.advance();
            }
        }

        const stmt: SelectStatement = { kind: 'select', projection, table, orderBy, span: combineSpans(start, end) };
        if (where !== undefined) stmt.where = where;
        if (limit !== undefined) stmt.limit = limit;
        if (offset !== undefined) stmt.offset = offset;
        if (at !== undefined) stmt.at = at;
        if (from !== undefined) stmt.from = from;
        return stmt;
    }

    private parseLog(start: TextSpan): LogStatement {
        const target = this.parseNameOrHash();
        let at: VersionExpr | undefined;
        let from: VersionExpr | undefined;
        let limit: number | undefined;
        let offset: number | undefined;
        let end = target.span;
        while (!this.isEof() && !this.checkPunctuation(';')) {
            if (this.matchKeyword('AT')) {
                at = this.parseVersion();
                end = at.span;
            } else if (this.matchKeyword('FROM')) {
                from = this.parseVersion();
                end = from.span;
            } else if (this.matchKeyword('LIMIT')) {
                limit = this.expectInteger('LIMIT');
                end = this.previous().span;
            } else if (this.matchKeyword('OFFSET')) {
                offset = this.expectInteger('OFFSET');
                end = this.previous().span;
            } else {
                this.diagnostics.add('PARSE_UNEXPECTED_TOKEN', `Unexpected LOG clause '${this.peek().text}'`, this.peek().span);
                this.advance();
            }
        }
        const stmt: LogStatement = { kind: 'log', target, span: combineSpans(start, end) };
        if (at !== undefined) stmt.at = at;
        if (from !== undefined) stmt.from = from;
        if (limit !== undefined) stmt.limit = limit;
        if (offset !== undefined) stmt.offset = offset;
        return stmt;
    }

    private parsePredicate(): PredicateExpr {
        return this.toPredicate(this.parseExpr());
    }

    // Conditions and values share one precedence-climbing grammar, loosest
    // to tightest: OR, AND, NOT, comparison / LIKE, + -, *, unary minus,
    // primary. toPredicate / toOperand then sort the result into the AST.
    private parseExpr(): Expr {
        return this.parseOrExpr();
    }

    // Only an unparenthesized chain becomes one group: `(A AND B) AND C`
    // keeps its nesting, so the AST mirrors the text.
    private parseOrExpr(): Expr {
        const first = this.parseAndExpr();
        if (!this.checkKeyword('OR')) return first;
        const args = [first];
        while (this.matchKeyword('OR')) args.push(this.parseAndExpr());
        return { e: 'or', args, span: combineSpans(first.span, args[args.length - 1].span) };
    }

    private parseAndExpr(): Expr {
        const first = this.parseNotExpr();
        if (!this.checkKeyword('AND')) return first;
        const args = [first];
        while (this.matchKeyword('AND')) args.push(this.parseNotExpr());
        return { e: 'and', args, span: combineSpans(first.span, args[args.length - 1].span) };
    }

    private parseNotExpr(): Expr {
        if (this.matchKeyword('NOT')) {
            const start = this.previous().span;
            const arg = this.parseNotExpr();
            return { e: 'not', arg, span: combineSpans(start, arg.span) };
        }
        return this.parseCmpExpr();
    }

    private parseCmpExpr(): Expr {
        const left = this.parseAddExpr();
        if (this.checkKind('operator') && (CMP_OPERATORS as readonly string[]).includes(this.peek().text)) {
            const op = this.advance().text as CmpOperator;
            const right = this.parseAddExpr();
            return { e: 'cmp', op, left, right, span: combineSpans(left.span, right.span) };
        }
        if (this.matchKeyword('LIKE')) {
            const pattern = this.parseAddExpr();
            const like: Extract<Expr, { e: 'like' }> = { e: 'like', left, pattern, span: combineSpans(left.span, pattern.span) };
            // ESCAPE is contextual (not reserved): only meaningful right after a LIKE pattern.
            if (this.checkKind('identifier') && !this.peek().quoted && this.peek().upper === 'ESCAPE') {
                this.advance();
                const tok = this.peek();
                if (tok.kind === 'string') {
                    this.advance();
                    like.escape = tok.value as string;
                    like.span = combineSpans(left.span, tok.span);
                } else {
                    this.diagnostics.add('PARSE_EXPECTED_TOKEN', 'ESCAPE expects a string literal', tok.span);
                }
            }
            return like;
        }
        if (this.matchKeyword('IS')) {
            const not = this.matchKeyword('NOT');
            const span = combineSpans(left.span, this.expectKeyword('NULL').span);
            const column = this.toOperand(left);
            if (column.kind !== 'column') {
                this.diagnostics.add('PARSE_EXPECTED_TOKEN', 'IS NULL takes a column on its left', left.span);
                return { e: 'pred', pred: { kind: 'true', span }, span };
            }
            return { e: 'pred', pred: { kind: 'isNull', column, not, span }, span };
        }
        // IN is contextual (not reserved): an operator only after an operand
        // inside an EXISTS filter, and an ordinary name everywhere else.
        if (this.existsFilters > 0 && this.checkContextual('IN')) {
            this.advance();
            this.expectPunctuation('(');
            const values = [this.parseAddExpr()];
            while (this.matchPunctuation(',')) values.push(this.parseAddExpr());
            const end = this.expectPunctuation(')').span;
            return { e: 'in', left, values, span: combineSpans(left.span, end) };
        }
        return left;
    }

    private parseAddExpr(): Expr {
        let left = this.parseMulExpr();
        while (this.checkOperator('+') || this.checkOperator('-')) {
            const op = this.advance().text as '+' | '-';
            const right = this.parseMulExpr();
            left = { e: 'arith', op, left, right, span: combineSpans(left.span, right.span) };
        }
        return left;
    }

    private parseMulExpr(): Expr {
        let left = this.parseUnaryExpr();
        while (this.matchOperator('*')) {
            const right = this.parseUnaryExpr();
            left = { e: 'arith', op: '*', left, right, span: combineSpans(left.span, right.span) };
        }
        return left;
    }

    private parseUnaryExpr(): Expr {
        if (this.matchOperator('-')) {
            const start = this.previous().span;
            const arg = this.parseUnaryExpr();
            return { e: 'neg', arg, span: combineSpans(start, arg.span) };
        }
        return this.parsePrimaryExpr();
    }

    private parsePrimaryExpr(): Expr {
        if (this.matchPunctuation('(')) {
            const start = this.previous().span;
            const inner = this.parseExpr();
            const end = this.expectPunctuation(')').span;
            return { e: 'paren', inner, span: combineSpans(start, end) };
        }
        if (this.matchKeyword('EXISTS')) {
            const pred = this.parseExistsRest(this.previous().span);
            return { e: 'pred', pred, span: pred.span };
        }
        const tok = this.peek();
        if (tok.kind === 'identifier' && !tok.quoted && this.peekNext().text === '(' && tok.upper === 'LENGTH') {
            this.advance();
            this.expectPunctuation('(');
            const arg = this.parseExpr();
            const end = this.expectPunctuation(')').span;
            return { e: 'length', arg, span: combineSpans(tok.span, end) };
        }
        if (tok.kind === 'identifier' && this.peekNext().text !== '(') {
            this.advance();
            return { e: 'operand', operand: this.columnRef(tok), span: tok.span };
        }
        const value = this.parseValue();
        return { e: 'operand', operand: value, span: value.span };
    }

    // EXISTS (table [AS alias] WHERE filter): the parenthesis that matches
    // `EXISTS (` ends the atom, and every parenthesis inside it groups.
    //
    // The form without parentheses, `EXISTS table [AS alias] WHERE condition`,
    // is not accepted: its WHERE took the rest of the condition. It is still
    // read to the end, to report one error that shows the new form.
    private parseExistsRest(start: TextSpan): PredicateExpr {
        if (this.existsFilters > 0) {
            this.diagnostics.add('PARSE_UNEXPECTED_TOKEN', 'EXISTS cannot appear inside the filter of another EXISTS', start);
        }
        const delimited = this.matchPunctuation('(');
        const table = this.expectIdentifierToken('EXISTS table');
        let alias: string | undefined;
        if (this.matchKeyword('AS')) {
            alias = this.expectIdentifierToken('EXISTS alias').text;
        }
        if (!delimited) {
            const shown = alias !== undefined ? `${table.text} AS ${alias}` : table.text;
            this.diagnostics.add('PARSE_EXPECTED_TOKEN',
                `EXISTS takes its table and filter in parentheses: write EXISTS (${shown} WHERE ...)`, combineSpans(start, table.span));
        }
        let where: PredicateExpr | undefined;
        let end = alias !== undefined ? this.previous().span : table.span;
        if (this.matchKeyword('WHERE')) {
            this.existsFilters++;
            where = this.parsePredicate();
            this.existsFilters--;
            end = where.span;
        }
        if (where === undefined) {
            this.diagnostics.add('PARSE_EXPECTED_TOKEN', 'EXISTS requires a WHERE clause', table.span);
            where = { kind: 'false', span: table.span };
        }
        if (delimited) end = this.expectPunctuation(')').span;
        return { kind: 'exists', table: table.text, alias, where, span: combineSpans(start, end) };
    }

    private columnRef(tok: Token): OperandExpr {
        const dot = tok.text.lastIndexOf('.');
        if (dot >= 0) {
            return { kind: 'column', table: tok.text.substring(0, dot), name: tok.text.substring(dot + 1), span: tok.span };
        }
        return { kind: 'column', name: tok.text, span: tok.span };
    }

    private toPredicate(expr: Expr): PredicateExpr {
        switch (expr.e) {
            case 'paren':
                return { ...this.toPredicate(expr.inner), span: expr.span };
            case 'or':
            case 'and':
                return { kind: expr.e, args: expr.args.map((a) => this.toPredicate(a)), span: expr.span };
            case 'not':
                return { kind: 'not', arg: this.toPredicate(expr.arg), span: expr.span };
            case 'cmp':
                return { kind: 'comparison', op: expr.op, left: this.toOperand(expr.left), right: this.toOperand(expr.right), span: expr.span };
            case 'like': {
                const like: Extract<PredicateExpr, { kind: 'like' }> = {
                    kind: 'like', left: this.toOperand(expr.left), pattern: this.toOperand(expr.pattern), span: expr.span,
                };
                if (expr.escape !== undefined) like.escape = expr.escape;
                return like;
            }
            case 'in':
                return { kind: 'in', left: this.toOperand(expr.left), values: expr.values.map((v) => this.toOperand(v)), span: expr.span };
            case 'pred':
                return expr.pred;
            case 'operand':
                if (expr.operand.kind === 'literal' && expr.operand.value === true) return { kind: 'true', span: expr.span };
                if (expr.operand.kind === 'literal' && expr.operand.value === false) return { kind: 'false', span: expr.span };
                break;
        }
        this.diagnostics.add('PARSE_EXPECTED_TOKEN', 'Expected a condition, got a value', expr.span);
        return { kind: 'true', span: expr.span };
    }

    private toOperand(expr: Expr): OperandExpr {
        switch (expr.e) {
            case 'paren':
                return { ...this.toOperand(expr.inner), span: expr.span };
            case 'arith':
                return { kind: 'arith', op: expr.op, left: this.toOperand(expr.left), right: this.toOperand(expr.right), span: expr.span };
            case 'length':
                return { kind: 'length', arg: this.toOperand(expr.arg), span: expr.span };
            case 'neg': {
                const arg = this.toOperand(expr.arg);
                if (arg.kind === 'literal' && typeof arg.value === 'number') {
                    return { kind: 'literal', value: negate(arg.value), span: expr.span };
                }
                this.diagnostics.add('PARSE_EXPECTED_TOKEN', 'Unary minus applies only to numeric literals (write 0 - x)', expr.span);
                return arg;
            }
            case 'operand':
                return expr.operand;
        }
        this.diagnostics.add('PARSE_EXPECTED_TOKEN', 'Expected a value, got a condition', expr.span);
        return { kind: 'literal', value: null, span: expr.span };
    }

    private parseValue(): ValueExpr {
        const tok = this.peek();
        if (tok.kind === 'identifier' && this.peekNext().text === '(') {
            return this.parseValueCall();
        }
        if (tok.kind === 'operator' && tok.text === '-' && this.peekNext().kind === 'number') {
            this.advance();
            const num = this.advance();
            return { kind: 'literal', value: negate(num.value as number), span: combineSpans(tok.span, num.span) };
        }
        if (tok.kind === 'keyword' && tok.upper === 'JSON' && this.peekNext().kind === 'string') {
            return this.parseJsonText();
        }
        if (tok.kind === 'string' || tok.kind === 'number' ||
            (tok.kind === 'keyword' && ['TRUE', 'FALSE', 'NULL'].includes(tok.upper))) {
            this.advance();
            return { kind: 'literal', value: tok.value as json.Literal | null, span: tok.span };
        }
        if (tok.kind === 'variable') {
            this.advance();
            const raw = tok.text.substring(1);
            const dot = raw.indexOf('.');
            if (dot === -1) return { kind: 'variable', name: raw, span: tok.span };
            return {
                kind: 'variable',
                name: raw.substring(0, dot),
                field: raw.substring(dot + 1),
                span: tok.span,
            };
        }
        if (this.checkKind('hash')) {
            const hashTok = this.advance();
            return { kind: 'hash', prefix: hashTok.text.substring(1), span: hashTok.span };
        }
        if (this.checkKind('param')) {
            const paramTok = this.advance();
            const name = paramTok.text.substring(1);
            const constant = this.constants.get(name);
            if (constant !== undefined) {
                return { kind: 'literal', value: constant.value, constant: name, span: paramTok.span };
            }
            return { kind: 'param', name, span: paramTok.span };
        }
        if (this.checkPunctuation('[') || this.checkPunctuation('{')) {
            return this.parseJsonValue();
        }
        this.diagnostics.add('PARSE_EXPECTED_TOKEN', `Expected literal or variable, got '${tok.text}'`, tok.span);
        this.advance();
        return { kind: 'literal', value: null, span: tok.span };
    }

    private parseValueCall(): ValueExpr {
        const name = this.expectIdentifierToken('value function');
        this.expectPunctuation('(');
        const args: ValueExpr[] = [];
        if (!this.checkPunctuation(')')) {
            do {
                args.push(this.parseValue());
            } while (this.matchPunctuation(','));
        }
        const end = this.expectPunctuation(')').span;
        if (name.text !== 'publicKey') {
            this.diagnostics.add('PARSE_EXPECTED_TOKEN', `Unknown value function '${name.text}'`, name.span);
        }
        if (name.text === 'publicKey' && args.length !== 1) {
            this.diagnostics.add('PARSE_EXPECTED_TOKEN', 'publicKey() expects exactly one argument', combineSpans(name.span, end));
        }
        return { kind: 'call', name: name.text, args, span: combineSpans(name.span, end) };
    }

    private parseJsonValue(): ValueExpr {
        const start = this.peek();
        const open = start.text;
        const close = open === '[' ? ']' : '}';
        let depth = 0;
        let raw = '';
        let end = start.span;
        do {
            const tok = this.advance();
            raw += tok.text;
            end = tok.span;
            if (tok.text === open) depth += 1;
            if (tok.text === close) depth -= 1;
        } while (!this.isEof() && depth > 0);
        const span = combineSpans(start.span, end);
        let value: unknown;
        try {
            value = JSON.parse(raw);
        } catch {
            this.diagnostics.add('PARSE_UNEXPECTED_TOKEN', `Invalid JSON literal (write values with strings or objects as JSON '...')`, span);
            return { kind: 'literal', value: null, span };
        }
        return this.jsonLiteral(value, span);
    }

    // JSON '<json text>': the text is an ordinary string, so any JSON value can be written.
    private parseJsonText(): ValueExpr {
        const keyword = this.advance();
        const text = this.advance();
        const span = combineSpans(keyword.span, text.span);
        let value: unknown;
        try {
            value = JSON.parse(text.value as string);
        } catch (e) {
            this.diagnostics.add('PARSE_UNEXPECTED_TOKEN', `Invalid JSON in JSON literal: ${e instanceof Error ? e.message : String(e)}`, text.span);
            return { kind: 'literal', value: null, span };
        }
        return this.jsonLiteral(value, span);
    }

    private jsonLiteral(value: unknown, span: TextSpan): ValueExpr {
        if (!json.isLiteral(value)) {
            this.diagnostics.add('PARSE_UNEXPECTED_TOKEN', 'JSON values cannot contain null or non-finite numbers (write NULL for a missing value)', span);
            return { kind: 'literal', value: null, span };
        }
        return { kind: 'literal', value, span };
    }

    private parseAuthor(): AuthorExpr {
        const start = this.peek().span;
        if (this.matchKeyword('NOBODY')) return { kind: 'nobody', span: this.previous().span };
        if (this.checkKind('variable')) {
            const tok = this.advance();
            return { kind: 'variable', name: tok.text.substring(1), span: tok.span };
        }
        if (this.checkKind('hash')) {
            const tok = this.advance();
            return { kind: 'hash', prefix: tok.text.substring(1), span: tok.span };
        }
        this.diagnostics.add('PARSE_EXPECTED_TOKEN', 'Expected $identity, #keyid or NOBODY after BY', start);
        return { kind: 'nobody', span: start };
    }

    private parseVersion(): VersionExpr {
        if (this.matchKeyword('LATEST')) return { kind: 'latest', span: this.previous().span };
        if (this.checkKind('hash')) {
            const hash = this.parseHashRef();
            return { kind: 'hash', hash, span: hash.span };
        }
        const start = this.expectPunctuation('{').span;
        const members: VersionMember[] = [];
        if (!this.checkPunctuation('}')) {
            do {
                members.push(this.parseVersionMember());
            } while (this.matchPunctuation(','));
        }
        const end = this.expectPunctuation('}').span;
        return { kind: 'set', members, span: combineSpans(start, end) };
    }

    private parseVersionMember(): VersionMember {
        if (this.checkKind('hash')) return this.parseHashRef();
        const tok = this.expectIdentifierToken('version member');
        return this.nameRef(tok.text, tok.span);
    }

    private parseRowIdPredicate(): NameOrHashRef | ValueExpr {
        const field = this.expectIdentifierToken('row id field');
        if (field.text !== 'rowId') {
            this.diagnostics.add('PARSE_EXPECTED_TOKEN', "Expected rowId predicate", field.span);
        }
        this.expectOperator('=');
        if (this.checkKind('hash')) return this.parseHashRef();
        if (this.checkKind('identifier')) {
            const tok = this.advance();
            return this.nameRef(tok.text, tok.span);
        }
        return this.parseValue();
    }

    private parseQualifiedColumn(): { table: string; column: string; span: TextSpan } {
        const tok = this.expectIdentifierToken('qualified column');
        const parts = tok.text.split('.');
        if (parts.length !== 2) {
            this.diagnostics.add('PARSE_EXPECTED_TOKEN', 'Expected qualified column in the form table.column', tok.span);
            return { table: tok.text, column: tok.text, span: tok.span };
        }
        return { table: parts[0], column: parts[1], span: tok.span };
    }

    private parseTableRef(defaultGroup?: NameOrHashRef): TableRef {
        const tok = this.expectIdentifierToken('table reference');
        const parts = tok.text.split('.');
        if (parts.length === 1 && defaultGroup !== undefined) {
            return { group: defaultGroup, table: tok.text, span: combineSpans(defaultGroup.span, tok.span) };
        }
        if (parts.length === 1) {
            return { table: tok.text, span: tok.span };
        }
        if (parts.length === 3) {
            return {
                database: this.nameRef(parts[0], tok.span),
                group: this.nameRef(parts[1], tok.span),
                table: parts[2],
                span: tok.span,
            };
        }
        if (parts.length !== 2) {
            this.diagnostics.add('PARSE_EXPECTED_TOKEN', 'Expected table reference in the form [db.]group.table', tok.span);
        }
        return { group: this.nameRef(parts[0], tok.span), table: parts[parts.length - 1], span: tok.span };
    }

    private parseNameOrHash(): NameOrHashRef {
        if (this.checkKind('hash')) return this.parseHashRef();
        if (this.checkKind('name')) {
            const tok = this.advance();
            const { key, path } = this.keyedName(tok);
            return { ...this.nameRef(path, tok.span), key };
        }
        const tok = this.expectIdentifierToken('name or hash reference');
        return this.nameRef(tok.text, tok.span);
    }

    // The name a statement creates or imports: `$key:path`. The key is always
    // written: it says whose the name is, and it is the key that signs.
    private parseNewName(label: string): { name: string; key?: KeyRef } {
        if (this.checkKind('name')) {
            const { key, path } = this.keyedName(this.advance());
            return { name: path, key };
        }
        if (this.checkKind('identifier')) {
            const tok = this.advance();
            this.diagnostics.add('PARSE_EXPECTED_TOKEN',
                `The ${label} '${tok.text}' has no key: a name says whose it is, as in $me:${tok.text} or $label:${tok.text}`, tok.span);
            return { name: tok.text };
        }
        return { name: this.expectIdentifierText(label) };
    }

    // `$label:path` or `#keyid:path`, as the lexer read it.
    private keyedName(tok: Token): { key: KeyRef; path: string } {
        const colon = tok.text.indexOf(':');
        const written = tok.text.substring(1, colon);
        const key: KeyRef = tok.text.startsWith('$')
            ? { kind: 'variable', name: written, span: tok.span }
            : { kind: 'hash', prefix: written, span: tok.span };
        return { key, path: tok.text.substring(colon + 1) };
    }

    private parseHashRef(): HashRef {
        const tok = this.expectKind('hash', 'hash reference');
        return { kind: 'hash', prefix: tok.text.substring(1), span: tok.span };
    }

    private nameRef(text: string, span: TextSpan): NameRef {
        return { kind: 'name', text, parts: text.split('.'), span };
    }

    private parseIdentifierList(label: string): string[] {
        const items: string[] = [];
        if (!this.checkPunctuation(')') && !this.checkKeyword('FROM')) {
            do {
                items.push(this.expectIdentifierText(label));
            } while (this.matchPunctuation(','));
        }
        return items;
    }

    private columnTypeFromToken(tok: Token): ColumnTypeName {
        const type = tok.quoted ? '' : tok.upper.toLowerCase();
        if (['string', 'integer', 'float', 'boolean', 'json', 'bigint', 'decimal', 'bytes', 'identity'].includes(type)) return type as ColumnTypeName;
        this.diagnostics.add('PARSE_EXPECTED_TOKEN', `Expected column type, got '${tok.text}'`, tok.span);
        return 'string';
    }

    // Parse a column type name plus its optional parenthesized parameters:
    //   STRING(n) / BYTES(n)  -> constraints.maxLength = n
    //   DECIMAL(p, s)         -> constraints.precision = p, constraints.scale = s
    //   DECIMAL(*, s)         -> constraints.scale = s (no precision limit)
    // (SQL-standard order: precision then scale; both positions required.)
    private parseColumnType(): { type: ColumnTypeName; constraints?: ColumnConstraintsExpr; span: TextSpan } {
        const typeTok = this.advance();
        const type = this.columnTypeFromToken(typeTok);
        let end = typeTok.span;
        let constraints: ColumnConstraintsExpr | undefined;

        if (type === 'string' || type === 'bytes') {
            if (this.matchPunctuation('(')) {
                const n = this.expectInteger(type === 'string' ? 'string length' : 'bytes length');
                end = this.expectPunctuation(')').span;
                constraints = { maxLength: n };
            }
        } else if (type === 'decimal') {
            this.expectPunctuation('(');
            const precision = this.matchOperator('*') ? undefined : this.expectInteger('decimal precision');
            this.expectPunctuation(',');
            const scale = this.expectInteger('decimal scale');
            end = this.expectPunctuation(')').span;
            constraints = precision !== undefined ? { precision, scale } : { scale };
        }

        return constraints !== undefined
            ? { type, constraints, span: combineSpans(typeTok.span, end) }
            : { type, span: combineSpans(typeTok.span, end) };
    }

    private parseAllowRule(): AllowRuleExpr {
        const start = this.expectKeyword('ALLOW').span;
        const op = this.opTag(this.expectIdentifierLike('allow op').text);
        this.expectKeyword('IF');
        const predicate = this.parsePredicate();
        return { op, predicate, span: combineSpans(start, predicate.span) };
    }

    private validateAllowRules(rules: AllowRuleExpr[]): void {
        const seen = new Map<AllowOp, TextSpan>();
        const allRule = rules.find((rule) => rule.op === 'all');
        const specificRule = rules.find((rule) => rule.op !== 'all');

        for (const rule of rules) {
            if (seen.has(rule.op)) {
                this.diagnostics.add('PARSE_EXPECTED_TOKEN', `Duplicate ALLOW ${rule.op} rule`, rule.span);
            }
            seen.set(rule.op, rule.span);
        }

        if (allRule !== undefined && specificRule !== undefined) {
            this.diagnostics.add('PARSE_EXPECTED_TOKEN',
                'ALLOW all cannot be combined with operation-specific ALLOW rules',
                specificRule.span);
        }
    }

    private opTag(text: string): AllowOp {
        const tag = text.toLowerCase();
        if (tag === 'insert' || tag === 'update' || tag === 'delete' || tag === 'all') return tag;
        this.diagnostics.add('PARSE_EXPECTED_TOKEN', `Unknown allow op '${text}'`, this.previous().span);
        return 'all';
    }

    private expectInteger(label: string): number {
        const tok = this.expectKind('number', `${label} integer`);
        const n = Number(tok.value);
        if (!Number.isInteger(n) || n < 0) {
            this.diagnostics.add('PARSE_EXPECTED_TOKEN', `${label} must be a non-negative integer`, tok.span);
            return 0;
        }
        return n;
    }

    private consumeSemicolons(): void {
        while (this.matchPunctuation(';')) {}
    }

    private synchronizeStatement(): void {
        while (!this.isEof() && !this.checkPunctuation(';')) this.advance();
        this.matchPunctuation(';');
    }

    private expected(expected: string): void {
        this.diagnostics.add('PARSE_EXPECTED_TOKEN', `Expected ${expected}, got '${this.peek().text}'`, this.peek().span);
    }

    private expectKeyword(keyword: string): Token {
        if (this.matchKeyword(keyword)) return this.previous();
        this.expected(keyword);
        return this.peek();
    }

    private expectPunctuation(text: string): Token {
        if (this.matchPunctuation(text)) return this.previous();
        this.expected(`'${text}'`);
        return this.peek();
    }

    private expectOperator(text: string): Token {
        if (this.matchOperator(text)) return this.previous();
        this.expected(`'${text}'`);
        return this.peek();
    }

    private expectIdentifierText(label: string): string {
        return this.expectIdentifierToken(label).text;
    }

    private expectIdentifierToken(label: string): Token {
        return this.expectKind('identifier', label);
    }

    private expectIdentifierLike(label: string): Token {
        if (this.checkKind('identifier') || this.checkKind('keyword')) return this.advance();
        this.expected(label);
        return this.peek();
    }

    private expectKind(kind: Token['kind'], label: string): Token {
        if (this.checkKind(kind)) return this.advance();
        this.expected(label);
        return this.peek();
    }

    private matchKeyword(keyword: string): boolean {
        if (this.checkKeyword(keyword)) {
            this.advance();
            return true;
        }
        return false;
    }

    private matchPunctuation(text: string): boolean {
        if (this.checkPunctuation(text)) {
            this.advance();
            return true;
        }
        return false;
    }

    private matchOperator(text: string): boolean {
        if (this.checkKind('operator') && this.peek().text === text) {
            this.advance();
            return true;
        }
        return false;
    }

    private checkOperator(text: string): boolean {
        return this.checkKind('operator') && this.peek().text === text;
    }

    private checkKeyword(keyword: string): boolean {
        return this.peek().kind === 'keyword' && this.peek().upper === keyword;
    }

    private checkPunctuation(text: string): boolean {
        return this.peek().kind === 'punctuation' && this.peek().text === text;
    }

    private checkKind(kind: Token['kind']): boolean {
        return this.peek().kind === kind;
    }

    private isEof(): boolean {
        return this.peek().kind === 'eof';
    }

    private peek(): Token {
        return this.tokens[this.pos];
    }

    private peekNext(): Token {
        return this.peekAt(1);
    }

    private peekAt(offset: number): Token {
        return this.tokens[this.pos + offset] ?? this.tokens[this.tokens.length - 1];
    }

    // In `BIND a => x, b => y`, a comma continues the list only when another
    // `alias =>` follows it; otherwise it ends the catalog body item.
    private continuesBindList(): boolean {
        return this.checkPunctuation(',')
            && this.peekAt(1).kind === 'identifier'
            && this.peekAt(2).kind === 'operator' && this.peekAt(2).text === '=>';
    }

    private previous(): Token {
        return this.tokens[this.pos - 1];
    }

    private advance(): Token {
        if (!this.isEof()) this.pos += 1;
        return this.previous();
    }
}

// A name or a hash written on its own, as a command takes it outside a
// statement: `$mb:comms/chat`, `#9c1f:comms/chat`, an alias, or `#hash`.
// Nothing is checked here: what it names is looked up by whoever asked.
export function parseRef(text: string): NameOrHashRef {
    const span: TextSpan = { start: 0, end: text.length, line: 1, column: 1 };
    const colon = text.indexOf(':');
    if (colon > 1 && (text.startsWith('$') || text.startsWith('#'))) {
        const written = text.substring(1, colon);
        const key: KeyRef = text.startsWith('$') ? { kind: 'variable', name: written, span } : { kind: 'hash', prefix: written, span };
        const path = text.substring(colon + 1);
        return { kind: 'name', text: path, parts: path.split('.'), key, span };
    }
    if (text.startsWith('#')) return { kind: 'hash', prefix: text.slice(1), span };
    return { kind: 'name', text, parts: text.split('.'), span };
}

export function parseScript(text: string, options?: ParseOptions): Result<AstScript> {
    const lexed = lex(text);
    if (!lexed.ok) return lexed;
    return new Parser(text, lexed.value, options).parseScript();
}

export function parseStatement(text: string, options?: ParseOptions): Result<AstStatement> {
    const parsed = parseScript(text, options);
    if (!parsed.ok) return parsed;
    if (parsed.value.statements.length !== 1) {
        const diagnostics = new DiagnosticBag();
        diagnostics.add('PARSE_EXPECTED_TOKEN', `Expected one statement, got ${parsed.value.statements.length}`, parsed.value.span);
        return err(diagnostics.all());
    }
    return ok(parsed.value.statements[0]);
}
