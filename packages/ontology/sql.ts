import { InvalidInput } from '../core/identity.js';
import type { Ontology } from './model.js';

export type SqlParamValue = string | number | boolean | null;

export interface ParsedOntologySql {
  sql: string;
  objectTypes: string[];
  interfaces: string[];
  linkTypes: string[];
  declaredDefaults: Record<string, SqlParamValue>;
  parameterNames: string[];
}

type SqlTokenKind = 'word' | 'dquote' | 'bquote' | 'string' | 'param' | 'number' | 'punct' | 'other';
interface SqlToken {
  kind: SqlTokenKind;
  raw: string;
  value: string;
  upper: string;
}

const FORBIDDEN_SQL_KEYWORDS = new Set([
  'INSERT', 'UPDATE', 'DELETE', 'MERGE', 'CREATE', 'DROP', 'ALTER', 'TRUNCATE',
  'COPY', 'GRANT', 'REVOKE', 'SET', 'RESET', 'SHOW', 'PRAGMA', 'ATTACH', 'DETACH',
  'CALL', 'EXEC', 'EXECUTE', 'EXPLAIN', 'VACUUM', 'ANALYZE', 'LOAD', 'INSTALL', 'INTO',
]);

const FORBIDDEN_SQL_SCHEMAS = new Set([
  'information_schema', 'pg_catalog', 'pg_toast', 'datafusion', 'sys',
]);

const FORBIDDEN_SQL_FUNCTIONS = new Set([
  'range', 'generate_series',
]);

const FROM_CLAUSE_END_WORDS = new Set([
  'WHERE', 'GROUP', 'ORDER', 'HAVING', 'LIMIT', 'OFFSET', 'FETCH',
  'UNION', 'INTERSECT', 'EXCEPT', 'WINDOW', 'QUALIFY', 'SET', 'VALUES',
]);

const TABLE_CLAUSE_STOP_WORDS = new Set([
  ...FROM_CLAUSE_END_WORDS,
  'ON', 'USING', 'INNER', 'LEFT', 'RIGHT', 'FULL', 'CROSS', 'NATURAL',
  'JOIN', 'OUTER', 'SEMI', 'ANTI', 'LATERAL',
]);

const EXPR_FROM_FUNCTIONS = new Set(['EXTRACT', 'TRIM', 'SUBSTRING', 'OVERLAY', 'POSITION']);

function tokenizeOntologySql(input: string, preserveParamPrefix = false): SqlToken[] {
  const tokens: SqlToken[] = [];
  let i = 0;
  const n = input.length;
  while (i < n) {
    const ch = input[i]!;
    if (/\s/.test(ch)) { i++; continue; }
    // Line comment --
    if (ch === '-' && input[i + 1] === '-') {
      i += 2;
      while (i < n && input[i] !== '\n') i++;
      continue;
    }
    // Block comment /* ... */
    if (ch === '/' && input[i + 1] === '*') {
      const end = input.indexOf('*/', i + 2);
      if (end === -1) throw new InvalidInput('Unterminated SQL block comment');
      i = end + 2;
      continue;
    }
    // Single-quoted string literal
    if (ch === "'") {
      let j = i + 1;
      let val = '';
      while (j < n) {
        if (input[j] === "'") {
          if (input[j + 1] === "'") { val += "'"; j += 2; continue; }
          break;
        }
        val += input[j]!;
        j++;
      }
      if (j >= n || input[j] !== "'") throw new InvalidInput('Unterminated SQL string literal');
      const raw = input.slice(i, j + 1);
      tokens.push({ kind: 'string', raw, value: val, upper: '' });
      i = j + 1;
      continue;
    }
    // Double-quoted identifier
    if (ch === '"') {
      let j = i + 1;
      let val = '';
      while (j < n) {
        if (input[j] === '"') {
          if (input[j + 1] === '"') { val += '"'; j += 2; continue; }
          break;
        }
        val += input[j]!;
        j++;
      }
      if (j >= n || input[j] !== '"') throw new InvalidInput('Unterminated double-quoted SQL identifier');
      const raw = input.slice(i, j + 1);
      tokens.push({ kind: 'dquote', raw, value: val, upper: val.toUpperCase() });
      i = j + 1;
      continue;
    }
    // Backtick-quoted identifier
    if (ch === '`') {
      let j = i + 1;
      let val = '';
      while (j < n) {
        if (input[j] === '`') {
          if (input[j + 1] === '`') { val += '`'; j += 2; continue; }
          break;
        }
        val += input[j]!;
        j++;
      }
      if (j >= n || input[j] !== '`') throw new InvalidInput('Unterminated backtick SQL identifier');
      const raw = '"' + val.replaceAll('"', '""') + '"';
      tokens.push({ kind: 'bquote', raw, value: val, upper: val.toUpperCase() });
      i = j + 1;
      continue;
    }
    // Named parameter @name or $name
    if ((ch === '@' || ch === '$') && i + 1 < n && /[A-Za-z_]/.test(input[i + 1]!)) {
      let j = i + 2;
      while (j < n && /[A-Za-z0-9_]/.test(input[j]!)) j++;
      const name = input.slice(i + 1, j);
      tokens.push({
        kind: 'param',
        raw: (preserveParamPrefix ? ch : '$') + name,
        value: name,
        upper: name.toUpperCase(),
      });
      i = j;
      continue;
    }
    // Number literal
    if (/[0-9]/.test(ch)) {
      let j = i + 1;
      while (j < n && /[0-9._eE+-]/.test(input[j]!)) {
        if ((input[j] === '+' || input[j] === '-') && input[j - 1] !== 'e' && input[j - 1] !== 'E') break;
        j++;
      }
      const raw = input.slice(i, j);
      tokens.push({ kind: 'number', raw, value: raw, upper: raw });
      i = j;
      continue;
    }
    // Word / unquoted identifier
    if (/[A-Za-z_]/.test(ch)) {
      let j = i + 1;
      while (j < n && /[A-Za-z0-9_$]/.test(input[j]!)) j++;
      const raw = input.slice(i, j);
      tokens.push({ kind: 'word', raw, value: raw, upper: raw.toUpperCase() });
      i = j;
      continue;
    }
    // Multi-char operators or single punct
    const two = input.slice(i, i + 2);
    if (['<=', '>=', '<>', '!=', '||', '::'].includes(two)) {
      tokens.push({ kind: 'other', raw: two, value: two, upper: two });
      i += 2;
      continue;
    }
    if ('(),.;'.includes(ch)) {
      tokens.push({ kind: 'punct', raw: ch, value: ch, upper: ch });
    } else {
      tokens.push({ kind: 'other', raw: ch, value: ch, upper: ch });
    }
    i++;
  }
  return tokens;
}

/** Conservative projection for wide staged snapshots. Dynamic column sets need the full schema. */
export function stagedSqlFieldNames(sql: string): Set<string> | null {
  const tokens = tokenizeOntologySql(sql);
  const fields = new Set<string>();
  for (const [i, token] of tokens.entries()) {
    if (token.raw === '*') {
      const left = tokens[i - 1], right = tokens[i + 1];
      if (tokens[i - 2]?.upper === 'COUNT' && left?.raw === '(' && right?.raw === ')') continue;
      // A multiplication operator has a left operand and a following expression.
      // SELECT *, alias.* and wildcard modifiers still require a full snapshot.
      const afterValue = left && (left.raw === ')' || ['number', 'param', 'string', 'dquote', 'bquote'].includes(left.kind)
        || (left.kind === 'word' && !['SELECT', 'ALL', 'DISTINCT'].includes(left.upper)));
      if (!afterValue || !right || [',', ')', ';'].includes(right.raw)
        || (right.kind === 'word' && ['FROM', 'EXCEPT', 'EXCLUDE', 'REPLACE', 'RENAME'].includes(right.upper))) return null;
    }
    if (token.kind === 'word' && (token.upper === 'NATURAL' || token.upper === 'COLUMNS')) return null;
    if (isIdentToken(token)) fields.add(token.value.toLowerCase());
  }
  return fields;
}

function quoteIdent(name: string): string {
  return '"' + name.replaceAll('"', '""') + '"';
}

function isIdentToken(tok: SqlToken | undefined): tok is SqlToken {
  return Boolean(tok && (tok.kind === 'word' || tok.kind === 'dquote' || tok.kind === 'bquote'));
}

function parseDeclareLiteral(tokens: SqlToken[], start: number): { value: SqlParamValue; next: number } {
  const tok = tokens[start];
  if (!tok) throw new InvalidInput('Missing default value in DECLARE statement');
  if (tok.kind === 'string') return { value: tok.value, next: start + 1 };
  if (tok.kind === 'number') {
    const num = Number(tok.value);
    if (!Number.isFinite(num)) throw new InvalidInput(`Invalid numeric default in DECLARE: ${tok.raw}`);
    return { value: num, next: start + 1 };
  }
  if (tok.kind === 'other' && (tok.raw === '-' || tok.raw === '+') && tokens[start + 1]?.kind === 'number') {
    const num = Number((tok.raw === '-' ? '-' : '') + tokens[start + 1]!.value);
    if (!Number.isFinite(num)) throw new InvalidInput(`Invalid numeric default in DECLARE`);
    return { value: num, next: start + 2 };
  }
  if (tok.kind === 'word' && tok.upper === 'TRUE') return { value: true, next: start + 1 };
  if (tok.kind === 'word' && tok.upper === 'FALSE') return { value: false, next: start + 1 };
  if (tok.kind === 'word' && tok.upper === 'NULL') return { value: null, next: start + 1 };
  throw new InvalidInput(`Unsupported DECLARE default literal: ${tok.raw}`);
}

function parseLeadingDeclares(allTokens: SqlToken[]): {
  declaredDefaults: Record<string, SqlParamValue>;
  declareTokens: SqlToken[];
  bodyStart: number;
} {
  const declaredDefaults: Record<string, SqlParamValue> = {};
  let pos = 0;
  while (pos < allTokens.length && allTokens[pos]!.kind === 'word' && allTokens[pos]!.upper === 'DECLARE') {
    pos++;
    const paramTok = allTokens[pos];
    if (!paramTok || paramTok.kind !== 'param') {
      throw new InvalidInput('DECLARE requires a parameter name such as @param');
    }
    const paramName = paramTok.value;
    pos++;
    let typeTokens = 0;
    while (pos < allTokens.length) {
      const t = allTokens[pos]!;
      if (t.raw === '=' || t.raw === ';') break;
      if (t.raw === '(') {
        let depth = 1;
        pos++;
        while (pos < allTokens.length && depth > 0) {
          if (allTokens[pos]!.raw === '(') depth++;
          else if (allTokens[pos]!.raw === ')') depth--;
          pos++;
        }
        typeTokens++;
        continue;
      }
      typeTokens++;
      pos++;
    }
    if (typeTokens === 0) throw new InvalidInput(`DECLARE @${paramName} is missing a type`);
    if (allTokens[pos]?.raw === '=') {
      pos++;
      const lit = parseDeclareLiteral(allTokens, pos);
      declaredDefaults[paramName] = lit.value;
      pos = lit.next;
    }
    if (allTokens[pos]?.raw !== ';') {
      throw new InvalidInput(`DECLARE @${paramName} must end with a semicolon`);
    }
    pos++;
  }
  return { declaredDefaults, declareTokens: allTokens.slice(0, pos), bodyStart: pos };
}

function findMatchingParen(tokens: SqlToken[], openIdx: number, end: number): number {
  let depth = 1;
  for (let i = openIdx + 1; i < end; i++) {
    if (tokens[i]!.raw === '(') depth++;
    else if (tokens[i]!.raw === ')') {
      depth--;
      if (depth === 0) return i;
    }
  }
  throw new InvalidInput('Unmatched parenthesis in SQL query');
}

function isDistinctFrom(tokens: SqlToken[], fromIdx: number): boolean {
  const prev1 = fromIdx > 0 ? tokens[fromIdx - 1] : undefined;
  const prev2 = fromIdx > 1 ? tokens[fromIdx - 2] : undefined;
  const prev3 = fromIdx > 2 ? tokens[fromIdx - 3] : undefined;
  if (prev1?.kind !== 'word' || prev1.upper !== 'DISTINCT') return false;
  if (prev2?.kind === 'word' && prev2.upper === 'IS') return true;
  return (
    prev2?.kind === 'word' &&
    prev2.upper === 'NOT' &&
    prev3?.kind === 'word' &&
    prev3.upper === 'IS'
  );
}

function joinSqlTokens(parts: string[]): string {
  let normalized = '';
  for (let k = 0; k < parts.length; k++) {
    const part = parts[k]!;
    if (k === 0) {
      normalized = part;
    } else if (
      part === '.' ||
      parts[k - 1] === '.' ||
      part === ',' ||
      part === ';' ||
      part === ')' ||
      parts[k - 1] === '('
    ) {
      normalized += part;
    } else {
      normalized += ' ' + part;
    }
  }
  return normalized;
}

interface TableResolver {
  ontologyId: string;
  resolveTable: (tok: SqlToken) => { output: string; oldName?: string; newName?: string };
  resolveLink: (tok: SqlToken) => { output: string; oldName?: string; newName?: string };
  rejectUnknownSchema: boolean;
}

interface RenameScope {
  parent?: RenameScope;
  renames: Map<string, { exact: string; renamed: string }>;
  blocked: Set<string>;
}

function lookupRename(scope: RenameScope | undefined, tok: SqlToken): string | undefined {
  const lower = tok.value.toLowerCase();
  for (let cur = scope; cur; cur = cur.parent) {
    if (cur.blocked.has(lower)) return undefined;
    const hit = cur.renames.get(lower);
    if (hit && (tok.kind === 'word' || tok.value === hit.exact)) return hit.renamed;
  }
  return undefined;
}

interface OutEntry {
  text: string;
  qualifierScope?: RenameScope;
  token?: SqlToken;
  isQualifierIdent?: boolean;
  isOntologySchemaPrefix?: boolean;
}

function transformSqlBody(tokens: SqlToken[], resolver: TableResolver): string {
  const entries: OutEntry[] = [];
  const emit = (text: string, extra?: Partial<OutEntry>) => {
    entries.push({ text, ...extra });
  };

  const ontologyIdLower = resolver.ontologyId.toLowerCase();

  const parseOptionalAlias = (
    pos: number,
    end: number,
  ): { nextPos: number; hasAlias: boolean; aliasLower?: string } => {
    let hasAlias = false;
    let aliasLower: string | undefined;
    if (tokens[pos]?.kind === 'word' && tokens[pos]!.upper === 'AS' && isIdentToken(tokens[pos + 1])) {
      emit(tokens[pos]!.raw);
      emit(tokens[pos + 1]!.raw);
      hasAlias = true;
      aliasLower = tokens[pos + 1]!.value.toLowerCase();
      pos += 2;
    } else if (
      isIdentToken(tokens[pos]) &&
      !(tokens[pos]!.kind === 'word' && TABLE_CLAUSE_STOP_WORDS.has(tokens[pos]!.upper))
    ) {
      emit(tokens[pos]!.raw);
      hasAlias = true;
      aliasLower = tokens[pos]!.value.toLowerCase();
      pos += 1;
    }
    if (hasAlias && pos < end && tokens[pos]!.raw === '(') {
      const closeIdx = findMatchingParen(tokens, pos, end);
      for (let k = pos; k <= closeIdx; k++) emit(tokens[k]!.raw);
      pos = closeIdx + 1;
    }
    return { nextPos: pos, hasAlias, aliasLower };
  };

  const scanQuery = (start: number, end: number, inheritedCtes: ReadonlySet<string>, parentScope?: RenameScope) => {
    let pos = start;
    const scopeCtes = new Set(inheritedCtes);
    if (pos < end && tokens[pos]!.kind === 'word' && tokens[pos]!.upper === 'WITH') {
      emit(tokens[pos]!.raw);
      pos++;
      const isRecursive = pos < end && tokens[pos]!.kind === 'word' && tokens[pos]!.upper === 'RECURSIVE';
      if (isRecursive) {
        emit(tokens[pos]!.raw);
        pos++;
      }
      while (pos < end) {
        const nameTok = tokens[pos];
        if (!isIdentToken(nameTok)) break;
        const cteLower = nameTok.value.toLowerCase();
        emit(nameTok.raw);
        pos++;
        // Optional CTE column list (c1, c2)
        if (pos < end && tokens[pos]!.raw === '(') {
          const closeCols = findMatchingParen(tokens, pos, end);
          for (let k = pos; k <= closeCols; k++) emit(tokens[k]!.raw);
          pos = closeCols + 1;
        }
        if (pos < end && tokens[pos]!.kind === 'word' && tokens[pos]!.upper === 'AS') {
          emit(tokens[pos]!.raw);
          pos++;
          if (pos < end && tokens[pos]!.kind === 'word' && tokens[pos]!.upper === 'NOT') {
            emit(tokens[pos]!.raw);
            pos++;
          }
          if (pos < end && tokens[pos]!.kind === 'word' && tokens[pos]!.upper === 'MATERIALIZED') {
            emit(tokens[pos]!.raw);
            pos++;
          }
          if (pos < end && tokens[pos]!.raw === '(') {
            const closeBody = findMatchingParen(tokens, pos, end);
            emit('(');
            const bodyCtes = isRecursive ? new Set([...scopeCtes, cteLower]) : new Set(scopeCtes);
            scanQuery(pos + 1, closeBody, bodyCtes, parentScope);
            emit(')');
            pos = closeBody + 1;
            scopeCtes.add(cteLower);
          }
        }
        if (pos < end && tokens[pos]!.raw === ',') {
          emit(',');
          pos++;
          continue;
        }
        break;
      }
    }
    const scope: RenameScope = { parent: parentScope, renames: new Map(), blocked: new Set(scopeCtes) };
    scanTokens(pos, end, scopeCtes, false, false, scope);
  };

  const parseTableFactor = (
    start: number,
    end: number,
    scopeCtes: ReadonlySet<string>,
    scope: RenameScope,
  ): number => {
    let pos = start;
    if (pos < end && tokens[pos]!.kind === 'word' && tokens[pos]!.upper === 'LATERAL') {
      emit(tokens[pos]!.raw);
      pos++;
    }
    if (pos >= end) return pos;
    const cur = tokens[pos]!;
    if (cur.raw === '(') {
      const closeIdx = findMatchingParen(tokens, pos, end);
      emit('(');
      const innerFirst = pos + 1 < closeIdx ? tokens[pos + 1] : undefined;
      if (
        innerFirst?.kind === 'word' &&
        (innerFirst.upper === 'SELECT' || innerFirst.upper === 'WITH' || innerFirst.upper === 'VALUES')
      ) {
        scanQuery(pos + 1, closeIdx, scopeCtes, scope);
      } else {
        // Parenthesized table factor / join expression: e.g. FROM ("Order" o JOIN "Item" i ON ...)
        const nextInner = parseTableFactor(pos + 1, closeIdx, scopeCtes, scope);
        scanTokens(nextInner, closeIdx, scopeCtes, true, false, scope);
      }
      emit(')');
      pos = closeIdx + 1;
      const alias = parseOptionalAlias(pos, end);
      if (alias.aliasLower) scope.blocked.add(alias.aliasLower);
      return alias.nextPos;
    }

    if (!isIdentToken(cur)) return pos;
    if (cur.kind === 'word' && TABLE_CLAUSE_STOP_WORDS.has(cur.upper)) return pos;

    let unaliasedInfo: { oldName: string; newName: string } | undefined;

    if (pos + 2 < end && tokens[pos + 1]!.raw === '.' && isIdentToken(tokens[pos + 2])) {
      const schemaTok = cur;
      const tableTok = tokens[pos + 2]!;
      if (pos + 3 < end && tokens[pos + 3]!.raw === '(') {
        throw new InvalidInput(`Table functions are not allowed in Ontology SQL: ${schemaTok.value}.${tableTok.value}`);
      }
      const schemaLower = schemaTok.value.toLowerCase();
      if (FORBIDDEN_SQL_SCHEMAS.has(schemaLower)) {
        throw new InvalidInput(`Access to system schema "${schemaTok.value}" is forbidden`);
      }
      if (schemaLower === 'links') {
        const resolved = resolver.resolveLink(tableTok);
        emit('"links"');
        emit('.');
        emit(resolved.output);
        if (resolved.oldName && resolved.newName && resolved.oldName !== resolved.newName) {
          unaliasedInfo = { oldName: resolved.oldName, newName: resolved.newName };
        }
      } else if (schemaLower === ontologyIdLower) {
        const resolved = resolver.resolveTable(tableTok);
        emit(resolved.output);
        if (resolved.oldName && resolved.newName && resolved.oldName !== resolved.newName) {
          unaliasedInfo = { oldName: resolved.oldName, newName: resolved.newName };
        }
      } else if (resolver.rejectUnknownSchema) {
        throw new InvalidInput(`Unsupported SQL schema qualifier: ${schemaTok.value}`);
      } else {
        emit(schemaTok.raw);
        emit('.');
        emit(tableTok.raw);
      }
      pos += 3;
    } else {
      if (pos + 1 < end && tokens[pos + 1]!.raw === '(') {
        throw new InvalidInput(`Table functions are not allowed in Ontology SQL: ${cur.value}`);
      }
      if (scopeCtes.has(cur.value.toLowerCase())) {
        emit(cur.raw);
      } else {
        const resolved = resolver.resolveTable(cur);
        emit(resolved.output);
        if (resolved.oldName && resolved.newName && resolved.oldName !== resolved.newName) {
          unaliasedInfo = { oldName: resolved.oldName, newName: resolved.newName };
        }
      }
      pos++;
    }

    const alias = parseOptionalAlias(pos, end);
    if (alias.hasAlias) {
      if (alias.aliasLower) scope.blocked.add(alias.aliasLower);
    } else if (unaliasedInfo) {
      scope.renames.set(unaliasedInfo.oldName.toLowerCase(), {
        exact: unaliasedInfo.oldName,
        renamed: unaliasedInfo.newName,
      });
    }
    return alias.nextPos;
  };

  const scanTokens = (
    start: number,
    end: number,
    scopeCtes: ReadonlySet<string>,
    initialInFromClause: boolean,
    inExprFromFn: boolean,
    scope: RenameScope,
  ) => {
    let pos = start;
    let inFromClause = initialInFromClause;
    while (pos < end) {
      const tok = tokens[pos]!;
      if (tok.raw === '(') {
        const closeIdx = findMatchingParen(tokens, pos, end);
        const prevTok = pos > start ? tokens[pos - 1] : undefined;
        const childExprFrom = Boolean(prevTok?.kind === 'word' && EXPR_FROM_FUNCTIONS.has(prevTok.upper));
        emit('(');
        const innerFirst = pos + 1 < closeIdx ? tokens[pos + 1] : undefined;
        if (innerFirst?.kind === 'word' && innerFirst.upper === 'WITH') {
          scanQuery(pos + 1, closeIdx, scopeCtes, scope);
        } else if (innerFirst?.kind === 'word' && innerFirst.upper === 'SELECT') {
          const subScope: RenameScope = { parent: scope, renames: new Map(), blocked: new Set(scopeCtes) };
          scanTokens(pos + 1, closeIdx, scopeCtes, false, false, subScope);
        } else {
          scanTokens(pos + 1, closeIdx, scopeCtes, false, childExprFrom, scope);
        }
        emit(')');
        pos = closeIdx + 1;
        continue;
      }

      if (tok.kind === 'word' && tok.upper === 'FROM') {
        emit(tok.raw);
        pos++;
        if (!inExprFromFn && !isDistinctFrom(tokens, pos - 1)) {
          inFromClause = true;
          pos = parseTableFactor(pos, end, scopeCtes, scope);
        }
        continue;
      }

      if (tok.kind === 'word' && tok.upper === 'JOIN') {
        emit(tok.raw);
        pos++;
        pos = parseTableFactor(pos, end, scopeCtes, scope);
        continue;
      }

      if (inFromClause && tok.raw === ',') {
        emit(',');
        pos++;
        pos = parseTableFactor(pos, end, scopeCtes, scope);
        continue;
      }

      if (tok.kind === 'word' && FROM_CLAUSE_END_WORDS.has(tok.upper)) {
        inFromClause = false;
      }

      // Track potential unaliased column qualifiers (e.g. "Order"."id" or OldOnt."Order"."id") for rewrite mode.
      const prevRaw = pos > start ? tokens[pos - 1]!.raw : undefined;
      if (
        !resolver.rejectUnknownSchema &&
        prevRaw !== '.' &&
        isIdentToken(tok) &&
        pos + 1 < end &&
        tokens[pos + 1]!.raw === '.'
      ) {
        if (
          tok.value.toLowerCase() === ontologyIdLower &&
          pos + 3 < end &&
          isIdentToken(tokens[pos + 2]) &&
          tokens[pos + 3]!.raw === '.'
        ) {
          emit(tok.raw, {
            qualifierScope: scope,
            token: tokens[pos + 2],
            isOntologySchemaPrefix: true,
          });
          pos += 3;
          continue;
        }
        emit(tok.raw, {
          qualifierScope: scope,
          token: tok,
          isQualifierIdent: true,
        });
        pos++;
        continue;
      }

      emit(tok.raw);
      pos++;
    }
  };

  scanQuery(0, tokens.length, new Set());

  const parts: string[] = [];
  for (const entry of entries) {
    if (entry.isOntologySchemaPrefix && entry.token && entry.qualifierScope) {
      const renamed = lookupRename(entry.qualifierScope, entry.token);
      if (renamed) {
        parts.push(quoteIdent(renamed));
        continue;
      }
      parts.push(entry.text, '.', entry.token.raw);
      continue;
    }
    if (entry.isQualifierIdent && entry.token && entry.qualifierScope) {
      const renamed = lookupRename(entry.qualifierScope, entry.token);
      if (renamed) {
        parts.push(quoteIdent(renamed));
        continue;
      }
    }
    parts.push(entry.text);
  }
  return joinSqlTokens(parts);
}

/**
 * Parses, validates, and normalizes read-only Ontology SQL:
 * - Rejects DDL, DML, system catalogs (`information_schema`, `pg_catalog`), forbidden UDTFs (`range`, `generate_series`), and multi-statement queries.
 * - Extracts leading `DECLARE @param TYPE [= default];` statements and normalizes `@param` -> `$param`.
 * - Normalizes backtick identifiers and `<Ontology>.<Type>` prefixes to double-quoted exact API names.
 * - Properly handles `IS [NOT] DISTINCT FROM`, comma-joins after subqueries/joins, and scoped nested `WITH` CTEs.
 * - Extracts referenced ObjectTypes, Interfaces, and LinkTypes (`"links"."<LinkType>"`).
 */
export function parseOntologySql(
  rawSql: string,
  model: Pick<Ontology, 'document' | 'objects' | 'interfaces' | 'links'>,
): ParsedOntologySql {
  if (!rawSql || !rawSql.trim()) throw new InvalidInput('SQL query must not be empty');
  const allTokens = tokenizeOntologySql(rawSql, false);
  if (!allTokens.length) throw new InvalidInput('SQL query must not be empty');

  const { declaredDefaults, bodyStart } = parseLeadingDeclares(allTokens);

  let end = allTokens.length;
  if (end > bodyStart && allTokens[end - 1]!.raw === ';') end--;
  const tokens = allTokens.slice(bodyStart, end);
  if (!tokens.length) throw new InvalidInput('SQL query must contain a SELECT statement');

  const first = tokens[0]!;
  if (first.kind !== 'word' || (first.upper !== 'SELECT' && first.upper !== 'WITH')) {
    throw new InvalidInput('Ontology SQL only allows read-only SELECT or WITH queries');
  }
  const parameterNames = new Set<string>();
  for (let i = 0; i < tokens.length; i++) {
    const tok = tokens[i]!;
    if (tok.kind === 'punct' && tok.raw === ';') {
      throw new InvalidInput('Multiple SQL statements are not allowed');
    }
    if (tok.kind === 'word' && FORBIDDEN_SQL_KEYWORDS.has(tok.upper)) {
      throw new InvalidInput(`Forbidden SQL keyword: ${tok.upper}`);
    }
    if (
      isIdentToken(tok) &&
      FORBIDDEN_SQL_SCHEMAS.has(tok.value.toLowerCase()) &&
      tokens[i + 1]?.raw === '.'
    ) {
      throw new InvalidInput(`Access to system schema "${tok.value}" is forbidden`);
    }
    if (
      isIdentToken(tok) &&
      FORBIDDEN_SQL_FUNCTIONS.has(tok.value.toLowerCase()) &&
      tokens[i + 1]?.raw === '('
    ) {
      throw new InvalidInput(`Forbidden SQL function: ${tok.value}`);
    }
    if (tok.kind === 'param') {
      parameterNames.add(tok.value);
    }
  }

  const objectByLower = new Map<string, string>();
  for (const name of model.objects.keys()) objectByLower.set(name.toLowerCase(), name);
  const ifaceByLower = new Map<string, string>();
  for (const name of model.interfaces.keys()) ifaceByLower.set(name.toLowerCase(), name);
  const linkByLower = new Map<string, string>();
  for (const name of model.links.keys()) linkByLower.set(name.toLowerCase(), name);

  const objectTypes = new Set<string>();
  const interfaces = new Set<string>();
  const linkTypes = new Set<string>();

  const resolveObjectOrInterface = (tok: SqlToken): string => {
    const exact = tok.value;
    if (model.objects.has(exact)) { objectTypes.add(exact); return exact; }
    if (model.interfaces.has(exact)) { interfaces.add(exact); return exact; }
    if (tok.kind === 'word') {
      const lower = exact.toLowerCase();
      const obj = objectByLower.get(lower);
      if (obj) { objectTypes.add(obj); return obj; }
      const iface = ifaceByLower.get(lower);
      if (iface) { interfaces.add(iface); return iface; }
    }
    throw new InvalidInput(`Unknown Ontology table: ${tok.value}`);
  };

  const resolveLink = (tok: SqlToken): string => {
    const exact = tok.value;
    if (model.links.has(exact)) { linkTypes.add(exact); return exact; }
    if (tok.kind === 'word') {
      const link = linkByLower.get(exact.toLowerCase());
      if (link) { linkTypes.add(link); return link; }
    }
    throw new InvalidInput(`Unknown Ontology link type: ${tok.value}`);
  };

  const normalized = transformSqlBody(tokens, {
    ontologyId: model.document.id,
    rejectUnknownSchema: true,
    resolveTable: (tok) => {
      const name = resolveObjectOrInterface(tok);
      return { output: quoteIdent(name) };
    },
    resolveLink: (tok) => {
      const name = resolveLink(tok);
      return { output: quoteIdent(name) };
    },
  });

  return {
    sql: normalized,
    objectTypes: [...objectTypes].sort(),
    interfaces: [...interfaces].sort(),
    linkTypes: [...linkTypes].sort(),
    declaredDefaults,
    parameterNames: [...parameterNames].sort(),
  };
}

/**
 * Rewrite table, interface, and link names inside an `ontology_sql` function implementation
 * during resource remapping or namespaced import expansion, preserving DECLARE headers.
 */
export function rewriteOntologySql(
  rawSql: string,
  context: {
    oldOntologyId: string;
    objects: ReadonlySet<string>;
    interfaces: ReadonlySet<string>;
    links: ReadonlySet<string>;
    renameObject: (name: string) => string;
    renameInterface: (name: string) => string;
    renameLink: (name: string) => string;
  },
): string {
  if (!rawSql || !rawSql.trim()) return rawSql;
  const allTokens = tokenizeOntologySql(rawSql, true);
  if (!allTokens.length) return rawSql;

  const { declareTokens, bodyStart } = parseLeadingDeclares(allTokens);
  let end = allTokens.length;
  const hasTrailingSemi = end > bodyStart && allTokens[end - 1]!.raw === ';';
  if (hasTrailingSemi) end--;
  const bodyTokens = allTokens.slice(bodyStart, end);
  if (!bodyTokens.length) return rawSql;

  const objectByLower = new Map<string, string>();
  for (const name of context.objects) objectByLower.set(name.toLowerCase(), name);
  const ifaceByLower = new Map<string, string>();
  for (const name of context.interfaces) ifaceByLower.set(name.toLowerCase(), name);
  const linkByLower = new Map<string, string>();
  for (const name of context.links) linkByLower.set(name.toLowerCase(), name);

  const rewrittenBody = transformSqlBody(bodyTokens, {
    ontologyId: context.oldOntologyId,
    rejectUnknownSchema: false,
    resolveTable: (tok) => {
      const exact = tok.value;
      if (context.objects.has(exact)) {
        const renamed = context.renameObject(exact);
        return { output: quoteIdent(renamed), oldName: exact, newName: renamed };
      }
      if (context.interfaces.has(exact)) {
        const renamed = context.renameInterface(exact);
        return { output: quoteIdent(renamed), oldName: exact, newName: renamed };
      }
      if (tok.kind === 'word') {
        const lower = exact.toLowerCase();
        const obj = objectByLower.get(lower);
        if (obj) {
          const renamed = context.renameObject(obj);
          return { output: quoteIdent(renamed), oldName: obj, newName: renamed };
        }
        const iface = ifaceByLower.get(lower);
        if (iface) {
          const renamed = context.renameInterface(iface);
          return { output: quoteIdent(renamed), oldName: iface, newName: renamed };
        }
      }
      return { output: tok.raw };
    },
    resolveLink: (tok) => {
      const exact = tok.value;
      if (context.links.has(exact)) {
        const renamed = context.renameLink(exact);
        return { output: quoteIdent(renamed), oldName: exact, newName: renamed };
      }
      if (tok.kind === 'word') {
        const link = linkByLower.get(exact.toLowerCase());
        if (link) {
          const renamed = context.renameLink(link);
          return { output: quoteIdent(renamed), oldName: link, newName: renamed };
        }
      }
      return { output: tok.raw };
    },
  });

  const prefix = declareTokens.length ? joinSqlTokens(declareTokens.map((t) => t.raw)) + ' ' : '';
  return prefix + rewrittenBody + (hasTrailingSemi ? ';' : '');
}
