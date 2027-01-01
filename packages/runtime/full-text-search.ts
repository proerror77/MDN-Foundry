import pg from 'pg';
import { z } from 'zod';
import { Conflict, digest, InvalidInput, NotFound } from '../core/identity.js';
import { combineClassification } from '../ontology/classification.js';
import { processLogTarget } from '../ontology/process-definition.js';
import { propertyPathSchema } from '../ontology/property-path.js';
import { ontologyName, type ObjectRef } from '../ontology/schema.js';
import { Access } from './access.js';
import { Database, type Sql } from './database.js';
import { PublishedOntology } from './published-ontology.js';
import { Objects } from './objects.js';
import { getScenarioScopeContext, isSharedScopeOwner } from './organizations.js';
import {
  matchesFullTextQuery,
  matchesPhraseQuery,
  matchesPrefixQuery,
  matchesPredicate,
  predicateSchema,
  regexMatches,
  tokenizeFullText,
} from './query-filter.js';
import { scenarioMetadataType } from '../ontology/scenario-definition.js';
import { Scenarios } from './scenarios.js';
import { buildSimpleTsQuery, PG_FULLTEXT_NORMALIZE_REGEX } from './stored-query.js';

export const FULL_TEXT_SEARCH_TABLES = ['object_search_index'] as const;
export const FULL_TEXT_SEARCH_INDEXES: readonly { name: string; table: string; definition: string }[] = [
  { name: 'object_search_index_gin', table: 'object_search_index', definition: 'USING gin (search_vector)' },
  { name: 'object_search_index_scope', table: 'object_search_index', definition: '(projection, owner, type)' },
];

export const fullTextSearchSchema = z.strictObject({
  query: z.string().min(1).max(2000),
  mode: z.enum(['fullText', 'phrase', 'prefix']).default('fullText'),
  match: z.enum(['all', 'any']).default('all'),
  types: z.array(ontologyName).min(1).max(50).optional(),
  properties: z.array(propertyPathSchema).min(1).max(50).optional(),
  filter: predicateSchema.optional(),
  limit: z.number().int().min(1).max(100).default(20),
  cursor: z.string().optional(),
  highlight: z.boolean().default(true),
  scenarioId: z.uuid().optional(),
});

export type FullTextSearchInput = z.input<typeof fullTextSearchSchema>;

export interface FullTextSearchHit {
  ref: ObjectRef;
  revision: number;
  properties: Record<string, unknown>;
  score: number;
  highlights?: Record<string, string>;
}

export interface FullTextSearchResult {
  items: FullTextSearchHit[];
  cursor?: string;
}

const searchCursorSchema = z.strictObject({
  q: z.string().min(1),
  score: z.number().finite(),
  type: z.string().min(1),
  id: z.string().min(1),
  fuzzy: z.boolean().optional(),
});

export function fullTextSearchTableDdl(schema: string): string {
  return `
    CREATE TABLE IF NOT EXISTS ${schema}.object_search_index (
      projection text NOT NULL,
      owner text NOT NULL,
      type text NOT NULL,
      id text NOT NULL,
      search_text text NOT NULL DEFAULT '',
      search_vector tsvector NOT NULL DEFAULT ''::tsvector,
      truncated boolean NOT NULL DEFAULT false,
      updated_at timestamptz NOT NULL DEFAULT now(),
      PRIMARY KEY (projection, owner, type, id)
    );
  `;
}

export function fullTextSearchIndexDdl(schema: string): string {
  return FULL_TEXT_SEARCH_INDEXES
    .map(idx => `CREATE INDEX IF NOT EXISTS ${idx.name} ON ${schema}.${idx.table} ${idx.definition};`)
    .join('\n');
}

export function fullTextSearchFunctionDdl(schema: string): string {
  return `
    CREATE OR REPLACE FUNCTION ${schema}.jsonb_extract_search_info(
      doc jsonb,
      max_depth integer DEFAULT 6,
      OUT search_text text,
      OUT truncated boolean
    ) RETURNS record
    LANGUAGE plpgsql IMMUTABLE STRICT AS $ft_info$
    DECLARE
      kind text := pg_catalog.jsonb_typeof(doc);
      acc text := '';
      is_trunc boolean := false;
      rec record;
      elem jsonb;
      child record;
      piece text;
      norm text;
    BEGIN
      IF kind = 'string' THEN
        piece := doc #>> '{}';
        IF pg_catalog.length(piece) > 65536 THEN
          is_trunc := true;
          piece := pg_catalog.left(piece, 65536);
        END IF;
        norm := pg_catalog.left(
          pg_catalog.regexp_replace(
            pg_catalog.lower(normalize(piece, NFKC)),
            '${PG_FULLTEXT_NORMALIZE_REGEX}',
            ' ',
            'g'
          ),
          65536
        );
        search_text := norm;
        truncated := is_trunc;
        RETURN;
      END IF;
      IF max_depth <= 0 THEN
        IF (kind = 'object' AND doc <> '{}'::jsonb)
           OR (kind = 'array' AND pg_catalog.jsonb_array_length(doc) > 0) THEN
          is_trunc := true;
        END IF;
        search_text := '';
        truncated := is_trunc;
        RETURN;
      END IF;
      IF kind = 'object' THEN
        FOR rec IN SELECT value FROM pg_catalog.jsonb_each(doc) LOOP
          SELECT r.search_text, r.truncated INTO child FROM ${schema}.jsonb_extract_search_info(rec.value, max_depth - 1) r;
          IF child.truncated THEN is_trunc := true; END IF;
          IF child.search_text <> '' THEN
            IF acc = '' THEN acc := child.search_text; ELSE acc := acc || ' ' || child.search_text; END IF;
            IF pg_catalog.length(acc) >= 131072 THEN
              acc := pg_catalog.left(acc, 131072);
              is_trunc := true;
              EXIT;
            END IF;
          END IF;
        END LOOP;
      ELSIF kind = 'array' THEN
        FOR elem IN SELECT value FROM pg_catalog.jsonb_array_elements(doc) LOOP
          SELECT r.search_text, r.truncated INTO child FROM ${schema}.jsonb_extract_search_info(elem, max_depth - 1) r;
          IF child.truncated THEN is_trunc := true; END IF;
          IF child.search_text <> '' THEN
            IF acc = '' THEN acc := child.search_text; ELSE acc := acc || ' ' || child.search_text; END IF;
            IF pg_catalog.length(acc) >= 131072 THEN
              acc := pg_catalog.left(acc, 131072);
              is_trunc := true;
              EXIT;
            END IF;
          END IF;
        END LOOP;
      END IF;
      search_text := acc;
      truncated := is_trunc;
    END $ft_info$;

    CREATE OR REPLACE FUNCTION ${schema}.jsonb_extract_search_text(doc jsonb, max_depth integer DEFAULT 6) RETURNS text
    LANGUAGE sql IMMUTABLE STRICT AS $ft$
      SELECT r.search_text FROM ${schema}.jsonb_extract_search_info(doc, max_depth) r;
    $ft$;
  `;
}

export function fullTextSearchTriggerFunctionDdl(schema: string): string {
  return `
    CREATE OR REPLACE FUNCTION ${schema}.sync_object_search_index() RETURNS trigger
    LANGUAGE plpgsql AS $ft_trg$
    DECLARE
      info record;
    BEGIN
      IF TG_OP = 'DELETE' THEN
        DELETE FROM ${schema}.object_search_index
         WHERE projection = OLD.projection AND owner = OLD.owner AND type = OLD.type AND id = OLD.id;
        RETURN OLD;
      END IF;
      SELECT r.search_text, r.truncated INTO info FROM ${schema}.jsonb_extract_search_info(NEW.properties) r;
      INSERT INTO ${schema}.object_search_index(projection, owner, type, id, search_text, search_vector, truncated, updated_at)
      VALUES (
        NEW.projection,
        NEW.owner,
        NEW.type,
        NEW.id,
        COALESCE(info.search_text, ''),
        pg_catalog.to_tsvector('simple', COALESCE(info.search_text, '')),
        COALESCE(info.truncated, false),
        now()
      )
      ON CONFLICT (projection, owner, type, id) DO UPDATE
        SET search_text = excluded.search_text,
            search_vector = excluded.search_vector,
            truncated = excluded.truncated,
            updated_at = excluded.updated_at;
      RETURN NEW;
    END $ft_trg$;
  `;
}

export function fullTextSearchTriggerDdl(schema: string): string {
  return `CREATE OR REPLACE TRIGGER eigos_sync_object_search_index AFTER INSERT OR UPDATE OF properties OR DELETE ON ${schema}.objects FOR EACH ROW EXECUTE FUNCTION ${schema}.sync_object_search_index()`;
}

export async function initializeFullTextSearch(db: Database): Promise<void> {
  const s = db.schema;
  const rel = pg.escapeLiteral(`${s}.objects`);
  const createTrigger = pg.escapeLiteral(
    `CREATE TRIGGER eigos_sync_object_search_index AFTER INSERT OR UPDATE OF properties OR DELETE ON ${s}.objects FOR EACH ROW EXECUTE FUNCTION ${s}.sync_object_search_index()`,
  );
  await db.query(`
    ${fullTextSearchTableDdl(s)}
    ALTER TABLE ${s}.object_search_index ADD COLUMN IF NOT EXISTS truncated boolean NOT NULL DEFAULT false;
    ${fullTextSearchIndexDdl(s)}
    ${fullTextSearchFunctionDdl(s)}
    ${fullTextSearchTriggerFunctionDdl(s)}
    DO $ft_attach$
    DECLARE
      rel_oid regclass := pg_catalog.to_regclass(${rel});
    BEGIN
      IF rel_oid IS NOT NULL AND NOT EXISTS (
        SELECT 1 FROM pg_catalog.pg_trigger
         WHERE tgrelid = rel_oid AND tgname = 'eigos_sync_object_search_index' AND NOT tgisinternal
      ) THEN
        EXECUTE ${createTrigger};
      END IF;
    END $ft_attach$;
  `);

  // Optional pg_trgm trigram index when extension is installed.
  const hasTrgm = (await db.query<{ exists: boolean }>(
    `SELECT EXISTS (SELECT 1 FROM pg_extension WHERE extname = 'pg_trgm') AS exists`,
  )).rows[0]?.exists;
  if (hasTrgm) {
    await db.query(
      `CREATE INDEX IF NOT EXISTS object_search_index_trgm ON ${s}.object_search_index USING gin (search_text gin_trgm_ops)`,
    ).catch(() => {});
  }
}

function collectLeafStrings(value: unknown, depth = 0, out: string[] = []): string[] {
  if (value === null || value === undefined || depth > 6) return out;
  if (typeof value === 'string') {
    out.push(value.length <= 65536 ? value : value.slice(0, 65536));
    return out;
  }
  if (Array.isArray(value)) {
    for (const item of value) collectLeafStrings(item, depth + 1, out);
    return out;
  }
  if (typeof value === 'object') {
    for (const v of Object.values(value as Record<string, unknown>)) {
      collectLeafStrings(v, depth + 1, out);
    }
  }
  return out;
}

function escapeHtml(text: string): string {
  return text
    .replaceAll('&', '&amp;')
    .replaceAll('<', '&lt;')
    .replaceAll('>', '&gt;');
}

function highlightText(
  rawText: string,
  queryTokens: readonly string[],
  mode: 'fullText' | 'phrase' | 'prefix',
): string | undefined {
  if (!queryTokens.length || !rawText) return undefined;
  const tokenRegex = /[\p{L}\p{N}]+/gu;
  const spans: { start: number; end: number; norm: string }[] = [];
  for (const match of rawText.matchAll(tokenRegex)) {
    const start = match.index ?? 0;
    const raw = match[0]!;
    spans.push({ start, end: start + raw.length, norm: raw.normalize('NFKC').toLowerCase() });
  }
  if (!spans.length) return undefined;

  const markedIndices = new Set<number>();
  if (mode === 'phrase') {
    for (let i = 0; i <= spans.length - queryTokens.length; i++) {
      let ok = true;
      for (let j = 0; j < queryTokens.length; j++) {
        if (spans[i + j]!.norm !== queryTokens[j]) {
          ok = false;
          break;
        }
      }
      if (ok) {
        for (let j = 0; j < queryTokens.length; j++) markedIndices.add(i + j);
      }
    }
  } else if (mode === 'prefix') {
    for (let i = 0; i < spans.length; i++) {
      if (queryTokens.some(q => spans[i]!.norm.startsWith(q))) markedIndices.add(i);
    }
  } else {
    const qSet = new Set(queryTokens);
    for (let i = 0; i < spans.length; i++) {
      if (qSet.has(spans[i]!.norm)) markedIndices.add(i);
    }
  }
  if (!markedIndices.size) return undefined;

  const firstIdx = Math.min(...markedIndices);
  const firstStart = spans[firstIdx]!.start;
  const windowStart = Math.max(0, firstStart - 40);
  const windowEnd = Math.min(rawText.length, windowStart + 200);

  let snippet = windowStart > 0 ? '…' : '';
  let cursor = windowStart;
  for (let i = 0; i < spans.length; i++) {
    if (!markedIndices.has(i)) continue;
    const sp = spans[i]!;
    if (sp.end <= windowStart || sp.start >= windowEnd) continue;
    const segStart = Math.max(sp.start, windowStart);
    const segEnd = Math.min(sp.end, windowEnd);
    if (segStart > cursor) snippet += escapeHtml(rawText.slice(cursor, segStart));
    snippet += `<mark>${escapeHtml(rawText.slice(segStart, segEnd))}</mark>`;
    cursor = segEnd;
  }
  if (cursor < windowEnd) snippet += escapeHtml(rawText.slice(cursor, windowEnd));
  if (windowEnd < rawText.length) snippet += '…';
  return snippet;
}

function isPropertySearchableSchema(schema: Record<string, unknown> | undefined): boolean {
  if (!schema) return true;
  const t = schema.type;
  if (t === undefined) return true;
  const types = Array.isArray(t) ? t : [t];
  return types.some(item => item === 'string' || item === 'object' || item === 'array');
}

function matchesInText(text: string, query: string, mode: 'fullText' | 'phrase' | 'prefix', match: 'all' | 'any'): boolean {
  if (mode === 'phrase') return matchesPhraseQuery(text, query);
  if (mode === 'prefix') return matchesPrefixQuery(text, query);
  return matchesFullTextQuery(text, query, match);
}

export class FullTextSearch {
  constructor(private readonly db: Database) {}

  search(access: Access, model: PublishedOntology, raw: FullTextSearchInput): Promise<FullTextSearchResult>;
  search(model: PublishedOntology, access: Access, raw: FullTextSearchInput): Promise<FullTextSearchResult>;
  async search(
    first: Access | PublishedOntology,
    second: PublishedOntology | Access,
    raw: FullTextSearchInput,
  ): Promise<FullTextSearchResult> {
    const access = first instanceof Access ? first : (second as Access);
    const baseModel = first instanceof Access ? (second as PublishedOntology) : first;
    const args = fullTextSearchSchema.parse(raw);

    if (args.scenarioId && baseModel.scenario && args.scenarioId !== baseModel.scenario) {
      throw new Conflict('Scenario ID conflicts with active model scenario');
    }
    const activeModel = args.scenarioId && !baseModel.scenario
      ? await new Scenarios(this.db).view(access, baseModel, args.scenarioId)
      : baseModel;

    const queryTokens = tokenizeFullText(args.query);
    if (!queryTokens.length) return { items: [] };
    const tsQuery = buildSimpleTsQuery(args.mode, args.query, args.match);
    if (!tsQuery) return { items: [] };
    const isAsciiQuery = queryTokens.every(token => /^[a-z0-9]+$/.test(token));

    const ownerOpts = {
      memberAccess: Boolean(access.principal.memberAccess),
      ontology: activeModel.document.id,
    };

    return this.db.withOwner(access.actorOwner, () =>
      this.db.transaction(async client => {
        await this.db.query('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY', [], client);
        await this.db.setOwner(client, access.actorOwner, ownerOpts);
        await access.refresh(client);
        access.require(activeModel.document.id, 'view_definition', activeModel.document.id);
        if (activeModel.scenario) {
          const scenarioRow = (await this.db.query<{
            owner: string;
            release: string;
            state: string;
            current: boolean;
          }>(
            `SELECT sc.owner, sc.release, sc.state,
                    sc.expires_at > now() AND (sc.session_id IS NULL OR (sess.closed_at IS NULL AND sess.expires_at > now())) AS current
               FROM ${this.db.schema}.scenarios sc
               LEFT JOIN ${this.db.schema}.scenario_sessions sess ON sess.id = sc.session_id
              WHERE sc.id = $1
                AND (
                  sc.owner = $2
                  OR sc.owner = ANY($3::text[])
                  OR ((sc.readers ? $2 OR sc.reviewers ? $2) AND (sc.owner NOT LIKE 'org:%' OR sc.owner = ANY($3::text[])))
                )`,
            [activeModel.scenario, access.actorOwner, [...access.readableScopes]],
            client,
          )).rows[0];
          if (!scenarioRow) throw new NotFound('Scenario is unavailable');
          if (scenarioRow.release !== activeModel.release || scenarioRow.state !== 'open' || !scenarioRow.current) {
            throw new Conflict('Scenario is closed, expired or belongs to another publication');
          }
        }
        if (!access.canSeeModelData(activeModel.document.classification)) {
          return { items: [] };
        }
        access.observeClassification(activeModel.document.classification);

        // Resolve requested concrete ObjectTypes (expanding Interfaces with CBAC checks).
        const requestedTypes = new Set<string>();
        if (args.types?.length) {
          for (const requested of args.types) {
            if (activeModel.interfaces.has(requested)) {
              if (!access.canDefine(activeModel, 'interface', requested)) continue;
              const iface = activeModel.interfaces.get(requested)!;
              if (!access.canSeeModelData(combineClassification(activeModel.document.classification, iface.classification))) continue;
              access.observeClassification(iface.classification);
              for (const concrete of activeModel.concreteTypes(requested)) requestedTypes.add(concrete);
            } else if (activeModel.objects.has(requested)) {
              requestedTypes.add(requested);
            } else {
              throw new InvalidInput(`Unknown object or interface type: ${requested}`);
            }
          }
        } else {
          for (const typeName of activeModel.objects.keys()) {
            if (typeName === scenarioMetadataType || processLogTarget(activeModel, typeName)) continue;
            requestedTypes.add(typeName);
          }
        }

        const requestedPropPaths = args.properties?.length
          ? [...new Set(args.properties)].map(path => {
              const segments = path.split('.');
              return { path, root: segments[0]!, segments };
            })
          : undefined;

        type SearchableProp = { path: string; root: string; segments: string[] };
        const searchableByType = new Map<string, { scopes: readonly string[]; props: SearchableProp[] }>();
        const allScopesSet = new Set<string>();
        const scenarioCtx = activeModel.scenario ? getScenarioScopeContext(activeModel) : undefined;
        const baseEffectiveScopes = scenarioCtx?.readableScopes ?? access.readableScopes;

        for (const typeName of [...requestedTypes].sort()) {
          if (!activeModel.objects.has(typeName)) continue;
          if (!access.canRead(activeModel, typeName)) continue;
          const def = activeModel.object(typeName);
          if (!access.canSeeModelData(combineClassification(activeModel.document.classification, def.classification))) continue;
          const typeScopes = access.readScopesForType(activeModel, typeName).filter(scope => baseEffectiveScopes.includes(scope));
          const scopes = scenarioCtx && !isSharedScopeOwner(scenarioCtx.scenarioOwner) && !access.canReadScope(scenarioCtx.scenarioOwner)
            ? [...new Set([scenarioCtx.scenarioOwner, ...typeScopes])]
            : typeScopes;
          if (!scopes.length) continue;

          const props: SearchableProp[] = [];
          if (requestedPropPaths) {
            for (const reqProp of requestedPropPaths) {
              const propDef = def.properties[reqProp.root];
              if (!propDef || propDef.derived) continue;
              if (!isPropertySearchableSchema(propDef.schema)) continue;
              if (!access.canSeeModelData(propDef.classification)) continue;
              if (!access.property(activeModel, typeName, reqProp.root)) continue;
              props.push(reqProp);
            }
          } else {
            for (const [propName, propDef] of Object.entries(def.properties)) {
              if (propDef.derived) continue;
              if (!isPropertySearchableSchema(propDef.schema)) continue;
              if (!access.canSeeModelData(propDef.classification)) continue;
              if (!access.property(activeModel, typeName, propName)) continue;
              props.push({ path: propName, root: propName, segments: [propName] });
            }
          }
          if (!props.length) continue;
          searchableByType.set(typeName, { scopes, props });
          for (const scope of scopes) allScopesSet.add(scope);
        }

        if (!searchableByType.size) return { items: [] };

        const queryFingerprint = digest({
          ontology: activeModel.document.id,
          release: activeModel.release,
          scenario: activeModel.scenario ?? null,
          query: args.query,
          mode: args.mode,
          match: args.match,
          types: [...searchableByType.keys()].sort(),
          properties: args.properties ?? null,
          filter: args.filter ?? null,
          scopes: baseEffectiveScopes,
        });

        let decodedCursor: z.output<typeof searchCursorSchema> | undefined;
        if (args.cursor) {
          try {
            decodedCursor = searchCursorSchema.parse(
              JSON.parse(Buffer.from(args.cursor, 'base64url').toString('utf8')),
            );
          } catch {
            throw new InvalidInput('Invalid full-text search cursor');
          }
          if (decodedCursor.q !== queryFingerprint) {
            throw new Conflict('Search cursor does not match this query');
          }
        }

        const candidateTypes = [...searchableByType.keys()].sort();
        const orderedScopes = baseEffectiveScopes.filter((scope: string) => allScopesSet.has(scope));
        for (const s of allScopesSet) {
          if (!orderedScopes.includes(s)) orderedScopes.push(s);
        }

        const scenarioOwner = scenarioCtx?.scenarioOwner ?? access.principal.owner;
        const liveScopes = activeModel.scenario && !access.canReadScope(scenarioOwner) && !isSharedScopeOwner(scenarioOwner)
          ? orderedScopes.filter((scope: string) => scope !== scenarioOwner)
          : orderedScopes;

        const values: unknown[] = [];
        const bind = (val: unknown) => {
          values.push(val);
          return '$' + values.length;
        };

        const projectionParam = bind(activeModel.projection);
        const typesParam = bind(candidateTypes);
        const orderedScopesParam = bind(orderedScopes);
        const liveScopesParam = bind(liveScopes);
        const phraseTsQueryParam = args.mode === 'phrase' ? bind(tsQuery) : undefined;

        const s = this.db.schema;
        let effectiveCte: string;
        if (activeModel.scenario) {
          const scenarioParam = bind(activeModel.scenario);
          const scenOwnerParam = bind(scenarioOwner);
          effectiveCte = `
            combined_objects AS (
              SELECT o.projection, o.owner, o.type, o.id, o.revision, o.properties, false AS from_scenario
              FROM ${s}.objects o
              WHERE o.projection = ${projectionParam}
                AND o.owner = ANY(${liveScopesParam}::text[])
                AND o.type = ANY(${typesParam}::text[])
                AND NOT EXISTS (
                  SELECT 1 FROM ${s}.scenario_objects d
                  WHERE ${scenOwnerParam} = ANY(${orderedScopesParam}::text[])
                    AND d.scenario_id = ${scenarioParam}
                    AND d.owner = o.owner AND d.type = o.type AND d.id = o.id
                )
              UNION ALL
              SELECT ${projectionParam}::text AS projection, d.owner, d.type, d.id, d.revision, d.properties, true AS from_scenario
              FROM ${s}.scenario_objects d
              WHERE ${scenOwnerParam} = ANY(${orderedScopesParam}::text[])
                AND d.scenario_id = ${scenarioParam}
                AND d.owner = ${scenOwnerParam}
                AND d.type = ANY(${typesParam}::text[])
                AND d.properties IS NOT NULL
            ),
            view_objects AS (
              SELECT projection, owner, type, id, revision, properties FROM combined_objects
            ),
            effective_objects AS (
              SELECT DISTINCT ON (c.type COLLATE "C", c.id COLLATE "C")
                c.projection, c.owner, c.type, c.id, c.revision, c.properties, c.from_scenario
              FROM combined_objects c
              ORDER BY c.type COLLATE "C", c.id COLLATE "C", array_position(${orderedScopesParam}::text[], c.owner)
            )
          `;
        } else {
          effectiveCte = `
            effective_objects AS (
              SELECT DISTINCT ON (o.type COLLATE "C", o.id COLLATE "C")
                o.projection, o.owner, o.type, o.id, o.revision, o.properties, false AS from_scenario
              FROM ${s}.objects o
              WHERE o.projection = ${projectionParam}
                AND o.owner = ANY(${liveScopesParam}::text[])
                AND o.type = ANY(${typesParam}::text[])
              ORDER BY o.type COLLATE "C", o.id COLLATE "C", array_position(${orderedScopesParam}::text[], o.owner)
            )
          `;
        }

        // Per-type row policy + scope restriction + principal-visible text expression (strictly excludes hidden/masked properties).
        const typeRowClauses: string[] = [];
        const visibleTextCases: string[] = [];
        const phraseMatchCases: string[] = [];
        for (const [typeName, cfg] of searchableByType) {
          const typeLit = bind(typeName);
          const typeScopesParam = bind([...cfg.scopes]);
          const rowClause = access.rowSql(activeModel, typeName, values, 'eff.properties');
          typeRowClauses.push(`(eff.type = ${typeLit} AND eff.owner = ANY(${typeScopesParam}::text[]) AND ${rowClause})`);

          const propPieces: string[] = [];
          const phraseChecks: string[] = [];
          for (const prop of cfg.props) {
            const cellClause = access.cellSql(activeModel, typeName, prop.root, values, 'eff.properties');
            const propKey = bind(prop.root);
            const extract = prop.segments.length === 1
              ? `CASE WHEN eff.properties ? ${propKey} THEN ${s}.jsonb_extract_search_text(eff.properties->${propKey}) ELSE '' END`
              : `CASE WHEN eff.properties ? ${propKey} THEN COALESCE(${s}.jsonb_extract_search_text(eff.properties #> ${bind(prop.segments)}::text[]), '') ELSE '' END`;
            const gatedExtract = cellClause === '(TRUE)' ? extract : `CASE WHEN ${cellClause} THEN ${extract} ELSE '' END`;
            propPieces.push(gatedExtract);
            if (phraseTsQueryParam) {
              phraseChecks.push(`(to_tsvector('simple', ${gatedExtract}) @@ to_tsquery('simple', ${phraseTsQueryParam}))`);
            }
          }
          visibleTextCases.push(`WHEN ${typeLit} THEN concat_ws(' ', ${propPieces.join(', ')})`);
          if (args.mode === 'phrase') {
            phraseMatchCases.push(`WHEN ${typeLit} THEN (${phraseChecks.join(' OR ')})`);
          }
        }

        const visibleTextExpr = `CASE eff.type ${visibleTextCases.join(' ')} ELSE '' END`;
        const rowSecurityExpr = `(${typeRowClauses.join(' OR ')})`;
        const phraseVisiblePredicate = args.mode === 'phrase'
          ? `AND (CASE eff.type ${phraseMatchCases.join(' ')} ELSE FALSE END)`
          : '';

        // Candidate narrowing hits the GIN index on `object_search_index.search_vector` for live indexed rows,
        // while `idx.truncated` avoids false negatives on strings > 65536 chars, depth > 6, or total >= 131072,
        // and `visible_vector` guarantees masked/classified properties NEVER match or influence ranking.

        type RawRow = {
          owner: string;
          type: string;
          id: string;
          revision: string | number;
          properties: Record<string, unknown>;
          score: number;
        };
        type ScanCursor = { score: number; type: string; id: string };

        const graph = new Objects(this.db, activeModel, access, client);
        const MAX_SCAN_ROWS = 20_000;
        const batchSize = args.filter || !isAsciiQuery
          ? Math.min(200, Math.max(args.limit * 4, 50))
          : args.limit + 1;

        const runPaginatedScan = async (
          scanKind: 'exact' | 'fuzzy',
          initialCursor: ScanCursor | undefined,
        ): Promise<{ verified: FullTextSearchHit[]; sawAnySqlRow: boolean }> => {
          const verified: FullTextSearchHit[] = [];
          let sawAnySqlRow = false;
          let totalScanned = 0;
          let scanCursor = initialCursor;
          const trgmNorm = scanKind === 'fuzzy' ? queryTokens.join(' ') : undefined;

          while (verified.length <= args.limit && totalScanned < MAX_SCAN_ROWS) {
            const batchValues = [...values];
            const batchBind = (val: unknown) => {
              batchValues.push(val);
              return '$' + batchValues.length;
            };
            const cursorClause = scanCursor
              ? (() => {
                  const cScore = batchBind(scanCursor.score);
                  const cType = batchBind(scanCursor.type);
                  const cId = batchBind(scanCursor.id);
                  return `AND (scored.score < ${cScore}::double precision
                    OR (scored.score = ${cScore}::double precision
                        AND (scored.type COLLATE "C" > ${cType}
                             OR (scored.type COLLATE "C" = ${cType} AND scored.id COLLATE "C" > ${cId}))))`;
                })()
              : '';
            const limitParam = batchBind(batchSize);

            let batchSql: string;
            if (scanKind === 'exact') {
              const exactTsQueryParam = phraseTsQueryParam ?? batchBind(tsQuery);
              const candidatePrefilter = isAsciiQuery
                ? `(eff.from_scenario OR idx.id IS NULL OR idx.truncated OR idx.search_vector @@ to_tsquery('simple', ${exactTsQueryParam}))`
                : 'TRUE';
              batchSql = `
                WITH ${effectiveCte},
                authorized AS (
                  SELECT
                    eff.projection,
                    eff.owner,
                    eff.type,
                    eff.id,
                    eff.revision,
                    eff.properties,
                    to_tsvector('simple', ${visibleTextExpr}) AS visible_vector
                  FROM effective_objects eff
                  LEFT JOIN ${s}.object_search_index idx
                    ON NOT eff.from_scenario
                   AND idx.projection = eff.projection
                   AND idx.owner = eff.owner
                   AND idx.type = eff.type
                   AND idx.id = eff.id
                  WHERE ${candidatePrefilter}
                    AND ${rowSecurityExpr}
                    ${phraseVisiblePredicate}
                ),
                scored AS (
                  SELECT
                    a.owner,
                    a.type,
                    a.id,
                    a.revision,
                    a.properties,
                    ts_rank_cd(a.visible_vector, to_tsquery('simple', ${exactTsQueryParam}), 32)::double precision AS score
                  FROM authorized a
                  WHERE a.visible_vector @@ to_tsquery('simple', ${exactTsQueryParam})
                )
                SELECT scored.owner, scored.type, scored.id, scored.revision, scored.properties, scored.score
                FROM scored
                WHERE TRUE ${cursorClause}
                ORDER BY scored.score DESC, scored.type COLLATE "C" ASC, scored.id COLLATE "C" ASC
                LIMIT ${limitParam}
              `;
            } else {
              const trgmQueryParam = batchBind(trgmNorm);
              // Evaluate trigram similarity strictly against principal-visible text (never whole-object
              // `idx.search_text %`, which lets hidden fields dilute Jaccard similarity and drop valid hits).
              batchSql = `
                WITH ${effectiveCte},
                authorized AS (
                  SELECT
                    eff.owner,
                    eff.type,
                    eff.id,
                    eff.revision,
                    eff.properties,
                    ${visibleTextExpr} AS visible_text
                  FROM effective_objects eff
                  WHERE ${rowSecurityExpr}
                ),
                scored AS (
                  SELECT
                    a.owner,
                    a.type,
                    a.id,
                    a.revision,
                    a.properties,
                    similarity(a.visible_text, ${trgmQueryParam})::double precision AS score
                  FROM authorized a
                  WHERE a.visible_text % ${trgmQueryParam}
                )
                SELECT scored.owner, scored.type, scored.id, scored.revision, scored.properties, scored.score
                FROM scored
                WHERE TRUE ${cursorClause}
                ORDER BY scored.score DESC, scored.type COLLATE "C" ASC, scored.id COLLATE "C" ASC
                LIMIT ${limitParam}
              `;
            }

            const batchRows = (await this.db.readQuery<RawRow>(batchSql, batchValues, client)).rows;
            if (!batchRows.length) break;
            sawAnySqlRow = true;
            totalScanned += batchRows.length;

            const maskedItems: { hit: FullTextSearchHit; searchableProps: SearchableProp[] }[] = [];
            for (const row of batchRows) {
              const ref: ObjectRef = { type: String(row.type), id: String(row.id) };
              const parsedProps = activeModel.parseObject(ref, row.properties);
              const masked = graph.maskSnapshot(ref, parsedProps);
              if (!masked) continue;
              const searchableProps = searchableByType.get(ref.type)?.props ?? [];
              maskedItems.push({
                hit: {
                  ref,
                  revision: Number(row.revision),
                  properties: masked,
                  score: Number(row.score),
                },
                searchableProps,
              });
            }

            let filtered = maskedItems;
            if (args.filter && filtered.length) {
              const regex = await regexMatches(args.filter, filtered.map(entry => ({
                ref: entry.hit.ref,
                revision: entry.hit.revision,
                properties: entry.hit.properties,
              })));
              filtered = filtered.filter(entry => matchesPredicate(args.filter!, entry.hit.properties, regex));
            }

            // Strict parity verification + security-safe highlights ONLY over already-masked visible properties.
            for (const { hit, searchableProps } of filtered) {
              const visibleTexts: string[] = [];
              const highlights: Record<string, string> = {};
              for (const prop of searchableProps) {
                let val: unknown = hit.properties;
                for (const seg of prop.segments) {
                  if (val !== null && val !== undefined && typeof val === 'object' && !Array.isArray(val)) {
                    val = (val as Record<string, unknown>)[seg];
                  } else {
                    val = undefined;
                    break;
                  }
                }
                if (val === null || val === undefined) continue;
                const leaves = collectLeafStrings(val);
                if (!leaves.length) continue;
                const joined = leaves.join(' ');
                visibleTexts.push(joined);
                if (args.highlight) {
                  const snippet = highlightText(joined, queryTokens, args.mode);
                  if (snippet) highlights[prop.path] = snippet;
                }
              }
              const combinedVisible = visibleTexts.join(' ');
              if (!combinedVisible) continue;
              if (scanKind === 'exact') {
                if (args.mode === 'phrase') {
                  if (!visibleTexts.some(t => matchesPhraseQuery(t, args.query))) continue;
                } else if (!isAsciiQuery && !matchesInText(combinedVisible, args.query, args.mode, args.match)) {
                  continue;
                }
              }
              verified.push({
                ...hit,
                ...(args.highlight && Object.keys(highlights).length ? { highlights } : {}),
              });
              if (verified.length > args.limit) break;
            }

            if (verified.length > args.limit || batchRows.length < batchSize) break;
            const lastScanned = batchRows[batchRows.length - 1]!;
            scanCursor = {
              score: Number(lastScanned.score),
              type: String(lastScanned.type),
              id: String(lastScanned.id),
            };
          }

          return { verified, sawAnySqlRow };
        };

        let usedFuzzy = Boolean(decodedCursor?.fuzzy);
        let verified: FullTextSearchHit[];
        if (usedFuzzy) {
          const hasTrgm = (await this.db.query<{ exists: boolean }>(
            `SELECT EXISTS (SELECT 1 FROM pg_extension WHERE extname = 'pg_trgm') AS exists`,
            [],
            client,
          )).rows[0]?.exists;
          verified = hasTrgm
            ? (await runPaginatedScan('fuzzy', decodedCursor)).verified
            : [];
        } else {
          const exactResult = await runPaginatedScan('exact', decodedCursor);
          verified = exactResult.verified;
          // Optional pg_trgm trigram fuzzy fallback when exact fullText search yields 0 results and pg_trgm is installed.
          if (!exactResult.sawAnySqlRow && !decodedCursor && args.mode === 'fullText' && args.query.trim().length >= 3) {
            const hasTrgm = (await this.db.query<{ exists: boolean }>(
              `SELECT EXISTS (SELECT 1 FROM pg_extension WHERE extname = 'pg_trgm') AS exists`,
              [],
              client,
            )).rows[0]?.exists;
            if (hasTrgm) {
              const fuzzyResult = await runPaginatedScan('fuzzy', undefined);
              verified = fuzzyResult.verified;
              usedFuzzy = true;
            }
          }
        }

        const hasMore = verified.length > args.limit;
        const page = hasMore ? verified.slice(0, args.limit) : verified;
        const last = page.at(-1);
        const nextCursor = hasMore && last
          ? Buffer.from(JSON.stringify({
              q: queryFingerprint,
              score: last.score,
              type: last.ref.type,
              id: last.ref.id,
              ...(usedFuzzy ? { fuzzy: true } : {}),
            })).toString('base64url')
          : undefined;

        return {
          items: page,
          ...(nextCursor ? { cursor: nextCursor } : {}),
        };
      }),
      ownerOpts,
    );
  }

  /** Rebuilds `object_search_index` rows for the caller's write scope on `model.projection` and prunes stale entries. */
  async reindex(
    access: Access,
    model: PublishedOntology,
    options?: { types?: readonly string[] },
  ): Promise<{ indexed: number }> {
    const targetOwner = access.principal.owner;
    const types = options?.types?.length ? [...new Set(options.types)] : undefined;
    const ownerOpts = {
      memberAccess: Boolean(access.principal.memberAccess),
      ontology: model.document.id,
    };
    return this.db.withOwner(access.actorOwner, () =>
      this.db.transaction(async client => {
        await this.db.setOwner(client, access.actorOwner, ownerOpts);
        await access.refresh(client);
        access.require(model.document.id, 'view_definition', model.document.id);
        access.requireWriteScope(targetOwner, model.document.id);
        const s = this.db.schema;
        if (types) {
          await this.db.query(
            `DELETE FROM ${s}.object_search_index i
             WHERE i.projection = $1 AND i.owner = $2 AND i.type = ANY($3::text[])
               AND NOT EXISTS (
                 SELECT 1 FROM ${s}.objects o
                 WHERE o.projection = i.projection AND o.owner = i.owner AND o.type = i.type AND o.id = i.id
               )`,
            [model.projection, targetOwner, types],
            client,
          );
          const upserted = await this.db.query(
            `INSERT INTO ${s}.object_search_index(projection, owner, type, id, search_text, search_vector, truncated, updated_at)
             SELECT o.projection, o.owner, o.type, o.id,
                    COALESCE(info.search_text, '') AS search_text,
                    to_tsvector('simple', COALESCE(info.search_text, '')) AS search_vector,
                    COALESCE(info.truncated, false) AS truncated,
                    now()
               FROM ${s}.objects o
               CROSS JOIN LATERAL ${s}.jsonb_extract_search_info(o.properties) info
              WHERE o.projection = $1 AND o.owner = $2 AND o.type = ANY($3::text[])
             ON CONFLICT (projection, owner, type, id) DO UPDATE
               SET search_text = excluded.search_text,
                   search_vector = excluded.search_vector,
                   truncated = excluded.truncated,
                   updated_at = excluded.updated_at`,
            [model.projection, targetOwner, types],
            client,
          );
          return { indexed: upserted.rowCount ?? 0 };
        }
        await this.db.query(
          `DELETE FROM ${s}.object_search_index i
           WHERE i.projection = $1 AND i.owner = $2
             AND NOT EXISTS (
               SELECT 1 FROM ${s}.objects o
               WHERE o.projection = i.projection AND o.owner = i.owner AND o.type = i.type AND o.id = i.id
             )`,
          [model.projection, targetOwner],
          client,
        );
        const upserted = await this.db.query(
          `INSERT INTO ${s}.object_search_index(projection, owner, type, id, search_text, search_vector, truncated, updated_at)
           SELECT o.projection, o.owner, o.type, o.id,
                  COALESCE(info.search_text, '') AS search_text,
                  to_tsvector('simple', COALESCE(info.search_text, '')) AS search_vector,
                  COALESCE(info.truncated, false) AS truncated,
                  now()
             FROM ${s}.objects o
             CROSS JOIN LATERAL ${s}.jsonb_extract_search_info(o.properties) info
            WHERE o.projection = $1 AND o.owner = $2
           ON CONFLICT (projection, owner, type, id) DO UPDATE
             SET search_text = excluded.search_text,
                 search_vector = excluded.search_vector,
                 truncated = excluded.truncated,
                 updated_at = excluded.updated_at`,
          [model.projection, targetOwner],
          client,
        );
        return { indexed: upserted.rowCount ?? 0 };
      }),
      ownerOpts,
    );
  }
}
