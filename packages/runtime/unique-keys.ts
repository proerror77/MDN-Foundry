import pg from 'pg';
import { Conflict, InvalidInput, digest } from '../core/identity.js';
import type { Ontology } from '../ontology/model.js';
import type { NormalizedUniqueKey, ObjectRef } from '../ontology/schema.js';
import type { Database, Sql } from './database.js';
import type { ConcurrentIndexSpec } from './online-migration.js';

export const OBJECT_UNIQUE_KEYS_TABLE = 'object_unique_keys' as const;

export const OBJECT_UNIQUE_KEYS_INDEXES: readonly ConcurrentIndexSpec[] = [
  {
    name: 'object_unique_keys_object_idx',
    table: OBJECT_UNIQUE_KEYS_TABLE,
    definition: '(projection, owner, type, object_id)',
  },
];

export function objectUniqueKeysTableDdl(schema: string): string {
  return `
    CREATE TABLE IF NOT EXISTS ${schema}.object_unique_keys (
      projection text NOT NULL,
      owner text NOT NULL,
      type text NOT NULL,
      key_name text NOT NULL,
      key_digest text NOT NULL,
      object_id text NOT NULL,
      key_values jsonb NOT NULL,
      PRIMARY KEY (projection, owner, type, key_name, key_digest)
    );
  `;
}

export function objectUniqueKeysDeleteTriggerFunctionDdl(schema: string): string {
  return `
    CREATE OR REPLACE FUNCTION ${schema}.cleanup_object_unique_keys() RETURNS trigger
    LANGUAGE plpgsql AS $uk_trg$
    BEGIN
      DELETE FROM ${schema}.object_unique_keys
       WHERE projection = OLD.projection AND owner = OLD.owner AND type = OLD.type AND object_id = OLD.id;
      RETURN OLD;
    END $uk_trg$;
  `;
}

export function objectUniqueKeysDeleteTriggerDdl(schema: string): string {
  return `CREATE TRIGGER eigos_cleanup_object_unique_keys AFTER DELETE ON ${schema}.objects FOR EACH ROW EXECUTE FUNCTION ${schema}.cleanup_object_unique_keys()`;
}

export async function initializeObjectUniqueKeys(db: Database): Promise<void> {
  const s = db.schema;
  const rel = pg.escapeLiteral(`${s}.objects`);
  const createTrigger = pg.escapeLiteral(objectUniqueKeysDeleteTriggerDdl(s));
  await db.query(`
    ${objectUniqueKeysTableDdl(s)}
    CREATE INDEX IF NOT EXISTS object_unique_keys_object_idx
      ON ${s}.object_unique_keys (projection, owner, type, object_id);
    ${objectUniqueKeysDeleteTriggerFunctionDdl(s)}
    DO $uk_attach$
    DECLARE
      rel_oid regclass := pg_catalog.to_regclass(${rel});
    BEGIN
      IF rel_oid IS NOT NULL AND NOT EXISTS (
        SELECT 1 FROM pg_catalog.pg_trigger
         WHERE tgrelid = rel_oid AND tgname = 'eigos_cleanup_object_unique_keys' AND NOT tgisinternal
      ) THEN
        EXECUTE ${createTrigger};
      END IF;
    END $uk_attach$;
  `);
}

export interface ComputedUniqueKeyEntry {
  keyName: string;
  fields: readonly string[];
  keyDigest: string;
  keyValues: Record<string, unknown>;
}

/**
 * Computes the canonical natural-key digest for one declared unique key against `properties`.
 * Follows SQL UNIQUE semantics: returns `null` when any constituent field is null or undefined.
 */
export function computeUniqueKeyEntry(
  key: NormalizedUniqueKey,
  properties: Record<string, unknown>,
): ComputedUniqueKeyEntry | null {
  const keyValues: Record<string, unknown> = {};
  const orderedValues: unknown[] = [];
  for (const field of key.fields) {
    const val = Object.hasOwn(properties, field) ? properties[field] : undefined;
    if (val === undefined || val === null) {
      return null;
    }
    keyValues[field] = val;
    orderedValues.push(val);
  }
  const keyDigest = digest({ keyName: key.name, fields: [...key.fields], values: orderedValues });
  return {
    keyName: key.name,
    fields: key.fields,
    keyDigest,
    keyValues,
  };
}

/**
 * Extracts all populated unique-key entries for an object according to its ObjectType's declared `uniqueKeys`.
 */
export function extractObjectUniqueKeyEntries(
  model: Ontology,
  typeName: string,
  properties: Record<string, unknown>,
): ComputedUniqueKeyEntry[] {
  const keys = model.objectUniqueKeys(typeName);
  if (!keys.length) return [];
  const out: ComputedUniqueKeyEntry[] = [];
  for (const key of keys) {
    const entry = computeUniqueKeyEntry(key, properties);
    if (entry) out.push(entry);
  }
  return out;
}

/**
 * Resolves the requested unique key selector (`uniqueKeyName` or `uniqueKeyFields`) against the
 * ObjectType's declared `uniqueKeys`. When both are omitted, returns all declared `uniqueKeys`.
 */
export function resolveSelectedUniqueKeys(
  model: Ontology,
  typeName: string,
  selector: { uniqueKeyName?: string; uniqueKeyFields?: readonly string[] },
): readonly NormalizedUniqueKey[] {
  const declared = model.objectUniqueKeys(typeName);
  if (!declared.length) {
    throw new InvalidInput(`ObjectType "${typeName}" does not declare any uniqueKeys`, {
      code: 'INVALID_INPUT',
      retryable: false,
      details: { objectType: typeName },
    });
  }
  if (selector.uniqueKeyName !== undefined && selector.uniqueKeyFields !== undefined) {
    const byName = declared.find(k => k.name === selector.uniqueKeyName);
    if (!byName) {
      throw new InvalidInput(`Unknown uniqueKey "${selector.uniqueKeyName}" on ObjectType "${typeName}"`, {
        code: 'INVALID_INPUT',
        retryable: false,
        details: { objectType: typeName, uniqueKeyName: selector.uniqueKeyName },
      });
    }
    const requestedSorted = [...selector.uniqueKeyFields].sort().join('\0');
    const declaredSorted = [...byName.fields].sort().join('\0');
    if (requestedSorted !== declaredSorted) {
      throw new InvalidInput(
        `uniqueKeyName "${selector.uniqueKeyName}" fields (${byName.fields.join(', ')}) do not match uniqueKeyFields (${selector.uniqueKeyFields.join(', ')})`,
        {
          code: 'INVALID_INPUT',
          retryable: false,
          details: { objectType: typeName, uniqueKeyName: selector.uniqueKeyName },
        },
      );
    }
    return [byName];
  }
  if (selector.uniqueKeyName !== undefined) {
    const byName = declared.find(k => k.name === selector.uniqueKeyName);
    if (!byName) {
      throw new InvalidInput(`Unknown uniqueKey "${selector.uniqueKeyName}" on ObjectType "${typeName}"`, {
        code: 'INVALID_INPUT',
        retryable: false,
        details: { objectType: typeName, uniqueKeyName: selector.uniqueKeyName },
      });
    }
    return [byName];
  }
  if (selector.uniqueKeyFields !== undefined) {
    if (!selector.uniqueKeyFields.length) {
      throw new InvalidInput('uniqueKeyFields must be non-empty');
    }
    const requestedSorted = [...selector.uniqueKeyFields].sort().join('\0');
    const byFields = declared.find(k => [...k.fields].sort().join('\0') === requestedSorted);
    if (!byFields) {
      throw new InvalidInput(
        `No declared uniqueKey on ObjectType "${typeName}" matches fields [${selector.uniqueKeyFields.join(', ')}]`,
        {
          code: 'INVALID_INPUT',
          retryable: false,
          details: { objectType: typeName, uniqueKeyFields: [...selector.uniqueKeyFields] },
        },
      );
    }
    return [byFields];
  }
  return declared;
}

/**
 * Acquires deterministic sorted transaction advisory locks for all given natural keys so concurrent
 * writers touching the same natural key(s) serialize cleanly without AB-BA deadlocks or 23505 crashes.
 */
export async function lockNaturalKeys(
  db: Database,
  projection: string,
  owner: string,
  typeName: string,
  entries: readonly ComputedUniqueKeyEntry[],
  client: Sql,
): Promise<void> {
  if (!entries.length) return;
  const lockKeys = [
    ...new Set(
      entries.map(e => db.lockKey('unique-key', projection, owner, typeName, e.keyName, e.keyDigest)),
    ),
  ].sort();
  await db.query(
    `SELECT pg_advisory_xact_lock(hashtextextended(k, 0)) FROM unnest($1::text[]) AS t(k)`,
    [lockKeys],
    client,
  );
}

/**
 * Checks whether any database error is a PostgreSQL unique violation on `object_unique_keys_pkey`
 * and converts it into a deterministic `409 Conflict`.
 */
export function rethrowUniqueKeyViolation(error: unknown, typeName?: string): never {
  if (error instanceof pg.DatabaseError && error.code === '23505') {
    if (!error.constraint || error.constraint === 'object_unique_keys_pkey') {
      throw new Conflict(
        typeName
          ? `Natural key uniqueness constraint violated on ${typeName}`
          : 'Natural key uniqueness constraint violated',
        {
          code: 'CONFLICT',
          retryable: false,
          details: { reason: 'UNIQUE_KEY_CONFLICT', ...(typeName ? { objectType: typeName } : {}) },
        },
      );
    }
  }
  throw error;
}

/**
 * Synchronizes `object_unique_keys` rows for a batch of written objects belonging to a single `(projection, owner)`.
 * No-ops immediately (zero SQL queries) if none of the written object types declare `uniqueKeys`.
 */
export async function syncObjectUniqueKeys(
  db: Database,
  model: Ontology,
  projection: string,
  owner: string,
  objects: readonly { ref: ObjectRef; properties: Record<string, unknown> }[],
  client: Sql,
): Promise<void> {
  const relevant = objects.filter(item => model.objectUniqueKeys(item.ref.type).length > 0);
  if (!relevant.length) return;

  const targetRefs = relevant.map(item => ({ type: item.ref.type, id: item.ref.id }));
  const rowsToInsert: {
    type: string;
    key_name: string;
    key_digest: string;
    object_id: string;
    key_values: Record<string, unknown>;
  }[] = [];

  // Detect intra-batch natural-key collisions deterministically before hitting PostgreSQL.
  const seenBatchKeys = new Map<string, string>();
  for (const item of relevant) {
    const entries = extractObjectUniqueKeyEntries(model, item.ref.type, item.properties);
    for (const entry of entries) {
      const composite = `${item.ref.type}\0${entry.keyName}\0${entry.keyDigest}`;
      const priorId = seenBatchKeys.get(composite);
      if (priorId !== undefined && priorId !== item.ref.id) {
        throw new Conflict(
          `Duplicate natural key "${entry.keyName}" within batch for ${item.ref.type} (${priorId} vs ${item.ref.id})`,
          {
            code: 'CONFLICT',
            retryable: false,
            details: {
              reason: 'UNIQUE_KEY_CONFLICT',
              objectType: item.ref.type,
              keyName: entry.keyName,
              conflictingObjectIds: [priorId, item.ref.id].sort(),
            },
          },
        );
      }
      seenBatchKeys.set(composite, item.ref.id);
      rowsToInsert.push({
        type: item.ref.type,
        key_name: entry.keyName,
        key_digest: entry.keyDigest,
        object_id: item.ref.id,
        key_values: entry.keyValues,
      });
    }
  }

  try {
    await db.query(
      `DELETE FROM ${db.schema}.object_unique_keys u
       USING jsonb_to_recordset($3::jsonb) AS k(type text, id text)
       WHERE u.projection=$1 AND u.owner=$2 AND u.type=k.type AND u.object_id=k.id`,
      [projection, owner, JSON.stringify(targetRefs)],
      client,
    );
    if (rowsToInsert.length > 0) {
      await db.query(
        `INSERT INTO ${db.schema}.object_unique_keys(projection, owner, type, key_name, key_digest, object_id, key_values)
         SELECT $1, $2, r.type, r.key_name, r.key_digest, r.object_id, r.key_values
         FROM jsonb_to_recordset($3::jsonb)
           AS r(type text, key_name text, key_digest text, object_id text, key_values jsonb)`,
        [projection, owner, JSON.stringify(rowsToInsert)],
        client,
      );
    }
  } catch (error) {
    rethrowUniqueKeyViolation(error, relevant.length === 1 ? relevant[0]!.ref.type : undefined);
  }
}
