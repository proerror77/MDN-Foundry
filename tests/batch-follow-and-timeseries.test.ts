import assert from 'node:assert/strict';
import test from 'node:test';
import { Database } from '../packages/runtime/database.js';
import { TimeSeriesSync, ingestTimeSeriesBatchSchema, initializeTimeSeries } from '../packages/runtime/time-series-sync.js';

test('ingestTimeSeriesBatchSchema enforces batch size and 10,000 total-point cap', () => {
  assert.throws(() => ingestTimeSeriesBatchSchema.parse({ items: [] }));
  const valid = ingestTimeSeriesBatchSchema.parse({
    items: [
      { sync: 'funding', seriesId: 's1', points: [{ ts: '2026-12-28T00:00:00Z', value: 1.2 }] },
      { sync: 'funding', seriesId: 's2', points: [{ ts: '2026-12-28T00:00:00Z', value: 2.3 }] },
    ],
  });
  assert.equal(valid.items.length, 2);

  const oversizedPoints = Array.from({ length: 5001 }, (_, i) => ({
    ts: new Date(Date.UTC(2026, 11, 28, 0, 0, i)).toISOString(),
    value: i,
  }));
  assert.throws(() =>
    ingestTimeSeriesBatchSchema.parse({
      items: [
        { sync: 'funding', seriesId: 's1', points: oversizedPoints },
        { sync: 'funding', seriesId: 's2', points: oversizedPoints },
      ],
    }),
  );
});

test('initializeTimeSeries creates all four partial metadata/CRS indexes alongside time_series_points_range', async () => {
  const executed: string[] = [];
  const db = new Database('postgres://127.0.0.1:1/test', 'eigos', 'test', undefined, true);
  try {
    Object.assign(db.pool, {
      async query(text: string) {
        executed.push(text);
        return { rows: [], rowCount: 0 };
      },
    });
    await initializeTimeSeries(db);
    const ddl = executed.join('\n');
    for (const idx of [
      'time_series_points_range',
      'time_series_points_crs_meta',
      'time_series_points_bound_object',
      'time_series_points_classification',
      'time_series_points_markings',
    ]) {
      assert.ok(ddl.includes(idx), `expected DDL to include index ${idx}`);
    }
  } finally {
    await db.close();
  }
});

test('TimeSeriesSync.ingestBatch executes in one transaction with sorted locks, single referrer batch query, and deduped upsert', async () => {
  const queries: Array<{ sql: string; params: unknown[] }> = [];
  let txCount = 0;
  const db = new Database('postgres://127.0.0.1:1/test', 'eigos', 'test', undefined, true);
  try {
    Object.assign(db, {
      withOwner: async <T>(_owner: string, fn: () => Promise<T>) => fn(),
      setOwner: async () => {},
      recordTouchedScope: () => {},
      transaction: async <T>(fn: (client: unknown) => Promise<T>) => {
        txCount++;
        return fn({
          async query(sql: string, params: unknown[] = []) {
            queries.push({ sql, params });
            if (sql.includes('SELECT release FROM')) return { rows: [{ release: 'rel-1' }], rowCount: 1 };
            if (sql.includes('FROM') && sql.includes('releases')) return { rows: [{ projection: 'proj-1' }], rowCount: 1 };
            if (sql.includes('change_commits')) return { rows: [{ commit: '42' }], rowCount: 1 };
            return { rows: [], rowCount: 0 };
          },
        });
      },
    });
    const ts = new TimeSeriesSync(db);
    const access = {
      principal: { owner: 'org:monday' },
      actorOwner: 'actor-1',
      securityMarkings: [],
      refresh: async () => {},
      require: () => {},
      requireWriteScope: () => {},
      requireDataClassification: () => {},
      canRead: () => true,
    };
    const model = {
      scenario: undefined,
      document: { id: 'MondayV3' },
      release: 'rel-1',
      projection: 'proj-1',
      objects: new Map([
        ['Market', { properties: { midPriceSeries: { schema: { type: 'object', format: 'eigos-timeseries-ref' } } } }],
      ]),
      sources: new Map(),
      functions: new Map(),
    };

    const result = await ts.ingestBatch(access as never, model as never, {
      items: [
        { sync: 'funding', seriesId: 'z-series', points: [{ ts: '2026-12-28T00:00:00Z', value: 1.0 }] },
        { sync: 'funding', seriesId: 'a-series', points: [{ ts: '2026-12-28T00:00:00Z', value: 2.0 }] },
        { sync: 'funding', seriesId: 'a-series', points: [{ ts: '2026-12-28T00:00:00Z', value: 2.5 }] },
      ],
    });

    assert.equal(txCount, 1, 'batch must execute in a single PG transaction');
    assert.equal(result.totalWritten, 2, 'duplicate timestamp across items for same series deduplicates cleanly');
    assert.deepEqual(result.items, [
      { sync: 'funding', seriesId: 'z-series', written: 1 },
      { sync: 'funding', seriesId: 'a-series', written: 1 },
      { sync: 'funding', seriesId: 'a-series', written: 1 },
    ]);

    const lockQuery = queries.find(q => q.sql.includes('pg_advisory_xact_lock('));
    assert.ok(lockQuery, 'expected batched advisory lock query');
    const lockKeys = lockQuery!.params[0] as string[];
    assert.equal(lockKeys.length, 2, 'distinct series locked once each');
    assert.ok(lockKeys[0]!.includes('a-series') && lockKeys[1]!.includes('z-series'), 'locks acquired in deterministic sorted order');

    const objectScans = queries.filter(q => q.sql.includes('.objects o'));
    assert.equal(objectScans.length, 1, 'all unbound series share one batched referrer query');

    const inserts = queries.filter(q => q.sql.includes('INSERT INTO') && q.sql.includes('.time_series_points'));
    assert.equal(inserts.length, 1, 'all series points upserted in one bulk INSERT');
  } finally {
    await db.close();
  }
});

test('TimeSeriesSync.ingestBatch rejects conflicting CRS or object bindings across items for the same series', async () => {
  const db = new Database('postgres://127.0.0.1:1/test', 'eigos', 'test', undefined, true);
  try {
    const ts = new TimeSeriesSync(db);
    const access = {
      principal: { owner: 'org:monday' },
      actorOwner: 'actor-1',
      securityMarkings: [],
      refresh: async () => {},
      require: () => {},
      requireWriteScope: () => {},
      requireDataClassification: () => {},
    };
    const model = {
      scenario: undefined,
      document: { id: 'MondayV3' },
      release: 'rel-1',
      projection: 'proj-1',
      objects: new Map(),
      sources: new Map(),
      functions: new Map(),
    };

    await assert.rejects(
      () => ts.ingestBatch(access as never, model as never, {
        items: [
          { sync: 'geo', seriesId: 'g1', points: [{ ts: '2026-12-28T00:00:00Z', lat: 1, lng: 2, crs: 'WGS84' }] },
          { sync: 'geo', seriesId: 'g1', points: [{ ts: '2026-12-28T00:01:00Z', lat: 1, lng: 2, crs: 'GCJ-02' }] },
        ],
      }),
      /Cross-CRS/,
    );
    await assert.rejects(
      () => ts.ingestBatch(access as never, model as never, {
        items: [
          { sync: 'funding', seriesId: 's1', object: { type: 'Market', id: 'm1' }, points: [{ ts: '2026-12-28T00:00:00Z', value: 1 }] },
          { sync: 'funding', seriesId: 's1', object: { type: 'Market', id: 'm2' }, points: [{ ts: '2026-12-28T00:01:00Z', value: 2 }] },
        ],
      }),
      /already bound/,
    );
  } finally {
    await db.close();
  }
});

test('TimeSeriesSync.ingestBatch uses locale-independent lock ordering for canonically equivalent Unicode IDs', async () => {
  const lockOrders: string[][] = [];
  const db = new Database('postgres://127.0.0.1:1/test', 'eigos', 'test', undefined, true);
  try {
    Object.assign(db, {
      withOwner: async <T>(_owner: string, fn: () => Promise<T>) => fn(),
      setOwner: async () => {},
      recordTouchedScope: () => {},
      transaction: async <T>(fn: (client: unknown) => Promise<T>) =>
        fn({
          async query(sql: string, params: unknown[] = []) {
            if (sql.includes('SELECT release FROM')) return { rows: [{ release: 'rel-1' }], rowCount: 1 };
            if (sql.includes('FROM') && sql.includes('releases')) return { rows: [{ projection: 'proj-1' }], rowCount: 1 };
            if (sql.includes('change_commits')) return { rows: [{ commit: '42' }], rowCount: 1 };
            if (sql.includes('pg_advisory_xact_lock(')) lockOrders.push([...(params[0] as string[])]);
            return { rows: [], rowCount: 0 };
          },
        }),
    });
    const ts = new TimeSeriesSync(db);
    const access = {
      principal: { owner: 'org:monday' },
      actorOwner: 'actor-1',
      securityMarkings: [],
      refresh: async () => {},
      require: () => {},
      requireWriteScope: () => {},
      requireDataClassification: () => {},
      canRead: () => true,
    };
    const model = {
      scenario: undefined,
      document: { id: 'MondayV3' },
      release: 'rel-1',
      projection: 'proj-1',
      objects: new Map(),
      sources: new Map(),
      functions: new Map(),
    };
    await ts.ingestBatch(access as never, model as never, {
      items: [
        { sync: 'funding', seriesId: '\u00e9', points: [{ ts: '2026-12-28T00:00:00Z', value: 1 }] },
        { sync: 'funding', seriesId: 'e\u0301', points: [{ ts: '2026-12-28T00:00:00Z', value: 2 }] },
      ],
    });
    await ts.ingestBatch(access as never, model as never, {
      items: [
        { sync: 'funding', seriesId: 'e\u0301', points: [{ ts: '2026-12-28T00:00:00Z', value: 2 }] },
        { sync: 'funding', seriesId: '\u00e9', points: [{ ts: '2026-12-28T00:00:00Z', value: 1 }] },
      ],
    });
    assert.equal(lockOrders.length, 2);
    assert.deepEqual(lockOrders[0], lockOrders[1], 'opposite input orders must produce identical advisory lock order');
  } finally {
    await db.close();
  }
});
