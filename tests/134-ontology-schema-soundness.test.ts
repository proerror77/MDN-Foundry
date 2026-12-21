import assert from 'node:assert/strict';
import { test } from 'node:test';
import { InvalidInput } from '../packages/core/identity.js';
import {
  decisionInterfaces,
  decisionOutcomeObservationInterfaceName,
  decisionRecordInterfaceName,
} from '../packages/ontology/decision-definition.js';
import { documentChunkType, documentDefinition, documentType } from '../packages/ontology/documents.js';
import {
  geopointFormat,
  geopointJsonSchema,
  geoshapeFormat,
  geoshapeJsonSchema,
  geospatialFields,
  geotemporalSeriesRefFormat,
  geotemporalSeriesRefJsonSchema,
} from '../packages/ontology/geospatial.js';
import { Ontology, parseOntologySql, validator } from '../packages/ontology/model.js';
import { addProcessLogs } from '../packages/ontology/process-definition.js';
import { fieldSchema, valueKinds } from '../packages/ontology/property-path.js';
import { expandImports, remapResources } from '../packages/ontology/resource-mapping.js';
import { scenarioInterface, scenarioObjectType } from '../packages/ontology/scenario-definition.js';
import type { OntologyDocument } from '../packages/ontology/schema.js';
import { schemaSubset } from '../packages/ontology/schema-compatibility.js';
import {
  timeSeriesFormat,
  timeSeriesFields,
  timeSeriesJsonSchema,
  timeSeriesRefFormat,
  timeSeriesRefJsonSchema,
} from '../packages/ontology/time-series.js';

const refJson = (type: string) => ({
  type: 'object',
  properties: { type: { const: type }, id: { type: 'string' } },
  required: ['type', 'id'],
  additionalProperties: false,
});

function baseDoc(overrides: Partial<OntologyDocument> = {}): OntologyDocument {
  return {
    id: 'SoundnessOps',
    version: '1',
    objectTypes: [
      {
        apiName: 'Order',
        displayName: 'Order',
        description: 'Order',
        primaryKey: 'id',
        titleProperty: 'name',
        properties: {
          id: { description: 'ID', schema: { type: 'string' }, required: true },
          name: { description: 'Name', schema: { type: 'string' }, required: true },
          amount: { description: 'Amount', schema: { type: 'number' }, required: false },
          count: { description: 'Count', schema: { type: 'integer' }, required: false },
        },
        interfaces: {},
      },
      {
        apiName: 'Item',
        displayName: 'Item',
        description: 'Item',
        primaryKey: 'id',
        titleProperty: 'title',
        properties: {
          id: { description: 'ID', schema: { type: 'string' }, required: true },
          title: { description: 'Title', schema: { type: 'string' }, required: true },
        },
        interfaces: {},
      },
    ],
    interfaceTypes: [],
    linkTypes: [
      {
        apiName: 'OrderItem',
        description: 'Links Order to Item',
        from: { type: 'Order', name: 'items', cardinality: 'many' },
        to: { type: 'Item', name: 'order', cardinality: 'one' },
        properties: {
          quantity: { description: 'Quantity', schema: { type: 'integer', minimum: 1 }, required: true },
          note: { description: 'Optional note', schema: { type: 'string' }, required: false },
        },
      },
      {
        apiName: 'PlainLink',
        description: 'Link with no properties',
        from: { type: 'Order', name: 'plainItems', cardinality: 'many' },
        to: { type: 'Item', name: 'plainOrders', cardinality: 'many' },
      },
    ],
    functionTypes: [],
    actionTypes: [],
    dataSources: [],
    ...overrides,
  };
}

// ============================================================================
// 1. Link Properties on Declarative addLink
// ============================================================================

test('1: declarative addLink accepts valid link properties and rejects unknown, undeclared, or missing required link properties', () => {
  const linkActionParams = {
    type: 'object',
    properties: {
      order: refJson('Order'),
      item: refJson('Item'),
      quantity: { type: 'integer', minimum: 1 },
      note: { type: 'string' },
    },
    required: ['order', 'item', 'quantity'],
    additionalProperties: false,
  };

  // Valid addLink with declared properties (required + optional)
  const validDoc = baseDoc({
    actionTypes: [
      {
        apiName: 'AttachItem',
        description: 'Attach item to order with link properties',
        parameters: linkActionParams,
        objectParameters: { order: 'Order', item: 'Item' },
        submissionCriteria: [],
        rules: [
          {
            op: 'addLink',
            link: 'OrderItem',
            from: { type: 'Order', id: { parameter: 'order', path: ['id'] } },
            to: { type: 'Item', id: { parameter: 'item', path: ['id'] } },
            properties: {
              quantity: { parameter: 'quantity' },
              note: { parameter: 'note' },
            },
          },
        ],
        result: { type: 'Order', id: { parameter: 'order', path: ['id'] } },
      },
      {
        apiName: 'AttachPlain',
        description: 'Attach plain link without properties',
        parameters: linkActionParams,
        objectParameters: { order: 'Order', item: 'Item' },
        submissionCriteria: [],
        rules: [
          {
            op: 'addLink',
            link: 'PlainLink',
            from: { type: 'Order', id: { parameter: 'order', path: ['id'] } },
            to: { type: 'Item', id: { parameter: 'item', path: ['id'] } },
          },
        ],
        result: { type: 'Order', id: { parameter: 'order', path: ['id'] } },
      },
    ],
  });
  const model = new Ontology(validDoc);
  assert.equal(model.actions.get('AttachItem')?.rules?.[0]?.op, 'addLink');

  // Unknown property key on link type declaring properties
  const unknownPropDoc = structuredClone(validDoc);
  (unknownPropDoc.actionTypes[0]!.rules![0] as { properties?: Record<string, unknown> }).properties = {
    quantity: { parameter: 'quantity' },
    ghostProp: { literal: 'bad' },
  };
  assert.throws(() => new Ontology(unknownPropDoc), /undeclared link property OrderItem\.ghostProp/);

  // Properties supplied when link type declares none
  const noPropsLinkDoc = structuredClone(validDoc);
  (noPropsLinkDoc.actionTypes[1]!.rules![0] as { properties?: Record<string, unknown> }).properties = {
    extra: { literal: 1 },
  };
  assert.throws(() => new Ontology(noPropsLinkDoc), /declares none/);

  // Missing required link property
  const missingReqDoc = structuredClone(validDoc);
  (missingReqDoc.actionTypes[0]!.rules![0] as { properties?: Record<string, unknown> }).properties = {
    note: { parameter: 'note' },
  };
  assert.throws(() => new Ontology(missingReqDoc), /lacks required link property OrderItem\.quantity/);
});

// ============================================================================
// 2. Geospatial & TimeSeries Schema Walkers
// ============================================================================

test('2a: geospatialFields & validator recursively handle type arrays, anyOf/oneOf/allOf, and additionalProperties', () => {
  const closedPoly = {
    type: 'Polygon',
    coordinates: [[[0, 0], [1, 0], [1, 1], [0, 0]]],
    crs: 'WGS84',
  };
  const unclosedPoly = {
    type: 'Polygon',
    coordinates: [[[0, 0], [1, 0], [1, 1], [0, 1]]],
    crs: 'WGS84',
  };
  const goodPoint = { lat: 37.77, lng: -122.41, crs: 'WGS84' };
  const badLatPoint = { lat: 95, lng: 0, crs: 'WGS84' };

  // Nullable type array ['object', 'null']
  const nullablePointSchema = {
    type: ['object', 'null'],
    format: geopointFormat,
    properties: { lat: { type: 'number' }, lng: { type: 'number' }, crs: { type: 'string' } },
    required: ['lat', 'lng', 'crs'],
    additionalProperties: false,
  };
  assert.equal(geospatialFields(nullablePointSchema).length, 1);
  const nullablePointVal = validator(nullablePointSchema);
  assert.equal(nullablePointVal.safeParse(null).success, true);
  assert.equal(nullablePointVal.safeParse(goodPoint).success, true);
  assert.equal(nullablePointVal.safeParse(badLatPoint).success, false);

  // Invalid type array ['object', 'string'] rejected
  assert.throws(
    () => geospatialFields({ type: ['object', 'string'], format: geopointFormat }),
    /Geopoint format requires object type/,
  );
  assert.throws(
    () => geospatialFields({ type: ['object', 'number'], format: geoshapeFormat }),
    /Geoshape format requires object type/,
  );
  assert.throws(
    () => geospatialFields({ type: ['object', 'boolean'], format: geotemporalSeriesRefFormat }),
    /Geotemporal series ref format requires object type/,
  );

  // anyOf with null
  const anyOfShape = { anyOf: [geoshapeJsonSchema, { type: 'null' }] };
  assert.equal(geospatialFields(anyOfShape).length, 1);
  const anyOfVal = validator(anyOfShape);
  assert.equal(anyOfVal.safeParse(null).success, true);
  assert.equal(anyOfVal.safeParse(closedPoly).success, true);
  assert.equal(anyOfVal.safeParse(unclosedPoly).success, false);

  // oneOf between point and shape
  const oneOfGeo = { oneOf: [geopointJsonSchema, geoshapeJsonSchema] };
  assert.equal(geospatialFields(oneOfGeo).length, 2);
  const oneOfVal = validator(oneOfGeo);
  assert.equal(oneOfVal.safeParse(goodPoint).success, true);
  assert.equal(oneOfVal.safeParse(closedPoly).success, true);
  assert.equal(oneOfVal.safeParse(unclosedPoly).success, false);

  // allOf nesting
  const allOfGeo = {
    allOf: [
      { type: 'object', properties: { zone: geoshapeJsonSchema } },
      { type: 'object', required: ['zone'] },
    ],
  };
  assert.equal(geospatialFields(allOfGeo).length, 1);
  const allOfVal = validator(allOfGeo);
  assert.equal(allOfVal.safeParse({ zone: closedPoly }).success, true);
  assert.equal(allOfVal.safeParse({ zone: unclosedPoly }).success, false);

  // additionalProperties schema object alongside declared non-geo property
  const mapOfShapes = {
    type: 'object',
    properties: { label: { type: 'string' } },
    required: ['label'],
    additionalProperties: geoshapeJsonSchema,
  };
  assert.equal(geospatialFields(mapOfShapes).length, 1);
  const mapVal = validator(mapOfShapes);
  assert.equal(mapVal.safeParse({ label: 'campus', north: closedPoly }).success, true);
  assert.equal(mapVal.safeParse({ label: 'campus', north: unclosedPoly }).success, false);

  // Nullable array of gtsr
  const nullableGtsrList = {
    type: ['array', 'null'],
    items: geotemporalSeriesRefJsonSchema,
  };
  assert.equal(geospatialFields(nullableGtsrList).length, 1);
  const listVal = validator(nullableGtsrList);
  assert.equal(listVal.safeParse(null).success, true);
  assert.equal(listVal.safeParse([{ sync: 'gps', seriesId: 'veh-1', crs: 'WGS84' }]).success, true);
  assert.equal(listVal.safeParse([{ sync: 'gps', seriesId: 'veh-1', crs: 'BAD' }]).success, false);
});

test('2b: timeSeriesFields & validator recursively handle type arrays, anyOf/oneOf/allOf, and additionalProperties', () => {
  const validSeries = [
    { t: '2026-01-01T00:00:00Z', v: 10 },
    { t: '2026-01-02T00:00:00Z', v: 20 },
  ];
  const badOrderSeries = [
    { t: '2026-01-02T00:00:00Z', v: 10 },
    { t: '2026-01-01T00:00:00Z', v: 20 },
  ];
  const validRef = { sync: 'telemetry', seriesId: 'sensor-1', valueKind: 'numeric' };

  // Nullable type array ['array', 'null']
  const nullableSeries = { ...timeSeriesJsonSchema, type: ['array', 'null'] };
  assert.equal(timeSeriesFields(nullableSeries).length, 1);
  const nullableSeriesVal = validator(nullableSeries);
  assert.equal(nullableSeriesVal.safeParse(null).success, true);
  assert.equal(nullableSeriesVal.safeParse(validSeries).success, true);
  assert.equal(nullableSeriesVal.safeParse(badOrderSeries).success, false);

  // Nullable type array ['object', 'null'] for ref
  const nullableRef = { ...timeSeriesRefJsonSchema, type: ['object', 'null'] };
  assert.equal(timeSeriesFields(nullableRef).length, 1);
  assert.equal(validator(nullableRef).safeParse(null).success, true);
  assert.equal(validator(nullableRef).safeParse(validRef).success, true);

  // Invalid type arrays rejected
  assert.throws(
    () => timeSeriesFields({ type: ['array', 'string'], format: timeSeriesFormat }),
    /Time series format requires array type/,
  );
  assert.throws(
    () => timeSeriesFields({ type: ['object', 'string'], format: timeSeriesRefFormat }),
    /Time series ref format requires object type/,
  );

  // oneOf inline vs ref
  const oneOfSeries = { oneOf: [timeSeriesJsonSchema, timeSeriesRefJsonSchema] };
  assert.equal(timeSeriesFields(oneOfSeries).length, 2);
  const oneOfVal = validator(oneOfSeries);
  assert.equal(oneOfVal.safeParse(validSeries).success, true);
  assert.equal(oneOfVal.safeParse(validRef).success, true);
  assert.equal(oneOfVal.safeParse(badOrderSeries).success, false);

  // anyOf with null
  const anyOfSeries = { anyOf: [timeSeriesJsonSchema, { type: 'null' }] };
  assert.equal(timeSeriesFields(anyOfSeries).length, 1);
  assert.equal(validator(anyOfSeries).safeParse(null).success, true);
  assert.equal(validator(anyOfSeries).safeParse(validSeries).success, true);
  assert.equal(validator(anyOfSeries).safeParse(badOrderSeries).success, false);

  // allOf + additionalProperties
  const mapOfSeries = {
    allOf: [
      {
        type: 'object',
        properties: { unit: { type: 'string' } },
        additionalProperties: timeSeriesJsonSchema,
      },
    ],
  };
  assert.equal(timeSeriesFields(mapOfSeries).length, 1);
  const mapVal = validator(mapOfSeries);
  assert.equal(mapVal.safeParse({ unit: 'C', temp: validSeries }).success, true);
  assert.equal(mapVal.safeParse({ unit: 'C', temp: badOrderSeries }).success, false);
});

// ============================================================================
// 3. Type System intersect(), property-path.ts & Shared Property Provenance
// ============================================================================

test('3a: compileTypes intersect() narrows array types, number->integer, merges object properties/required, and rejects disjoint types', () => {
  const doc = baseDoc({
    sharedProperties: [
      {
        apiName: 'NullableTag',
        description: 'Nullable tag',
        schema: { type: ['string', 'null'], minLength: 2 },
        required: false,
      },
      {
        apiName: 'NullableScore',
        description: 'Nullable numeric score',
        schema: { type: ['number', 'null'], minimum: 0 },
        required: false,
      },
      {
        apiName: 'BaseNumber',
        description: 'Non-negative number',
        schema: { type: 'number', minimum: 0 },
        required: false,
      },
      {
        apiName: 'BaseMeta',
        description: 'Base metadata object',
        schema: {
          type: 'object',
          properties: {
            source: { type: 'string', minLength: 2 },
            version: { type: 'number', minimum: 1 },
          },
          required: ['source'],
        },
        required: false,
      },
    ],
    objectTypes: [
      {
        apiName: 'Record',
        displayName: 'Record',
        description: 'Tests intersect narrowing and merging',
        primaryKey: 'id',
        titleProperty: 'id',
        properties: {
          id: { description: 'ID', schema: { type: 'string' }, required: true },
          // ['string', 'null'] ∩ 'string' -> 'string'
          tag: { description: 'Non-null tag', schema: { type: 'string', maxLength: 10 }, required: false, sharedProperty: 'NullableTag' },
          // ['number', 'null'] ∩ ['integer', 'null'] -> ['integer', 'null']
          score: { description: 'Nullable int score', schema: { type: ['integer', 'null'], maximum: 100 }, required: false, sharedProperty: 'NullableScore' },
          // 'number' ∩ 'integer' -> 'integer'
          whole: { description: 'Integer narrowed from number', schema: { type: 'integer', maximum: 50 }, required: false, sharedProperty: 'BaseNumber' },
          // Merged object properties + required union + nested property narrowing
          meta: {
            description: 'Extended metadata',
            schema: {
              type: 'object',
              properties: {
                version: { type: 'integer', maximum: 10 },
                owner: { type: 'string' },
              },
              required: ['owner'],
            },
            required: false,
            sharedProperty: 'BaseMeta',
          },
        },
        interfaces: {},
      },
    ],
    linkTypes: [],
  });

  const model = new Ontology(doc);
  const props = model.object('Record').properties;
  assert.equal(props.tag!.schema.type, 'string');
  assert.deepEqual(props.score!.schema.type, ['integer', 'null']);
  assert.equal(props.whole!.schema.type, 'integer');
  assert.deepEqual((props.meta!.schema.required as string[]).sort(), ['owner', 'source']);
  const metaProps = props.meta!.schema.properties as Record<string, Record<string, unknown>>;
  assert.equal(metaProps.source?.type, 'string');
  assert.equal(metaProps.owner?.type, 'string');
  assert.equal(metaProps.version?.type, 'integer');

  // Runtime validation respects merged constraints
  assert.doesNotThrow(() =>
    model.parseObject(
      { type: 'Record', id: 'r1' },
      { id: 'r1', tag: 'ok', score: null, whole: 5, meta: { source: 'api', owner: 'alice', version: 2 } },
    ),
  );
  // tag narrowed out null
  assert.throws(() => model.parseObject({ type: 'Record', id: 'r1' }, { id: 'r1', tag: null }));
  // score narrowed to integer
  assert.throws(() => model.parseObject({ type: 'Record', id: 'r1' }, { id: 'r1', score: 1.5 }));
  // whole narrowed to integer AND kept base minimum: 0
  assert.throws(() => model.parseObject({ type: 'Record', id: 'r1' }, { id: 'r1', whole: 1.5 }));
  assert.throws(() => model.parseObject({ type: 'Record', id: 'r1' }, { id: 'r1', whole: -1 }));
  // meta kept base required 'source' AND local required 'owner' AND narrowed version to integer
  assert.throws(() => model.parseObject({ type: 'Record', id: 'r1' }, { id: 'r1', meta: { owner: 'alice' } }));
  assert.throws(() => model.parseObject({ type: 'Record', id: 'r1' }, { id: 'r1', meta: { source: 'api' } }));
  assert.throws(() =>
    model.parseObject({ type: 'Record', id: 'r1' }, { id: 'r1', meta: { source: 'api', owner: 'alice', version: 1.5 } }),
  );

  // Disjoint types still throw
  const badDoc = structuredClone(doc);
  badDoc.objectTypes[0]!.properties.whole!.schema = { type: 'string' };
  assert.throws(() => new Ontology(badDoc), /incompatible base type/);

  // Shared property provenance & clean re-parsing of resolvedDocument
  assert.equal(model.sharedPropertyOf('Record', 'tag'), 'NullableTag');
  assert.equal(model.sharedPropertyOf('Record', 'score'), 'NullableScore');
  assert.equal(model.sharedPropertyOf('Record', 'whole'), 'BaseNumber');
  assert.equal(model.sharedPropertyOf('Record', 'meta'), 'BaseMeta');
  assert.equal(model.sharedPropertyOf('Record', 'id'), undefined);
  assert.equal(model.sharedPropertyOf('Missing', 'tag'), undefined);
  assert.equal(model.sharedPropertyProvenance.get('Record')?.get('whole'), 'BaseNumber');
  assert.equal(model.resolvedDocument.objectTypes[0]!.properties.whole!.sharedProperty, 'BaseNumber');
  assert.equal('apiName' in model.resolvedDocument.objectTypes[0]!.properties.whole!, false);

  // Re-parsing model.resolvedDocument must succeed cleanly and keep provenance
  const reparsed = new Ontology(model.resolvedDocument);
  assert.equal(reparsed.sharedPropertyOf('Record', 'whole'), 'BaseNumber');
  assert.equal(reparsed.sharedPropertyOf('Record', 'meta'), 'BaseMeta');
  assert.equal(reparsed.object('Record').properties.whole!.schema.type, 'integer');
});

test('3b: property-path fieldSchema & valueKinds handle array types, combinators, and merged object schemas', () => {
  // Merged properties + allOf
  const mergedObj = {
    type: 'object',
    properties: { a: { type: 'string' } },
    allOf: [
      { type: 'object', properties: { a: { type: 'string', minLength: 3 }, b: { type: 'integer' } } },
    ],
  };
  assert.deepEqual(fieldSchema(mergedObj, 'b'), { type: 'integer' });
  assert.deepEqual(valueKinds(fieldSchema(mergedObj, 'a')!), ['string']);

  // Mixed array/object type array
  const mixed = {
    type: ['array', 'object'],
    items: { type: 'integer' },
    additionalProperties: { type: 'string' },
  };
  assert.deepEqual(fieldSchema(mixed, 'foo'), { type: 'string' });
  assert.deepEqual(valueKinds(fieldSchema(mixed, '0')!), ['integer', 'string']);

  // Nullable object via type array & patternProperties
  const nullablePatternObj = {
    type: ['object', 'null'],
    patternProperties: { '^metric_': { type: 'number' } },
    additionalProperties: false,
  };
  assert.deepEqual(fieldSchema(nullablePatternObj, 'metric_cpu'), { type: 'number' });
  assert.equal(fieldSchema(nullablePatternObj, 'other'), undefined);

  // Boolean property schemas
  assert.deepEqual(fieldSchema({ type: 'object', properties: { any: true, denied: false } }, 'any'), {});
  assert.equal(fieldSchema({ type: 'object', properties: { any: true, denied: false } }, 'denied'), undefined);

  // valueKinds with not: { type: 'null' }
  assert.deepEqual(valueKinds({ type: ['string', 'null'], not: { type: 'null' } }), ['string']);
});

// ============================================================================
// 4. Schema Compatibility schemaSubset()
// ============================================================================

test('4: schemaSubset soundly handles patternProperties, prefixItems, and items: false', () => {
  // items: false
  assert.equal(
    schemaSubset({ type: 'array', items: { type: 'string' } }, { type: 'array', items: false }),
    false,
  );
  assert.equal(
    schemaSubset(
      { type: 'array', prefixItems: [{ type: 'string' }], items: { type: 'number' } },
      { type: 'array', prefixItems: [{ type: 'string' }], items: false },
    ),
    false,
  );
  assert.equal(
    schemaSubset(
      { type: 'array', prefixItems: [{ type: 'string' }], items: false },
      { type: 'array', items: false },
    ),
    false,
  );
  assert.equal(schemaSubset({ type: 'array', items: false }, { type: 'array', items: false }), true);
  assert.equal(schemaSubset({ type: 'array', maxItems: 0 }, { type: 'array', items: false }), true);

  // prefixItems
  assert.equal(
    schemaSubset(
      { type: 'array', prefixItems: [{ type: 'string' }], items: { type: 'number' } },
      { type: 'array', items: { type: 'number' } },
    ),
    false,
  );
  assert.equal(
    schemaSubset(
      { type: 'array', prefixItems: [{ type: 'integer' }], items: { type: 'number' } },
      { type: 'array', items: { type: 'number' } },
    ),
    true,
  );
  assert.equal(
    schemaSubset(
      { type: 'array', prefixItems: [{ type: 'number' }], items: false },
      { type: 'array', prefixItems: [{ type: 'integer' }], items: false },
    ),
    false,
  );
  assert.equal(
    schemaSubset(
      { type: 'array', prefixItems: [{ type: 'integer' }, { type: 'string' }], items: false },
      { type: 'array', prefixItems: [{ type: 'number' }, { type: 'string' }], items: false },
    ),
    true,
  );
  assert.equal(
    schemaSubset(
      { type: 'array', prefixItems: [{ type: 'string' }, { type: 'number' }], items: false },
      { type: 'array', prefixItems: [{ type: 'string' }], items: false },
    ),
    false,
  );

  // patternProperties
  assert.equal(
    schemaSubset(
      { type: 'object', patternProperties: { '^x-': { type: 'string' } }, additionalProperties: false },
      { type: 'object', additionalProperties: { type: 'number' } },
    ),
    false,
  );
  assert.equal(
    schemaSubset(
      { type: 'object', patternProperties: { '^x-': { type: 'integer' } }, additionalProperties: false },
      { type: 'object', additionalProperties: { type: 'number' } },
    ),
    true,
  );
  assert.equal(
    schemaSubset(
      { type: 'object', patternProperties: { '^x-': { type: 'number' } } },
      { type: 'object', patternProperties: { '^x-': { type: 'integer' } } },
    ),
    false,
  );
  assert.equal(
    schemaSubset(
      { type: 'object', patternProperties: { '^x-': { type: 'integer' } } },
      { type: 'object', patternProperties: { '^x-': { type: 'number' } } },
    ),
    true,
  );
  assert.equal(
    schemaSubset(
      { type: 'object', additionalProperties: { type: 'string' } },
      { type: 'object', patternProperties: { '^x-': { type: 'integer' } } },
    ),
    false,
  );
  assert.equal(
    schemaSubset(
      { type: 'object', patternProperties: { '^y-': { type: 'integer' } }, additionalProperties: false },
      { type: 'object', patternProperties: { '^x-': { type: 'integer' } }, additionalProperties: false },
    ),
    false,
  );
  assert.equal(
    schemaSubset(
      { type: 'object', properties: { 'x-a': { type: 'string' } }, additionalProperties: false },
      { type: 'object', patternProperties: { '^x-': { type: 'number' } } },
    ),
    false,
  );
  assert.equal(
    schemaSubset(
      { type: 'object', properties: { 'x-a': { type: 'integer' } }, additionalProperties: false },
      { type: 'object', patternProperties: { '^x-': { type: 'number' } } },
    ),
    true,
  );
});

// ============================================================================
// 5. Model & Derived Validation
// ============================================================================

test('5a: Interface required property mapping and unknown mapping.links / mapping.actions are enforced', () => {
  const ifaceDoc = baseDoc({
    interfaceTypes: [
      {
        apiName: 'Billable',
        description: 'Billable entity',
        properties: {
          title: { description: 'Title', schema: { type: 'string' }, required: true },
          total: { description: 'Total', schema: { type: 'number' }, required: true },
        },
        optionalProperties: [],
        links: {
          lines: { target: 'Item', cardinality: 'many', required: false },
        },
        actions: {},
      },
    ],
  });

  // Concrete Order.amount has required: false -> violates Billable.total required: true!
  const badReqDoc = structuredClone(ifaceDoc);
  badReqDoc.objectTypes[0]!.interfaces = {
    Billable: { properties: { title: 'name', total: 'amount' }, links: {}, actions: {} },
  };
  assert.throws(() => new Ontology(badReqDoc), /Required Interface property Billable\.total/);

  // Making Order.amount required: true passes!
  const goodReqDoc = structuredClone(badReqDoc);
  goodReqDoc.objectTypes[0]!.properties.amount!.required = true;
  assert.doesNotThrow(() => new Ontology(goodReqDoc));

  // Unknown key in mapping.links rejected
  const badLinkMapDoc = structuredClone(goodReqDoc);
  badLinkMapDoc.objectTypes[0]!.interfaces.Billable!.links = { ghostLink: 'items' };
  assert.throws(() => new Ontology(badLinkMapDoc), /Unknown interface link/);

  // Unknown key in mapping.actions rejected
  const badActionMapDoc = structuredClone(goodReqDoc);
  badActionMapDoc.objectTypes[0]!.interfaces.Billable!.actions = {
    ghostAction: { action: 'NoOp', parameters: {} },
  };
  assert.throws(() => new Ontology(badActionMapDoc), /Unknown interface action/);
});

test('5b: validateDerivedProperties validates derived properties on interfaces and nullability rules', () => {
  // Valid derived property on an Interface (including interface link traversal)
  const validIfaceDerived = baseDoc({
    interfaceTypes: [
      {
        apiName: 'Priced',
        description: 'Priced contract',
        properties: {
          price: { description: 'Price', schema: { type: 'number' }, required: true },
          doubled: {
            description: 'Double price',
            schema: { type: 'number' },
            required: false,
            derived: { op: 'multiply', left: { op: 'property', property: 'price' }, right: { op: 'literal', value: 2 } },
          },
          itemCount: {
            description: 'Linked item count',
            schema: { type: 'integer' },
            required: false,
            derived: { op: 'linked', path: [{ link: 'lines' }], aggregate: 'count' },
          },
        },
        optionalProperties: [],
        links: {
          lines: { target: 'Item', cardinality: 'many', required: false },
        },
        actions: {},
      },
    ],
  });
  assert.doesNotThrow(() => new Ontology(validIfaceDerived));

  // Invalid derived property on Interface (unknown property) rejected even with zero implementing types
  const badIfaceProp = structuredClone(validIfaceDerived);
  badIfaceProp.interfaceTypes[0]!.properties.doubled!.derived = { op: 'property', property: 'nonExistent' };
  assert.throws(() => new Ontology(badIfaceProp), /Invalid derived property Priced\.doubled/);

  // Invalid derived property on Interface (unknown link)
  const badIfaceLink = structuredClone(validIfaceDerived);
  badIfaceLink.interfaceTypes[0]!.properties.itemCount!.derived = {
    op: 'linked',
    path: [{ link: 'missingLink' }],
    aggregate: 'count',
  };
  assert.throws(() => new Ontology(badIfaceLink), /Invalid derived property Priced\.itemCount/);

  // Nullability: nullable source property cannot flow into non-nullable derived schema
  const nullableDoc = baseDoc();
  nullableDoc.objectTypes[0]!.properties.nullableScore = {
    description: 'Nullable integer score',
    schema: { type: ['integer', 'null'] },
    required: false,
  };
  nullableDoc.objectTypes[0]!.properties.nonNullCopy = {
    description: 'Non-null copy',
    schema: { type: 'integer' },
    required: false,
    derived: { op: 'property', property: 'nullableScore' },
  };
  assert.throws(() => new Ontology(nullableDoc), /incompatible with its declared value type/);

  // Nullable arithmetic operand propagates nullability
  const nullableArithBad = baseDoc();
  nullableArithBad.objectTypes[0]!.properties.nullableScore = {
    description: 'Nullable integer score',
    schema: { type: ['integer', 'null'] },
    required: false,
  };
  nullableArithBad.objectTypes[0]!.properties.plusOne = {
    description: 'Non-null plusOne',
    schema: { type: 'integer' },
    required: false,
    derived: { op: 'add', left: { op: 'property', property: 'nullableScore' }, right: { op: 'literal', value: 1 } },
  };
  assert.throws(() => new Ontology(nullableArithBad), /incompatible with its declared value type/);

  // Declaring nullable output schema succeeds!
  const nullableArithGood = structuredClone(nullableArithBad);
  nullableArithGood.objectTypes[0]!.properties.plusOne!.schema = { type: ['integer', 'null'] };
  assert.doesNotThrow(() => new Ontology(nullableArithGood));

  // Nullable time series input -> non-nullable output fails, nullable output succeeds
  const tsBad = baseDoc();
  tsBad.objectTypes[0]!.properties.readings = {
    description: 'Nullable readings',
    schema: { anyOf: [timeSeriesJsonSchema, { type: 'null' }] },
    required: false,
  };
  tsBad.objectTypes[0]!.properties.smoothed = {
    description: 'Smoothed readings',
    schema: timeSeriesJsonSchema,
    required: false,
    derived: { op: 'timeseries', property: 'readings', aggregate: 'avg', window: { size: 2, step: 1 } },
  };
  assert.throws(() => new Ontology(tsBad), /incompatible with its declared value type/);

  const tsGood = structuredClone(tsBad);
  tsGood.objectTypes[0]!.properties.smoothed!.schema = { anyOf: [timeSeriesJsonSchema, { type: 'null' }] };
  assert.doesNotThrow(() => new Ontology(tsGood));
});

test('5c: declarative createObject, editObject, deleteObject, and editStruct rules are validated in Ontology constructor', () => {
  const structDoc = baseDoc({
    structTypes: [
      {
        apiName: 'Address',
        description: 'Shipping address',
        fields: { city: { type: 'string' }, zip: { type: 'string' } },
        required: ['city'],
      },
    ],
  });
  structDoc.objectTypes[0]!.properties.shipping = {
    description: 'Shipping address',
    schema: {},
    required: false,
    struct: { type: 'Address' },
  };
  structDoc.objectTypes[0]!.properties.stops = {
    description: 'Stop addresses',
    schema: {},
    required: false,
    struct: { type: 'Address', array: true },
  };
  structDoc.objectTypes[0]!.properties.doubled = {
    description: 'Derived count',
    schema: { type: 'integer' },
    required: false,
    derived: { op: 'multiply', left: { op: 'property', property: 'count' }, right: { op: 'literal', value: 2 } },
  };

  // Valid createObject, editObject, deleteObject, editStruct all compile cleanly
  const validRulesDoc = structuredClone(structDoc);
  validRulesDoc.actionTypes = [
    {
      apiName: 'CreateOrder',
      description: 'Create order',
      parameters: {
        type: 'object',
        properties: { id: { type: 'string' }, name: { type: 'string' } },
        required: ['id', 'name'],
        additionalProperties: false,
      },
      objectParameters: {},
      submissionCriteria: [],
      rules: [
        {
          op: 'createObject',
          object: { type: 'Order', id: { parameter: 'id' } },
          properties: { id: { parameter: 'id' }, name: { parameter: 'name' } },
        },
      ],
      result: { type: 'Order', id: { parameter: 'id' } },
    },
    {
      apiName: 'EditOrder',
      description: 'Edit order',
      parameters: {
        type: 'object',
        properties: { order: refJson('Order'), rev: { type: 'integer' }, name: { type: 'string' } },
        required: ['order', 'rev', 'name'],
        additionalProperties: false,
      },
      objectParameters: { order: 'Order' },
      submissionCriteria: [],
      rules: [
        {
          op: 'editObject',
          object: { parameter: 'order' },
          expectedRevision: { parameter: 'rev' },
          properties: { name: { parameter: 'name' } },
        },
      ],
      result: { type: 'Order', id: { parameter: 'order', path: ['id'] } },
    },
    {
      apiName: 'DeleteOrder',
      description: 'Delete order',
      parameters: {
        type: 'object',
        properties: { order: refJson('Order'), rev: { type: 'integer' } },
        required: ['order', 'rev'],
        additionalProperties: false,
      },
      objectParameters: { order: 'Order' },
      submissionCriteria: [],
      rules: [{ op: 'deleteObject', object: { parameter: 'order' }, expectedRevision: { parameter: 'rev' } }],
      result: { type: 'Order', id: { parameter: 'order', path: ['id'] } },
    },
    {
      apiName: 'EditShipping',
      description: 'Edit shipping address struct',
      parameters: {
        type: 'object',
        properties: { order: refJson('Order'), rev: { type: 'integer' }, city: { type: 'string' } },
        required: ['order', 'rev', 'city'],
        additionalProperties: false,
      },
      objectParameters: { order: 'Order' },
      submissionCriteria: [],
      rules: [
        {
          op: 'editStruct',
          object: { parameter: 'order' },
          expectedRevision: { parameter: 'rev' },
          property: 'shipping',
          fields: { city: { parameter: 'city' } },
        },
      ],
      result: { type: 'Order', id: { parameter: 'order', path: ['id'] } },
    },
  ];
  assert.doesNotThrow(() => new Ontology(validRulesDoc));

  // createObject missing required property 'name'
  const createMissingReq = structuredClone(validRulesDoc);
  (createMissingReq.actionTypes[0]!.rules![0] as { properties: Record<string, unknown> }).properties = {
    id: { parameter: 'id' },
  };
  assert.throws(() => new Ontology(createMissingReq), /lacks required property Order\.name/);

  // createObject writing derived property
  const createDerived = structuredClone(validRulesDoc);
  (createDerived.actionTypes[0]!.rules![0] as { properties: Record<string, unknown> }).properties.doubled = {
    literal: 4,
  };
  assert.throws(() => new Ontology(createDerived), /cannot write derived property Order\.doubled/);

  // editObject with missing objectParameter
  const editMissingParam = structuredClone(validRulesDoc);
  editMissingParam.actionTypes[1]!.objectParameters = {};
  assert.throws(() => new Ontology(editMissingParam), /editObject requires an objectParameter/);

  // editObject writing unknown property
  const editUnknownProp = structuredClone(validRulesDoc);
  (editUnknownProp.actionTypes[1]!.rules![0] as { properties: Record<string, unknown> }).properties = {
    noSuchProp: { literal: 'x' },
  };
  assert.throws(() => new Ontology(editUnknownProp), /undeclared property Order\.noSuchProp/);

  // editObject writing derived property
  const editDerivedProp = structuredClone(validRulesDoc);
  (editDerivedProp.actionTypes[1]!.rules![0] as { properties: Record<string, unknown> }).properties = {
    doubled: { literal: 2 },
  };
  assert.throws(() => new Ontology(editDerivedProp), /cannot write derived property Order\.doubled/);

  // deleteObject with missing objectParameter
  const deleteMissingParam = structuredClone(validRulesDoc);
  deleteMissingParam.actionTypes[2]!.objectParameters = {};
  assert.throws(() => new Ontology(deleteMissingParam), /deleteObject requires an objectParameter/);

  // editStruct on non-struct property
  const editNonStruct = structuredClone(validRulesDoc);
  (editNonStruct.actionTypes[3]!.rules![0] as { property: string }).property = 'name';
  assert.throws(() => new Ontology(editNonStruct), /requires a non-array struct property/);

  // editStruct on array struct property
  const editArrayStruct = structuredClone(validRulesDoc);
  (editArrayStruct.actionTypes[3]!.rules![0] as { property: string }).property = 'stops';
  assert.throws(() => new Ontology(editArrayStruct), /requires a non-array struct property/);

  // editStruct writing unknown struct field
  const editUnknownField = structuredClone(validRulesDoc);
  (editUnknownField.actionTypes[3]!.rules![0] as { fields: Record<string, unknown> }).fields = {
    country: { literal: 'US' },
  };
  assert.throws(() => new Ontology(editUnknownField), /unknown struct field Address\.country/);
});

// ============================================================================
// 6. Ontology SQL Parser
// ============================================================================

test('6: parseOntologySql handles IS [NOT] DISTINCT FROM, comma-joins after subqueries/joins, nested WITH CTEs, and UDTF/CTE shadowing', () => {
  const model = new Ontology(baseDoc());

  // IS DISTINCT FROM / IS NOT DISTINCT FROM
  const distinct1 = parseOntologySql(
    `SELECT "id" FROM "Order" WHERE "name" IS DISTINCT FROM 'alpha' AND "amount" IS NOT DISTINCT FROM 10`,
    model,
  );
  assert.deepEqual(distinct1.objectTypes, ['Order']);
  assert.deepEqual(distinct1.linkTypes, []);

  const distinctJoin = parseOntologySql(
    `SELECT o."id" FROM "Order" o JOIN "Item" i ON o."name" IS NOT DISTINCT FROM i."title"`,
    model,
  );
  assert.deepEqual(distinctJoin.objectTypes, ['Item', 'Order']);

  // Comma-joins after subqueries & joins
  const commaAfterSubquery = parseOntologySql(
    `SELECT sub."id", i."title" FROM (SELECT "id" FROM "Order") sub, "Item" i`,
    model,
  );
  assert.deepEqual(commaAfterSubquery.objectTypes, ['Item', 'Order']);

  const commaAfterSubqueryLink = parseOntologySql(
    `SELECT sub."id", l."to_id" FROM (SELECT "id" FROM "Order") AS sub (id), "links"."OrderItem" l`,
    model,
  );
  assert.deepEqual(commaAfterSubqueryLink.objectTypes, ['Order']);
  assert.deepEqual(commaAfterSubqueryLink.linkTypes, ['OrderItem']);

  // Unknown table after comma-join following subquery MUST be rejected
  assert.throws(
    () => parseOntologySql(`SELECT * FROM (SELECT "id" FROM "Order") sub, "UnknownTable" u`, model),
    (err: unknown) => err instanceof InvalidInput && /Unknown Ontology table/.test(err.message),
  );

  // Comma-join after explicit JOIN ... ON ...
  const commaAfterJoin = parseOntologySql(
    `SELECT * FROM "Order" o JOIN "links"."OrderItem" l ON o."id" = l."from_id", "Item" i`,
    model,
  );
  assert.deepEqual(commaAfterJoin.objectTypes, ['Item', 'Order']);
  assert.deepEqual(commaAfterJoin.linkTypes, ['OrderItem']);

  // Nested WITH CTEs (inside CTE body, inside FROM subquery, inside WHERE IN subquery)
  const nestedCte = parseOntologySql(
    `WITH outer_cte AS (WITH inner_cte AS (SELECT "id" FROM "Order") SELECT "id" FROM inner_cte) SELECT "id" FROM outer_cte`,
    model,
  );
  assert.deepEqual(nestedCte.objectTypes, ['Order']);

  // Out-of-scope inner CTE MUST be rejected in outer query!
  assert.throws(
    () =>
      parseOntologySql(
        `WITH outer_cte AS (WITH inner_cte AS (SELECT "id" FROM "Order") SELECT "id" FROM inner_cte) SELECT "id" FROM inner_cte`,
        model,
      ),
    (err: unknown) => err instanceof InvalidInput && /Unknown Ontology table/.test(err.message),
  );

  const subWithComma = parseOntologySql(
    `SELECT * FROM (WITH sub AS (SELECT "id" FROM "Order") SELECT "id" FROM sub) s, "Item" i`,
    model,
  );
  assert.deepEqual(subWithComma.objectTypes, ['Item', 'Order']);

  const whereInWith = parseOntologySql(
    `SELECT "id" FROM "Order" WHERE "id" IN (WITH linked_ids AS (SELECT "from_id" FROM "links"."OrderItem") SELECT "from_id" FROM linked_ids)`,
    model,
  );
  assert.deepEqual(whereInWith.objectTypes, ['Order']);
  assert.deepEqual(whereInWith.linkTypes, ['OrderItem']);

  // CTE MUST NOT mask/shadow forbidden UDTFs (range, generate_series) or allow calling any table function!
  for (const badSql of [
    `SELECT * FROM range(1, 100)`,
    `SELECT * FROM generate_series(1, 100)`,
    `WITH range AS (SELECT "id" FROM "Order") SELECT * FROM range(1, 100)`,
    `WITH generate_series AS (SELECT "id" FROM "Order") SELECT * FROM generate_series(1, 100)`,
    `WITH "range" AS (SELECT "id" FROM "Order") SELECT * FROM "range"(1, 100)`,
    `WITH t AS (SELECT "id" FROM "Order") SELECT * FROM t(1, 100)`,
    `SELECT * FROM (SELECT "id" FROM "Order") s, range(1, 100)`,
    `SELECT * FROM (SELECT "id" FROM "Order") s, generate_series(1, 100)`,
    `SELECT range(1, 100) FROM "Order"`,
  ]) {
    assert.throws(
      () => parseOntologySql(badSql, model),
      (err: unknown) => err instanceof InvalidInput,
      `Expected InvalidInput for: ${badSql}`,
    );
  }

  // Legitimate SQL window RANGE clause (not a function call) still passes
  const windowRange = parseOntologySql(
    `SELECT SUM("amount") OVER (ORDER BY "id" RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS running FROM "Order"`,
    model,
  );
  assert.deepEqual(windowRange.objectTypes, ['Order']);
});

// ============================================================================
// 7. Imports Expansion (ontology_sql rewrite & reserved platform types)
// ============================================================================

test('7: expandImports rewrites ontology_sql table/link references and preserves reserved platform types unprefixed', () => {
  const [obsIface, recIface] = structuredClone(decisionInterfaces);
  const importedDoc: OntologyDocument = {
    id: 'SubOps',
    version: '1',
    objectTypes: [
      {
        apiName: 'Order',
        displayName: 'Order',
        description: 'Order',
        primaryKey: 'id',
        titleProperty: 'name',
        properties: {
          id: { description: 'ID', schema: { type: 'string' }, required: true },
          name: { description: 'Name', schema: { type: 'string' }, required: true },
          status: { description: 'State', schema: { type: 'string', enum: ['open', 'closed'] }, required: true },
        },
        interfaces: {},
      },
      {
        apiName: 'Item',
        displayName: 'Item',
        description: 'Item',
        primaryKey: 'id',
        titleProperty: 'title',
        properties: {
          id: { description: 'ID', schema: { type: 'string' }, required: true },
          title: { description: 'Title', schema: { type: 'string' }, required: true },
        },
        interfaces: {},
      },
      {
        apiName: 'DecisionRec',
        displayName: 'Decision',
        description: 'Decision record',
        primaryKey: 'id',
        titleProperty: 'name',
        properties: structuredClone(recIface!.properties),
        interfaces: {
          [decisionRecordInterfaceName]: {
            properties: Object.fromEntries(Object.keys(recIface!.properties).map(k => [k, k])),
            links: {},
            actions: {},
          },
        },
      },
      {
        apiName: 'OutcomeObs',
        displayName: 'Outcome',
        description: 'Outcome observation',
        primaryKey: 'id',
        titleProperty: 'id',
        properties: structuredClone(obsIface!.properties),
        interfaces: {
          [decisionOutcomeObservationInterfaceName]: {
            properties: Object.fromEntries(Object.keys(obsIface!.properties).map(k => [k, k])),
            links: {},
            actions: {},
          },
        },
      },
      structuredClone(scenarioObjectType),
      {
        apiName: 'BusinessDocument',
        displayName: 'Business Document',
        description: 'Reserved platform doc',
        primaryKey: 'id',
        titleProperty: 'name',
        properties: {
          id: { description: 'ID', schema: { type: 'string' }, required: true },
          name: { description: 'Name', schema: { type: 'string' }, required: true },
        },
        interfaces: {},
      },
      {
        apiName: 'BusinessDocumentChunk',
        displayName: 'Business Document Chunk',
        description: 'Reserved platform doc chunk',
        primaryKey: 'id',
        titleProperty: 'name',
        properties: {
          id: { description: 'ID', schema: { type: 'string' }, required: true },
          name: { description: 'Name', schema: { type: 'string' }, required: true },
        },
        interfaces: {},
      },
      ...structuredClone(documentDefinition.objectTypes),
    ],
    interfaceTypes: [structuredClone(scenarioInterface), ...structuredClone(decisionInterfaces)],
    linkTypes: [
      {
        apiName: 'HasItem',
        description: 'Order has Item',
        from: { type: 'Order', name: 'items', cardinality: 'many' },
        to: { type: 'Item', name: 'order', cardinality: 'one' },
      },
    ],
    functionTypes: [
      {
        apiName: 'OrderSummarySql',
        description: 'Declarative SQL over imported types and reserved OntologyScenario',
        version: '1.0.0',
        parameters: {
          type: 'object',
          properties: { minName: { type: 'string' } },
        },
        returns: { type: 'object' },
        implementation: {
          kind: 'ontology_sql',
          sql:
            `DECLARE @minName VARCHAR = 'a'; ` +
            `WITH base AS (SELECT "Order"."id", "Order"."name" FROM SubOps.Order WHERE "Order"."name" >= @minName) ` +
            `SELECT b."id", i."title", s."state" FROM base b ` +
            `JOIN "links"."HasItem" l ON b."id" = l."from_id" ` +
            `JOIN "Item" i ON l."to_id" = i."id" ` +
            `JOIN "OntologyScenario" s ON s."id" = b."id"`,
        },
      },
    ],
    actionTypes: [],
    dataSources: [],
  };
  addProcessLogs(importedDoc, [{ type: 'Order', property: 'status' }]);
  const importedModel = new Ontology(importedDoc);

  // Host also includes reserved Scenario / OntologyScenario / ProcessLog / DecisionRecord -> deduplicated cleanly!
  const hostDoc: OntologyDocument = {
    id: 'HostOps',
    version: '1',
    imports: [
      {
        ontology: importedDoc.id,
        version: importedDoc.version,
        digest: importedModel.digest,
        namespace: 'Sub',
        document: importedDoc,
      },
    ],
    objectTypes: [structuredClone(scenarioObjectType)],
    interfaceTypes: [structuredClone(scenarioInterface), ...structuredClone(decisionInterfaces)],
    linkTypes: [],
    functionTypes: [],
    actionTypes: [],
    dataSources: [],
  };

  const expanded = expandImports(hostDoc);

  // Reserved platform types are NOT prefixed!
  const ifaceNames = new Set(expanded.interfaceTypes.map(i => i.apiName));
  assert.equal(ifaceNames.has('DecisionRecord'), true);
  assert.equal(ifaceNames.has('DecisionOutcomeObservation'), true);
  assert.equal(ifaceNames.has('ProcessLog'), true);
  assert.equal(ifaceNames.has('Scenario'), true);
  assert.equal(ifaceNames.has('SubDecisionRecord'), false);
  assert.equal(ifaceNames.has('SubDecisionOutcomeObservation'), false);
  assert.equal(ifaceNames.has('SubProcessLog'), false);
  assert.equal(ifaceNames.has('SubScenario'), false);

  const objNames = new Set(expanded.objectTypes.map(o => o.apiName));
  assert.equal(objNames.has('OntologyScenario'), true);
  assert.equal(objNames.has('BusinessDocument'), true);
  assert.equal(objNames.has('BusinessDocumentChunk'), true);
  assert.equal(objNames.has(documentType), true);
  assert.equal(objNames.has(documentChunkType), true);
  assert.equal(objNames.has('SubOntologyScenario'), false);
  assert.equal(objNames.has('SubBusinessDocument'), false);
  assert.equal(objNames.has('SubBusinessDocumentChunk'), false);
  assert.equal(objNames.has('SubOrder'), true);
  assert.equal(objNames.has('SubItem'), true);

  // Expanded host compiles cleanly in new Ontology (which parses & validates the rewritten ontology_sql!)
  const hostModel = new Ontology(hostDoc);
  const rewrittenFn = hostModel.functions.get('SubOrderSummarySql')!;
  assert.equal(rewrittenFn.implementation?.kind, 'ontology_sql');
  const sql = rewrittenFn.implementation.sql;
  assert.match(sql, /^DECLARE @minName VARCHAR = 'a';/);
  assert.match(sql, /"SubOrder"\."id"/);
  assert.match(sql, /FROM "SubOrder"/);
  assert.match(sql, /"links"\."SubHasItem"/);
  assert.match(sql, /JOIN "SubItem"/);
  assert.match(sql, /JOIN "OntologyScenario"/);

  const parsed = parseOntologySql(sql, hostModel);
  assert.deepEqual(parsed.objectTypes, ['OntologyScenario', 'SubItem', 'SubOrder']);
  assert.deepEqual(parsed.linkTypes, ['SubHasItem']);
  assert.deepEqual(parsed.declaredDefaults, { minName: 'a' });

  // Direct remapResources also rewrites ontology_sql
  const remapped = remapResources(expanded, 'RenamedHost', {
    object: { SubOrder: 'SalesOrder', SubItem: 'LineItem' },
    link: { SubHasItem: 'OrderLines' },
  });
  const remappedModel = new Ontology(remapped);
  const remappedSql = remappedModel.functions.get('SubOrderSummarySql')!.implementation;
  assert.equal(remappedSql?.kind, 'ontology_sql');
  assert.deepEqual(parseOntologySql(remappedSql.sql, remappedModel).objectTypes, [
    'LineItem',
    'OntologyScenario',
    'SalesOrder',
  ]);
  assert.deepEqual(parseOntologySql(remappedSql.sql, remappedModel).linkTypes, ['OrderLines']);

  // Conflicting reserved platform type redefinition in an import still fails collision check
  const conflictingHost = structuredClone(hostDoc);
  conflictingHost.objectTypes[0]!.description = 'Tampered scenario description';
  assert.throws(() => expandImports(conflictingHost), /collides with a local definition/);
});
