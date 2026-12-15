import assert from 'node:assert/strict';
import { join } from 'node:path';
import { test } from 'node:test';
import { pathToFileURL } from 'node:url';
import { Ontology } from '../packages/ontology/model.js';
import type { OntologyDocument } from '../packages/ontology/schema.js';
import { propertyDisplay } from '../packages/ontology/type-system.js';

type Property = OntologyDocument['objectTypes'][number]['properties'][string];
type Format = NonNullable<Property['format']>;

function milestoneDocument(amountFormat: Format): OntologyDocument {
  return {
    id: 'CurrencyDisplay',
    version: '1',
    objectTypes: [
      {
        apiName: 'Milestone',
        displayName: 'Milestone',
        description: 'Commercial milestone',
        primaryKey: 'id',
        titleProperty: 'name',
        properties: {
          id: { description: 'ID', schema: { type: 'string' }, required: true },
          name: { description: 'Name', schema: { type: 'string' }, required: true },
          amount: { description: 'Amount', schema: { type: 'number' }, required: false, format: amountFormat },
          currency: { description: 'ISO 4217 code', schema: { type: 'string', enum: ['USD', 'CNY', 'EUR'] }, required: false },
          units: { description: 'Units', schema: { type: 'integer' }, required: false },
        },
        interfaces: {},
      },
    ],
    interfaceTypes: [],
    linkTypes: [],
    actionTypes: [],
    functionTypes: [],
    dataSources: [],
  };
}

const amountProperty = (format: Format): Property => new Ontology(milestoneDocument(format)).object('Milestone').properties.amount!;
const enUS = { locale: 'en-US', minimumFractionDigits: 0, maximumFractionDigits: 2 } as const;

test('a currency format reads its currency from the same object when it names a currency property', () => {
  const perObject = amountProperty({ kind: 'currency', currencyProperty: 'currency', ...enUS });
  const withDefault = amountProperty({ kind: 'currency', currencyProperty: 'currency', currency: 'USD', ...enUS });
  const fixed = amountProperty({ kind: 'currency', currency: 'USD', ...enUS });
  const cases: [string, Property, Record<string, unknown> | undefined, string][] = [
    ['object currency', perObject, { amount: 1000, currency: 'CNY' }, 'CN¥1,000'],
    ['object currency over the default', withDefault, { amount: 1000, currency: 'EUR' }, '€1,000'],
    ['empty object currency uses the default', withDefault, { amount: 1000 }, '$1,000'],
    ['empty object currency without a default claims none', perObject, { amount: 1000, currency: null }, '1,000'],
    ['malformed object currency claims none', withDefault, { amount: 1000, currency: '人民币' }, '1,000'],
    ['no object passed', perObject, undefined, '1,000'],
    ['fixed currency ignores siblings', fixed, { amount: 1000, currency: 'CNY' }, '$1,000'],
  ];
  for (const [name, property, properties, expected] of cases)
    assert.equal(propertyDisplay(property, 1000, properties), expected, name);
});

test('only a currency format may name a currency property, which must be a string property of the same type', () => {
  assert.throws(() => amountProperty({ kind: 'currency', currencyProperty: 'missing' }), /currency property/i);
  assert.throws(() => amountProperty({ kind: 'currency', currencyProperty: 'units' }), /currency property/i);
  assert.throws(() => amountProperty({ kind: 'number', currencyProperty: 'currency' }), /currency property/i);
  assert.throws(() => amountProperty({ kind: 'currency' }), /currency/i);
});

test('the Workbench shows a currency amount in the currency its object records', async () => {
  const fmt = (await import(pathToFileURL(join(process.cwd(), 'apps/ontology-workbench/format.js')).href)) as {
    formatCurrencyValue: (value: number, format: Format, properties?: Record<string, unknown>) => string;
  };
  const perObject: Format = { kind: 'currency', currencyProperty: 'currency', currency: 'USD' };
  assert.equal(fmt.formatCurrencyValue(1000, perObject, { currency: 'CNY' }), '¥1,000.00');
  assert.equal(fmt.formatCurrencyValue(1000, perObject, {}), 'US$1,000.00');
  assert.equal(fmt.formatCurrencyValue(1000, { kind: 'currency', currencyProperty: 'currency' }, {}), '1,000');
  assert.equal(fmt.formatCurrencyValue(1000, perObject, { currency: 'RMB¥' }), '1,000');
  assert.equal(fmt.formatCurrencyValue(1000, { kind: 'currency', currency: 'USD' }, { currency: 'CNY' }), 'US$1,000.00');
});

function membershipDocument(linkProperties: Record<string, Property>): OntologyDocument {
  return {
    id: 'LinkPropertyTypes',
    version: '1',
    valueTypes: [
      { apiName: 'Email', version: '1', description: 'Email address', schema: { type: 'string', pattern: '^[^@\\s]+@[^@\\s]+$' } },
    ],
    sharedProperties: [
      { apiName: 'confidence', description: 'Confidence from 0 to 1', schema: { type: 'number', minimum: 0, maximum: 1 }, required: false },
    ],
    structTypes: [
      { apiName: 'Window', description: 'Time window', fields: { start: { type: 'string' }, end: { type: 'string' } }, required: ['start'] },
    ],
    objectTypes: ['Person', 'Team'].map(apiName => ({
      apiName,
      displayName: apiName,
      description: apiName,
      primaryKey: 'id',
      titleProperty: 'id',
      properties: { id: { description: 'ID', schema: { type: 'string' }, required: true } },
      interfaces: {},
    })),
    interfaceTypes: [],
    linkTypes: [
      {
        apiName: 'Membership',
        description: 'Person in a team',
        from: { type: 'Person', name: 'teams', cardinality: 'many' },
        to: { type: 'Team', name: 'members', cardinality: 'many' },
        properties: linkProperties,
      },
    ],
    actionTypes: [],
    functionTypes: [],
    dataSources: [],
  };
}

test('a Link property is validated by the Value Type, Shared Property or Struct it references', () => {
  const model = new Ontology(membershipDocument({
    contact: { description: 'Contact email', schema: {}, required: false, valueType: { name: 'Email', version: '1' } },
    confidence: { description: 'Shared property', schema: {}, required: false, sharedProperty: 'confidence' },
    window: { description: 'Membership window', schema: {}, required: false, struct: { type: 'Window' } },
  }));
  const valid = { contact: 'ana@example.com', confidence: 0.5, window: { start: '2026-01-01', end: '2026-06-30' } };
  assert.deepEqual(model.parseLinkProperties('Membership', valid), valid);
  const invalid: [string, unknown][] = [
    ['contact', 42],
    ['contact', 'not an email'],
    ['confidence', 2],
    ['window', { end: '2026-06-30' }],
  ];
  for (const [name, value] of invalid)
    assert.throws(() => model.parseLinkProperties('Membership', { [name]: value }), Error, `${name}: ${JSON.stringify(value)}`);
});

test('a Link property that references an unknown reusable type or a missing currency property fails to compile', () => {
  const link = (property: Property) => () => new Ontology(membershipDocument({ value: property }));
  assert.throws(link({ description: 'Email', schema: {}, required: false, valueType: { name: 'Missing', version: '1' } }), /Unknown pinned Value Type Missing@1/);
  assert.throws(link({ description: 'Score', schema: {}, required: false, sharedProperty: 'missing' }), /Unknown Shared Property missing/);
  assert.throws(link({ description: 'Window', schema: {}, required: false, struct: { type: 'Missing' } }), /Unknown Struct Type Missing/);
  assert.throws(
    link({ description: 'Fee', schema: { type: 'number' }, required: false, format: { kind: 'currency', currencyProperty: 'feeCurrency' } }),
    /currency property/i,
  );
});

test('an imported Link property keeps its references when the import renames the reusable types', () => {
  const imported = membershipDocument({
    contact: { description: 'Contact email', schema: {}, required: false, valueType: { name: 'Email', version: '1' } },
    confidence: { description: 'Shared property', schema: {}, required: false, sharedProperty: 'confidence' },
    window: { description: 'Membership window', schema: {}, required: false, struct: { type: 'Window' } },
  });
  const model = new Ontology({
    id: 'Host',
    version: '1',
    imports: [{ ontology: imported.id, version: imported.version, digest: new Ontology(imported).digest, namespace: 'Crm', document: imported }],
    objectTypes: [],
    interfaceTypes: [],
    linkTypes: [],
    actionTypes: [],
    functionTypes: [],
    dataSources: [],
  });
  const valid = { contact: 'ana@example.com', confidence: 0.5, window: { start: '2026-01-01' } };
  assert.deepEqual(model.parseLinkProperties('CrmMembership', valid), valid);
  for (const [name, value] of [['contact', 42], ['confidence', 2], ['window', { end: '2026-06-30' }]] as const)
    assert.throws(() => model.parseLinkProperties('CrmMembership', { [name]: value }), Error, `${name}: ${JSON.stringify(value)}`);
});

test('an Interface amount may name a currency property its Interface inherits', () => {
  const amount: Property = {
    description: 'Amount',
    schema: { type: 'number' },
    required: true,
    format: { kind: 'currency', currencyProperty: 'currency' },
  };
  const contract = (apiName: string, properties: Record<string, Property>, parents?: string[]) => ({
    apiName,
    description: apiName,
    properties,
    ...(parents ? { extends: parents } : {}),
    optionalProperties: [],
    links: {},
    actions: {},
  });
  const priced = contract('Priced', { currency: { description: 'ISO 4217 code', schema: { type: 'string' }, required: true } });
  const withInterfaces = (interfaceTypes: OntologyDocument['interfaceTypes']) => () =>
    new Ontology({ ...milestoneDocument({ kind: 'currency', currency: 'USD' }), interfaceTypes });
  assert.doesNotThrow(withInterfaces([priced, contract('Billable', { amount }, ['Priced'])]));
  assert.throws(withInterfaces([priced, contract('Unpriced', { amount })]), /Currency property currency of Unpriced\.amount/);
});
