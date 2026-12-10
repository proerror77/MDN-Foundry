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
