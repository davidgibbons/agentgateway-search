import assert from 'node:assert/strict';
import { test } from 'node:test';
import { buildCatalog, checkDepth, validateArguments, ValidationTimeout } from './catalog.ts';
import { CatalogMappingError, compareToolMaps, parseToolMap, targetPrefix } from './tool-map.ts';

test('BM25 uses split names and nested properties, with exact names and server filters taking precedence', t => {
  const schema = { type: 'object', properties: { options: {
    type: 'object', properties: { deliveryWindow: { type: 'string' } },
  } } };
  const annotations = { readOnlyHint: true, vendorHint: 'preserved' };
  const tools = [
    { name: 'create-order', description: '\nCreate an order.\nMore details', inputSchema: schema, annotations },
    { name: 'createOrder', inputSchema: { type: 'object' } },
    { name: 'empty', inputSchema: { type: 'object' } },
  ];
  const resolve = (name: string) => name === 'createOrder' ? 'billing' : 'orders';
  const catalog = buildCatalog(tools, resolve);
  assert.equal(catalog.search('createOrder', undefined, 1)[0].name, 'createOrder');
  assert.equal(catalog.search('createOrder', 'orders', 1)[0].name, 'create-order');
  assert.deepEqual(catalog.search('delivery window', undefined, 5), [
    { name: 'create-order', server: 'orders', description: 'Create an order.', inputSchema: schema, annotations },
  ]);
  assert.deepEqual(catalog.search('createOrder', 'missing', 5), []);
  assert.deepEqual(catalog.search('unmatched', undefined, 5), []);
  const ranking = t.mock.method(catalog, 'search');
  const candidates = catalog.candidates('createOrder', 'billing', 1);
  assert.equal(candidates.next().value, catalog.tools.get('createOrder'));
  assert.equal(ranking.mock.callCount(), 0);
  assert.deepEqual([...candidates], []);
  assert.equal(ranking.mock.callCount(), 1);
  assert.equal(catalog.candidates('createOrder', 'orders', 1).next().value, catalog.tools.get('create-order'));
  assert.throws(() => buildCatalog([tools[0], tools[0]], resolve), /Duplicate/);
});

test('validation resolves local references, leaves values uncoerced, and rejects external references', async () => {
  const signal = new AbortController().signal;
  const schema = {
    $schema: 'https://json-schema.org/draft/2020-12/schema',
    type: 'object', required: ['count'], properties: { count: { $ref: '#/$defs/count' } },
    $defs: { count: { type: 'integer', minimum: 1, example: 3 } },
  };
  assert.deepEqual(await validateArguments(schema, { count: 2 }, signal), { valid: true });
  assert.deepEqual(await validateArguments(schema, { count: '2' }, signal), {
    valid: false, errors: [{ path: '/count', reason: 'must be integer' }],
  });
  assert.equal(await validateArguments({ type: 'object', unknownRule: true }, {}, signal), null);
  assert.equal(await validateArguments({ $ref: 'https://invalid.example/schema' }, {}, signal), null);
  assert.equal(await validateArguments({ $schema: 'https://invalid.example/dialect' }, {}, signal), null);
  assert.throws(() => checkDepth(JSON.parse('['.repeat(50) + '0' + ']'.repeat(50))), /nesting/);
});

test('gateway target prefixes follow live qualified names', () => {
  assert.equal(targetPrefix('grafana_list_datasources'), 'grafana');
  assert.equal(targetPrefix('new-target_new_tool'), 'new-target');
  for (const invalid of ['bare', '_tool', 'target_']) {
    assert.throws(() => targetPrefix(invalid), CatalogMappingError);
  }
});

test('deployment map check distinguishes missing, mismatched and extra tool names', () => {
  const gateway = parseToolMap('{"existing":"one","new":"one","moved":"two"}');
  const broker = parseToolMap('{"existing":"one","moved":"one","stale":"two"}');
  assert.deepEqual(compareToolMaps(gateway, broker), {
    missing: ['new'], mismatched: ['moved'], extra: ['stale'],
  });
  assert.deepEqual(compareToolMaps(gateway, gateway), { missing: [], mismatched: [], extra: [] });
});

test('a stuck validation expires and replaced workers can validate again', async () => {
  const signal = new AbortController().signal;
  const costly = { type: 'object', properties: { input: { type: 'string', pattern: '^(a+)+$' } } };
  await assert.rejects(validateArguments(costly, { input: 'a'.repeat(45) + '!' }, signal, 150), ValidationTimeout);
  assert.deepEqual(await validateArguments({ type: 'object' }, {}, signal), { valid: true });
});
