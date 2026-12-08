import { test } from 'node:test';
import assert from 'node:assert/strict';
import { compile, match, parseUrl, HttpError } from '../src/http.js';
import { stableId } from '../src/ids.js';
import { validatePrescribedItems } from '../src/catalog.js';

const routes = compile({ 'GET /orders/:id': () => 1, 'GET /orders': () => 2 });

test('rota com parâmetro decodifica o valor e ignora a query', () => {
  const { path, query } = parseUrl('/orders/a%20b?status=PAID');
  assert.equal(path, '/orders/a%20b');
  assert.deepEqual(query, { status: 'PAID' });
  assert.deepEqual(match(routes, 'GET', path).params, { id: 'a b' });
  assert.equal(match(routes, 'POST', path), undefined);
});

test('URL malformada vira 400 em vez de exceção que derruba o processo', () => {
  assert.throws(
    () => match(routes, 'GET', '/orders/%E0%A4'),
    (e) => e instanceof HttpError && e.status === 400,
  );
  assert.doesNotThrow(() => parseUrl('//'));
});

test('stableId é determinístico, tem formato de UUID e muda com a chave', () => {
  const a = stableId('rx', 'c1');
  assert.equal(a, stableId('rx', 'c1'));
  assert.notEqual(a, stableId('rx', 'c2'));
  assert.match(a, /^[0-9a-f]{8}-[0-9a-f]{4}-5[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/);
});

test('prescrição aceita só SKU do catálogo, sem repetição e com maxQty inteiro', () => {
  assert.deepEqual(validatePrescribedItems([{ sku: 'AMOXI-500', maxQty: 2 }]), []);
  assert.match(validatePrescribedItems([])[0], /obrigatório/);
  assert.match(validatePrescribedItems([{ sku: 'XPTO', maxQty: 1 }])[0], /inexistente/);
  assert.match(validatePrescribedItems([{ sku: 'AMOXI-500', maxQty: 0 }])[0], /maxQty/);
  assert.match(validatePrescribedItems([{ sku: 'AMOXI-500', maxQty: '2' }])[0], /maxQty/);
  const dup = [
    { sku: 'AMOXI-500', maxQty: 1 },
    { sku: 'AMOXI-500', maxQty: 1 },
  ];
  assert.match(validatePrescribedItems(dup)[0], /repetido/);
});
