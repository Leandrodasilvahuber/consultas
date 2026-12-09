import { test } from 'node:test';
import assert from 'node:assert/strict';
import { decide, isStuck } from '../src/reconcile.js';

const cfg = { timeoutMs: 150_000, maxRedrives: 1 };
const now = Date.parse('2026-12-09T12:00:00Z');
const order = (status, agoS, extra = {}) => ({
  pk: 'o1',
  status,
  customerId: 'c1',
  total: 77.8,
  lines: [{ sku: 'AMOXI-500', qty: 2 }],
  address: 'Rua Fake',
  updatedAt: new Date(now - agoS * 1000).toISOString(),
  ...extra,
});

test('dentro do prazo: não faz nada (o retry com backoff ainda está trabalhando)', () => {
  assert.equal(decide(order('PAID', 149), now, cfg), null);
});

test('estados terminais ou que dependem de pessoas não entram no prazo', () => {
  for (const s of ['DELIVERED', 'CANCELLED', 'INVOICED', 'SHIPPED'])
    assert.equal(decide(order(s, 10_000), now, cfg), null, s);
});

test('pago e sem NF além do prazo: reemite OrderPaid com os dados do pedido', () => {
  const d = decide(order('PAID', 151), now, cfg);
  assert.equal(d.action, 'redrive');
  assert.equal(d.event[0], 'OrderPaid');
  assert.deepEqual(d.event[1], {
    orderId: 'o1',
    customerId: 'c1',
    lines: [{ sku: 'AMOXI-500', qty: 2 }],
    total: 77.8,
    address: 'Rua Fake',
  });
});

test('aguardando pagamento além do prazo: reemite OrderCreated', () => {
  const d = decide(order('AWAITING_PAYMENT', 200), now, cfg);
  assert.deepEqual(d.event, ['OrderCreated', { orderId: 'o1', customerId: 'c1', amount: 77.8 }]);
});

test('pago e reenvios esgotados: NÃO cancela sozinho, pede ao serviço de NF (pivot da saga)', () => {
  const d = decide(order('PAID', 200, { reconcileAttempts: 1 }), now, cfg);
  assert.equal(d.action, 'request-cancel');
  assert.equal(d.event[0], 'OrderCancellationRequested');
  assert.match(d.reason, /PAID por mais de 150s \(1 reenvio sem resposta\)/);
});

test('pedido de cancelamento sem resposta: reenvia a cada prazo (continua PAID e visível)', () => {
  assert.equal(decide(order('PAID', 100, { reconcileAttempts: 2 }), now, cfg), null);
  assert.equal(decide(order('PAID', 151, { reconcileAttempts: 2 }), now, cfg).action, 'request-cancel');
});

test('aguardando pagamento com reenvios esgotados: compensa direto (ainda não existe OrderPaid)', () => {
  assert.equal(decide(order('AWAITING_PAYMENT', 200, { reconcileAttempts: 1 }), now, cfg).action, 'cancel');
});

test('aguardando estoque: o pedido não é dono do OrderPlaced, então compensa direto', () => {
  const d = decide(order('AWAITING_STOCK', 200), now, cfg);
  assert.equal(d.action, 'cancel');
});

test('pedido sem updatedAt (projetado antes do campo existir) usa createdAt', () => {
  const o = order('PAID', 0, { updatedAt: undefined, createdAt: new Date(now - 300_000).toISOString() });
  assert.equal(decide(o, now, cfg).action, 'redrive');
});

test('travado: além do prazo, ou já reenviado e ainda sem terminar (não some da lista com o reenvio)', () => {
  assert.equal(isStuck(order('PAID', 10), now, cfg), false);
  assert.equal(isStuck(order('PAID', 151), now, cfg), true);
  assert.equal(isStuck(order('PAID', 10, { reconcileAttempts: 1 }), now, cfg), true);
  assert.equal(isStuck(order('CANCELLED', 10, { reconcileAttempts: 2 }), now, cfg), false);
  assert.equal(isStuck(order('DELIVERED', 999, { reconcileAttempts: 1 }), now, cfg), false);
});
