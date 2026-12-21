import { test, after as afterAll } from 'node:test';
import assert from 'node:assert/strict';

// antes de importar: sem relay do outbox nem leitura da config de caos
process.env.NODE_ENV = 'test';
const { serve } = await import('@cm/shared');
const { chaosEnabled, guardChaos } = await import('../src/chaos-guard.js');

test('CHAOS_ENABLED: só "0" desliga; ausente ou outro valor mantém ligado', () => {
  assert.equal(chaosEnabled({ CHAOS_ENABLED: '0' }), false);
  assert.equal(chaosEnabled({ CHAOS_ENABLED: '1' }), true);
  assert.equal(chaosEnabled({}), true);
});

test('guardChaos desligado recusa só POST /chaos*', () => {
  assert.throws(() => guardChaos({ method: 'POST', path: '/chaos/faults' }, false), { status: 403 });
  assert.throws(() => guardChaos({ method: 'POST', path: '/chaos/burst' }, false), { status: 403 });
  assert.doesNotThrow(() => guardChaos({ method: 'GET', path: '/chaos' }, false));
  assert.doesNotThrow(() => guardChaos({ method: 'POST', path: '/queues/x/redrive' }, false));
  assert.doesNotThrow(() => guardChaos({ method: 'POST', path: '/chaos/faults' }, true));
});

// mesmo encaixe do admin: guardChaos no `before` do serve, antes da rota e da idempotência
const calls = [];
const server = serve(
  {
    'GET /chaos': () => ({ faults: [], journal: [], enabled: false }),
    'POST /chaos/faults': () => calls.push('faults'),
  },
  { port: 0, before: (req) => guardChaos(req, chaosEnabled({ CHAOS_ENABLED: '0' })) },
);
await new Promise((r) => server.once('listening', r));
const base = `http://127.0.0.1:${server.address().port}`;
afterAll(() => server.close());

test('com CHAOS_ENABLED=0: POST /chaos/faults dá 403 e GET /chaos dá 200 com enabled:false', async () => {
  const post = await fetch(`${base}/chaos/faults`, {
    method: 'POST',
    headers: { 'content-type': 'application/json', 'idempotency-key': 'k1' },
    body: '{}',
  });
  assert.equal(post.status, 403);
  assert.match((await post.json()).error, /desativado/);
  assert.deepEqual(calls, []);

  const get = await fetch(`${base}/chaos`);
  assert.equal(get.status, 200);
  assert.equal((await get.json()).enabled, false);
});
