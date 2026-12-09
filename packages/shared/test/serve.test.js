import { test, after as afterAll } from 'node:test';
import assert from 'node:assert/strict';

// antes de importar: sem relay do outbox nem leitura da config de caos
process.env.NODE_ENV = 'test';
const { serve, HttpError } = await import('../src/http.js');

const calls = [];
const order = [];
const server = serve(
  {
    'POST /blocked': () => calls.push('handler POST'),
    'GET /ok': ({ after }) => {
      after(() => order.push('after'));
      order.push('handler');
      return { ok: true };
    },
  },
  {
    port: 0,
    before: ({ method, path }) => {
      if (path === '/blocked') throw new HttpError(503, `recusado: ${method} ${path}`);
    },
  },
);
await new Promise((r) => server.once('listening', r));
const base = `http://127.0.0.1:${server.address().port}`;
afterAll(() => server.close());

test('before recusa antes da rota e do registro de idempotência (nada é gravado)', async () => {
  // sem Idempotency-Key: se o before não viesse primeiro, a resposta seria 400 (chave obrigatória)
  const r = await fetch(`${base}/blocked`, { method: 'POST', body: '{}' });
  assert.equal(r.status, 503);
  assert.match((await r.json()).error, /recusado: POST \/blocked/);
  assert.deepEqual(calls, []);
});

test('after roda depois que a resposta saiu', async () => {
  const r = await fetch(`${base}/ok`);
  assert.equal(r.status, 200);
  assert.deepEqual(await r.json(), { ok: true });
  await new Promise((res) => setTimeout(res, 20));
  assert.deepEqual(order, ['handler', 'after']);
});
