import { test } from 'node:test';
import assert from 'node:assert/strict';
import { nextEventId, envelope, flushOnce } from '../src/outbox.js';
import { runWithTrace, currentTrace } from '../src/context.js';

const ctx = (origin) => ({ traceId: 't1', causationId: 'c1', origin, seq: {} });

test('eventId: retry da mesma origem gera os mesmos ids, na mesma ordem', () => {
  const a = ctx('evt-recebido-1');
  const b = ctx('evt-recebido-1');
  const first = [nextEventId('StockLow', a, 'estoque'), nextEventId('StockLow', a, 'estoque')];
  const retry = [nextEventId('StockLow', b, 'estoque'), nextEventId('StockLow', b, 'estoque')];
  assert.deepEqual(retry, first);
  assert.notEqual(first[0], first[1]); // dois eventos do mesmo tipo no mesmo handler não colidem
});

test('eventId: origem, tipo ou serviço diferentes geram ids diferentes', () => {
  const id = (o, t, s) => nextEventId(t, ctx(o), s);
  const base = id('o1', 'OrderPaid', 'pedido');
  assert.notEqual(id('o2', 'OrderPaid', 'pedido'), base);
  assert.notEqual(id('o1', 'OrderCreated', 'pedido'), base);
  assert.notEqual(id('o1', 'OrderPaid', 'pagamento'), base);
});

test('eventId: sem origem (ex.: tarefa de fundo) cai num UUID aleatório', () => {
  const c = { seq: {} };
  assert.notEqual(nextEventId('X', c, 's'), nextEventId('X', c, 's'));
});

test('envelope: detail carrega eventId, trace, causa e produtor', () => {
  const e = envelope('OrderPlaced', { orderId: 'o1' }, ctx('k'), 'venda');
  assert.equal(e.detail.eventId, e.eventId);
  assert.equal(e.detail.traceId, 't1');
  assert.equal(e.detail.causationId, 'c1');
  assert.equal(e.detail.producer, 'venda');
  assert.equal(e.detail.orderId, 'o1');
});

test('contexto aninhado herda a origem e o contador (ex.: ação do expedidor com o trace da compra)', () =>
  runWithTrace({ traceId: 'a', origin: 'http#k' }, () => {
    const outer = nextEventId('X', currentTrace(), 's');
    return runWithTrace({ traceId: 'b' }, () => {
      assert.equal(currentTrace().origin, 'http#k');
      assert.notEqual(nextEventId('X', currentTrace(), 's'), outer);
    });
  }));

/** outbox em memória com o mesmo contrato do relay (pending/lease/send/remove) */
const memoryOutbox = (items) => {
  const rows = new Map(items.map((i) => [i.sk, { ...i }]));
  const sent = [];
  return {
    rows,
    sent,
    pending: async () => [...rows.values()],
    lease: async (item, now) => {
      const r = rows.get(item.sk);
      if (!r || (r.leaseUntil || 0) >= now) return false;
      r.leaseUntil = now + 10000;
      return true;
    },
    send: async (item) => sent.push(item.sk),
    remove: async (item) => rows.delete(item.sk),
  };
};
const noCrash = async () => {};

test('relay: publica na ordem de criação e esvazia o outbox', async () => {
  const store = memoryOutbox([
    { pk: 's', sk: 'b', eventType: 'B', detail: '{}', createdAt: 2 },
    { pk: 's', sk: 'a', eventType: 'A', detail: '{}', createdAt: 1 },
  ]);
  assert.equal(await flushOnce('s', store, { crash: noCrash }), 2);
  assert.deepEqual(store.sent, ['a', 'b']);
  assert.equal(store.rows.size, 0);
});

test('relay: duas réplicas ao mesmo tempo publicam cada evento uma vez (lease)', async () => {
  const store = memoryOutbox([{ pk: 's', sk: 'a', eventType: 'A', detail: '{}', createdAt: 1 }]);
  const now = () => 1000;
  const [x, y] = await Promise.all([
    flushOnce('s', store, { now, crash: noCrash }),
    flushOnce('s', store, { now, crash: noCrash }),
  ]);
  assert.equal(x + y, 1);
  assert.deepEqual(store.sent, ['a']);
});

test('relay: réplica morre entre o commit e o publish -> evento fica no outbox e outra publica', async () => {
  const store = memoryOutbox([{ pk: 's', sk: 'a', eventType: 'A', detail: '{}', createdAt: 1 }]);
  const died = async () => {
    throw new Error('processo morreu');
  };
  await assert.rejects(flushOnce('s', store, { now: () => 1000, crash: died }));
  assert.deepEqual(store.sent, []);
  assert.equal(store.rows.size, 1); // nada se perdeu
  // antes do lease expirar ninguém pega (evita publicar em dobro)
  assert.equal(await flushOnce('s', store, { now: () => 5000, crash: noCrash }), 0);
  // lease expirou: a outra réplica publica
  assert.equal(await flushOnce('s', store, { now: () => 20000, crash: noCrash }), 1);
  assert.deepEqual(store.sent, ['a']);
});

test('relay: falha ao publicar mantém o evento para a próxima passada', async () => {
  const store = memoryOutbox([{ pk: 's', sk: 'a', eventType: 'A', detail: '{}', createdAt: 1 }]);
  const send = store.send;
  store.send = async () => {
    throw new Error('EventBridge fora');
  };
  await assert.rejects(flushOnce('s', store, { now: () => 1000, crash: noCrash }));
  store.send = send;
  assert.equal(await flushOnce('s', store, { now: () => 20000, crash: noCrash }), 1);
});

test('reentrega: backoff exponencial 1s, 2s, 4s, 8s, com teto de 10s', async () => {
  const { retryDelaySeconds } = await import('../src/events.js');
  const top = Array.from({ length: 15 }, (_, i) => retryDelaySeconds(i + 1, { random: () => 1 }));
  assert.deepEqual(top.slice(0, 6), [1, 2, 4, 8, 10, 10]);
  assert.ok(top.every((d) => d <= 10)); // nenhum passo da saga espera mais de 10s por tentativa
  // as 14 esperas entre as 15 tentativas antes da DLQ somam no máximo 115s
  assert.equal(
    top.slice(0, 14).reduce((a, b) => a + b),
    115,
  );
  assert.equal(retryDelaySeconds(undefined, { random: () => 1 }), 1);
});

test('reentrega: jitter espalha as tentativas entre metade e o total do backoff (mínimo 1s)', async () => {
  const { retryDelaySeconds } = await import('../src/events.js');
  const low = Array.from({ length: 6 }, (_, i) => retryDelaySeconds(i + 1, { random: () => 0 }));
  assert.deepEqual(low, [1, 1, 2, 4, 5, 5]);
  for (let i = 0; i < 200; i++) {
    const d = retryDelaySeconds(5);
    assert.ok(d >= 5 && d <= 10);
  }
});

test('transação que falha devolve a sequência: a reemissão do mesmo resultado sai com o MESMO eventId', async () => {
  const { transact } = await import('../src/repo.js');
  const { outboxPut } = await import('../src/outbox.js');
  const { ddb } = await import('../src/aws.js');
  const original = ddb.send;
  ddb.send = async () => {
    const err = new Error('cobrança já existe');
    err.name = 'TransactionCanceledException';
    throw err;
  };
  try {
    await runWithTrace({ origin: 'evt-OrderCreated-1', seq: {} }, async () => {
      // 1ª entrega: a cobrança foi gravada com este evento
      const committed = runWithTrace({ origin: 'evt-OrderCreated-1', seq: {} }, () =>
        outboxPut('PaymentApproved', { referenceId: 'o1' }),
      ).Put.Item.sk;
      // reentrega da mesma mensagem: a transação falha (já existe) e o resultado é reemitido
      const attempt = outboxPut('PaymentApproved', { referenceId: 'o1' });
      await assert.rejects(transact([], [attempt]));
      const reemitted = outboxPut('PaymentApproved', { referenceId: 'o1' }).Put.Item.sk;
      assert.equal(reemitted, committed);
      assert.equal(currentTrace().seq.PaymentApproved, 1);
    });
  } finally {
    ddb.send = original;
  }
});

test('a devolução não mexe na sequência se outro evento do mesmo tipo já foi gerado depois', () =>
  runWithTrace({ origin: 'o', seq: {} }, async () => {
    const { outboxPut } = await import('../src/outbox.js');
    const a = outboxPut('X', {});
    outboxPut('X', {});
    a.release();
    assert.equal(currentTrace().seq.X, 2);
  }));
