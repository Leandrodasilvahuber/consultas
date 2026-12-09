import { randomUUID } from 'node:crypto';
import { TransactWriteCommand } from '@aws-sdk/lib-dynamodb';
import {
  serve,
  repo,
  publish,
  consume,
  HttpError,
  CATALOG,
  ddb,
  log,
  outboxPut,
  requireFields,
} from '@cm/shared';

const TABLE = 'cm-estoque';
const db = repo(TABLE);
const ac = new AbortController();
const LOW_STOCK = 5;

/**
 * Movimenta estoque de forma atômica e idempotente (TransactWrite):
 *  - saldo nunca fica negativo, mesmo com várias réplicas;
 *  - o registro da movimentação tem id determinístico, então reprocessar o mesmo evento não movimenta 2x.
 * Retorna o saldo atualizado, ou null se não houver saldo.
 */
async function move(sku, delta, reason, ref, movementId = randomUUID()) {
  try {
    await ddb.send(
      new TransactWriteCommand({
        TransactItems: [
          {
            Put: {
              TableName: TABLE,
              Item: {
                pk: `mv#${movementId}`,
                type: 'Movement',
                sku,
                delta,
                reason,
                ref,
                at: new Date().toISOString(),
              },
              ConditionExpression: 'attribute_not_exists(pk)',
            },
          },
          {
            Update: {
              TableName: TABLE,
              Key: { pk: `sku#${sku}` },
              UpdateExpression: 'ADD available :d',
              ConditionExpression: 'attribute_exists(pk) AND available >= :min',
              ExpressionAttributeValues: { ':d': delta, ':min': delta < 0 ? -delta : 0 },
            },
          },
        ],
      }),
    );
  } catch (err) {
    if (err.name !== 'TransactionCanceledException') throw err;
    const [mv, stock] = (err.CancellationReasons || []).map((r) => r?.Code);
    // mv falhou na condição = movimentação já aplicada antes (retry): segue como sucesso
    if (mv !== 'ConditionalCheckFailed') {
      if (stock === 'ConditionalCheckFailed') return null; // sem saldo / SKU inexistente
      // qualquer outro motivo (TransactionConflict: duas reservas do mesmo SKU ao mesmo tempo) é
      // transitório e volta para a fila. Tratar como "sem saldo" cancelaria um pedido que tinha estoque.
      throw err;
    }
  }
  const stock = await db.get(`sku#${sku}`);
  if (stock.available <= LOW_STOCK) await publish('StockLow', { sku, available: stock.available });
  return stock;
}

/**
 * Devolve ao estoque o que foi reservado para o pedido. Um id de movimentação só (release#) para
 * qualquer motivo: pagamento recusado e cancelamento por prazo chegando juntos não devolvem em dobro.
 * Só devolve linha que foi de fato reservada e não foi compensada dentro da própria reserva.
 */
async function releaseReservation(orderId, lines, reason) {
  for (const l of lines) {
    const reserved = await db.get(`mv#res#${orderId}#${l.sku}`);
    const compensated = await db.get(`mv#comp#${orderId}#${l.sku}`);
    if (reserved && !compensated) await move(l.sku, l.qty, reason, orderId, `release#${orderId}#${l.sku}`);
  }
}

// seed do estoque inicial (produtos fake do catálogo)
const SEED_QTY = 20;
const seedItem = (p) => ({
  pk: `sku#${p.sku}`,
  type: 'Stock',
  sku: p.sku,
  name: p.name,
  available: SEED_QTY,
});
for (const p of CATALOG) if (!(await db.get(`sku#${p.sku}`))) await db.put(seedItem(p));

/**
 * Volta o estoque de teste ao estado inicial (SEED_QTY de cada produto fake), para quem está testando o
 * laboratório de caos. Cada acerto é uma movimentação registrada (o histórico continua auditável) e
 * respeita o saldo mínimo: se uma reserva mexer no saldo no meio, relê e tenta de novo.
 */
async function resetStock() {
  const batch = randomUUID();
  const result = [];
  for (const p of CATALOG) {
    for (let attempt = 0; ; attempt++) {
      const cur = await db.get(`sku#${p.sku}`);
      if (!cur) {
        await db.put(seedItem(p));
        break;
      }
      const delta = SEED_QTY - cur.available;
      if (!delta) break;
      const moved = await move(
        p.sku,
        delta,
        'reset da base de teste',
        'laboratorio',
        `reset#${batch}#${p.sku}#${attempt}`,
      );
      if (moved || attempt >= 5) break;
    }
    result.push({ sku: p.sku, available: (await db.get(`sku#${p.sku}`)).available });
  }
  log.warn('stock.reset', { skus: result.length });
  return { reset: result.length, items: result };
}

serve(
  {
    'GET /stock': () => db.list('Stock'),
    // ?ref=<pedido>: o razão de um pedido (todas as movimentações dele); sem ref, as 100 mais recentes
    'GET /movements': async ({ query }) => {
      const all = (await db.list('Movement')).sort((a, b) => b.at.localeCompare(a.at));
      return query?.ref ? all.filter((m) => m.ref === query.ref) : all.slice(0, 100);
    },
    // estoquista: entrada de mercadoria (fornecedor) ou ajuste de inventário
    // laboratório: volta a base de teste ao estado inicial (limitado no gateway, como o caos)
    'POST /stock/reset': () => resetStock(),
    'POST /stock/:sku/adjust': async ({ params, body }) => {
      const delta = Number(body.delta);
      if (!Number.isInteger(delta) || delta === 0) throw new HttpError(422, 'delta inteiro != 0');
      const r = await move(params.sku, delta, body.reason || 'ajuste manual', body.supplierId);
      if (!r) throw new HttpError(409, 'estoque insuficiente ou SKU inexistente');
      return r;
    },
  },
  { onShutdown: () => ac.abort() },
);

consume(
  'cm-estoque-q',
  {
    // saga: reserva antes da cobrança; compensa se algum item faltar
    OrderPlaced: async (e) => {
      requireFields(e, 'orderId', 'lines');
      // pedido já cancelado pelo prazo da saga (evento chegou atrasado, ex.: redrive da DLQ)
      if (await db.get(`cancel#${e.orderId}`)) return;
      const done = [];
      for (const l of e.lines) {
        if (await move(l.sku, -l.qty, 'reserva pedido', e.orderId, `res#${e.orderId}#${l.sku}`)) done.push(l);
        else {
          for (const d of done)
            await move(d.sku, d.qty, 'compensação reserva', e.orderId, `comp#${e.orderId}#${d.sku}`);
          log.warn('stock.unavailable', { orderId: e.orderId, sku: l.sku });
          return publish('StockUnavailable', { orderId: e.orderId, sku: l.sku });
        }
      }
      // registro da reserva + StockReserved no outbox, na mesma transação
      await db.put(
        { pk: `res#${e.orderId}`, type: 'Reservation', orderId: e.orderId, lines: e.lines },
        { events: [outboxPut('StockReserved', { orderId: e.orderId })] },
      );
      // cancelamento chegou enquanto a reserva acontecia: devolve
      if (await db.get(`cancel#${e.orderId}`))
        await releaseReservation(e.orderId, e.lines, 'pedido cancelado');
    },
    // pagamento recusado -> devolve a reserva
    PaymentDeclined: async (e) => {
      if (e.context !== 'order') return;
      const res = await db.get(`res#${e.referenceId}`);
      await releaseReservation(e.referenceId, res?.lines || [], 'estorno pagamento recusado');
    },
    // prazo da saga estourou (reconciliador do pedido): marca e devolve o que estiver reservado
    OrderCancelled: async (e) => {
      requireFields(e, 'orderId');
      await db.put({ pk: `cancel#${e.orderId}`, type: 'Cancellation', orderId: e.orderId, reason: e.reason });
      const res = await db.get(`res#${e.orderId}`);
      await releaseReservation(e.orderId, res?.lines || e.lines || [], `pedido cancelado: ${e.reason}`);
    },
  },
  { signal: ac.signal },
);
