import { TransactWriteCommand, DeleteCommand } from '@aws-sdk/lib-dynamodb';
import {
  serve,
  repo,
  consume,
  HttpError,
  CATALOG,
  ddb,
  log,
  outboxPut,
  transact,
  requestId,
} from '@cm/shared';
import { validateAgainstPrescription, releaseUsage } from './rules.js';

const TABLE = 'cm-venda';
const db = repo(TABLE);
const ac = new AbortController();

/**
 * Devolve à receita a cota de um pedido cancelado. Uma transação marca o pedido como liberado e grava
 * o novo saldo com a trava otimista da receita: evento repetido não devolve duas vezes, e uma compra
 * simultânea na mesma receita faz a devolução tentar de novo com o saldo atual.
 */
// Um pedido em andamento por receita (active#<receita>, gravado na mesma transação do pedido). Um segundo
// checkout com a mesma receita enquanto o primeiro não terminou (duplo clique, outra aba, outro app) é
// recusado com o id do pedido em andamento. A trava sai quando o pedido termina: entregue ou cancelado.
const activeKey = (prescriptionId) => `active#${prescriptionId}`;
async function endOrder(orderId) {
  const order = await db.get(`order#${orderId}`);
  if (!order) return;
  await ddb
    .send(
      new DeleteCommand({
        TableName: TABLE,
        Key: { pk: activeKey(order.prescriptionId) },
        ConditionExpression: 'orderId = :o', // só a trava deste pedido (evento atrasado não solta a de outro)
        ExpressionAttributeValues: { ':o': orderId },
      }),
    )
    .catch((err) => {
      if (err.name !== 'ConditionalCheckFailedException') throw err;
    });
}

async function releaseOrder(orderId, reason) {
  for (let attempt = 0; attempt < 5; attempt++) {
    const order = await db.get(`order#${orderId}`);
    if (!order || order.released) return false;
    const rx = await db.get(`rx#${order.prescriptionId}`);
    if (!rx) return false;
    try {
      await ddb.send(
        new TransactWriteCommand({
          TransactItems: [
            {
              Update: {
                TableName: TABLE,
                Key: { pk: order.pk },
                UpdateExpression: 'SET released = :t, releaseReason = :r, releasedAt = :at',
                ConditionExpression: 'attribute_not_exists(released)',
                ExpressionAttributeValues: { ':t': true, ':r': reason, ':at': new Date().toISOString() },
              },
            },
            {
              Update: {
                TableName: TABLE,
                Key: { pk: rx.pk },
                UpdateExpression: 'SET used = :u, version = :next',
                ConditionExpression: 'attribute_not_exists(version) OR version = :v',
                ExpressionAttributeValues: {
                  ':u': releaseUsage(rx.used, order.items),
                  ':v': rx.version ?? 0,
                  ':next': (rx.version ?? 0) + 1,
                },
              },
            },
          ],
        }),
      );
      log.info('rx.released', { orderId, prescriptionId: order.prescriptionId, reason });
      return true;
    } catch (err) {
      if (err.name !== 'TransactionCanceledException') throw err;
      const [orderReason] = err.CancellationReasons || [];
      if (orderReason?.Code === 'ConditionalCheckFailed') return false; // já devolvido
      // receita mudou no meio: relê e tenta de novo
    }
  }
  throw new Error(`não consegui devolver a cota da receita do pedido ${orderId}`);
}

serve(
  {
    'GET /products': () => CATALOG,
    'POST /checkout': async ({ body }) => {
      const { customerId, prescriptionId, items = [] } = body;
      if (!customerId || !prescriptionId || !Array.isArray(items) || !items.length)
        throw new HttpError(422, 'customerId, prescriptionId e items obrigatórios');
      // id do pedido derivado da Idempotency-Key: se a réplica morreu depois do commit e o cliente
      // refez a requisição, o pedido já existe e é devolvido, sem gastar a cota da receita de novo
      const orderId = requestId('order');
      const placed = (o) => ({ $status: 202, body: { orderId, total: o.total, status: 'PLACED' } });
      const existing = await db.get(`order#${orderId}`);
      if (existing) return placed(existing);

      const rx = await db.get(`rx#${prescriptionId}`);
      const errors = validateAgainstPrescription(rx, items, customerId);
      if (errors.length) throw new HttpError(422, errors.join('; '));

      const lines = items.map((i) => {
        const p = CATALOG.find((c) => c.sku === i.sku);
        if (!p) throw new HttpError(422, `sku inexistente ${i.sku}`);
        return { sku: i.sku, qty: i.qty, name: p.name, unitPrice: p.price };
      });
      const total = Math.round(lines.reduce((s, l) => s + l.qty * l.unitPrice, 0) * 100) / 100;
      const used = { ...(rx.used || {}) };
      for (const i of items) used[i.sku] = (used[i.sku] || 0) + i.qty;
      const address = body.address || 'Rua Fake, 123';
      // Uma transação só: trava otimista da receita (checkouts simultâneos não passam do limite),
      // registro do pedido (permite devolver a cota se ele for cancelado) e o evento OrderPlaced no
      // outbox. Ou acontecem os três, ou nenhum: não existe pedido gravado sem evento.
      try {
        await transact(
          [
            {
              Update: {
                TableName: TABLE,
                Key: { pk: rx.pk },
                UpdateExpression: 'SET used = :u, version = :next',
                ConditionExpression: 'attribute_not_exists(version) OR version = :v',
                ExpressionAttributeValues: {
                  ':u': used,
                  ':v': rx.version ?? 0,
                  ':next': (rx.version ?? 0) + 1,
                },
              },
            },
            {
              Put: {
                TableName: TABLE,
                Item: {
                  pk: `order#${orderId}`,
                  type: 'OrderUsage',
                  orderId,
                  prescriptionId,
                  items: lines.map(({ sku, qty }) => ({ sku, qty })),
                  total,
                  createdAt: new Date().toISOString(),
                },
                ConditionExpression: 'attribute_not_exists(pk)',
              },
            },
            {
              Put: {
                TableName: TABLE,
                Item: {
                  pk: activeKey(prescriptionId),
                  type: 'ActiveOrder',
                  orderId,
                  createdAt: new Date().toISOString(),
                },
                ConditionExpression: 'attribute_not_exists(pk) OR orderId = :o',
                ExpressionAttributeValues: { ':o': orderId },
              },
            },
          ],
          [outboxPut('OrderPlaced', { orderId, customerId, prescriptionId, lines, total, address })],
        );
      } catch (err) {
        if (err.name !== 'TransactionCanceledException') throw err;
        const [, orderReason, activeReason] = (err.CancellationReasons || []).map((r) => r?.Code);
        // mesma requisição em paralelo (mesma chave) já criou o pedido
        if (orderReason === 'ConditionalCheckFailed') return placed({ total });
        if (activeReason === 'ConditionalCheckFailed') {
          const active = await db.get(activeKey(prescriptionId));
          throw new HttpError(
            409,
            `já existe um pedido em andamento com esta receita (${active?.orderId ?? 'em processamento'}): aguarde ele terminar`,
          );
        }
        throw new HttpError(409, 'receita alterada por outra compra simultânea, tente novamente');
      }
      return placed({ total });
    },
  },
  { onShutdown: () => ac.abort() },
);

consume(
  'cm-venda-q',
  {
    PrescriptionIssued: async (e) => {
      // reentrega do evento não pode zerar o que já foi comprado com a receita
      const current = await db.get(`rx#${e.prescriptionId}`);
      if (current) return;
      await db.put({ pk: `rx#${e.prescriptionId}`, type: 'PrescriptionView', ...e, used: {} });
    },
    // saga: pedido cancelado devolve a cota da receita (o estoque já é devolvido pelo serviço de estoque)
    StockUnavailable: async (e) => {
      await releaseOrder(e.orderId, `sem estoque de ${e.sku}`);
      await endOrder(e.orderId);
    },
    PaymentDeclined: async (e) => {
      if (e.context !== 'order') return;
      await releaseOrder(e.referenceId, 'pagamento recusado');
      await endOrder(e.referenceId);
    },
    // prazo da saga estourou (reconciliador do pedido) ou NF bloqueada/rejeitada
    OrderCancelled: async (e) => {
      await releaseOrder(e.orderId, `pedido cancelado: ${e.reason}`);
      await endOrder(e.orderId);
    },
    // pedido entregue: a receita fica livre para a próxima compra
    ShipmentDelivered: (e) => endOrder(e.orderId),
  },
  { signal: ac.signal },
);
