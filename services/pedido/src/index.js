import {
  serve,
  repo,
  consume,
  filterBy,
  notFound,
  outboxPut,
  transact,
  runWithTrace,
  log,
  firstConditionFailed,
  ddb,
} from '@cm/shared';
import { QueryCommand, ScanCommand, UpdateCommand } from '@aws-sdk/lib-dynamodb';
import { decide, ageMs, isStuck, config, WATCHED } from './reconcile.js';

const TABLE = 'cm-pedido';
const db = repo(TABLE);
const ac = new AbortController();

export const FLOW = ['AWAITING_STOCK', 'AWAITING_PAYMENT', 'PAID', 'INVOICED', 'SHIPPED', 'DELIVERED'];
const RANK = { ...Object.fromEntries(FLOW.map((s, i) => [s, i])), CANCELLED: 99 };
// events: emitidos só se o status de fato avançar, na mesma transação (outbox)
const status = (id, s, extra = {}, events = []) =>
  db.advance(id, RANK[s], s, { ...extra, updatedAt: new Date().toISOString() }, { events });

// ---------------------------------------------------------------- prazo da saga (ver reconcile.js)

/** Pedidos parados além do prazo, com o que o reconciliador vai fazer (painel / Zabbix). */
async function stuck(now = Date.now()) {
  // só o que interessa, pelo índice: parados além do prazo, e os recentes em que o reconciliador já
  // agiu (o reenvio renova o updatedAt). Os pedidos andando normalmente não são lidos.
  const before = new Date(now - config().timeoutMs).toISOString();
  const orders = (
    await Promise.all(
      WATCHED.flatMap((st) => [byStatus(st, { before }), byStatus(st, { since: before, reconciled: true })]),
    )
  ).flat();
  return orders
    .filter((o) => isStuck(o, now))
    .map((o) => ({
      orderId: o.pk,
      status: o.status,
      stuckForS: Math.round(ageMs(o, now) / 1000),
      reconcileAttempts: o.reconcileAttempts || 0,
      cancellationRequested: !!o.cancellationRequestedAt,
      next: decide(o, now)?.action ?? 'aguardando o prazo da próxima ação',
      traceId: o.traceId,
    }));
}

/**
 * Compensação: CANCELLED + OrderCancelled (estoque devolve, venda devolve a cota, pagamento estorna),
 * numa transação condicionada ao estado lido. Só é chamada antes do pivot (sem OrderPaid) ou depois que
 * o serviço de NF confirmou que bloqueou a emissão (InvoiceBlocked / InvoiceRejected).
 */
const compensate = (o, reason, extraCondition = {}) =>
  transact(
    [
      {
        Update: {
          TableName: TABLE,
          Key: { pk: o.pk },
          UpdateExpression:
            'SET #s = :c, statusRank = :rk, cancelReason = :why, updatedAt = :now' +
            (extraCondition.set || ''),
          ConditionExpression: '#s = :st' + (extraCondition.expr || ''),
          ExpressionAttributeNames: { '#s': 'status' },
          ExpressionAttributeValues: {
            ':st': o.status,
            ':c': 'CANCELLED',
            ':rk': RANK.CANCELLED,
            ':why': reason,
            ':now': new Date().toISOString(),
            ...extraCondition.values,
          },
        },
      },
    ],
    [outboxPut('OrderCancelled', { orderId: o.pk, reason, previousStatus: o.status, lines: o.lines })],
  ).then(() => log.warn('saga.compensated', { orderId: o.pk, status: o.status, reason }));

/**
 * Executa a decisão com condição no estado lido: se o pedido andou (ou outra réplica agiu) no meio,
 * a transação falha e nada acontece. O evento vai para o outbox na mesma transação, com eventId
 * derivado de pedido + estado + tentativa (duas réplicas agindo juntas geram o mesmo evento).
 */
async function act(o, d) {
  const attempt = (o.reconcileAttempts || 0) + 1;
  const now = new Date().toISOString();
  const origin = `reconcile#${o.pk}#${o.status}#${attempt}`;
  const sameAttempt = {
    expr: ' AND (attribute_not_exists(reconcileAttempts) OR reconcileAttempts = :prev)',
    values: { ':prev': o.reconcileAttempts || 0, ':n': attempt },
  };
  await runWithTrace({ traceId: o.traceId, causationId: 'saga-reconciler', origin }, async () => {
    try {
      if (d.action === 'cancel')
        return await compensate(o, d.reason, { ...sameAttempt, set: ', reconcileAttempts = :n' });
      // redrive ou pedido de cancelamento ao pivot: registra a tentativa e manda o comando, juntos
      await transact(
        [
          {
            Update: {
              TableName: TABLE,
              Key: { pk: o.pk },
              UpdateExpression:
                'SET reconcileAttempts = :n, updatedAt = :now, lastReconcile = :what' +
                (d.action === 'request-cancel'
                  ? ', cancellationRequestedAt = :now, cancellationReason = :why'
                  : ''),
              ConditionExpression: '#s = :st' + sameAttempt.expr,
              ExpressionAttributeNames: { '#s': 'status' },
              ExpressionAttributeValues: {
                ':st': o.status,
                ':now': now,
                ':what': `enviado ${d.event[0]}`,
                ...sameAttempt.values,
                ...(d.action === 'request-cancel' ? { ':why': d.reason } : {}),
              },
            },
          },
        ],
        [outboxPut(...d.event)],
      );
      log.warn(`saga.${d.action}`, { orderId: o.pk, status: o.status, event: d.event[0], attempt });
    } catch (err) {
      if (!firstConditionFailed(err)) throw err; // o pedido andou no meio ou outra réplica agiu
    }
  });
}

/**
 * Pedidos de um estado pelo índice byStatus (status + updatedAt), sem varrer a tabela.
 * `before`: parados desde antes desse instante; `since` + `reconciled`: os mais novos que isso em que
 * o reconciliador já agiu.
 */
async function byStatus(status, { before, since, reconciled } = {}) {
  const items = [];
  let ExclusiveStartKey;
  const values = { ':s': status };
  let key = '#s = :s';
  if (before) ((key += ' AND updatedAt < :before'), (values[':before'] = before));
  if (since) ((key += ' AND updatedAt >= :since'), (values[':since'] = since));
  do {
    const page = await ddb.send(
      new QueryCommand({
        TableName: TABLE,
        IndexName: 'byStatus',
        KeyConditionExpression: key,
        ...(reconciled ? { FilterExpression: 'reconcileAttempts > :zero' } : {}),
        ExpressionAttributeNames: { '#s': 'status' },
        ExpressionAttributeValues: { ...values, ...(reconciled ? { ':zero': 0 } : {}) },
        ExclusiveStartKey,
      }),
    );
    items.push(...(page.Items || []));
    ExclusiveStartKey = page.LastEvaluatedKey;
  } while (ExclusiveStartKey);
  return items;
}

async function reconcile() {
  const now = Date.now();
  const before = new Date(now - config().timeoutMs).toISOString();
  for (const status of WATCHED)
    for (const o of await byStatus(status, { before })) {
      const d = decide(o, now);
      if (d)
        await act(o, d).catch((err) =>
          log.error('saga.reconcile.failed', { orderId: o.pk, err: err.message }),
        );
    }
}

async function compensateIfPaid(orderId, reason) {
  const o = await db.get(orderId);
  if (!o) throw new Error(`pedido ${orderId} ainda não projetado - retry`);
  if (o.status !== 'PAID') return; // já compensado (evento repetido) ou andou de outro jeito
  try {
    await compensate(o, reason);
  } catch (err) {
    if (!firstConditionFailed(err)) throw err;
  }
}

/**
 * O índice byStatus só enxerga pedidos com updatedAt. Pedidos gravados antes dele (criados sem o campo)
 * ganham updatedAt = createdAt, uma vez, no boot. Condicional: rodar em várias réplicas não muda nada.
 */
async function backfillUpdatedAt() {
  let ExclusiveStartKey;
  let fixed = 0;
  do {
    const page = await ddb.send(
      new ScanCommand({
        TableName: TABLE,
        FilterExpression: '#t = :order AND attribute_not_exists(updatedAt)',
        ExpressionAttributeNames: { '#t': 'type' },
        ExpressionAttributeValues: { ':order': 'Order' },
        ExclusiveStartKey,
      }),
    );
    for (const o of page.Items || []) {
      await ddb
        .send(
          new UpdateCommand({
            TableName: TABLE,
            Key: { pk: o.pk },
            UpdateExpression: 'SET updatedAt = :t',
            ConditionExpression: 'attribute_not_exists(updatedAt)',
            ExpressionAttributeValues: { ':t': o.createdAt || new Date().toISOString() },
          }),
        )
        .then(() => fixed++)
        .catch((err) => {
          if (err.name !== 'ConditionalCheckFailedException') throw err;
        });
    }
    ExclusiveStartKey = page.LastEvaluatedKey;
  } while (ExclusiveStartKey);
  if (fixed) log.warn('saga.backfill.updatedAt', { fixed });
}

if (process.env.NODE_ENV !== 'test') {
  backfillUpdatedAt().catch((err) => log.warn('saga.backfill.failed', { err: err.message }));
  const every = Number(process.env.RECONCILE_EVERY_S || 15) * 1000;
  const tick = () => reconcile().catch((err) => log.warn('saga.reconcile.scan.failed', { err: err.message }));
  setInterval(tick, every).unref();
}

serve(
  {
    'GET /orders': async ({ query }) =>
      filterBy(await db.list('Order'), query).sort((a, b) => b.createdAt.localeCompare(a.createdAt)),
    'GET /orders/stuck': () => stuck(),
    'GET /orders/:id': async ({ params }) => notFound(await db.get(params.id)),
  },
  { onShutdown: () => ac.abort() },
);

consume(
  'cm-pedido-q',
  {
    OrderPlaced: (e) =>
      db.advance(e.orderId, 0, 'AWAITING_STOCK', {
        type: 'Order',
        customerId: e.customerId,
        prescriptionId: e.prescriptionId,
        lines: e.lines,
        total: e.total,
        address: e.address,
        traceId: e.traceId,
        createdAt: e.occurredAt,
        updatedAt: new Date().toISOString(),
      }),
    StockReserved: async (e) => {
      const o = await db.get(e.orderId);
      if (!o?.total) throw new Error('pedido ainda não projetado (eventos fora de ordem) - retry');
      await status(o.pk, 'AWAITING_PAYMENT', {}, [
        outboxPut('OrderCreated', { orderId: o.pk, customerId: o.customerId, amount: o.total }),
      ]);
    },
    StockUnavailable: (e) => status(e.orderId, 'CANCELLED', { cancelReason: `sem estoque de ${e.sku}` }),
    PaymentDeclined: (e) =>
      e.context === 'order' && status(e.referenceId, 'CANCELLED', { cancelReason: 'pagamento recusado' }),
    PaymentApproved: async (e) => {
      if (e.context !== 'order') return;
      const o = await db.get(e.referenceId);
      if (!o?.total) throw new Error('pedido ainda não projetado (eventos fora de ordem) - retry');
      await status(o.pk, 'PAID', { paymentId: e.paymentId }, [
        outboxPut('OrderPaid', {
          orderId: o.pk,
          customerId: o.customerId,
          lines: o.lines,
          total: o.total,
          address: o.address,
        }),
      ]);
    },
    // estorno de um pedido cancelado pelo prazo da saga (o status continua CANCELLED)
    PaymentRefunded: (e) =>
      e.context === 'order' &&
      db.patch(e.referenceId, { refund: { amount: e.amount, at: e.occurredAt, paymentId: e.paymentId } }),
    // resposta do pivot (serviço de NF): emissão bloqueada a pedido do prazo da saga, ou rejeitada pela
    // SEFAZ. Só aqui um pedido pago pode ser compensado: a NF garantidamente não sai mais.
    InvoiceBlocked: (e) => compensateIfPaid(e.orderId, e.reason),
    InvoiceRejected: (e) => compensateIfPaid(e.orderId, `NF rejeitada: ${e.reason}`),
    InvoiceIssued: (e) =>
      !e.synthetic &&
      status(e.orderId, 'INVOICED', { invoice: { number: e.number, accessKey: e.accessKey } }),
    ShipmentDispatched: (e) => status(e.orderId, 'SHIPPED', { trackingCode: e.trackingCode }),
    ShipmentDelivered: (e) => status(e.orderId, 'DELIVERED'),
  },
  { signal: ac.signal },
);
